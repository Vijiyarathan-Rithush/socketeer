package sockets.benchmark;

import sockets.Endpoint;
import sockets.Event;
import sockets.Server;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

/** Compares server-side fan-out using identical raw clients and one virtual thread per peer. */
public final class LoadProbe
{
    private final ConcurrentLinkedQueue<Socket> accepted = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Exception> errors = new ConcurrentLinkedQueue<>();
    private final List<Socket> clients = new ArrayList<>();
    private final CountDownLatch ready;
    private final CountDownLatch done;
    private final int total;
    private volatile boolean stopping;
    private Server managed;
    private ServerSocket raw;
    private Thread acceptor;

    private LoadProbe(final int total)
    {
        this.total = total;
        ready = new CountDownLatch(total);
        done = new CountDownLatch(total);
    }

    public static void main(final String[] arguments) throws Exception
    {
        final int count = Integer.parseInt(arguments[0]);
        if (count < 1 || count > 1024)
        {
            throw new IllegalArgumentException("Expected 1 to 1024 clients");
        }
        for (final String implementation : List.of("jdk", "library"))
        {
            new LoadProbe(count).run(implementation);
        }
    }

    private void run(final String implementation) throws Exception
    {
        try
        {
            final Endpoint endpoint = start(implementation);
            final InetSocketAddress address = endpoint.toSocketAddress();
            for (int index = 0; index < total; index++)
            {
                final Socket socket = new Socket();
                clients.add(socket);
                configure(socket);
                socket.connect(address, 5000);
            }
            await(ready);
            final long idleHeap = Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
            exchange(2);
            final long start = System.nanoTime();
            exchange(20);
            final long elapsed = System.nanoTime() - start;
            final long closing = System.nanoTime();
            shutdown();
            final long closed = System.nanoTime() - closing;
            if (!errors.isEmpty())
            {
                throw new IOException("Peer failure", errors.peek());
            }
            System.out.printf("{\"implementation\":\"%s\",\"connections\":%d,\"roundTrips\":%d,"
                    + "\"activeNs\":%d,\"shutdownNs\":%d,\"idleUsedHeapBytes\":%d}%n",
                    implementation, total, total * 20, elapsed, closed, idleHeap);
        }
        finally
        {
            if (!stopping)
            {
                stopSockets();
            }
            for (final Socket socket : clients)
            {
                socket.close();
            }
        }
    }

    private void exchange(final int rounds) throws Exception
    {
        final CountDownLatch go = new CountDownLatch(1);
        final List<FutureTask<Void>> tasks = new ArrayList<>();
        for (final Socket socket : clients)
        {
            final FutureTask<Void> task = new FutureTask<>(() ->
            {
                await(go);
                final InputStream input = socket.getInputStream();
                final OutputStream output = socket.getOutputStream();
                for (int index = 0; index < rounds; index++)
                {
                    output.write(index);
                    output.flush();
                    if (input.read() != index)
                    {
                        throw new IOException("Echo mismatch");
                    }
                }
                return null;
            });
            tasks.add(task);
            Thread.startVirtualThread(task);
        }
        go.countDown();
        for (final FutureTask<Void> task : tasks)
        {
            task.get(25, TimeUnit.SECONDS);
        }
    }

    private Endpoint start(final String implementation) throws IOException
    {
        final Endpoint local = Endpoint.of("127.0.0.1", 0);
        if (implementation.equals("library"))
        {
            managed = Server.builder().bind(local).readTimeout(Duration.ofSeconds(30))
                    .shutdownGracePeriod(Duration.ZERO).onEvent(event ->
                    {
                        if (event instanceof Event.Failure failure)
                        {
                            errors.add(failure.cause());
                        }
                    })
                    .handle(connection -> echo(connection.input(), connection.output())).build();
            managed.start();
            return managed.boundEndpoint();
        }
        raw = new ServerSocket();
        raw.bind(local.toSocketAddress(), 128);
        acceptor = Thread.startVirtualThread(this::accept);
        return Endpoint.of("127.0.0.1", raw.getLocalPort());
    }

    private void accept()
    {
        try
        {
            while (!stopping)
            {
                final Socket socket = raw.accept();
                accepted.add(socket);
                configure(socket);
                Thread.startVirtualThread(() ->
                {
                    try (socket)
                    {
                        echo(socket.getInputStream(), socket.getOutputStream());
                    }
                    catch (final IOException failure)
                    {
                        if (!stopping || !(failure instanceof SocketException))
                        {
                            errors.add(failure);
                        }
                    }
                });
            }
        }
        catch (final IOException failure)
        {
            if (!stopping || !(failure instanceof SocketException))
            {
                errors.add(failure);
            }
        }
    }

    private static void configure(final Socket socket) throws IOException
    {
        socket.setSoTimeout(30000);
        socket.setTcpNoDelay(true);
        socket.setKeepAlive(false);
    }

    private void echo(final InputStream input, final OutputStream output) throws IOException
    {
        ready.countDown();
        try
        {
            int value;
            while ((value = input.read()) >= 0)
            {
                output.write(value);
                output.flush();
            }
        }
        finally
        {
            done.countDown();
        }
    }

    private static void await(final CountDownLatch latch) throws InterruptedException, IOException
    {
        if (!latch.await(25, TimeUnit.SECONDS))
        {
            throw new IOException("Timed out waiting for " + latch.getCount() + " tasks");
        }
    }

    private void stopSockets() throws IOException
    {
        stopping = true;
        if (managed != null)
        {
            managed.close();
        }
        if (raw != null)
        {
            raw.close();
            for (final Socket socket : accepted)
            {
                socket.close();
            }
        }
    }

    private void shutdown() throws IOException, InterruptedException
    {
        stopSockets();
        await(done);
        final Duration wait = Duration.ofSeconds(10);
        if (managed != null && !managed.awaitTermination(wait))
        {
            throw new IOException("Server still running");
        }
        if (acceptor != null && !acceptor.join(wait))
        {
            throw new IOException("Accept still running");
        }
    }
}
