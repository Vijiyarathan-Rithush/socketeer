package sockets.benchmark;

import sockets.Client;
import sockets.Connection;
import sockets.Endpoint;
import sockets.Server;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.time.Duration;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/**
 * One verified byte per connection. The client cases share a sequential JDK peer.
 * The server cases share a raw client and both dispatch on virtual threads.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
public class ConnectBenchmark
{
    @Param({"jdk", "library", "one", "five", "jdkServer", "libraryServer"})
    public String implementation;

    private final LongAdder callbacks = new LongAdder();
    private final AtomicReference<Exception> failure = new AtomicReference<>();
    private final Phaser handlers = new Phaser(1);
    private ServerSocket listener;
    private FutureTask<Void> peer;
    private InetSocketAddress address;
    private Client client;
    private Server server;

    @Setup
    public void start() throws IOException
    {
        final Endpoint loopback = Endpoint.of("127.0.0.1", 0);
        if (implementation.equals("libraryServer"))
        {
            server = Server.builder().bind(loopback)
                    .handle(connection -> connection.output().write(42)).build();
            server.start();
            address = server.boundEndpoint().toSocketAddress();
            return;
        }

        listener = new ServerSocket();
        listener.bind(loopback.toSocketAddress(), 128);
        final Endpoint endpoint = Endpoint.of("127.0.0.1", listener.getLocalPort());
        address = endpoint.toSocketAddress();
        if (!implementation.equals("jdk") && !implementation.equals("jdkServer"))
        {
            final Client.Builder builder = Client.builder().endpoint(endpoint).readTimeout(Duration.ofSeconds(10));
            final int count = switch (implementation)
            {
                case "one" -> 1;
                case "five" -> 5;
                default -> 0;
            };
            for (int index = 0; index < count; index++)
            {
                builder.onEvent(event -> callbacks.increment());
            }
            client = builder.build();
        }
        peer = new FutureTask<>(this::accept);
        Thread.startVirtualThread(peer);
    }

    private Void accept() throws IOException
    {
        final boolean virtual = implementation.equals("jdkServer");
        while (!listener.isClosed())
        {
            final Socket socket;
            try
            {
                socket = listener.accept();
            }
            catch (final SocketException closed)
            {
                if (!listener.isClosed())
                {
                    throw closed;
                }
                break;
            }
            if (virtual)
            {
                handlers.register();
                Thread.startVirtualThread(() ->
                {
                    try
                    {
                        reply(socket);
                    }
                    catch (final IOException error)
                    {
                        failure.compareAndSet(null, error);
                    }
                    finally
                    {
                        handlers.arriveAndDeregister();
                    }
                });
            }
            else
            {
                reply(socket);
            }
        }
        return null;
    }

    private static void reply(final Socket socket) throws IOException
    {
        try (socket)
        {
            socket.setTcpNoDelay(true);
            socket.getOutputStream().write(42);
        }
    }

    @Benchmark
    public void cycle() throws IOException
    {
        if (client == null)
        {
            try (final Socket socket = new Socket())
            {
                socket.setSoTimeout(10000);
                socket.setTcpNoDelay(true);
                socket.connect(address, 5000);
                check(socket.getInputStream().read());
            }
            return;
        }
        try (final Connection connection = client.connect())
        {
            check(connection.input().read());
        }
    }

    private static void check(final int value) throws IOException
    {
        if (value != 42)
        {
            throw new IOException("Unexpected handshake byte");
        }
    }

    @TearDown
    public void stop() throws Exception
    {
        if (server != null)
        {
            server.close();
            if (!server.awaitTermination(Duration.ofSeconds(10)))
            {
                throw new IOException("Server still running");
            }
            return;
        }
        listener.close();
        peer.get(10, TimeUnit.SECONDS);
        handlers.awaitAdvanceInterruptibly(handlers.arrive(), 10, TimeUnit.SECONDS);
        if (failure.get() != null)
        {
            throw new IOException("JDK handler failed", failure.get());
        }
    }
}
