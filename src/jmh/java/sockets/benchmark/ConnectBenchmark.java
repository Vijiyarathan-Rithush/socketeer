package sockets.benchmark;

import sockets.Client;
import sockets.Connection;
import sockets.Endpoint;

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
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.time.Duration;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/** Measures client open, one verified byte, and close against the same raw JDK peer. */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
public class ConnectBenchmark
{
    @Param({"jdk", "library", "one", "five"})
    public String implementation;

    private final LongAdder callbacks = new LongAdder();
    private ServerSocket listener;
    private FutureTask<Void> peer;
    private Endpoint address;
    private Client client;

    @Setup
    public void start() throws IOException
    {
        listener = new ServerSocket();
        listener.bind(Endpoint.of("127.0.0.1", 0).toSocketAddress(), 128);
        address = Endpoint.of("127.0.0.1", listener.getLocalPort());
        final Client.Builder builder = Client.builder().endpoint(address).readTimeout(Duration.ofSeconds(10));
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
        peer = new FutureTask<>(() ->
        {
            try
            {
                while (!listener.isClosed())
                {
                    try (final Socket socket = listener.accept())
                    {
                        socket.setTcpNoDelay(true);
                        socket.getOutputStream().write(42);
                    }
                }
            }
            catch (final SocketException failure)
            {
                if (!listener.isClosed())
                {
                    throw failure;
                }
            }
            return null;
        });
        Thread.startVirtualThread(peer);
    }

    @Benchmark
    public void cycle() throws IOException
    {
        if (implementation.equals("jdk"))
        {
            try (final Socket socket = new Socket())
            {
                socket.setSoTimeout(10000);
                socket.setKeepAlive(false);
                socket.setTcpNoDelay(true);
                socket.connect(address.toSocketAddress(), 5000);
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
        listener.close();
        peer.get(10, TimeUnit.SECONDS);
    }
}
