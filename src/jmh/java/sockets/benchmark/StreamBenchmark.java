package sockets.benchmark;

import sockets.Client;
import sockets.Connection;
import sockets.Endpoint;
import sockets.Server;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

/** Measures both ends of an established connection with equal payload verification. */
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@BenchmarkMode(Mode.SampleTime)
public class StreamBenchmark
{
    @Param({"jdk", "library"})
    public String implementation;

    @Param({"64", "1024", "65536", "1048576"})
    public int size;

    @Param({"echo", "upload", "duplex"})
    public String transfer;

    private byte[] payload;
    private byte[] received;
    private InputStream input;
    private OutputStream output;
    private AutoCloseable client;
    private AutoCloseable server;
    private volatile FutureTask<Void> peer;

    @Setup(Level.Trial)
    public void start() throws Exception
    {
        payload = new byte[size];
        new Random(25).nextBytes(payload);
        received = new byte[size];
        final Endpoint loopback = Endpoint.of("127.0.0.1", 0);
        if (implementation.equals("jdk"))
        {
            final ServerSocket listener = new ServerSocket();
            server = listener;
            listener.bind(loopback.toSocketAddress(), 128);
            peer = new FutureTask<>(() ->
            {
                try (final Socket accepted = listener.accept())
                {
                    configure(accepted);
                    exchange(accepted.getInputStream(), accepted.getOutputStream());
                    return null;
                }
            });
            Thread.startVirtualThread(peer);
            final Socket socket = new Socket();
            client = socket;
            configure(socket);
            socket.connect(new InetSocketAddress("127.0.0.1", listener.getLocalPort()), 5000);
            input = socket.getInputStream();
            output = socket.getOutputStream();
            return;
        }

        final Server listener = Server.builder().bind(loopback).readTimeout(Duration.ofSeconds(15))
                .handle(connection ->
                {
                    peer = new FutureTask<>(() ->
                    {
                        exchange(connection.input(), connection.output());
                        return null;
                    });
                    peer.run();
                }).build();
        server = listener;
        listener.start();
        final Connection connection = Client.builder().endpoint(listener.boundEndpoint())
                .readTimeout(Duration.ofSeconds(15)).build().connect();
        client = connection;
        input = connection.input();
        output = connection.output();
    }

    private static void configure(final Socket socket) throws IOException
    {
        socket.setTcpNoDelay(true);
        socket.setKeepAlive(false);
        socket.setSoTimeout(15000);
    }

    private void exchange(final InputStream source, final OutputStream sink) throws IOException
    {
        if (transfer.equals("single"))
        {
            int value;
            while ((value = source.read()) != -1)
            {
                sink.write(value);
                sink.flush();
            }
            return;
        }
        final byte[] buffer = new byte[size];
        if (transfer.equals("duplex"))
        {
            duplex(source, sink, buffer);
            return;
        }
        while (true)
        {
            final int count = source.readNBytes(buffer, 0, size);
            if (count == 0)
            {
                return;
            }
            verify(buffer, count);
            if (transfer.equals("upload"))
            {
                sink.write(1);
            }
            else
            {
                sink.write(buffer);
            }
            sink.flush();
        }
    }

    // Send an independent payload in each direction, in bounded windows to avoid write deadlock.
    private void duplex(final InputStream source, final OutputStream sink, final byte[] buffer) throws IOException
    {
        while (source.read() == 1)
        {
            sendAndReceive(source, sink, buffer);
        }
    }

    private void sendAndReceive(final InputStream source, final OutputStream sink, final byte[] buffer)
            throws IOException
    {
        for (int offset = 0; offset < size; offset += 8192)
        {
            final int length = Math.min(size - offset, 8192);
            sink.write(payload, offset, length);
            sink.flush();
            if (source.readNBytes(buffer, offset, length) != length)
            {
                throw new IOException("Short duplex window");
            }
        }
        verify(buffer, size);
    }

    private void verify(final byte[] buffer, final int count) throws IOException
    {
        if (count != size || !Arrays.equals(buffer, payload))
        {
            throw new IOException("Corrupt or incomplete benchmark payload");
        }
    }

    @Benchmark
    public void roundTrip() throws IOException
    {
        if (transfer.equals("single"))
        {
            output.write(payload[0]);
            output.flush();
            if (input.read() != Byte.toUnsignedInt(payload[0]))
            {
                throw new IOException("Single-byte echo mismatch");
            }
            return;
        }
        if (transfer.equals("duplex"))
        {
            output.write(1);
            sendAndReceive(input, output, received);
            return;
        }
        output.write(payload);
        output.flush();
        if (transfer.equals("upload"))
        {
            if (input.read() != 1)
            {
                throw new IOException("Missing upload acknowledgement");
            }
            return;
        }
        verify(received, input.readNBytes(received, 0, size));
    }

    @TearDown(Level.Trial)
    public void stop() throws Exception
    {
        final AutoCloseable resource = server;
        try (resource)
        {
            client.close();
            peer.get(15, TimeUnit.SECONDS);
        }
        if (server instanceof Server listener && !listener.awaitTermination(Duration.ofSeconds(10)))
        {
            throw new IOException("Handler did not terminate");
        }
    }
}
