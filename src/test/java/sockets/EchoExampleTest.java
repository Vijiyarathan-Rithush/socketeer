package sockets;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
final class EchoExampleTest
{
    @Test
    void receivesEveryByteAcrossPartialReads() throws IOException, InterruptedException
    {
        final ConcurrentLinkedQueue<Event> events = new ConcurrentLinkedQueue<>();
        final Server server = Server.builder()
                .bind(Endpoint.of("127.0.0.1", 0))
                .onEvent(events::add)
                .handle(connection ->
                {
                    final byte[] buffer = new byte[503];
                    int count;
                    while ((count = connection.input().read(buffer)) != -1)
                    {
                        connection.output().write(buffer, 0, count);
                    }
                    connection.output().flush();
                })
                .build();

        try (server)
        {
            server.start();
            final Client client = Client.builder()
                    .endpoint(server.boundEndpoint())
                    .readTimeout(Duration.ofSeconds(5))
                    .build();
            final byte[] payload = new byte[1_048_599];
            new Random(18).nextBytes(payload);
            try (final Connection connection = client.connect())
            {
                int offset = 0;
                while (offset < payload.length)
                {
                    final int length = Math.min(8192, payload.length - offset);
                    connection.output().write(payload, offset, length);
                    connection.output().flush();
                    assertArrayEquals(java.util.Arrays.copyOfRange(payload, offset, offset + length),
                            connection.input().readNBytes(length));
                    offset += length;
                }
                connection.shutdownOutput();
                connection.shutdownOutput();
                assertEquals(Connection.State.OUTPUT_SHUTDOWN, connection.state());
                assertEquals(-1, connection.input().read());
            }
        }
        assertTrue(server.awaitTermination(Duration.ofSeconds(5)));
        assertEquals(4, events.size());
        assertTrue(events.remove() instanceof Event.ServerStarted);
        assertTrue(events.remove() instanceof Event.Connected);
        assertEquals(Event.Reason.REMOTE_EOF, ((Event.Disconnected) events.remove()).reason());
        assertTrue(events.remove() instanceof Event.ServerStopped);
    }
}
