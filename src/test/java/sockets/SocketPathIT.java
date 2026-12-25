package sockets;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.Socket;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
final class SocketPathIT
{
    private static final Duration WAIT = Duration.ofSeconds(5);

    @ParameterizedTest
    @ValueSource(strings = {"127.0.0.1", "*"})
    void firstAddressLookupAfterClosePreservesBothPeers(final String binding) throws Exception
    {
        final AtomicReference<Connection> accepted = new AtomicReference<>();
        final Server server = Server.builder().bind(Endpoint.of(binding, 0)).handle(accepted::set).build();
        try (server)
        {
            server.start();
            final Endpoint destination = Endpoint.of("127.0.0.1", server.boundEndpoint().port());
            final Client client = Client.builder().endpoint(destination).readTimeout(WAIT).build();
            for (int index = 0; index < 3; index++)
            {
                final Connection outbound = client.connect();
                try (outbound)
                {
                    assertEquals(-1, outbound.input().read());
                }

                final Connection inbound = accepted.getAndSet(null);
                assertNotNull(inbound);
                assertFalse(inbound.isOpen());
                assertEquals(destination, inbound.localEndpoint());
                assertEquals(destination, outbound.remoteEndpoint());
                assertEquals(outbound.localEndpoint(), inbound.remoteEndpoint());
                assertEquals("127.0.0.1", outbound.localEndpoint().host());
                assertTrue(outbound.localEndpoint().port() > 0);
            }
        }
        assertTrue(server.awaitTermination(WAIT));
    }

    @Test
    void singleByteStreamsPreserveUnsignedValuesAndEof() throws Exception
    {
        final Server server = Server.builder().bind(Endpoint.of("127.0.0.1", 0)).readTimeout(WAIT)
                .handle(connection ->
                {
                    int value;
                    while ((value = connection.input().read()) != -1)
                    {
                        connection.output().write(value);
                    }
                }).build();
        try (server)
        {
            server.start();
            final Client client = Client.builder().endpoint(server.boundEndpoint()).readTimeout(WAIT).build();
            try (final Connection connection = client.connect())
            {
                for (int value = 0; value < 256; value++)
                {
                    connection.output().write(value + 256);
                    assertEquals(value, connection.input().read());
                }
                connection.shutdownOutput();
                assertEquals(-1, connection.input().read());
                assertEquals(-1, connection.input().read());
            }
        }
        assertTrue(server.awaitTermination(WAIT));
    }

    @Test
    void appliesRequestedOptionsToFreshSockets() throws IOException
    {
        try (final Socket defaults = new Socket();
             final Socket custom = new Socket())
        {
            new SocketOptions(0, false, true).apply(defaults);
            assertEquals(0, defaults.getSoTimeout());
            assertFalse(defaults.getKeepAlive());
            assertTrue(defaults.getTcpNoDelay());

            new SocketOptions(300, true, false).apply(custom);
            assertEquals(300, custom.getSoTimeout());
            assertTrue(custom.getKeepAlive());
            assertFalse(custom.getTcpNoDelay());
        }
    }
}
