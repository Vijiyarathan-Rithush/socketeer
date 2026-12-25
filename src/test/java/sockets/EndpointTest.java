package sockets;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class EndpointTest
{
    @Test
    void acceptsLiteralsAndEphemeralPorts()
    {
        assertTrue(Endpoint.any(0).toSocketAddress().getAddress().isAnyLocalAddress());
        assertEquals("[::1]:65535", Endpoint.of("::1", 65535).toString());
        assertTrue(Endpoint.of("::1", 0).toSocketAddress().getAddress().isLoopbackAddress());
        assertEquals(new Endpoint("localhost", 1), Endpoint.of("localhost", 1));
    }

    @Test
    void rejectsMalformedAddresses()
    {
        assertThrows(IllegalArgumentException.class, () -> Endpoint.of(null, 0));
        assertThrows(IllegalArgumentException.class, () -> Endpoint.of(" ", 0));
        assertThrows(IllegalArgumentException.class, () -> Endpoint.of("[::1]", 1));
        assertThrows(IllegalArgumentException.class, () -> Endpoint.of("example/path", 2));
        assertThrows(IllegalArgumentException.class, () -> Endpoint.of("a\u2003b", 3));
        assertThrows(IllegalArgumentException.class, () -> Endpoint.any(-1));
        assertThrows(IllegalArgumentException.class, () -> Endpoint.any(65536));
    }

    @Test
    void rejectsInvalidConfigurations()
    {
        assertThrows(IllegalStateException.class, () -> Client.builder().build());
        assertThrows(IllegalStateException.class, () -> Server.builder().bind(Endpoint.any(0)).build());
        assertThrows(IllegalArgumentException.class, () -> Client.builder().endpoint(Endpoint.any(80)).build());
        assertThrows(IllegalArgumentException.class, () -> Client.builder().endpoint(Endpoint.of("::1", 0)).build());
        assertThrows(IllegalArgumentException.class,
                () -> Client.builder().endpoint(Endpoint.of("0.0.0.0", 80)).build().connect());
        assertThrows(IllegalArgumentException.class,
                () -> Client.builder().endpoint(Endpoint.of("::", 80)).build().connect());
        assertThrows(IllegalArgumentException.class, () -> Server.builder().maxConnections(0));
        assertThrows(IllegalArgumentException.class, () -> Server.builder().backlog(-1));
        assertThrows(IllegalArgumentException.class, () -> Client.builder().connectTimeout(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> Server.builder().readTimeout(Duration.ofNanos(-1)));
        assertThrows(IllegalArgumentException.class, () -> Client.builder().readTimeout(Duration.ofDays(30)));
        assertEquals(1, SocketOptions.millis(Duration.ofNanos(1)));
        assertEquals(0, SocketOptions.millis(Duration.ZERO));
    }
}
