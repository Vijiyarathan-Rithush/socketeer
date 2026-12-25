package sockets;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(12)
final class LifecycleIT
{
    private static final Endpoint LOOPBACK = Endpoint.of("127.0.0.1", 0);
    private static final Duration WAIT = Duration.ofSeconds(4);

    private static Server.Builder listener()
    {
        return Server.builder().bind(LOOPBACK).shutdownGracePeriod(Duration.ZERO)
                .handle(connection -> connection.input().read());
    }

    private static Client client(final Server server)
    {
        return Client.builder().endpoint(server.boundEndpoint()).readTimeout(WAIT).build();
    }

    @Test
    void acceptsWildcardAndClosesBlockedAccept() throws Exception
    {
        final ConcurrentLinkedQueue<Event> events = new ConcurrentLinkedQueue<>();
        final Server server = listener().bind(Endpoint.any(0)).onEvent(events::add).build();
        assertThrows(IllegalStateException.class, server::boundEndpoint);
        assertFalse(server.awaitTermination(Duration.ZERO));
        try (server)
        {
            server.start();
            assertTrue(server.boundEndpoint().port() > 0);
            assertThrows(IllegalStateException.class, server::start);
        }
        server.close();
        assertTrue(server.awaitTermination(WAIT));
        assertThrows(IllegalStateException.class, server::start);
        assertEquals(2, events.size());
        assertEquals(Server.State.STOPPED, server.state());
    }

    @Test
    void closeBeforeStartIsTerminal() throws Exception
    {
        final Server server = listener().build();
        server.close();
        server.close();
        assertTrue(server.awaitTermination(Duration.ZERO));
        assertThrows(IllegalStateException.class, server::start);
    }

    @Test
    void preservesBindAndConnectCauses() throws Exception
    {
        final Server server = listener().build();
        try (server)
        {
            server.start();
            try (final Server other = listener().bind(server.boundEndpoint()).build())
            {
                final BindException failure = assertThrows(BindException.class, other::start);
                assertInstanceOf(java.net.BindException.class, failure.getCause());
                assertTrue(other.awaitTermination(WAIT));
            }
        }
        assertTrue(server.awaitTermination(WAIT));
        final ConcurrentLinkedQueue<Event> events = new ConcurrentLinkedQueue<>();
        final Client refused = Client.builder().endpoint(server.boundEndpoint()).onEvent(events::add).build();
        final ConnectionException failure = assertThrows(ConnectionException.class, refused::connect);
        assertInstanceOf(ConnectException.class, failure.getCause());
        assertTrue(failure.getMessage().contains(server.boundEndpoint().toString()));
        assertEquals(1, events.size());
        assertEquals(Event.Operation.CONNECT, ((Event.Failure) events.remove()).operation());
    }

    @Test
    void listenerCanStopFromStart() throws Exception
    {
        final Server[] owner = new Server[1];
        owner[0] = listener().onEvent(event ->
        {
            if (event instanceof Event.ServerStarted)
            {
                try
                {
                    owner[0].close();
                }
                catch (final IOException failure)
                {
                    throw new AssertionError(failure);
                }
            }
        }).build();
        owner[0].start();
        assertTrue(owner[0].awaitTermination(WAIT));
    }

    @Test
    void timeoutLeavesSocketUsableAndHalfCloseKeepsOutput() throws Exception
    {
        final Server server = listener().handle(connection ->
        {
            connection.output().write(connection.input().read());
            connection.shutdownOutput();
            connection.input().read();
        }).build();
        try (server)
        {
            server.start();
            final Client client = Client.builder().endpoint(server.boundEndpoint())
                    .readTimeout(Duration.ofMillis(500)).build();
            try (final Connection connection = client.connect())
            {
                assertThrows(SocketTimeoutException.class, () -> connection.input().read());
                assertTrue(connection.isOpen());
                connection.output().write(31);
                assertEquals(31, connection.input().read());
                assertEquals(-1, connection.input().read());
                assertTrue(connection.isOpen());
                connection.output().write(90);
                connection.shutdownInput();
                assertEquals(Connection.State.INPUT_SHUTDOWN, connection.state());
                connection.shutdownOutput();
                assertFalse(connection.isOpen());
            }
        }
        assertTrue(server.awaitTermination(WAIT));
    }

    @Test
    void isolatesHandlerAndObserverFailures() throws Exception
    {
        final AtomicInteger attempts = new AtomicInteger();
        final ConcurrentLinkedQueue<Event> events = new ConcurrentLinkedQueue<>();
        final Server server = listener().handle(connection ->
        {
            if (attempts.incrementAndGet() == 1)
            {
                throw new IOException("handler");
            }
            connection.output().write(123);
        }).onEvent(event ->
        {
            if (event instanceof Event.Failure)
            {
                throw new IllegalStateException("test observer");
            }
        }).onEvent(events::add).build();
        try (server)
        {
            server.start();
            final Client client = client(server);
            try (final Connection first = client.connect())
            {
                assertEquals(-1, first.input().read());
            }
            try (final Connection second = client.connect())
            {
                assertEquals(123, second.input().read());
                assertEquals(-1, second.input().read());
            }
        }
        assertTrue(server.awaitTermination(WAIT));
        assertEquals(1, events.stream().filter(Event.Failure.class::isInstance).count());
        assertEquals(2, events.stream().filter(Event.Disconnected.class::isInstance).count());
        final List<Event> ordered = List.copyOf(events);
        assertInstanceOf(Event.ServerStarted.class, ordered.getFirst());
        assertInstanceOf(Event.ServerStopped.class, ordered.getLast());
        assertEquals(Event.Operation.HANDLE, ((Event.Failure) ordered.get(2)).operation());
    }

    @Test
    void rejectsExcessAndInterruptsBlockedReader() throws Exception
    {
        final CountDownLatch entered = new CountDownLatch(1);
        final ConcurrentLinkedQueue<Event> events = new ConcurrentLinkedQueue<>();
        final Server server = listener().maxConnections(1).onEvent(events::add).handle(connection ->
        {
            entered.countDown();
            connection.input().read();
        }).build();
        try (server)
        {
            server.start();
            final Client client = client(server);
            try (final Connection active = client.connect())
            {
                assertTrue(entered.await(4, TimeUnit.SECONDS));
                try (final Connection excess = client.connect())
                {
                    assertEquals(-1, excess.input().read());
                }
                assertEquals(1, server.activeConnections());
                server.close();
                assertTrue(server.awaitTermination(WAIT));
                assertEquals(-1, active.input().read());
            }
        }
        assertEquals(0, server.activeConnections());
        assertEquals(4, events.size());
        assertEquals(Event.Reason.SERVER_SHUTDOWN, ((Event.Disconnected) List.copyOf(events).get(2)).reason());
    }
}
