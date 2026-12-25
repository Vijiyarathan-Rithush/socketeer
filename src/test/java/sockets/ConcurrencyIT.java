package sockets;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(20)
final class ConcurrencyIT
{
    private static final Duration WAIT = Duration.ofSeconds(5);

    private static Server.Builder server()
    {
        return Server.builder().bind(Endpoint.of("127.0.0.1", 0))
                .shutdownGracePeriod(Duration.ZERO).readTimeout(WAIT);
    }

    private static Client.Builder client(final Server server)
    {
        return Client.builder().endpoint(server.boundEndpoint()).readTimeout(WAIT);
    }

    @Test
    void concurrentStreamAndSocketCloseEmitOneDisconnect() throws Exception
    {
        final ConcurrentLinkedQueue<Event> events = new ConcurrentLinkedQueue<>();
        final Server server = server().handle(connection -> connection.input().read()).build();
        try (server)
        {
            server.start();
            final Connection connection = client(server).onEvent(events::add).build().connect();
            try (connection)
            {
                final CountDownLatch start = new CountDownLatch(1);
                final List<FutureTask<Void>> tasks = new ArrayList<>();
                for (int index = 0; index < 48; index++)
                {
                    final int mode = index % 3;
                    final FutureTask<Void> task = new FutureTask<>(() ->
                    {
                        assertTrue(start.await(5, TimeUnit.SECONDS));
                        switch (mode)
                        {
                            case 0 -> connection.close();
                            case 1 -> connection.input().close();
                            default -> connection.output().close();
                        }
                        return null;
                    });
                    tasks.add(task);
                    Thread.startVirtualThread(task);
                }
                start.countDown();
                for (final FutureTask<Void> task : tasks)
                {
                    task.get(5, TimeUnit.SECONDS);
                }
            }
            assertFalse(connection.isOpen());
            assertEquals(2, events.size());
            assertEquals(connection.id(), ((Event.Connected) events.remove()).connectionId());
            assertEquals(connection.id(), ((Event.Disconnected) events.remove()).connectionId());
        }
        assertTrue(server.awaitTermination(WAIT));
    }

    @Test
    void tracksIndependentVirtualHandlersDuringForcedShutdown() throws Exception
    {
        final int total = 96;
        final CountDownLatch ready = new CountDownLatch(total);
        final AtomicInteger disconnected = new AtomicInteger();
        final ConcurrentLinkedQueue<Thread> handlers = new ConcurrentLinkedQueue<>();
        final Server server = server().onEvent(event ->
        {
            if (event instanceof Event.Disconnected)
            {
                disconnected.incrementAndGet();
            }
        }).handle(connection ->
        {
            handlers.add(Thread.currentThread());
            ready.countDown();
            connection.input().read();
        }).build();
        final List<Connection> clients = new ArrayList<>();
        try (server)
        {
            server.start();
            final Client client = client(server).build();
            for (int index = 0; index < total; index++)
            {
                clients.add(client.connect());
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            assertEquals(total, server.activeConnections());
            assertTrue(handlers.stream().allMatch(Thread::isVirtual));
            assertEquals(total, handlers.stream().distinct().count());
        }
        finally
        {
            try
            {
                assertTrue(server.awaitTermination(WAIT));
                assertEquals(total, disconnected.get());
                assertEquals(0, server.activeConnections());
                for (final Thread thread : handlers)
                {
                    assertTrue(thread.join(WAIT));
                }
            }
            finally
            {
                for (final Connection connection : clients)
                {
                    connection.close();
                }
            }
        }
    }

    @Test
    void reusesCapacityWhenHandlersFinishOutOfOrder() throws Exception
    {
        final ConcurrentLinkedQueue<Thread> workers = new ConcurrentLinkedQueue<>();
        final Server server = server().maxConnections(3).handle(connection ->
        {
            workers.add(Thread.currentThread());
            connection.output().write(42);
            connection.input().read();
        }).build();
        try (server)
        {
            server.start();
            final Client client = client(server).build();
            try (final Connection first = client.connect();
                 final Connection middle = client.connect();
                 final Connection tail = client.connect())
            {
                assertEquals(42, first.input().read());
                assertEquals(42, middle.input().read());
                assertEquals(42, tail.input().read());
                assertEquals(3, server.activeConnections());
                middle.shutdownOutput();
                assertEquals(-1, middle.input().read());
                awaitCount(server, 2);
                try (final Connection replacement = client.connect())
                {
                    assertEquals(42, replacement.input().read());
                    assertEquals(3, server.activeConnections());
                    tail.shutdownOutput();
                    assertEquals(-1, tail.input().read());
                    awaitCount(server, 2);
                    server.close();
                    assertEquals(-1, first.input().read());
                    assertEquals(-1, replacement.input().read());
                }
            }
        }
        assertTrue(server.awaitTermination(WAIT));
        assertEquals(0, server.activeConnections());
        assertEquals(4, workers.size());
        for (final Thread worker : workers)
        {
            assertTrue(worker.join(WAIT));
        }
    }

    @Test
    void immediateShutdownAfterAdmissionLeavesNoUnpairedEvents() throws Exception
    {
        for (int attempt = 0; attempt < 32; attempt++)
        {
            final ConcurrentLinkedQueue<Event> events = new ConcurrentLinkedQueue<>();
            final Server server = server().onEvent(events::add)
                    .handle(connection -> connection.input().read()).build();
            try (server)
            {
                server.start();
                try (final Connection connection = client(server).build().connect())
                {
                    awaitCount(server, 1);
                    server.close();
                    assertTrue(server.awaitTermination(WAIT));
                    assertEquals(0, server.activeConnections());
                    assertEquals(-1, connection.input().read());
                }
            }
            assertTrue(events.remove() instanceof Event.ServerStarted);
            if (events.peek() instanceof Event.Connected connected)
            {
                events.remove();
                assertEquals(connected.connectionId(), ((Event.Disconnected) events.remove()).connectionId());
            }
            assertTrue(events.remove() instanceof Event.ServerStopped);
            assertTrue(events.isEmpty());
        }
    }

    private static void awaitCount(final Server server, final int expected)
    {
        final long deadline = System.nanoTime() + WAIT.toNanos();
        while (server.activeConnections() != expected && System.nanoTime() < deadline)
        {
            Thread.yield();
        }
        assertEquals(expected, server.activeConnections());
    }

    @Test
    void cooperativeHandlerCanRequestGracefulShutdown() throws Exception
    {
        final Server[] owner = new Server[1];
        final Server server = server().shutdownGracePeriod(WAIT).handle(connection ->
        {
            owner[0].close();
            connection.output().write(78);
        }).build();
        owner[0] = server;
        try (server)
        {
            server.start();
            try (final Connection connection = client(server).build().connect())
            {
                assertEquals(78, connection.input().read());
                assertEquals(-1, connection.input().read());
            }
            assertTrue(server.awaitTermination(WAIT));
        }
    }

    @Test
    void closeInsideFailureListenerPreservesListenerOrder() throws Exception
    {
        final Connection[] owner = new Connection[1];
        final List<Event> events = new ArrayList<>();
        final Server server = server().handle(connection -> connection.input().read()).build();
        try (server)
        {
            server.start();
            owner[0] = client(server).readTimeout(Duration.ofMillis(100)).onEvent(event ->
            {
                if (event instanceof Event.Failure)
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
            }).onEvent(events::add).build().connect();
            try (final Connection connection = owner[0])
            {
                org.junit.jupiter.api.Assertions.assertThrows(java.net.SocketTimeoutException.class,
                        () -> connection.input().read());
            }
            assertEquals(3, events.size());
            assertTrue(events.get(1) instanceof Event.Failure);
            assertTrue(events.get(2) instanceof Event.Disconnected);
        }
        assertTrue(server.awaitTermination(WAIT));
    }

    @Test
    void slowDisconnectObserverCannotHoldOtherSocketsOpen() throws Exception
    {
        final CountDownLatch ready = new CountDownLatch(2);
        final CountDownLatch release = new CountDownLatch(1);
        final Server server = server().readTimeout(Duration.ZERO).handle(connection ->
        {
            ready.countDown();
            connection.input().read();
        }).onEvent(event ->
        {
            if (event instanceof Event.Disconnected)
            {
                try
                {
                    release.await(8, TimeUnit.SECONDS);
                }
                catch (final InterruptedException interrupted)
                {
                    Thread.currentThread().interrupt();
                }
            }
        }).build();
        try (server)
        {
            server.start();
            final Client client = client(server).readTimeout(Duration.ofSeconds(2)).build();
            try (final Connection first = client.connect();
                 final Connection second = client.connect())
            {
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                server.close();
                assertEquals(-1, first.input().read());
                assertEquals(-1, second.input().read());
            }
            finally
            {
                release.countDown();
            }
        }
        assertTrue(server.awaitTermination(WAIT));
    }
}
