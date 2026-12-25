package sockets;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * A single-use TCP listener. Each accepted handler runs on its own virtual thread.
 * Close initiates shutdown. Keep an application thread alive until termination.
 */
public final class Server implements AutoCloseable
{
    /** Server lifecycle in transition order. */
    public enum State
    {
        /** Configuration only. */
        NEW,
        /** Resolving and binding. */
        STARTING,
        /** Bound and accepting connections. */
        RUNNING,
        /** Closing the listener or draining handlers. */
        STOPPING,
        /** Terminal state, including an unsuccessful start. */
        STOPPED
    }

    /** A blocking action on a server-owned connection. */
    @FunctionalInterface
    public interface Handler
    {
        /**
         * Handles one connection until return or failure. Respect interruption during shutdown.
         * @param connection borrowed socket, closed automatically on return
         * @throws IOException if the application cannot continue processing the stream
         */
        void handle(Connection connection) throws IOException;
    }

    private final Object lifecycle = new Object();
    private final CountDownLatch terminated = new CountDownLatch(1);
    private final Map<Connection, Thread> active = new HashMap<>();
    private final Endpoint endpoint;
    private final Handler handler;
    private final SocketOptions options;
    private final EventDispatcher events;
    private final int maximum;
    private final int backlog;
    private final int grace;
    private volatile State state = State.NEW;
    private volatile Endpoint bound;
    private boolean drained;
    private int reporting;
    private ServerSocket listener;
    private Endpoint fixedBinding;

    private Server(final Builder builder)
    {
        endpoint = builder.endpoint;
        handler = builder.handler;
        maximum = builder.maximum;
        backlog = builder.backlog;
        grace = builder.grace;
        options = new SocketOptions(builder.readTimeout, builder.keepAlive, builder.tcpNoDelay);
        events = new EventDispatcher(builder.listeners);
    }

    /**
     * Begins configuring a single-use listener.
     * @return a builder requiring a bind address and a handler
     */
    public static Builder builder()
    {
        return new Builder();
    }

    /**
     * Inspects startup and shutdown progress.
     * @return the current lifecycle snapshot
     */
    public State state()
    {
        return state;
    }

    /**
     * Reads the saved address including the port selected by the operating system.
     * @return actual binding, available even after shutdown
     * @throws IllegalStateException if no binding succeeded
     */
    public Endpoint boundEndpoint()
    {
        final Endpoint address = bound;
        if (address == null)
        {
            throw new IllegalStateException("Server has not bound an address");
        }
        return address;
    }

    /**
     * Counts handlers under the registration lock.
     * @return number of registered handlers, including those finishing cleanup
     */
    public int activeConnections()
    {
        synchronized (lifecycle)
        {
            return active.size();
        }
    }

    /**
     * Binds synchronously and emits the start event before accepting.
     * @throws BindException if socket setup or binding fails
     * @throws IllegalStateException on repeated start or cancellation during startup
     */
    public void start() throws BindException
    {
        synchronized (lifecycle)
        {
            if (state != State.NEW)
            {
                throw new IllegalStateException("Cannot start server in state " + state);
            }
            state = State.STARTING;
        }

        boolean launched = false;
        try
        {
            final InetSocketAddress address = endpoint.toSocketAddress();
            synchronized (lifecycle)
            {
                if (state != State.STARTING)
                {
                    throw new IllegalStateException("Startup cancelled");
                }
                listener = new ServerSocket();
                listener.bind(address, backlog);
                bound = Endpoint.from((InetSocketAddress) listener.getLocalSocketAddress());
                if (!listener.getInetAddress().isAnyLocalAddress())
                {
                    fixedBinding = bound;
                }
                state = State.RUNNING;
            }
            events.emit(new Event.ServerStarted(Instant.now(), bound));
            Thread.ofVirtual().name("tcp-accept").start(this::acceptLoop);
            launched = true;
        }
        catch (final IOException failure)
        {
            if (listener != null)
            {
                try
                {
                    listener.close();
                }
                catch (final IOException cleanup)
                {
                    failure.addSuppressed(cleanup);
                }
            }
            error(Event.Operation.BIND, failure);
            throw new BindException(endpoint, failure);
        }
        finally
        {
            if (!launched)
            {
                stopListening();
                stopped();
            }
        }
    }

    private void acceptLoop()
    {
        try
        {
            while (state == State.RUNNING)
            {
                final Socket socket = listener.accept();
                try
                {
                    if (!register(socket))
                    {
                        socket.close();
                    }
                }
                catch (final IOException failure)
                {
                    SocketOptions.cleanup(socket, failure);
                    reportAcceptFailure(failure);
                }
                catch (final RuntimeException | Error failure)
                {
                    SocketOptions.cleanup(socket, failure);
                    throw failure;
                }
            }
        }
        catch (final IOException failure)
        {
            if (state == State.RUNNING || !(failure instanceof SocketException))
            {
                reportAcceptFailure(failure);
            }
        }
        finally
        {
            stopListening();
            drain();
        }
    }

    private void reportAcceptFailure(final IOException failure)
    {
        synchronized (lifecycle)
        {
            if (reporting >= maximum)
            {
                failure.addSuppressed(new IllegalStateException("Too many pending accept failures"));
                stopListening();
                return;
            }
            reporting++;
        }
        Thread.ofVirtual().name("tcp-accept-error").start(() ->
        {
            try
            {
                error(Event.Operation.ACCEPT, failure);
            }
            finally
            {
                final boolean last;
                synchronized (lifecycle)
                {
                    reporting--;
                    last = drained && active.isEmpty() && reporting == 0;
                }
                if (last)
                {
                    stopped();
                }
            }
        });
    }

    private boolean register(final Socket socket) throws IOException
    {
        // Only the accept thread adds handlers. While it prepares a socket the count can only fall.
        if (state != State.RUNNING || activeConnections() >= maximum)
        {
            return false;
        }
        options.apply(socket);
        final Connection connection = new Connection(socket, events, fixedBinding);
        final Thread thread = Thread.ofVirtual().name("tcp-" + connection.id())
                .unstarted(() -> serve(connection));
        synchronized (lifecycle)
        {
            if (state != State.RUNNING)
            {
                return false;
            }
            active.put(connection, thread);
        }
        // Drain runs on this same accept thread, so it cannot race the start.
        try
        {
            thread.start();
            return true;
        }
        catch (final RuntimeException | Error failure)
        {
            synchronized (lifecycle)
            {
                active.remove(connection);
            }
            throw failure;
        }
    }

    private void serve(final Connection connection)
    {
        Event.Reason reason = Event.Reason.HANDLER_COMPLETED;
        try
        {
            connection.connected();
            if (connection.isOpen())
            {
                handler.handle(connection);
            }
        }
        catch (final IOException | RuntimeException failure)
        {
            reason = Event.Reason.HANDLER_FAILURE;
            connection.handlerFailed(failure);
        }
        finally
        {
            try
            {
                connection.finish(reason);
            }
            catch (final IOException failure)
            {
                // The connection emitted the failure with its ID before disconnecting.
                System.getLogger(Server.class.getName()).log(System.Logger.Level.WARNING,
                        "Handler cleanup failed for " + connection.id(), failure);
            }
            finally
            {
                final boolean last;
                synchronized (lifecycle)
                {
                    active.remove(connection);
                    if (state == State.STOPPING && active.isEmpty())
                    {
                        lifecycle.notifyAll();
                    }
                    last = drained && active.isEmpty() && reporting == 0;
                }
                if (last)
                {
                    stopped();
                }
            }
        }
    }

    private void error(final Event.Operation operation, final IOException failure)
    {
        final Endpoint address = Objects.requireNonNullElse(bound, endpoint);
        events.emit(new Event.Failure(Instant.now(), address, OptionalLong.empty(), operation, failure));
    }

    /**
     * Initiates shutdown without waiting for handlers. Repeated calls are harmless.
     * @throws IOException if the listener cannot be closed
     */
    @Override
    public void close() throws IOException
    {
        synchronized (lifecycle)
        {
            if (state == State.NEW)
            {
                state = State.STOPPED;
                terminated.countDown();
                return;
            }
            if (state == State.STOPPING || state == State.STOPPED)
            {
                return;
            }
            state = State.STOPPING;
            if (listener != null)
            {
                listener.close();
            }
        }
    }

    private void stopListening()
    {
        try
        {
            close();
        }
        catch (final IOException failure)
        {
            error(Event.Operation.CLOSE, failure);
        }
    }

    private void drain()
    {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(grace);
        final Map<Connection, Thread> remaining;
        synchronized (lifecycle)
        {
            while (!active.isEmpty())
            {
                final long nanos = deadline - System.nanoTime();
                if (nanos <= 0)
                {
                    break;
                }
                try
                {
                    TimeUnit.NANOSECONDS.timedWait(lifecycle, nanos);
                }
                catch (final InterruptedException interrupted)
                {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            remaining = Map.copyOf(active);
        }
        final List<Runnable> notifications = new ArrayList<>();
        remaining.forEach((connection, thread) ->
        {
            connection.forceClose(notifications);
            thread.interrupt();
        });
        notifications.forEach(Runnable::run);
        synchronized (lifecycle)
        {
            if (!active.isEmpty() || reporting > 0)
            {
                drained = true;
                return;
            }
        }
        stopped();
    }

    private void stopped()
    {
        state = State.STOPPED;
        try
        {
            if (bound != null)
            {
                events.emit(new Event.ServerStopped(Instant.now(), bound));
            }
        }
        finally
        {
            terminated.countDown();
        }
    }

    /**
     * Waits for all handlers and stop callbacks. Avoid waiting inside a handler or callback.
     * @param timeout maximum wait, zero to poll
     * @return true on termination, false on timeout
     * @throws InterruptedException if interrupted while waiting
     */
    public boolean awaitTermination(final Duration timeout) throws InterruptedException
    {
        if (timeout.isNegative())
        {
            throw new IllegalArgumentException("Negative wait duration");
        }
        return terminated.await(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    /** Builds an immutable configuration. Configure on a single thread. */
    public static final class Builder
    {
        private final List<Consumer<Event>> listeners = new ArrayList<>();
        private Endpoint endpoint;
        private int readTimeout;
        private boolean keepAlive;
        private boolean tcpNoDelay = true;
        private Handler handler;
        private int backlog = 128;
        private int maximum = 1024;
        private int grace = 5000;

        private Builder()
        {
        }

        /**
         * Sets the required bind address.
         * @param address local endpoint, optionally with port zero
         * @return this builder
         */
        public Builder bind(final Endpoint address)
        {
            endpoint = Objects.requireNonNull(address);
            return this;
        }

        /**
         * Sets the required virtual-thread handler.
         * @param action action for one accepted socket
         * @return this builder
         */
        public Builder handle(final Handler action)
        {
            handler = Objects.requireNonNull(action);
            return this;
        }

        /**
         * Requests an OS-dependent pending connection limit.
         * @param count positive backlog, default 128
         * @return this builder
         */
        public Builder backlog(final int count)
        {
            if (count < 1)
            {
                throw new IllegalArgumentException("Expected a positive backlog");
            }
            backlog = count;
            return this;
        }

        /**
         * Bounds registered handlers per server. Excess sockets are closed.
         * @param count positive limit, default 1024
         * @return this builder
         */
        public Builder maxConnections(final int count)
        {
            if (count < 1)
            {
                throw new IllegalArgumentException("Expected a positive maxConnections");
            }
            maximum = count;
            return this;
        }

        /**
         * Limits graceful drain time before forced socket closure.
         * @param duration zero for immediate closure, default five seconds
         * @return this builder
         */
        public Builder shutdownGracePeriod(final Duration duration)
        {
            grace = SocketOptions.millis(duration);
            return this;
        }

        /**
         * Bounds each blocking read. A timeout leaves the socket usable.
         * @param duration nonnegative timeout, zero disables it (default)
         * @return this builder
         */
        public Builder readTimeout(final Duration duration)
        {
            readTimeout = SocketOptions.millis(duration);
            return this;
        }

        /**
         * Configures OS TCP keepalive probes.
         * @param enabled whether to enable probes, off by default
         * @return this builder
         */
        public Builder keepAlive(final boolean enabled)
        {
            keepAlive = enabled;
            return this;
        }

        /**
         * Controls the TCP_NODELAY option.
         * @param enabled true disables Nagle, default true
         * @return this builder
         */
        public Builder tcpNoDelay(final boolean enabled)
        {
            tcpNoDelay = enabled;
            return this;
        }

        /**
         * Registers a synchronous observer. Avoid blocking and coordinate shared state.
         * @param listener observer called in registration order
         * @return this builder
         */
        public Builder onEvent(final Consumer<Event> listener)
        {
            listeners.add(Objects.requireNonNull(listener));
            return this;
        }

        /**
         * Takes a snapshot of this configuration without opening sockets.
         * @return a new server
         * @throws IllegalStateException if required configuration is missing
         */
        public Server build()
        {
            if (endpoint == null)
            {
                throw new IllegalStateException("Missing endpoint");
            }
            if (handler == null)
            {
                throw new IllegalStateException("Missing connection handler");
            }
            return new Server(this);
        }
    }
}
