package sockets;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.function.Consumer;

/** Reusable, thread-safe connector. The caller owns every returned connection. */
public final class Client
{
    private final Endpoint endpoint;
    private final InetSocketAddress literal;
    private final int timeout;
    private final SocketOptions options;
    private final EventDispatcher events;

    private Client(final Builder builder)
    {
        endpoint = builder.endpoint;
        literal = parseLiteral(endpoint);
        timeout = builder.connectTimeout;
        options = new SocketOptions(builder.readTimeout, builder.keepAlive, builder.tcpNoDelay);
        events = new EventDispatcher(builder.listeners);
    }

    // Only numeric addresses are stable. Leave names and scoped IPv6 to the JDK on each attempt.
    private static InetSocketAddress parseLiteral(final Endpoint endpoint)
    {
        final String host = endpoint.host();
        if (host.contains("%") || (!Character.isDigit(host.charAt(0)) && !host.contains(":")))
        {
            return null;
        }
        try
        {
            return new InetSocketAddress(InetAddress.ofLiteral(host), endpoint.port());
        }
        catch (final IllegalArgumentException notLiteral)
        {
            return null;
        }
    }

    private InetSocketAddress destination()
    {
        if (literal != null)
        {
            return literal;
        }
        return endpoint.toSocketAddress();
    }

    /**
     * Begins configuring a reusable connector.
     * @return a new builder requiring a destination
     */
    public static Builder builder()
    {
        return new Builder();
    }

    /**
     * Resolves the destination and makes a single TCP connection attempt.
     * @return a new independently closeable connection
     * @throws ConnectionException if resolution, setup or connection fails
     * @throws IllegalArgumentException for a wildcard destination
     */
    public Connection connect() throws ConnectionException
    {
        final InetSocketAddress address = destination();
        if (!address.isUnresolved() && address.getAddress().isAnyLocalAddress())
        {
            throw new IllegalArgumentException("Cannot connect to wildcard " + endpoint);
        }
        final Socket socket = new Socket();
        try
        {
            options.apply(socket);
            socket.connect(address, timeout);
            final Connection connection = new Connection(socket, events);
            connection.connected();
            return connection;
        }
        catch (final IOException failure)
        {
            SocketOptions.cleanup(socket, failure);
            events.emit(new Event.Failure(Instant.now(), endpoint, OptionalLong.empty(),
                    Event.Operation.CONNECT, failure));
            throw new ConnectionException(endpoint, failure);
        }
        catch (final RuntimeException | Error failure)
        {
            SocketOptions.cleanup(socket, failure);
            throw failure;
        }
    }

    /** Builds an immutable configuration. Configure on a single thread. */
    public static final class Builder
    {
        private final List<Consumer<Event>> listeners = new ArrayList<>();
        private Endpoint endpoint;
        private int readTimeout;
        private boolean keepAlive;
        private boolean tcpNoDelay = true;
        private int connectTimeout = 5000;

        private Builder()
        {
        }

        /**
         * Sets the required destination.
         * @param address specific host and nonzero port
         * @return this builder
         */
        public Builder endpoint(final Endpoint address)
        {
            endpoint = Objects.requireNonNull(address);
            return this;
        }

        /**
         * Bounds TCP connect after DNS resolution.
         * @param duration positive timeout, default five seconds
         * @return this builder
         */
        public Builder connectTimeout(final Duration duration)
        {
            if (duration.isZero())
            {
                throw new IllegalArgumentException("Expected a positive connectTimeout");
            }
            connectTimeout = SocketOptions.millis(duration);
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
         * @return a new client
         * @throws IllegalStateException if required configuration is missing
         */
        public Client build()
        {
            if (endpoint == null)
            {
                throw new IllegalStateException("Missing endpoint");
            }
            if (endpoint.port() == 0 || endpoint.host().equals("*"))
            {
                throw new IllegalArgumentException("Expected a specific destination and nonzero port");
            }
            return new Client(this);
        }
    }
}
