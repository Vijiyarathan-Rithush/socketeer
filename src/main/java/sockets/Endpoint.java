package sockets;

import java.net.InetSocketAddress;

/**
 * A textual TCP address. Equality compares the exact host spelling and port without DNS.
 *
 * @param host hostname, IPv4 literal, unbracketed IPv6 literal or * for wildcard binding
 * @param port port from 0 through 65535, with zero reserved for ephemeral binding
 */
public record Endpoint(String host, int port)
{
    /**
     * Checks the address without resolving the host.
     * @throws IllegalArgumentException for an empty host, whitespace, brackets or invalid port
     */
    public Endpoint
    {
        if (host == null || host.isEmpty())
        {
            throw new IllegalArgumentException("Expected a hostname or unbracketed IP address");
        }
        for (int index = 0; index < host.length(); index++)
        {
            final char value = host.charAt(index);
            if (value == '[' || value == ']' || value == '/' || Character.isWhitespace(value))
            {
                throw new IllegalArgumentException("Expected a hostname or unbracketed IP address");
            }
        }
        if (port < 0 || port > 65535)
        {
            throw new IllegalArgumentException("Port must be between 0 and 65535, got " + port);
        }
    }

    /**
     * Creates an address without contacting a resolver.
     * @param host hostname or literal address
     * @param port TCP port
     * @return the validated address
     */
    public static Endpoint of(final String host, final int port)
    {
        return new Endpoint(host, port);
    }

    /**
     * Requests a bind on all interfaces supported by the system.
     * @param port requested port, or zero for an ephemeral port
     * @return a wildcard binding
     */
    public static Endpoint any(final int port)
    {
        return new Endpoint("*", port);
    }

    /**
     * Attempts JDK name resolution. Callers can inspect {@link InetSocketAddress#isUnresolved()}.
     * @return a new socket address
     */
    public InetSocketAddress toSocketAddress()
    {
        if (host.equals("*"))
        {
            return new InetSocketAddress(port);
        }
        return new InetSocketAddress(host, port);
    }

    static Endpoint from(final InetSocketAddress address)
    {
        return of(address.getAddress().getHostAddress(), address.getPort());
    }

    /**
     * Formats the endpoint for diagnostics.
     * @return the address with IPv6 hosts enclosed in brackets
     */
    @Override
    public String toString()
    {
        if (host.contains(":"))
        {
            return "[" + host + "]:" + port;
        }
        return host + ":" + port;
    }
}
