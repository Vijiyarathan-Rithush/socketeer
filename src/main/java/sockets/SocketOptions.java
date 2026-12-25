package sockets;

import java.io.IOException;
import java.net.Socket;
import java.time.Duration;

record SocketOptions(int readTimeout, boolean keepAlive, boolean tcpNoDelay)
{
    void apply(final Socket socket) throws IOException
    {
        // Both call sites supply fresh JDK sockets. Avoid reapplying disabled defaults.
        if (readTimeout > 0)
        {
            socket.setSoTimeout(readTimeout);
        }
        if (keepAlive)
        {
            socket.setKeepAlive(true);
        }
        if (tcpNoDelay)
        {
            socket.setTcpNoDelay(true);
        }
    }

    static int millis(final Duration duration)
    {
        if (duration.isNegative() || duration.compareTo(Duration.ofMillis(Integer.MAX_VALUE)) > 0)
        {
            throw new IllegalArgumentException("Expected 0 to 2147483647 milliseconds, got " + duration);
        }
        return Math.toIntExact((duration.toNanos() + 999_999) / 1_000_000);
    }

    static void cleanup(final Socket socket, final Throwable failure)
    {
        try
        {
            socket.close();
        }
        catch (final IOException cleanup)
        {
            failure.addSuppressed(cleanup);
        }
    }
}
