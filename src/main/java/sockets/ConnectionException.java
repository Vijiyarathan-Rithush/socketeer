package sockets;

import java.io.IOException;
import java.io.Serial;

/** Failure to connect to a TCP endpoint. Inspect the cause for JDK-specific details. */
public final class ConnectionException extends IOException
{
    @Serial
    private static final long serialVersionUID = 1L;

    ConnectionException(final Endpoint endpoint, final IOException cause)
    {
        super("Failed to connect to " + endpoint + " (" + cause.getMessage() + ")", cause);
    }
}
