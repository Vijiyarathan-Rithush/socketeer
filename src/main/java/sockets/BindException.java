package sockets;

import java.io.IOException;
import java.io.Serial;

/** Failure to bind to a TCP endpoint. Inspect the cause for JDK-specific details. */
public final class BindException extends IOException
{
    @Serial
    private static final long serialVersionUID = 1L;

    BindException(final Endpoint endpoint, final IOException cause)
    {
        super("Failed to bind to " + endpoint + " (" + cause.getMessage() + ")", cause);
    }
}
