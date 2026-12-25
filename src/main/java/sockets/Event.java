package sockets;

import java.time.Instant;
import java.util.OptionalLong;

/** Synchronous observations. A connection ID identifies only one local socket. */
public sealed interface Event
{
    /**
     * Dates the observation independently of dispatch order.
     * @return the wall clock time of the observation
     */
    Instant timestamp();

    /** The first terminal cause, or the last observed stream end on normal completion. */
    enum Reason
    {
        /** Application closed a socket or stream. */
        LOCAL_CLOSE,
        /** An input read reached remote EOF before normal close. */
        REMOTE_EOF,
        /** The server forcibly closed a remaining connection. */
        SERVER_SHUTDOWN,
        /** A handler returned normally. */
        HANDLER_COMPLETED,
        /** Application code failed in the handler. */
        HANDLER_FAILURE,
        /** An I/O failure ended the connection. */
        IO_FAILURE
    }

    /** Operation that failed. */
    enum Operation
    {
        /** Listening socket setup. */
        BIND,
        /** Outbound establishment. */
        CONNECT,
        /** Accept or accepted socket setup. */
        ACCEPT,
        /** Read from a stream. */
        READ,
        /** Write or flush. */
        WRITE,
        /** Application handler. */
        HANDLE,
        /** Socket cleanup or half-close. */
        CLOSE
    }

    /**
     * The listening socket is bound.
     * @param timestamp observation time
     * @param endpoint actual local address
     */
    record ServerStarted(Instant timestamp, Endpoint endpoint) implements Event
    {
    }

    /**
     * A local socket is available.
     * @param timestamp observation time
     * @param connectionId local identifier
     * @param localEndpoint actual local address
     * @param remoteEndpoint peer address
     */
    record Connected(Instant timestamp, long connectionId, Endpoint localEndpoint,
                     Endpoint remoteEndpoint) implements Event
    {
    }

    /**
     * Final observation for a connection.
     * @param timestamp observation time
     * @param connectionId local identifier
     * @param remoteEndpoint peer address
     * @param reason terminal cause
     */
    record Disconnected(Instant timestamp, long connectionId, Endpoint remoteEndpoint,
                        Reason reason) implements Event
    {
    }

    /**
     * An operation failed. Read timeouts can be recoverable.
     * @param timestamp observation time
     * @param endpoint relevant local binding or remote peer
     * @param connectionId empty before establishment
     * @param operation failed operation
     * @param cause original exception
     */
    record Failure(Instant timestamp, Endpoint endpoint, OptionalLong connectionId,
                   Operation operation, Exception cause) implements Event
    {
    }

    /**
     * All accepted handlers have finished.
     * @param timestamp observation time
     * @param endpoint former listening address
     */
    record ServerStopped(Instant timestamp, Endpoint endpoint) implements Event
    {
    }
}
