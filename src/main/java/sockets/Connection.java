package sockets;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.time.Instant;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One TCP byte stream with thread-safe local lifecycle transitions. One reader and
 * one writer may work concurrently. Coordinate additional readers or writers externally.
 * Closing either stream closes this connection. Remote EOF leaves output usable.
 */
public final class Connection implements AutoCloseable
{
    /** Local state only. No state implies that the peer is still reachable. */
    public enum State
    {
        /** Neither side has been shut down locally. */
        OPEN,
        /** Local input has been disabled. */
        INPUT_SHUTDOWN,
        /** Local output has been disabled. */
        OUTPUT_SHUTDOWN,
        /** Full close has begun. */
        CLOSED
    }

    private static final AtomicLong NEXT_ID = new AtomicLong();
    private final long id = NEXT_ID.incrementAndGet();
    private final Socket socket;
    private final InetAddress localAddress;
    private volatile Endpoint local;
    private volatile Endpoint remote;
    private final EventDispatcher events;
    private final InputStream input;
    private final OutputStream output;
    private final Object lifecycle = new Object();
    private volatile State state = State.OPEN;
    private volatile boolean remoteEof;
    private volatile IOException readFailure;
    private volatile IOException writeFailure;
    private int callbacks;
    private Event.Disconnected pending;

    Connection(final Socket socket, final EventDispatcher events) throws IOException
    {
        this(socket, events, null);
    }

    Connection(final Socket socket, final EventDispatcher events, final Endpoint binding) throws IOException
    {
        this.socket = socket;
        this.events = events;
        if (events.enabled())
        {
            callbacks = 1;
        }
        // After close, Socket retains the peer and both ports but loses its local address.
        local = binding;
        if (binding == null)
        {
            localAddress = socket.getLocalAddress();
        }
        else
        {
            localAddress = null;
        }
        input = new Input(socket.getInputStream());
        output = new Output(socket.getOutputStream());
    }

    /**
     * Identifies this socket independently of its address.
     * @return the process-local socket identifier
     */
    public long id()
    {
        return id;
    }

    /**
     * Reads the cached local address.
     * @return the actual local address, also available after close
     */
    public Endpoint localEndpoint()
    {
        Endpoint snapshot = local;
        if (snapshot == null)
        {
            snapshot = Endpoint.of(localAddress.getHostAddress(), socket.getLocalPort());
            local = snapshot;
        }
        return snapshot;
    }

    /**
     * Reads the cached remote address.
     * @return the numeric peer address, also available after close
     */
    public Endpoint remoteEndpoint()
    {
        Endpoint snapshot = remote;
        if (snapshot == null)
        {
            snapshot = Endpoint.of(socket.getInetAddress().getHostAddress(), socket.getPort());
            remote = snapshot;
        }
        return snapshot;
    }

    /**
     * Accesses incoming bytes until EOF.
     * @return the same blocking input stream on every call, with no framing
     */
    public InputStream input()
    {
        return input;
    }

    /**
     * Accesses outgoing bytes until output shutdown.
     * @return the same blocking output stream on every call, without extra buffering
     */
    public OutputStream output()
    {
        return output;
    }

    /**
     * Inspects local half-close and close transitions.
     * @return a snapshot of the local lifecycle
     */
    public State state()
    {
        return state;
    }

    /**
     * Checks local closure without probing the peer.
     * @return whether full close has yet to begin
     */
    public boolean isOpen()
    {
        return state != State.CLOSED;
    }

    /** Discards further input. The second local half-close also releases the socket.
     * @throws IOException if the socket operation fails
     */
    public void shutdownInput() throws IOException
    {
        shutdown(State.INPUT_SHUTDOWN);
    }

    /** Sends TCP end of stream after pending output. Flush any application buffers first.
     * @throws IOException if the socket operation fails
     */
    public void shutdownOutput() throws IOException
    {
        shutdown(State.OUTPUT_SHUTDOWN);
    }

    private void shutdown(final State side) throws IOException
    {
        try
        {
            synchronized (lifecycle)
            {
                if (state == State.CLOSED || state == side)
                {
                    return;
                }
                if (side == State.INPUT_SHUTDOWN)
                {
                    socket.shutdownInput();
                }
                else
                {
                    socket.shutdownOutput();
                }
                if (state == State.OPEN)
                {
                    state = side;
                    return;
                }
            }
            close();
        }
        catch (final IOException failure)
        {
            report(Event.Operation.CLOSE, failure);
            throw failure;
        }
    }

    void connected()
    {
        if (events.enabled())
        {
            dispatch(new Event.Connected(Instant.now(), id, localEndpoint(), remoteEndpoint()));
        }
    }

    void handlerFailed(final Exception failure)
    {
        if (failure != readFailure && failure != writeFailure)
        {
            report(Event.Operation.HANDLE, failure);
        }
    }

    private void report(final Event.Operation operation, final Exception failure)
    {
        if (events.enabled())
        {
            notifyWhileOpen(new Event.Failure(Instant.now(), remoteEndpoint(), OptionalLong.of(id), operation, failure));
        }
    }

    // Reentrant close must not overtake the current event at the remaining listeners.
    private void notifyWhileOpen(final Event event)
    {
        synchronized (lifecycle)
        {
            if (!isOpen())
            {
                return;
            }
            callbacks++;
        }
        dispatch(event);
    }

    private void dispatch(final Event event)
    {
        try
        {
            events.emit(event);
        }
        finally
        {
            Event.Disconnected deferred = null;
            synchronized (lifecycle)
            {
                callbacks--;
                if (callbacks == 0)
                {
                    deferred = pending;
                    pending = null;
                }
            }
            if (deferred != null)
            {
                events.emit(deferred);
            }
        }
    }

    /** Closes the socket once, even when multiple threads close it.
     * @throws IOException if releasing the socket fails
     */
    @Override
    public void close() throws IOException
    {
        finish(Event.Reason.LOCAL_CLOSE);
    }

    private boolean closeSocket() throws IOException
    {
        synchronized (lifecycle)
        {
            if (!isOpen())
            {
                return false;
            }
            state = State.CLOSED;
        }
        socket.close();
        return true;
    }

    // The server closes the entire snapshot before running user code on the drain thread.
    void forceClose(final List<Runnable> notifications)
    {
        try
        {
            if (closeSocket() && events.enabled())
            {
                notifications.add(() -> disconnected(Event.Reason.SERVER_SHUTDOWN));
            }
        }
        catch (final IOException failure)
        {
            notifications.add(() ->
            {
                System.getLogger(Server.class.getName()).log(System.Logger.Level.WARNING,
                        "Forced close failed for " + id, failure);
                closeFailed(failure);
            });
        }
    }

    void finish(final Event.Reason reason) throws IOException
    {
        try
        {
            if (!closeSocket())
            {
                return;
            }
        }
        catch (final IOException failure)
        {
            closeFailed(failure);
            throw failure;
        }
        if (remoteEof && (reason == Event.Reason.LOCAL_CLOSE || reason == Event.Reason.HANDLER_COMPLETED))
        {
            disconnected(Event.Reason.REMOTE_EOF);
            return;
        }
        disconnected(reason);
    }

    private void closeFailed(final IOException failure)
    {
        try
        {
            events.emit(new Event.Failure(Instant.now(), remoteEndpoint(), OptionalLong.of(id), Event.Operation.CLOSE, failure));
        }
        finally
        {
            disconnected(Event.Reason.IO_FAILURE);
        }
    }

    private void disconnected(final Event.Reason reason)
    {
        if (!events.enabled())
        {
            return;
        }
        final Event.Disconnected event = new Event.Disconnected(Instant.now(), id, remoteEndpoint(), reason);
        synchronized (lifecycle)
        {
            if (callbacks > 0)
            {
                pending = event;
                return;
            }
        }
        events.emit(event);
    }

    private IOException failed(final Event.Operation operation, final IOException failure)
    {
        if (operation == Event.Operation.READ)
        {
            readFailure = failure;
        }
        else
        {
            writeFailure = failure;
        }
        if (!isOpen() || (operation == Event.Operation.WRITE && state == State.OUTPUT_SHUTDOWN))
        {
            return failure;
        }
        report(operation, failure);
        if (!(failure instanceof SocketTimeoutException))
        {
            try
            {
                finish(Event.Reason.IO_FAILURE);
            }
            catch (final IOException cleanup)
            {
                failure.addSuppressed(cleanup);
            }
        }
        return failure;
    }

    private final class Input extends InputStream
    {
        private final InputStream delegate;
        private byte[] singleByte;

        private Input(final InputStream delegate)
        {
            this.delegate = delegate;
        }

        private int observed(final int count)
        {
            if (count < 0 && state != State.INPUT_SHUTDOWN)
            {
                remoteEof = true;
            }
            return count;
        }

        @Override
        public int read() throws IOException
        {
            // One reader owns this scratch byte. Bulk-only connections never allocate it.
            if (singleByte == null)
            {
                singleByte = new byte[1];
            }
            if (read(singleByte, 0, 1) < 0)
            {
                return -1;
            }
            return Byte.toUnsignedInt(singleByte[0]);
        }

        @Override
        public int read(final byte[] bytes, final int offset, final int length) throws IOException
        {
            try
            {
                return observed(delegate.read(bytes, offset, length));
            }
            catch (final IOException failure)
            {
                throw failed(Event.Operation.READ, failure);
            }
        }

        @Override
        public int available() throws IOException
        {
            return delegate.available();
        }

        @Override
        public void close() throws IOException
        {
            Connection.this.close();
        }
    }

    private final class Output extends OutputStream
    {
        private final OutputStream delegate;
        private byte[] singleByte;

        private Output(final OutputStream delegate)
        {
            this.delegate = delegate;
        }

        @Override
        public void write(final int value) throws IOException
        {
            if (singleByte == null)
            {
                singleByte = new byte[1];
            }
            singleByte[0] = (byte) value;
            write(singleByte, 0, 1);
        }

        @Override
        public void write(final byte[] bytes, final int offset, final int length) throws IOException
        {
            try
            {
                delegate.write(bytes, offset, length);
            }
            catch (final IOException failure)
            {
                throw failed(Event.Operation.WRITE, failure);
            }
        }

        @Override
        public void flush() throws IOException
        {
            try
            {
                delegate.flush();
            }
            catch (final IOException failure)
            {
                throw failed(Event.Operation.WRITE, failure);
            }
        }

        @Override
        public void close() throws IOException
        {
            Connection.this.close();
        }
    }
}
