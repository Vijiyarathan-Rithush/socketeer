/**
 * Native TCP byte streams. Callers own connections returned by {@link sockets.Client}.
 * A {@link sockets.Server} closes accepted connections when their handlers return.
 * Use one reader and one writer per connection and coordinate any additional users.
 */
package sockets;
