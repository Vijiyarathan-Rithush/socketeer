package sockets;

import java.util.List;
import java.util.function.Consumer;

final class EventDispatcher
{
    private static final System.Logger LOGGER = System.getLogger(EventDispatcher.class.getName());
    private final List<Consumer<Event>> listeners;

    EventDispatcher(final List<Consumer<Event>> listeners)
    {
        this.listeners = List.copyOf(listeners);
    }

    boolean enabled()
    {
        return !listeners.isEmpty();
    }

    void emit(final Event event)
    {
        for (final Consumer<Event> listener : listeners)
        {
            try
            {
                listener.accept(event);
            }
            catch (final RuntimeException failure)
            {
                LOGGER.log(System.Logger.Level.WARNING, "TCP event listener failed", failure);
            }
        }
    }
}
