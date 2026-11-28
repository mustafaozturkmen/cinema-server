package edu.boun.cinema.server;

/** Where {@link BookingService} publishes events (the {@link EventBus} in the server, a list in tests). */
@FunctionalInterface
public interface EventSink {
    void publish(Event e);

    EventSink NONE = e -> {};
}
