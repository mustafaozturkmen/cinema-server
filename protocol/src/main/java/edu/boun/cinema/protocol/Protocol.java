package edu.boun.cinema.protocol;

/** Command names, response codes and constants of the line protocol (see PROTOCOL.md). */
public final class Protocol {
    private Protocol() {}

    public static final int DEFAULT_PORT = 5050;
    public static final int MAX_SEATS_PER_HOLD = 6;

    // client -> server
    public static final String LOGIN = "LOGIN", MOVIES = "MOVIES", SHOWTIMES = "SHOWTIMES",
            SUBSCRIBE = "SUBSCRIBE", UNSUBSCRIBE = "UNSUBSCRIBE", HOLD = "HOLD", CONFIRM = "CONFIRM",
            RELEASE = "RELEASE", CANCEL = "CANCEL", MYBOOKINGS = "MYBOOKINGS";

    // server -> client
    public static final String OK = "OK", ERR = "ERR", EVENT = "EVENT", BUSY = "BUSY";

    /** Error codes carried after {@code ERR <reqId>}. */
    public enum Code {
        SEAT_UNAVAILABLE, HOLD_EXPIRED, HOLD_EXISTS, NOT_OWNER, NOT_FOUND, TOO_MANY_SEATS,
        BAD_REQUEST, UNAUTHORIZED, SERVER_BUSY, INTERNAL_ERROR
    }
}
