package edu.boun.cinema.protocol;

/** Command names, response codes and constants of the line protocol (see PROTOCOL.md). */
public final class Protocol {
    private Protocol() {}

    public static final int DEFAULT_PORT = 5050;
    public static final int MAX_SEATS_PER_HOLD = 6;
    public static final int MAX_LINE_LENGTH = 4096;

    /** Seed hall plan: rows joined by '/', 'X' = seat, '.' = gap/aisle (88 seats). */
    public static final String DEFAULT_PLAN =
            "..XXXX.XXXX../.XXXXX.XXXXX./.XXXXX.XXXXX./XXXXXX.XXXXXX/XXXXXX.XXXXXX/"
            + "XXXXXX.XXXXXX/XXXXXX.XXXXXX/XXXXXX.XXXXXX";

    /** Seat-state characters in SUBSCRIBE snapshots and EVENT lines. */
    public static final char FREE = 'F', HELD = 'H', BOOKED = 'B', HELD_BY_ME = 'M', BOOKED_BY_ME = 'Y';

    // client -> server
    public static final String LOGIN = "LOGIN", RESUME = "RESUME", MOVIES = "MOVIES", SHOWTIMES = "SHOWTIMES",
            SUBSCRIBE = "SUBSCRIBE", UNSUBSCRIBE = "UNSUBSCRIBE", HOLD = "HOLD", CONFIRM = "CONFIRM",
            RELEASE = "RELEASE", CANCEL = "CANCEL", MYBOOKINGS = "MYBOOKINGS";

    // server -> client
    public static final String OK = "OK", ERR = "ERR", EVENT = "EVENT", BUSY = "BUSY";

    /** Error codes carried after {@code ERR <reqId>}. */
    public enum Code {
        SEAT_UNAVAILABLE, HOLD_EXPIRED, HOLD_EXISTS, NOT_OWNER, NOT_FOUND, TOO_MANY_SEATS,
        BAD_REQUEST, UNAUTHORIZED, SERVER_BUSY, RETRY, INTERNAL_ERROR
    }
}
