package edu.boun.cinema.server;

import java.util.List;

/** A temporary claim (lease) on 1-6 seats of one showtime. */
final class Hold {
    enum Status { PENDING, ACTIVE, CONFIRMED, RELEASED, EXPIRED }

    final String id;          // null for the PENDING placeholder used to claim the per-user slot
    final String user;
    final Showtime showtime;
    final int[] seats;        // ascending seat indexes
    final List<String> seatIds;
    final long expiresAt;     // server epoch ms
    /** C2: the node the hold was made through (0 outside cluster mode); only it expires or cleans it up. */
    final int origin;
    /** Written only while holding the write locks of all of this hold's seats; volatile for lock-free reads. */
    volatile Status status;
    /** When status left ACTIVE (server ms); finished holds are purged after a while. */
    volatile long finishedAt;

    Hold(String id, String user, Showtime showtime, int[] seats, List<String> seatIds, long expiresAt, Status status) {
        this(id, user, showtime, seats, seatIds, expiresAt, status, 0);
    }

    Hold(String id, String user, Showtime showtime, int[] seats, List<String> seatIds, long expiresAt, Status status, int origin) {
        this.origin = origin;
        this.id = id;
        this.user = user;
        this.showtime = showtime;
        this.seats = seats;
        this.seatIds = seatIds;
        this.expiresAt = expiresAt;
        this.status = status;
    }

    /** Caller holds the write locks of all of this hold's seats. */
    void finish(Status s, long now) {
        finishedAt = now;
        status = s;
    }

    static Hold placeholder(String user, Showtime st) {
        return new Hold(null, user, st, new int[0], List.of(), Long.MAX_VALUE, Status.PENDING);
    }

    /** Blocks another HOLD by the same user in this showtime (H-06). */
    boolean isLive(long now) {
        Status s = status;
        return s == Status.PENDING || (s == Status.ACTIVE && now < expiresAt);
    }

    String userKey() { return userKey(user, showtime.id); }

    static String userKey(String user, String stId) { return user + '\u0000' + stId; }
}
