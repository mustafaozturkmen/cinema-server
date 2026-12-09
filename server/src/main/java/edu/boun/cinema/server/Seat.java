package edu.boun.cinema.server;

import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * One seat of one showtime. Lockset rule: every mutable field is guarded by this seat's own
 * {@link #lock}; only {@link BookingService} mutates it, holding the write lock (asserted there with -ea).
 */
final class Seat {
    final int index;
    final String id;
    /** L3 readers-writers: fair mode, so a stream of snapshot readers cannot starve a booker. */
    final ReentrantReadWriteLock lock = new ReentrantReadWriteLock(true);

    private SeatState state = SeatState.FREE; // guarded by lock
    private String owner;                     // guarded by lock (username of the holder/booker)
    private String holdId;                    // guarded by lock (set while HELD)
    private long expiresAt;                   // guarded by lock (server epoch ms, valid while HELD)
    private String bookingId;                 // guarded by lock (set while BOOKED)

    Seat(int index, String id) {
        this.index = index;
        this.id = id;
    }

    SeatState state() { return state; }
    String owner() { return owner; }
    String holdId() { return holdId; }
    long expiresAt() { return expiresAt; }
    String bookingId() { return bookingId; }

    /** H-10: a hold is valid while now < expiresAt, so it is expired at exactly expiresAt. */
    boolean heldAndLive(long now) { return state == SeatState.HELD && now < expiresAt; }

    /** FREE, or HELD by an expired hold (lazy expiry: counts as FREE for every operation). */
    boolean availableAt(long now) {
        return state == SeatState.FREE || (state == SeatState.HELD && now >= expiresAt);
    }

    void markHeld(String user, String hold, long expires) {
        state = SeatState.HELD;
        owner = user;
        holdId = hold;
        expiresAt = expires;
        bookingId = null;
    }

    void markBooked(String booking) {
        state = SeatState.BOOKED;
        holdId = null;
        expiresAt = 0;
        bookingId = booking;
    }

    /** C2 replication: copy a peer's seat fields (caller holds the write lock). */
    void restore(SeatState st, String owner, String hold, long expires, String booking) {
        state = st;
        this.owner = owner;
        holdId = hold;
        expiresAt = expires;
        bookingId = booking;
    }

    void markFree() {
        state = SeatState.FREE;
        owner = null;
        holdId = null;
        expiresAt = 0;
        bookingId = null;
    }
}
