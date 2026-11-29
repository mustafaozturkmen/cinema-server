package edu.boun.cinema.server;

import java.util.List;

/** A confirmed booking of the seats of one hold. */
public final class Booking {
    final String id;
    final long number;        // creation order, for MYBOOKINGS
    final String user;
    final Showtime showtime;
    final int[] seats;        // ascending seat indexes
    final List<String> seatIds;
    /** Written only under the write locks of all of this booking's seats. */
    volatile boolean cancelled;
    volatile long cancelledAt;

    Booking(String id, long number, String user, Showtime showtime, int[] seats, List<String> seatIds) {
        this.id = id;
        this.number = number;
        this.user = user;
        this.showtime = showtime;
        this.seats = seats;
        this.seatIds = seatIds;
    }

    public String id() { return id; }
    public String user() { return user; }
    public String showtimeId() { return showtime.id; }
    public List<String> seatIds() { return seatIds; }
    public boolean cancelled() { return cancelled; }
}
