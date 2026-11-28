package edu.boun.cinema.server;

import edu.boun.cinema.protocol.SeatPlan;

import java.util.concurrent.atomic.AtomicLong;

/** A screening of a movie in a hall: its seats plus the per-showtime event sequence. */
public final class Showtime {
    public final String id;
    public final String movieId;
    public final String hall;
    public final long startEpochMs;
    public final SeatPlan plan;
    final Seat[] seats;
    /** L10 central sequencer: incremented inside the critical section of every state change. */
    final AtomicLong seq = new AtomicLong();

    public Showtime(String id, String movieId, String hall, long startEpochMs, String plan) {
        this.id = id;
        this.movieId = movieId;
        this.hall = hall;
        this.startEpochMs = startEpochMs;
        this.plan = new SeatPlan(plan);
        this.seats = new Seat[this.plan.capacity()];
        for (int i = 0; i < seats.length; i++) seats[i] = new Seat(i, this.plan.id(i));
    }

    public int capacity() { return seats.length; }
    public long seq() { return seq.get(); }
}
