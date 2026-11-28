package edu.boun.cinema.server;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicLong;

/** Fake clock for expiry tests (rule 8): time moves only when a test calls advance(). */
final class MutableClock extends Clock {
    private final AtomicLong now;

    MutableClock(long startMs) { this.now = new AtomicLong(startMs); }

    void advance(long ms) { now.addAndGet(ms); }
    void set(long ms) { now.set(ms); }

    @Override public long millis() { return now.get(); }
    @Override public Instant instant() { return Instant.ofEpochMilli(now.get()); }
    @Override public ZoneId getZone() { return ZoneOffset.UTC; }
    @Override public Clock withZone(ZoneId zone) { return this; }
}
