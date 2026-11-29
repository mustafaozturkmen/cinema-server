package edu.boun.cinema.server;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Hold expiry as a lease (L3/L4-1 timeouts): every second, free expired holds (re-checked under the lock). */
final class Sweeper implements AutoCloseable {
    private final ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "sweeper"));

    Sweeper(BookingService booking, IdempotencyCache cache, long intervalMs) {
        exec.scheduleAtFixedRate(() -> {
            try {                                    // an exception would cancel the schedule
                booking.sweepExpired();
                booking.purgeFinished();
                cache.purgeOld();
            } catch (RuntimeException e) {
                Log.warn("sweeper error: " + e);
            }
        }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        exec.shutdownNow();
    }
}
