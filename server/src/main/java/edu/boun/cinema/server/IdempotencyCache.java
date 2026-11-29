package edu.boun.cinema.server;

import java.time.Clock;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Rule 11: a mutating request runs once per (user, reqId). The first copy claims the key with
 * putIfAbsent of a future; a duplicate (a retry, or a copy arriving at the same time) waits for that
 * future and gets the identical reply.
 */
final class IdempotencyCache {
    private record Entry(CompletableFuture<String> reply, long createdAt) {}

    static final long KEEP_MS = 10 * 60_000;        // S-09: entries expire so memory stays bounded
    static final long KEEP_UNDER_PRESSURE_MS = 10_000;  // load tests: >20k entries, keep only 10 s (retries come within ~5 s)
    static final int PRESSURE = 20_000;

    private final ConcurrentHashMap<String, Entry> map = new ConcurrentHashMap<>();
    private final Clock clock;

    IdempotencyCache(Clock clock) { this.clock = clock; }

    /**
     * Runs {@code action} unless this (user, reqId) ran before. Replies failing {@code cacheable}
     * (RETRY, INTERNAL_ERROR) are not kept, so a later resend runs again. Returns null if a concurrent
     * first copy did not finish within 5 s.
     */
    String run(String user, String reqId, Supplier<String> action, Predicate<String> cacheable) {
        String key = user + '\u0000' + reqId;
        Entry mine = new Entry(new CompletableFuture<>(), clock.millis());
        Entry prev = map.putIfAbsent(key, mine);
        if (prev != null) {
            Log.info("DUP reqId " + reqId + " by " + user + " -> cached reply");
            try {
                return prev.reply.get(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            } catch (ExecutionException | TimeoutException e) {
                return null;
            }
        }
        String reply = null;
        try {
            reply = action.get();
            return reply;
        } finally {
            mine.reply.complete(reply);
            if (reply == null || !cacheable.test(reply)) map.remove(key, mine);
        }
    }

    int purgeOld() {
        long cutoff = clock.millis() - (map.size() > PRESSURE ? KEEP_UNDER_PRESSURE_MS : KEEP_MS);
        int before = map.size();
        map.values().removeIf(e -> e.createdAt < cutoff && e.reply.isDone());
        return before - map.size();
    }

    int size() { return map.size(); }
}
