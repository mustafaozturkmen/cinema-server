package edu.boun.cinema.server;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/** Tokens issued at LOGIN, and how many open connections each user has. */
final class SessionRegistry {
    private final ConcurrentHashMap<String, String> tokens = new ConcurrentHashMap<>();   // token -> username
    private final ConcurrentHashMap<String, Integer> online = new ConcurrentHashMap<>();  // username -> open connections

    /** V-07: tokens are random UUIDs, not guessable. */
    String issueToken(String user) {
        String t = UUID.randomUUID().toString();
        tokens.put(t, user);
        return t;
    }

    String userOf(String token) { return token == null ? null : tokens.get(token); }

    void attach(String user) { online.merge(user, 1, Integer::sum); }

    /**
     * Returns the hold watermark taken atomically with the count reaching 0, or -1 if the user still has
     * another connection. The watermark is read inside compute(), so any later attach() for this user (and
     * every hold its connection makes) is ordered after it: cleanup can't release a hold from a reconnect.
     */
    long detach(String user, LongSupplier holdWatermark) {
        long[] mark = {-1};
        online.computeIfPresent(user, (u, n) -> {     // atomic per key
            if (n <= 1) { mark[0] = holdWatermark.getAsLong(); return null; }
            return n - 1;
        });
        return mark[0];
    }

    int connectionsOf(String user) { return online.getOrDefault(user, 0); }

    int onlineUsers() { return online.size(); }
}
