package edu.boun.cinema.server;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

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

    /** Returns true when this was the user's last open connection (then their holds are released). */
    boolean detach(String user) {
        boolean[] last = {false};
        online.computeIfPresent(user, (u, n) -> {     // atomic per key
            if (n <= 1) { last[0] = true; return null; }
            return n - 1;
        });
        return last[0];
    }

    int connectionsOf(String user) { return online.getOrDefault(user, 0); }

    int onlineUsers() { return online.size(); }
}
