package edu.boun.cinema.server;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** State of one client connection: who is logged in on it, its subscriptions and its outbox. */
final class Session {
    private static final AtomicLong IDS = new AtomicLong();

    final long id = IDS.incrementAndGet();
    final Outbox outbox;
    final Set<String> subscriptions = ConcurrentHashMap.newKeySet();
    private volatile String user;      // rule 12: identity only from LOGIN/RESUME on this connection
    private volatile String token;
    private final AtomicBoolean dropLogged = new AtomicBoolean();

    Session(int outboxCapacity) { outbox = new Outbox(outboxCapacity); }

    String user() { return user; }
    String token() { return token; }

    void bind(String user, String token) {
        this.user = user;
        this.token = token;
    }

    /** Queues a line for the writer thread; never blocks. */
    boolean send(String line) {
        if (outbox.offer(line)) return true;
        if (outbox.overflowed() && dropLogged.compareAndSet(false, true))
            Log.warn("DROP conn#" + id + " (" + user + "): outbox full, slow client disconnected");
        return false;
    }

    @Override public String toString() { return "conn#" + id + (user == null ? "" : "/" + user); }
}
