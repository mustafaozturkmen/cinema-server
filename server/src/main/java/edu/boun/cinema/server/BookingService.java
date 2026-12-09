package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol;
import edu.boun.cinema.protocol.Protocol.Code;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.function.Consumer;

/**
 * The only place that changes seat state (rule 1). Every operation:
 * locks its seats in ascending index order (L3 resource ordering), validates all, mutates all
 * (one critical section, all-or-nothing), assigns seq, builds the event, unlocks in reverse in
 * finally, and only then publishes the event and logs (no I/O under a seat lock).
 */
public final class BookingService {
    public static final long LOCK_TIMEOUT_MS = 500;

    /** Outcome of a mutating operation. {@code error == null} means OK. */
    public record Result(Code error, String id, List<String> seats, long seq, Event event) {
        static Result ok(String id, List<String> seats, Event ev) { return new Result(null, id, seats, ev == null ? 0 : ev.seq(), ev); }
        static Result err(Code c) { return new Result(c, null, List.of(), 0, null); }
        static Result err(Code c, List<String> seats) { return new Result(c, null, seats, 0, null); }
        public boolean ok() { return error == null; }
    }

    /** A read lock was not granted within {@link #LOCK_TIMEOUT_MS}; the caller answers RETRY. */
    public static final class RetryException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        RetryException() { super("lock timeout", null, false, false); }
    }

    private final Catalog catalog;
    private final Clock clock;
    private final long holdTtlMs;
    private final LockMode mode;
    private final EventSink sink;

    private final AtomicLong holdIds = new AtomicLong();
    private final AtomicLong bookingIds = new AtomicLong();
    private final ConcurrentHashMap<String, Hold> holds = new ConcurrentHashMap<>();       // holdId -> hold (kept to answer HOLD_EXPIRED)
    private final Set<Hold> active = ConcurrentHashMap.newKeySet();                         // ACTIVE holds, scanned by the sweeper
    private final ConcurrentHashMap<String, Hold> userHolds = new ConcurrentHashMap<>();   // user+showtime -> current hold (H-06)
    private final ConcurrentHashMap<String, Booking> bookings = new ConcurrentHashMap<>();
    /** DEMO (--unordered) only: thread name -> "holds A5, waits for A6", printed by the Watchdog. */
    private final ConcurrentHashMap<String, String> waitTrace = new ConcurrentHashMap<>();

    public BookingService(Catalog catalog, Clock clock, long holdTtlMs, LockMode mode, EventSink sink) {
        this.catalog = catalog;
        this.clock = clock;
        this.holdTtlMs = holdTtlMs;
        this.mode = mode;
        this.sink = sink;
    }

    public long holdTtlMs() { return holdTtlMs; }
    public LockMode mode() { return mode; }
    public Catalog catalog() { return catalog; }

    // ---------------------------------------------------------------- operations

    public Result hold(String user, String stId, List<String> seatIds) { return hold(user, stId, seatIds, null); }

    /** {@code beforePublish} sees the result after unlocking and before the event goes out (the requester's reply is queued first). */
    public Result hold(String user, String stId, List<String> seatIds, Consumer<Result> beforePublish) {
        Showtime st = catalog.showtime(stId);
        Result r = st == null ? doHold(user, stId, seatIds)
                : clustered(st, "HOLD", () -> doHold(user, stId, seatIds));
        log("HOLD " + stId + " " + String.join(",", seatIds) + " by " + user, r);
        return finish(r, beforePublish);
    }

    private Result doHold(String user, String stId, List<String> seatIds) {
        Showtime st = catalog.showtime(stId);
        if (st == null) return Result.err(Code.NOT_FOUND);
        if (seatIds.isEmpty()) return Result.err(Code.BAD_REQUEST);
        if (seatIds.size() > Protocol.MAX_SEATS_PER_HOLD) return Result.err(Code.TOO_MANY_SEATS);
        if (new HashSet<>(seatIds).size() != seatIds.size()) return Result.err(Code.BAD_REQUEST);
        Seat[] requested = new Seat[seatIds.size()];            // tap order
        for (int i = 0; i < requested.length; i++) {
            int idx = st.plan.indexOf(seatIds.get(i));
            if (idx < 0) return Result.err(Code.NOT_FOUND);
            requested[i] = st.seats[idx];
        }

        // H-06: claim the user's per-showtime slot atomically (putIfAbsent of a placeholder).
        String key = Hold.userKey(user, stId);
        Hold slot = Hold.placeholder(user, st);
        while (true) {
            Hold cur = userHolds.putIfAbsent(key, slot);
            if (cur == null) break;
            // T-40: name the live hold so the user's other phone can CONFIRM/RELEASE it (null while still PENDING).
            if (cur.isLive(clock.millis())) return new Result(Code.HOLD_EXISTS, cur.id, cur.seatIds, 0, null);
            userHolds.remove(key, cur);                         // stale: expired or finished
        }

        boolean committed = false;
        Event ev = null;
        Result res;
        try {
            Seat[] locked = lockWrite(requested);
            if (locked == null) return Result.err(Code.RETRY);
            try {
                long now = clock.millis();                      // server time only, read inside the lock
                Seat[] sorted = sortByIndex(requested);
                List<String> blocked = new ArrayList<>();
                for (Seat s : sorted) if (!s.availableAt(now)) blocked.add(s.id);   // check ...
                if (mode == LockMode.UNSAFE) Thread.yield();    // DEMO --unsafe: widen the check-then-act window (L1 race)
                if (!blocked.isEmpty()) {
                    res = Result.err(Code.SEAT_UNAVAILABLE, blocked);               // all-or-nothing: nothing held
                } else {                                        // ... then act, in the same critical section (L3)
                    int[] idx = new int[sorted.length];
                    List<String> ids = new ArrayList<>(sorted.length);
                    for (int i = 0; i < sorted.length; i++) { idx[i] = sorted[i].index; ids.add(sorted[i].id); }
                    Hold h = new Hold("h" + clusterId(holdIds.incrementAndGet()), user, st, idx, List.copyOf(ids),
                            now + holdTtlMs, Hold.Status.ACTIVE, nodeId);
                    touch(h);
                    for (Seat s : sorted) { guard(s); s.markHeld(user, h.id, h.expiresAt); }
                    holds.put(h.id, h);
                    active.add(h);
                    userHolds.replace(key, slot, h);
                    committed = true;
                    long seq = st.seq.incrementAndGet();        // L10 sequencer: seq assigned under the locks
                    ev = new Event(st.id, seq, Protocol.HELD, h.seatIds);
                    res = Result.ok(h.id, h.seatIds, ev);
                }
            } finally {
                unlock(locked);
            }
        } finally {
            if (!committed) userHolds.remove(key, slot);
        }
        return res;
    }

    public Result confirm(String user, String holdId) { return confirm(user, holdId, null); }

    /** {@code beforePublish} sees the result after unlocking and before the event goes out (the requester's reply is queued first). */
    public Result confirm(String user, String holdId, Consumer<Result> beforePublish) {
        Hold h0 = holdId == null ? null : holds.get(holdId);
        Result r = h0 == null ? doConfirm(user, holdId) : clustered(h0.showtime, "CONFIRM", () -> doConfirm(user, holdId));
        log("CONFIRM " + holdId + " by " + user, r);
        return finish(r, beforePublish);
    }

    private Result doConfirm(String user, String holdId) {
        Hold h = holdId == null ? null : holds.get(holdId);
        if (h == null) return Result.err(Code.NOT_FOUND);
        if (!h.user.equals(user)) return Result.err(Code.NOT_OWNER);
        Seat[] locked = lockWrite(seatsOf(h.showtime, h.seats));
        if (locked == null) return Result.err(Code.RETRY);
        Event ev = null;
        Result res;
        try {
            long now = clock.millis();
            Hold.Status s = h.status;
            if (s == Hold.Status.CONFIRMED || s == Hold.Status.RELEASED) {
                res = Result.err(Code.NOT_FOUND);
            } else if (s == Hold.Status.EXPIRED || now >= h.expiresAt) {
                ev = expireLocked(h);                           // C-09: decided once, under the lock, by server time
                res = new Result(Code.HOLD_EXPIRED, null, List.of(), ev == null ? 0 : ev.seq(), ev);
            } else {
                if (mode == LockMode.UNSAFE) Thread.yield();    // DEMO --unsafe
                long n = clusterId(bookingIds.incrementAndGet());
                Booking b = new Booking("b" + n, n, user, h.showtime, h.seats, h.seatIds);
                for (Seat seat : locked) {
                    guard(seat);
                    assert mode == LockMode.UNSAFE || h.id.equals(seat.holdId()) : "live hold lost seat " + seat.id;
                    seat.markBooked(b.id);
                }
                h.finish(Hold.Status.CONFIRMED, now);
                active.remove(h);
                userHolds.remove(h.userKey(), h);
                bookings.put(b.id, b);
                touch(h);
                touch(b);
                long seq = h.showtime.seq.incrementAndGet();
                ev = new Event(h.showtime.id, seq, Protocol.BOOKED, h.seatIds);
                res = Result.ok(b.id, h.seatIds, ev);
            }
        } finally {
            unlock(locked);
        }
        return res;
    }

    public Result release(String user, String holdId) { return release(user, holdId, null); }

    /** {@code beforePublish} sees the result after unlocking and before the event goes out (the requester's reply is queued first). */
    public Result release(String user, String holdId, Consumer<Result> beforePublish) {
        Hold h0 = holdId == null ? null : holds.get(holdId);
        Result r = h0 == null ? doRelease(user, holdId) : clustered(h0.showtime, "RELEASE", () -> doRelease(user, holdId));
        log("RELEASE " + holdId + " by " + user, r);
        return finish(r, beforePublish);
    }

    private Result doRelease(String user, String holdId) {
        Hold h = holdId == null ? null : holds.get(holdId);
        if (h == null) return Result.err(Code.NOT_FOUND);
        if (!h.user.equals(user)) return Result.err(Code.NOT_OWNER);
        return releaseHold(h);
    }

    private Result releaseHold(Hold h) {
        Seat[] locked = lockWrite(seatsOf(h.showtime, h.seats));
        if (locked == null) return Result.err(Code.RETRY);
        Event ev = null;
        Result res;
        try {
            Hold.Status s = h.status;
            if (s == Hold.Status.CONFIRMED) {
                res = Result.err(Code.NOT_FOUND);               // it is a booking now; use CANCEL
            } else if (s != Hold.Status.ACTIVE) {
                res = Result.ok(null, List.of(), null);            // already released/expired: nothing to do
            } else {
                List<String> freed = freeSeatsOf(h, locked);
                h.finish(Hold.Status.RELEASED, clock.millis());
                touch(h);
                active.remove(h);
                userHolds.remove(h.userKey(), h);
                if (!freed.isEmpty()) ev = new Event(h.showtime.id, h.showtime.seq.incrementAndGet(), Protocol.FREE, freed);
                res = Result.ok(null, freed, ev);
            }
        } finally {
            unlock(locked);
        }
        return res;
    }

    public Result cancel(String user, String bookingId) { return cancel(user, bookingId, null); }

    /** {@code beforePublish} sees the result after unlocking and before the event goes out (the requester's reply is queued first). */
    public Result cancel(String user, String bookingId, Consumer<Result> beforePublish) {
        Booking b0 = bookingId == null ? null : bookings.get(bookingId);
        Result r = b0 == null ? doCancel(user, bookingId) : clustered(b0.showtime, "CANCEL", () -> doCancel(user, bookingId));
        log("CANCEL " + bookingId + " by " + user, r);
        return finish(r, beforePublish);
    }

    private Result doCancel(String user, String bookingId) {
        Booking b = bookingId == null ? null : bookings.get(bookingId);
        if (b == null) return Result.err(Code.NOT_FOUND);
        if (!b.user.equals(user)) return Result.err(Code.NOT_OWNER);
        Seat[] locked = lockWrite(seatsOf(b.showtime, b.seats));
        if (locked == null) return Result.err(Code.RETRY);
        Event ev = null;
        Result res;
        try {
            if (b.cancelled) {
                res = Result.err(Code.NOT_FOUND);
            } else {
                List<String> freed = new ArrayList<>();
                for (Seat s : locked) {
                    if (s.state() == SeatState.BOOKED && b.id.equals(s.bookingId())) { guard(s); s.markFree(); freed.add(s.id); }
                }
                b.cancelledAt = clock.millis();
                b.cancelled = true;
                touch(b);
                if (!freed.isEmpty()) ev = new Event(b.showtime.id, b.showtime.seq.incrementAndGet(), Protocol.FREE, sortIds(b.showtime, freed));
                res = Result.ok(null, freed, ev);
            }
        } finally {
            unlock(locked);
        }
        return res;
    }

    /** Disconnect cleanup: release every active hold of {@code user}. Returns how many were released. */
    private Result finish(Result r, Consumer<Result> beforePublish) {
        if (beforePublish != null) beforePublish.accept(r);
        if (r.event() != null) sink.publish(r.event());         // after unlocking (rule 4)
        return r;
    }

    public int releaseAllHolds(String user, String why) { return releaseAllHolds(user, why, Long.MAX_VALUE); }

    /** Highest hold number issued so far; holds created later have a larger number. */
    public long holdWatermark() { return cluster == null ? holdIds.get() : holdIds.get() * ID_STRIDE + ID_STRIDE - 1; }

    /** Milliseconds left on a hold (0 when unknown or expired). */
    public long remainingMs(String holdId) {
        Hold h = holdId == null ? null : holds.get(holdId);
        return h == null ? 0 : Math.max(0, h.expiresAt - clock.millis());
    }

    /**
     * Releases the user's holds numbered up to {@code maxHoldNo}. Disconnect cleanup passes the watermark taken
     * when the user's last connection detached, so a hold made by a connection that attached afterwards survives.
     */
    public int releaseAllHolds(String user, String why, long maxHoldNo) {
        int n = 0;
        for (Hold h : active) {
            if (!h.user.equals(user) || h.origin != nodeId) continue;    // C2: only holds made via this node
            if (Long.parseLong(h.id.substring(1)) > maxHoldNo) continue;   // made after the disconnect: keep it
            Result r = clustered(h.showtime, "DISCONNECT", () -> releaseHold(h));
            log("RELEASE " + h.id + " (" + why + ") by " + user, r);
            finish(r, null);
            if (r.ok() && r.seq() > 0) n++;
        }
        return n;
    }

    /** Sweeper pass (rule 9): frees expired holds, re-checking holdId and expiry under the lock. */
    public int sweepExpired() {
        int n = 0;
        for (Hold h : active) {
            if (h.status != Hold.Status.ACTIVE || clock.millis() < h.expiresAt) continue;   // cheap pre-check
            if (h.origin != nodeId) continue;                   // C2: the node that made the hold expires it
            Result r = clustered(h.showtime, "EXPIRE", () -> {
                Seat[] locked = lockWrite(seatsOf(h.showtime, h.seats));
                if (locked == null) return Result.err(Code.RETRY);   // busy: try again next tick
                Event e = null;
                try {
                    if (h.status == Hold.Status.ACTIVE && clock.millis() >= h.expiresAt) e = expireLocked(h);  // re-check
                } finally {
                    unlock(locked);
                }
                return Result.ok(h.id, List.of(), e);
            });
            Event ev = r.event();
            if (ev != null) {
                sink.publish(ev);
                n++;
                Log.info("EXPIRE " + h.id + " " + h.showtime.id + " " + String.join(",", ev.seatIds())
                        + " of " + h.user + " -> FREE seq=" + ev.seq());
            }
        }
        return n;
    }

    /** Finished records are kept this long, so a late CONFIRM still gets HOLD_EXPIRED rather than NOT_FOUND. */
    static final long KEEP_FINISHED_MS = 5 * 60_000;
    /** Under load-test pressure (many records), keep them only briefly so memory stays bounded. */
    static final long KEEP_FINISHED_UNDER_PRESSURE_MS = 10_000;
    static final int PRESSURE = 20_000;

    /** Sweeper housekeeping: forget holds that are no longer ACTIVE and cancelled bookings. */
    public int purgeFinished() {
        long now = clock.millis();
        long keep = holds.size() + bookings.size() > PRESSURE ? KEEP_FINISHED_UNDER_PRESSURE_MS : KEEP_FINISHED_MS;
        int before = holds.size() + bookings.size();
        holds.values().removeIf(h -> h.status != Hold.Status.ACTIVE && h.status != Hold.Status.PENDING && h.finishedAt <= now - keep);
        bookings.values().removeIf(b -> b.cancelled && b.cancelledAt <= now - keep);
        return before - holds.size() - bookings.size();
    }

    /** Caller holds the write locks of all of h's seats. Frees the seats still carrying h's id. */
    private Event expireLocked(Hold h) {
        Seat[] seats = seatsOf(h.showtime, h.seats);
        List<String> freed = freeSeatsOf(h, seats);
        h.finish(Hold.Status.EXPIRED, clock.millis());
        touch(h);
        active.remove(h);
        userHolds.remove(h.userKey(), h);
        if (freed.isEmpty()) return null;                       // every seat was already re-held (lazy expiry)
        return new Event(h.showtime.id, h.showtime.seq.incrementAndGet(), Protocol.FREE, freed);
    }

    private List<String> freeSeatsOf(Hold h, Seat[] seats) {
        List<String> freed = new ArrayList<>();
        for (Seat s : seats) {
            if (s.state() == SeatState.HELD && h.id.equals(s.holdId())) { guard(s); s.markFree(); freed.add(s.id); }
        }
        return sortIds(h.showtime, freed);
    }

    // ---------------------------------------------------------------- C2 cluster: lock + replication

    /** Cluster-unique ids: counter * 16 + node id (16 > the largest node id 9). */
    static final long ID_STRIDE = 16;

    private volatile Cluster cluster;                           // null: single server, behaves as before C2
    private volatile int nodeId;                                // 0 outside cluster mode
    /** What the current critical section changed, collected for the UPDATE (one per thread, set only inside a CS). */
    private final ThreadLocal<Delta> delta = new ThreadLocal<>();
    private final Object applyLock = new Object();
    private final List<PendingUpdate> pendingUpdates = new ArrayList<>();   // guarded by applyLock

    private record PendingUpdate(String[] f, Runnable onApplied) {}

    private static final class Delta {
        final String op;
        final Showtime st;
        final long base;
        final Set<Hold> holds = new java.util.LinkedHashSet<>();
        final Set<Booking> bookings = new java.util.LinkedHashSet<>();
        Delta(String op, Showtime st, long base) { this.op = op; this.st = st; this.base = base; }
    }

    void attachCluster(Cluster c) {
        this.nodeId = c.nodeId();
        this.cluster = c;
    }

    private long clusterId(long counter) { return cluster == null ? counter : counter * ID_STRIDE + nodeId; }

    private void touch(Hold h) { Delta d = delta.get(); if (d != null) d.holds.add(h); }
    private void touch(Booking b) { Delta d = delta.get(); if (d != null) d.bookings.add(b); }

    /**
     * Runs a write on showtime st inside the cluster-wide critical section (Ricart-Agrawala), then replicates it.
     * Order: cluster lock first, then the local seat locks inside {@code body}; the UPDATE is built and sent only
     * after body has unlocked its seats (no network I/O under a seat lock).
     */
    private Result clustered(Showtime st, String op, java.util.function.Supplier<Result> body) {
        Cluster c = cluster;
        if (c == null) return body.get();
        if (!c.acquire(st.id)) return Result.err(Code.RETRY);
        Delta d = new Delta(op, st, st.seq.get());
        delta.set(d);
        String upd = null, what = null;
        Result r;
        long updateId = 0;
        try {
            r = body.get();
            if (!d.holds.isEmpty() || !d.bookings.isEmpty()) {
                upd = encode(d, r.event());
                what = describeUpdate(upd);
            }
        } finally {
            delta.remove();
            updateId = c.release(st.id, upd, what);
        }
        c.awaitAcks(updateId);      // outside the CS and the seat locks: peers applied it before the client hears OK
        return r;
    }

    // UPDATE payload: op|st|base|seq|event|holds|bookings|seats  ("-" = none / null)
    //   event   F:A1,A2              hold    id/user/i.i/expiresAt/STATUS/finishedAt/origin
    //   booking id/number/user/i.i/cancelled/cancelledAt          seat    i/STATE/owner/holdId/expiresAt/bookingId
    private String encode(Delta d, Event ev) {
        StringJoiner hs = new StringJoiner(";"), bs = new StringJoiner(";"), ss = new StringJoiner(";");
        java.util.TreeSet<Integer> idx = new java.util.TreeSet<>();
        for (Hold h : d.holds) {
            hs.add(h.id + "/" + h.user + "/" + ints(h.seats) + "/" + h.expiresAt + "/" + h.status + "/" + h.finishedAt + "/" + h.origin);
            for (int i : h.seats) idx.add(i);
        }
        for (Booking b : d.bookings) {
            bs.add(b.id + "/" + b.number + "/" + b.user + "/" + ints(b.seats) + "/" + (b.cancelled ? 1 : 0) + "/" + b.cancelledAt);
            for (int i : b.seats) idx.add(i);
        }
        for (int i : idx) {
            Seat s = d.st.seats[i];
            s.lock.readLock().lock();                           // visibility only: we are in the CS, nobody writes st
            try {
                ss.add(i + "/" + s.state() + "/" + nz(s.owner()) + "/" + nz(s.holdId()) + "/" + s.expiresAt() + "/" + nz(s.bookingId()));
            } finally {
                s.lock.readLock().unlock();
            }
        }
        String e = ev == null ? "-" : ev.state() + ":" + String.join(",", ev.seatIds());
        return d.op + "|" + d.st.id + "|" + d.base + "|" + d.st.seq.get() + "|" + e + "|" + or(hs) + "|" + or(bs) + "|" + or(ss);
    }

    /** Log form of an UPDATE payload, e.g. "st=st3 HOLD E8 seq=7 [h33]". */
    static String describeUpdate(String payload) {
        String[] f = payload.split("\\|", -1);
        String seats = "";
        if (!f[4].equals("-")) seats = " " + f[4].substring(2);
        String ids = "";
        if (!f[5].equals("-")) ids += " " + f[5].split("/", 2)[0];
        if (!f[6].equals("-")) ids += " " + f[6].split("/", 2)[0];
        return "st=" + f[1] + " " + f[0] + seats + " seq=" + f[3] + " [" + ids.trim() + "]";
    }

    /**
     * Applies a peer's UPDATE on the local copy. An UPDATE whose base seq is ahead of ours waits until the
     * earlier one (from another link) has been applied, so seat states are applied in seq order.
     */
    void applyRemote(String payload) { applyRemote(payload, () -> { }); }

    /** {@code onApplied} runs once this update is applied and its event published (the ACK to the sender). */
    void applyRemote(String payload, Runnable onApplied) {
        List<Event> out = new ArrayList<>();
        List<Runnable> done = new ArrayList<>();
        synchronized (applyLock) {
            pendingUpdates.add(new PendingUpdate(payload.split("\\|", -1), onApplied));
            boolean progress = true;
            while (progress) {
                progress = false;
                for (java.util.Iterator<PendingUpdate> it = pendingUpdates.iterator(); it.hasNext(); ) {
                    PendingUpdate p = it.next();
                    String[] f = p.f();
                    Showtime st = catalog.showtime(f[1]);
                    if (st == null) { it.remove(); done.add(p.onApplied()); continue; }
                    if (Long.parseLong(f[2]) > st.seq.get() && pendingUpdates.size() <= 64) continue;
                    it.remove();
                    Event e = applyOne(st, f);
                    if (e != null) out.add(e);
                    done.add(p.onApplied());
                    progress = true;
                    break;
                }
            }
        }
        for (Event e : out) sink.publish(e);                    // after unlocking, like a local change
        for (Runnable r : done) r.run();                        // then ACK: the peer may now answer its client
    }

    private Event applyOne(Showtime st, String[] f) {
        long seq = Long.parseLong(f[3]);
        java.util.TreeSet<Integer> idx = new java.util.TreeSet<>();
        String[] seatRecs = f[7].equals("-") ? new String[0] : f[7].split(";");
        for (String r : seatRecs) idx.add(Integer.parseInt(r.split("/", 2)[0]));
        Seat[] locked = new Seat[idx.size()];
        int k = 0;
        for (int i : idx) locked[k++] = st.seats[i];
        for (Seat s : locked) s.lock.writeLock().lock();        // ascending order; local writers only run inside a CS
        try {
            for (String r : seatRecs) {
                String[] g = r.split("/", -1);
                Seat s = st.seats[Integer.parseInt(g[0])];
                s.restore(SeatState.valueOf(g[1]), zn(g[2]), zn(g[3]), Long.parseLong(g[4]), zn(g[5]));
            }
            if (!f[5].equals("-")) for (String r : f[5].split(";")) {
                String[] g = r.split("/", -1);
                int[] seats = parseInts(g[2]);
                Hold h = holds.get(g[0]);
                if (h == null) {
                    h = new Hold(g[0], g[1], st, seats, seatIdsOf(st, seats), Long.parseLong(g[3]),
                            Hold.Status.valueOf(g[4]), Integer.parseInt(g[6]));
                    holds.put(h.id, h);
                }
                Hold.Status status = Hold.Status.valueOf(g[4]);
                h.finish(status, Long.parseLong(g[5]));
                if (status == Hold.Status.ACTIVE) {
                    active.add(h);
                    userHolds.put(h.userKey(), h);
                } else {
                    active.remove(h);
                    userHolds.remove(h.userKey(), h);
                }
            }
            if (!f[6].equals("-")) for (String r : f[6].split(";")) {
                String[] g = r.split("/", -1);
                Booking b = bookings.get(g[0]);
                if (b == null) {
                    int[] seats = parseInts(g[3]);
                    b = new Booking(g[0], Long.parseLong(g[1]), g[2], st, seats, seatIdsOf(st, seats));
                    bookings.put(b.id, b);
                }
                b.cancelledAt = Long.parseLong(g[5]);
                b.cancelled = g[4].equals("1");
            }
            if (seq > st.seq.get()) st.seq.set(seq);
        } finally {
            for (int i = locked.length - 1; i >= 0; i--) locked[i].lock.writeLock().unlock();
        }
        if (f[4].equals("-")) return null;
        return new Event(st.id, seq, f[4].charAt(0), List.of(f[4].substring(2).split(",")));
    }

    private static String ints(int[] a) {
        StringJoiner j = new StringJoiner(".");
        for (int i : a) j.add(Integer.toString(i));
        return j.toString();
    }

    private static int[] parseInts(String s) {
        return s.isEmpty() ? new int[0] : Arrays.stream(s.split("\\.")).mapToInt(Integer::parseInt).toArray();
    }

    private static List<String> seatIdsOf(Showtime st, int[] idx) {
        List<String> out = new ArrayList<>(idx.length);
        for (int i : idx) out.add(st.seats[i].id);
        return List.copyOf(out);
    }

    private static String nz(String s) { return s == null ? "-" : s; }
    private static String zn(String s) { return s.equals("-") ? null : s; }
    private static String or(StringJoiner j) { return j.length() == 0 ? "-" : j.toString(); }

    // ---------------------------------------------------------------- reads

    /** L3 readers-writers: read locks on all seats in ascending order, copy, unlock. Lazy expiry shows as FREE. */
    public Snapshot snapshot(Showtime st) {
        Seat[] locked = lockReadAll(st, LOCK_TIMEOUT_MS);
        if (locked == null) throw new RetryException();
        try {
            long now = clock.millis();
            int n = st.seats.length;
            SeatState[] states = new SeatState[n];
            String[] owners = new String[n], holdIds = new String[n], bookingIds = new String[n];
            for (int i = 0; i < n; i++) {
                Seat s = st.seats[i];
                if (s.state() == SeatState.HELD && !s.heldAndLive(now)) { states[i] = SeatState.FREE; continue; }
                states[i] = s.state();
                owners[i] = s.owner();
                holdIds[i] = s.holdId();
                bookingIds[i] = s.bookingId();
            }
            return new Snapshot(st.id, st.seq.get(), states, owners, holdIds, bookingIds);
        } finally {
            unlockRead(locked);
        }
    }

    /** Active (not cancelled) bookings of a user, oldest first. */
    public List<Booking> bookingsOf(String user) {
        return bookings.values().stream().filter(b -> !b.cancelled && b.user.equals(user))
                .sorted(Comparator.comparingLong((Booking b) -> b.number)).toList();
    }

    public int activeHoldCount() { return active.size(); }
    public long activeBookingCount() { return bookings.values().stream().filter(b -> !b.cancelled).count(); }
    Hold holdById(String id) { return holds.get(id); }
    Booking bookingById(String id) { return bookings.get(id); }

    /** For the Watchdog: what a deadlocked thread holds and waits for (--unordered demo only). */
    public String describeWait(String threadName) { return waitTrace.get(threadName); }

    /**
     * L8 predicate check over a consistent cut (all read locks of a showtime). Returns the violations;
     * empty means: no seat has two owners, seat fields match the hold/booking tables, free+held+booked = capacity.
     */
    public List<String> checkInvariants() {
        List<String> bad = new ArrayList<>();
        for (Showtime st : catalog.showtimes()) {
            Seat[] locked = lockReadAll(st, 5_000);
            if (locked == null) { bad.add(st.id + ": could not lock all seats"); continue; }
            try {
                long now = clock.millis();
                int free = 0, held = 0, booked = 0;
                for (Seat s : st.seats) {
                    switch (s.state()) {
                        case FREE -> {
                            free++;
                            if (s.owner() != null || s.holdId() != null || s.bookingId() != null) bad.add(st.id + " " + s.id + ": FREE with owner fields");
                        }
                        case HELD -> {
                            held++;
                            Hold h = s.holdId() == null ? null : holds.get(s.holdId());
                            if (h == null) bad.add(st.id + " " + s.id + ": HELD by unknown hold " + s.holdId());
                            else if (h.status != Hold.Status.ACTIVE) bad.add(st.id + " " + s.id + ": HELD by " + h.status + " hold " + h.id);
                            else if (!h.user.equals(s.owner()) || h.showtime != st || Arrays.binarySearch(h.seats, s.index) < 0)
                                bad.add(st.id + " " + s.id + ": hold " + h.id + " does not own this seat");
                        }
                        case BOOKED -> {
                            booked++;
                            Booking b = s.bookingId() == null ? null : bookings.get(s.bookingId());
                            if (b == null) bad.add(st.id + " " + s.id + ": BOOKED by unknown booking " + s.bookingId());
                            else if (b.cancelled) bad.add(st.id + " " + s.id + ": BOOKED by cancelled " + b.id);
                            else if (!b.user.equals(s.owner()) || b.showtime != st || Arrays.binarySearch(b.seats, s.index) < 0)
                                bad.add(st.id + " " + s.id + ": booking " + b.id + " does not own this seat");
                        }
                    }
                }
                if (free + held + booked != st.capacity()) bad.add(st.id + ": free+held+booked != capacity");
                Map<Integer, String> claimed = new java.util.HashMap<>();
                for (Booking b : bookings.values()) {
                    if (b.cancelled || b.showtime != st) continue;
                    for (int i : b.seats) {
                        String prev = claimed.put(i, b.id);
                        if (prev != null) bad.add(st.id + " " + st.seats[i].id + ": in two bookings " + prev + "," + b.id);
                        if (!b.id.equals(st.seats[i].bookingId())) bad.add(st.id + " " + st.seats[i].id + ": booking " + b.id + " lost its seat");
                    }
                }
                for (Hold h : active) {
                    if (h.showtime != st || now >= h.expiresAt) continue;   // an expired hold may have been partly re-held
                    for (int i : h.seats)
                        if (!h.id.equals(st.seats[i].holdId())) bad.add(st.id + " " + st.seats[i].id + ": live hold " + h.id + " lost its seat");
                }
            } finally {
                unlockRead(locked);
            }
        }
        return bad;
    }

    // ---------------------------------------------------------------- locking

    /** Lockset-lite (L4-1b Eraser): every seat write happens under that seat's write lock. */
    private void guard(Seat s) {
        assert mode == LockMode.UNSAFE || s.lock.isWriteLockedByCurrentThread() : "lockset violated on " + s.id;
    }

    /** Write-locks the seats. Returns them in acquisition order, or null on timeout (caller answers RETRY). */
    private Seat[] lockWrite(Seat[] requested) {
        if (mode == LockMode.UNSAFE) return requested;          // DEMO --unsafe: no locking at all
        if (mode == LockMode.UNORDERED) return lockInTapOrder(requested);
        Seat[] order = sortByIndex(requested);                  // L3 resource ordering: breaks circular wait
        int got = 0;
        try {
            while (got < order.length && order[got].lock.writeLock().tryLock(LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) got++;
        } catch (InterruptedException e) {                      // timed wait also breaks hold-and-wait (L4-1)
            Thread.currentThread().interrupt();
        }
        if (got == order.length) return order;
        for (int i = got - 1; i >= 0; i--) order[i].lock.writeLock().unlock();
        return null;
    }

    /** DEMO --unordered: tap order and a blocking lock() -- opposite-order requests form a cycle (L3 swap(a,b)). */
    private Seat[] lockInTapOrder(Seat[] requested) {
        String me = Thread.currentThread().getName();
        List<String> mine = new ArrayList<>();
        for (Seat s : requested) {
            waitTrace.put(me, "holds " + (mine.isEmpty() ? "nothing" : String.join(",", mine)) + ", waits for " + s.id);
            s.lock.writeLock().lock();
            mine.add(s.id);
            Thread.yield();                                     // let the other thread grab its first seat
        }
        waitTrace.remove(me);
        return requested;
    }

    private void unlock(Seat[] locked) {
        if (mode == LockMode.UNSAFE) return;
        for (int i = locked.length - 1; i >= 0; i--) locked[i].lock.writeLock().unlock();   // reverse order
    }

    private static Seat[] lockReadAll(Showtime st, long timeoutMs) {
        Seat[] seats = st.seats;                                // already in ascending index order
        int got = 0;
        try {
            while (got < seats.length && seats[got].lock.readLock().tryLock(timeoutMs, TimeUnit.MILLISECONDS)) got++;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (got == seats.length) return seats;
        for (int i = got - 1; i >= 0; i--) seats[i].lock.readLock().unlock();
        return null;
    }

    private static void unlockRead(Seat[] seats) {
        for (int i = seats.length - 1; i >= 0; i--) {
            Lock l = seats[i].lock.readLock();
            l.unlock();
        }
    }

    private static Seat[] sortByIndex(Seat[] seats) {
        Seat[] copy = seats.clone();
        Arrays.sort(copy, Comparator.comparingInt(s -> s.index));
        return copy;
    }

    private static Seat[] seatsOf(Showtime st, int[] idx) {
        Seat[] out = new Seat[idx.length];
        for (int i = 0; i < idx.length; i++) out[i] = st.seats[idx[i]];
        return out;
    }

    private static List<String> sortIds(Showtime st, List<String> ids) {
        List<String> copy = new ArrayList<>(ids);
        copy.sort(Comparator.comparingInt(st.plan::indexOf));
        return List.copyOf(copy);
    }

    private static void log(String what, Result r) {
        if (Log.quiet) return;
        String out;
        if (r.ok()) out = "OK" + (r.id() != null ? " " + r.id() : "") + (r.seq() > 0 ? " seq=" + r.seq() : " (no change)");
        else out = r.error() + (r.seats().isEmpty() ? "" : " " + String.join(",", r.seats()));
        Log.info(what + " -> " + out);
    }
}
