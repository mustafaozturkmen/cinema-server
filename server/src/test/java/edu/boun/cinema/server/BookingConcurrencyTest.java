package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol.Code;
import edu.boun.cinema.server.BookingService.Result;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static edu.boun.cinema.server.Fixtures.*;
import static org.junit.jupiter.api.Assertions.*;

/** Races on BookingService. Threads start together behind a latch/barrier and every race is repeated many times. */
class BookingConcurrencyTest {

    /** T-01: 2 threads behind a CyclicBarrier hold E5; 200 iterations (full: 1000), fresh showtime each. */
    @Test
    @Timeout(30)
    void t01_twoThreadsSameSeat() throws Exception {
        Catalog c = new Catalog();
        BookingService svc = new BookingService(c, new MutableClock(0), TTL, LockMode.SORTED, EventSink.NONE);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int it = 0; it < size(200, 1000); it++) {
                Showtime st = showtime(c, "t" + it);
                CyclicBarrier gate = new CyclicBarrier(2);
                Future<Result> a = pool.submit(() -> { gate.await(); return svc.hold("alice", st.id, seats("E5")); });
                Future<Result> b = pool.submit(() -> { gate.await(); return svc.hold("bob", st.id, seats("E5")); });
                Result ra = a.get(), rb = b.get();
                assertEquals(1, (ra.ok() ? 1 : 0) + (rb.ok() ? 1 : 0), "iteration " + it);
                Result loser = ra.ok() ? rb : ra;
                assertEquals(Code.SEAT_UNAVAILABLE, loser.error());
                assertEquals(List.of("E5"), loser.seats());
            }
        } finally {
            pool.shutdownNow();
        }
        assertNoViolations(svc);
    }

    /** T-02 (doc 03 4.1): N threads race HOLD+CONFIRM on one seat. Quick: 100 threads x 30 rounds; full: 200 x 100. */
    @Test
    @Timeout(60)
    void t02_sameSeatStress() throws Exception {
        final int n = size(100, 200), rounds = size(30, 100);
        Catalog c = new Catalog();
        Events events = new Events();
        BookingService svc = new BookingService(c, new MutableClock(0), TTL, LockMode.SORTED, events);
        ExecutorService pool = Executors.newFixedThreadPool(n);
        try {
            for (int round = 0; round < rounds; round++) {
                Showtime st = showtime(c, "r" + round);
                CountDownLatch ready = new CountDownLatch(n), go = new CountDownLatch(1);
                List<Future<String[]>> fs = new ArrayList<>();
                for (int i = 0; i < n; i++) {
                    String user = "u" + i;
                    fs.add(pool.submit(() -> {
                        ready.countDown();
                        go.await();                             // all fire at the same instant
                        Result h = svc.hold(user, st.id, seats("E5"));
                        if (!h.ok()) return new String[]{user, h.error().name(), null};
                        Result cf = svc.confirm(user, h.id());
                        return new String[]{user, cf.ok() ? "OK" : cf.error().name(), cf.id()};
                    }));
                }
                assertTrue(ready.await(10, TimeUnit.SECONDS));
                go.countDown();
                String winner = null;
                int unavailable = 0;
                for (Future<String[]> f : fs) {
                    String[] o = f.get(30, TimeUnit.SECONDS);   // a hang here = possible deadlock
                    if (o[1].equals("OK")) {
                        assertNull(winner, "round " + round + ": two winners " + winner + " and " + o[0]);
                        winner = o[0];
                        assertNotNull(o[2]);
                    } else {
                        assertEquals("SEAT_UNAVAILABLE", o[1], "round " + round);
                        unavailable++;
                    }
                }
                assertNotNull(winner, "round " + round + ": no winner");
                assertEquals(n - 1, unavailable);
                Snapshot s = svc.snapshot(st);
                int e5 = st.plan.indexOf("E5");
                assertEquals(SeatState.BOOKED, s.state(e5));
                assertEquals(winner, s.owner(e5));
                assertEquals(1, s.count(SeatState.BOOKED));
                assertEquals(st.capacity() - 1, s.count(SeatState.FREE), "no other seat changed");
                assertEquals(2, st.seq(), "seq went up by exactly 2 (hold + confirm)");
                assertEquals(2, events.of(st.id).size());
                for (int i = 0; i < n; i++) {
                    String u = "u" + i;
                    long mine = svc.bookingsOf(u).stream().filter(b -> b.showtimeId().equals(st.id)).count();
                    assertEquals(u.equals(winner) ? 1 : 0, mine);
                }
            }
        } finally {
            pool.shutdownNow();
        }
        assertNoViolations(svc);
    }

    /** T-03: A holds [A1..A6] while B holds [A6..A1]; must never hang. Quick: 1000 iterations in 10 s; full: 10 000 in 20 s. */
    @Test
    void t03_oppositeOrderNeverDeadlocks() {
        assertTimeoutPreemptively(Duration.ofSeconds(size(10, 20)), () -> oppositeOrder(size(1_000, 10_000)));
    }

    private void oppositeOrder(int iterations) throws Exception {
        Catalog c = new Catalog();
        BookingService svc = new BookingService(c, new MutableClock(0), TTL, LockMode.SORTED, EventSink.NONE);
        Showtime st = showtime(c, "st1");
        List<String> fwd = seats("A1", "A2", "A3", "A4", "A5", "A6");   // 6 = MAX_SEATS_PER_HOLD
        List<String> rev = new ArrayList<>(fwd);
        Collections.reverse(rev);
        CyclicBarrier start = new CyclicBarrier(2), done = new CyclicBarrier(2);
        Result[][] out = new Result[iterations][2];
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<?>> fs = new ArrayList<>();
            for (int w = 0; w < 2; w++) {
                final int who = w;
                fs.add(pool.submit(() -> {
                    String user = who == 0 ? "alice" : "bob";
                    for (int i = 0; i < iterations; i++) {
                        start.await();
                        Result r = svc.hold(user, st.id, who == 0 ? fwd : rev);
                        out[i][who] = r;
                        done.await();
                        if (who == 0) {                         // check: the loser holds 0 seats
                            Snapshot s = svc.snapshot(st);
                            assertEquals(6, s.count(SeatState.HELD));
                            Result win = out[i][0].ok() ? out[i][0] : out[i][1];
                            for (int k = 0; k < 6; k++) assertEquals(win.id(), s.holdId(k));
                        }
                        done.await();
                        if (r.ok()) svc.release(user, r.id());
                    }
                    return null;
                }));
            }
            for (Future<?> f : fs) f.get();
        } finally {
            pool.shutdownNow();
        }
        for (int i = 0; i < iterations; i++) {
            int ok = (out[i][0].ok() ? 1 : 0) + (out[i][1].ok() ? 1 : 0);
            assertEquals(1, ok, "iteration " + i);
        }
        assertEquals(0, svc.snapshot(st).count(SeatState.HELD));
        assertNoViolations(svc);
    }

    /** T-10: real clock, TTL 50 ms, sweeper every 1 ms, CONFIRM at 50 +- 5 ms. Never a mixed result. Quick: 200, full: 1000. */
    @Test
    @Timeout(60)
    void t10_confirmRacesSweeper() throws Exception {
        final int batches = size(4, 20), perBatch = 50;
        Catalog c = new Catalog();
        BookingService svc = new BookingService(c, Clock.systemUTC(), 50, LockMode.SORTED, EventSink.NONE);
        ScheduledExecutorService sweeper = Executors.newSingleThreadScheduledExecutor();
        sweeper.scheduleAtFixedRate(svc::sweepExpired, 1, 1, TimeUnit.MILLISECONDS);
        ExecutorService pool = Executors.newFixedThreadPool(perBatch);
        AtomicInteger booked = new AtomicInteger(), expired = new AtomicInteger();
        try {
            for (int b = 0; b < batches; b++) {
                Showtime st = showtime(c, "j" + b);
                List<Future<?>> fs = new ArrayList<>();
                for (int i = 0; i < perBatch; i++) {
                    String seat = st.plan.id(i), user = "u" + i;
                    fs.add(pool.submit(() -> {
                        Result h = svc.hold(user, st.id, seats(seat));
                        assertTrue(h.ok());
                        long jitterUs = 45_000 + ThreadLocalRandom.current().nextLong(10_000);
                        TimeUnit.MICROSECONDS.sleep(jitterUs);
                        Result r = svc.confirm(user, h.id());
                        SeatState now = state(svc, st, seat);
                        if (r.ok()) { booked.incrementAndGet(); assertEquals(SeatState.BOOKED, now); }
                        else { expired.incrementAndGet(); assertEquals(Code.HOLD_EXPIRED, r.error()); assertEquals(SeatState.FREE, now); }
                        return null;
                    }));
                }
                for (Future<?> f : fs) f.get();
            }
        } finally {
            sweeper.shutdownNow();
            pool.shutdownNow();
        }
        assertEquals(batches * perBatch, booked.get() + expired.get());
        assertNoViolations(svc);
        System.out.println("T-10: booked=" + booked + " expired=" + expired);
    }

    /** T-16: snapshots taken while writers do 4-seat holds/confirms show 0 or 4 seats of each hold or booking. */
    @Test
    @Timeout(30)
    void t16_snapshotsNeverShowHalfAppliedChanges() throws Exception {
        Catalog c = new Catalog();
        BookingService svc = new BookingService(c, new MutableClock(0), TTL, LockMode.SORTED, EventSink.NONE);
        Showtime st = showtime(c, "st1");
        final int writers = 8, ops = size(500, 2_000);
        List<List<String>> groups = new ArrayList<>();               // 9 groups of 4 seats in rows F..H
        for (char row = 'F'; row <= 'H'; row++)
            for (int g = 0; g < 3; g++) {
                List<String> grp = new ArrayList<>();
                for (int k = 1; k <= 4; k++) grp.add(row + Integer.toString(g * 4 + k));
                groups.add(grp);
            }
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicInteger snapshots = new AtomicInteger();
        AtomicReference<String> torn = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            while (running.get()) {
                Snapshot s = svc.snapshot(st);
                Map<String, Integer> perOwner = new HashMap<>();
                for (int i = 0; i < s.capacity(); i++) {
                    String key = s.holdId(i) != null ? s.holdId(i) : s.bookingId(i);
                    if (key != null) perOwner.merge(key, 1, Integer::sum);
                }
                perOwner.forEach((k, v) -> { if (v != 4) torn.compareAndSet(null, k + " shows " + v + " seats"); });
                snapshots.incrementAndGet();
            }
        }, "snapshot-reader");
        reader.start();
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        try {
            CountDownLatch go = new CountDownLatch(1);
            List<Future<?>> fs = new ArrayList<>();
            for (int w = 0; w < writers; w++) {
                String user = "w" + w;
                fs.add(pool.submit(() -> {
                    go.await();
                    Random rnd = new Random(user.hashCode());
                    for (int i = 0; i < ops; i++) {
                        List<String> g = new ArrayList<>(groups.get(rnd.nextInt(groups.size())));
                        Collections.shuffle(g, rnd);
                        Result h = svc.hold(user, st.id, g);
                        if (!h.ok()) continue;
                        if (rnd.nextBoolean()) {
                            svc.release(user, h.id());
                        } else {
                            Result b = svc.confirm(user, h.id());
                            svc.cancel(user, b.id());
                        }
                    }
                    return null;
                }));
            }
            go.countDown();
            for (Future<?> f : fs) f.get();
        } finally {
            running.set(false);
            reader.join();
            pool.shutdownNow();
        }
        assertNull(torn.get(), "torn snapshot: " + torn.get());
        assertTrue(snapshots.get() > 10, "reader ran");
        assertNoViolations(svc);
    }

    /** T-17: A cancels a booking while B loops HOLD on the same seats; B wins only after the cancel committed. */
    @Test
    @Timeout(30)
    void t17_cancelRacesHold() throws Exception {
        Catalog c = new Catalog();
        Events events = new Events();
        BookingService svc = new BookingService(c, new MutableClock(0), TTL, LockMode.SORTED, events);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int it = 0; it < size(100, 300); it++) {
                Showtime st = showtime(c, "x" + it);
                Result h = svc.hold("alice", st.id, seats("E1", "E2"));
                Result b = svc.confirm("alice", h.id());
                CyclicBarrier gate = new CyclicBarrier(2);
                Future<Long> bob = pool.submit(() -> {
                    gate.await();
                    for (int tries = 0; ; tries++) {
                        Result r = svc.hold("bob", st.id, seats("E2", "E1"));
                        if (r.ok()) {
                            assertTrue(svc.bookingById(b.id()).cancelled(), "hold succeeded before the cancel committed");
                            return r.seq();
                        }
                        assertEquals(Code.SEAT_UNAVAILABLE, r.error());
                        assertTrue(tries < 5_000_000, "bob never got the seats");
                    }
                });
                Future<Long> alice = pool.submit(() -> { gate.await(); return svc.cancel("alice", b.id()).seq(); });
                long cancelSeq = alice.get(), holdSeq = bob.get();
                assertTrue(cancelSeq < holdSeq, "cancel seq " + cancelSeq + " < hold seq " + holdSeq);
                Snapshot s = svc.snapshot(st);
                assertEquals(2, s.count(SeatState.HELD));
                assertEquals(0, s.count(SeatState.BOOKED));
            }
        } finally {
            pool.shutdownNow();
        }
        assertNoViolations(svc);
    }

    /**
     * T-43 (doc 03 4.2): 5x10 hall, 50 users x 500 random ops, TTL 100 ms, sweeper every 10 ms, real clock,
     * online invariant checker every 5 ms, final invariants after TTL + one sweep. Each seed printed.
     * Quick: 3 seeds x 200 ops per user; full: 10 seeds x 500.
     */
    @Test
    @Timeout(120)
    void t43_randomizedMultiUser() throws Exception {
        long base = Long.getLong("t43.seed", System.nanoTime());
        for (int run = 0; run < size(3, 10); run++) randomizedRun(base + run);
    }

    private void randomizedRun(long seed) throws Exception {
        System.out.println("T-43 seed=" + seed + "  (re-run with -Dt43.seed=" + seed + ")");
        final int users = 50, opsPerUser = size(200, 500);
        final long ttl = 100;
        ThreadMXBean mx = ManagementFactory.getThreadMXBean();
        int threadsBefore = mx.getThreadCount();
        Catalog c = new Catalog();
        Showtime st = c.addShowtime(new Showtime("st1", "m1", "Hall 1", 0, "XXXXXXXXXX/XXXXXXXXXX/XXXXXXXXXX/XXXXXXXXXX/XXXXXXXXXX"));
        BookingService svc = new BookingService(c, Clock.systemUTC(), ttl, LockMode.SORTED, EventSink.NONE);
        ScheduledExecutorService sched = Executors.newScheduledThreadPool(2);
        List<String> online = Collections.synchronizedList(new ArrayList<>());
        sched.scheduleAtFixedRate(svc::sweepExpired, 10, 10, TimeUnit.MILLISECONDS);
        sched.scheduleAtFixedRate(() -> {
            List<String> bad = svc.checkInvariants();
            if (!bad.isEmpty()) online.addAll(bad);
        }, 5, 5, TimeUnit.MILLISECONDS);

        Map<String, List<String>> ledger = new ConcurrentHashMap<>();   // bookingId -> seats, confirmed minus cancelled
        Set<String> everBooked = ConcurrentHashMap.newKeySet();
        Map<String, AtomicInteger> codes = new ConcurrentHashMap<>();
        ExecutorService pool = Executors.newFixedThreadPool(users);
        try {
            CountDownLatch go = new CountDownLatch(1);
            List<Future<?>> fs = new ArrayList<>();
            for (int u = 0; u < users; u++) {
                final int uid = u;
                fs.add(pool.submit(() -> {
                    String user = "user" + uid;
                    Random rnd = new Random(seed * 31 + uid);
                    List<String> mine = new ArrayList<>();
                    go.await();
                    for (int op = 0; op < opsPerUser; op++) {
                        double p = rnd.nextDouble();
                        if (p < 0.6) {
                            List<String> pick = new ArrayList<>(st.plan.ids());
                            Collections.shuffle(pick, rnd);              // a different order for every user
                            Result h = svc.hold(user, st.id, pick.subList(0, 1 + rnd.nextInt(4)));
                            count(codes, h);
                            if (!h.ok()) continue;
                            double q = rnd.nextDouble();
                            if (q < 0.7) {
                                Result b = svc.confirm(user, h.id());
                                count(codes, b);
                                if (b.ok()) {
                                    assertTrue(everBooked.add(b.id()), "bookingId reused: " + b.id());
                                    ledger.put(b.id(), b.seats());
                                    mine.add(b.id());
                                }
                            } else if (q < 0.9) {
                                count(codes, svc.release(user, h.id()));
                            }                                        // else abandon: let it expire
                        } else if (p < 0.8) {
                            if (mine.isEmpty()) continue;
                            String id = mine.remove(rnd.nextInt(mine.size()));
                            Result x = svc.cancel(user, id);
                            count(codes, x);
                            if (x.ok()) ledger.remove(id);
                        } else {
                            svc.snapshot(st);
                        }
                    }
                    return null;
                }));
            }
            go.countDown();
            for (Future<?> f : fs) f.get(60, TimeUnit.SECONDS);       // watchdog: a timeout fails the test
        } finally {
            pool.shutdown();
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                long[] dl = mx.findDeadlockedThreads();
                fail("HANG, deadlocked threads: " + (dl == null ? "none found" : dl.length));
            }
        }
        Thread.sleep(ttl + 30);                                    // TTL + one sweep
        svc.sweepExpired();
        sched.shutdownNow();
        assertTrue(sched.awaitTermination(5, TimeUnit.SECONDS));

        assertTrue(online.isEmpty(), "online checker: " + online.subList(0, Math.min(5, online.size())));
        assertNoViolations(svc);
        Snapshot s = svc.snapshot(st);
        assertEquals(0, s.count(SeatState.HELD), "no seat is still HELD");
        Set<String> bookedSeats = new HashSet<>();
        for (int i = 0; i < s.capacity(); i++) if (s.state(i) == SeatState.BOOKED) bookedSeats.add(st.plan.id(i));
        Set<String> ledgerSeats = new HashSet<>();
        for (List<String> seats : ledger.values())
            for (String id : seats) assertTrue(ledgerSeats.add(id), "seat " + id + " in two bookings");
        assertEquals(ledgerSeats, bookedSeats, "booked seats == union of client ledgers");
        Set<String> serverBookings = new HashSet<>();
        for (int u = 0; u < users; u++) for (Booking b : svc.bookingsOf("user" + u)) serverBookings.add(b.id());
        assertEquals(ledger.keySet(), serverBookings, "server bookings == client ledgers");
        Set<String> allowed = Set.of("OK", "SEAT_UNAVAILABLE", "HOLD_EXISTS", "HOLD_EXPIRED", "RETRY");
        for (String code : codes.keySet()) assertTrue(allowed.contains(code), "unexpected code " + code);
        assertTrue(mx.getThreadCount() <= threadsBefore + 5, "thread leak: " + mx.getThreadCount() + " vs " + threadsBefore);
        System.out.println("T-43 seed=" + seed + " ok: " + codes + " booked=" + bookedSeats.size());
    }

    private static void count(Map<String, AtomicInteger> codes, Result r) {
        codes.computeIfAbsent(r.ok() ? "OK" : r.error().name(), k -> new AtomicInteger()).incrementAndGet();
    }
}
