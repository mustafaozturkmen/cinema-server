package edu.boun.cinema.server;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

/** Request layer without sockets: parsing, sessions, idempotency, push ordering. */
class DispatcherTest {
    MutableClock clock;
    Catalog catalog;
    EventBus bus;
    BookingService svc;
    SessionRegistry sessions;
    Dispatcher d;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(1_000_000);
        catalog = Catalog.seed(clock);
        bus = new EventBus();
        svc = new BookingService(catalog, clock, 30_000, LockMode.SORTED, bus);
        sessions = new SessionRegistry();
        d = new Dispatcher(catalog, svc, bus, sessions, new IdempotencyCache(clock));
    }

    /** Sends a line and returns its reply; EVENT lines queued before it go to {@code events}. */
    private String call(Session s, String line, List<String> events) {
        String r = d.handle(s, line);
        if (r != null) return r;
        while (true) {
            String l = take(s);
            if (l.startsWith("EVENT ")) { if (events != null) events.add(l); continue; }
            return l;
        }
    }

    private String call(Session s, String line) { return call(s, line, null); }

    private static String take(Session s) {
        try {
            assertFalse(s.outbox.isEmpty(), "expected a queued line");
            return s.outbox.take();
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private Session login(String user) {
        Session s = new Session(1024);
        assertTrue(call(s, "LOGIN l1 " + user).startsWith("OK l1 "));
        return s;
    }

    @Test
    void requiresLoginAndValidLines() {
        Session s = new Session(16);
        assertEquals("ERR r1 UNAUTHORIZED", call(s, "MOVIES r1"));
        assertEquals("ERR r1 UNAUTHORIZED", call(s, "HOLD r1 st1 A1"));
        assertEquals("ERR r1 BAD_REQUEST", call(s, "NOPE r1"));
        assertEquals("ERR - BAD_REQUEST", call(s, "hello"));
        assertEquals("ERR - BAD_REQUEST", call(s, "LOGIN bad/req alice"));
        assertEquals("ERR - BAD_REQUEST", call(s, "LOGIN " + "x".repeat(37) + " alice"));
        assertEquals("ERR r1 UNAUTHORIZED", call(s, "RESUME r1 " + UUID.randomUUID()));
        Session a = login("alice");
        assertEquals("ERR r2 BAD_REQUEST", call(a, "MOVIES r2 extra"));
        assertEquals("ERR r2 BAD_REQUEST", call(a, "HOLD r2 st1"));
        assertEquals("ERR r2 BAD_REQUEST", call(a, "HOLD r2 st1 A1,,A2"));
        assertEquals("ERR - BAD_REQUEST", call(a, "HOLD  r2 st1 A1"), "double space: empty reqId field");
        assertEquals("ERR r3 NOT_FOUND", call(a, "SHOWTIMES r3 m9"));
        assertEquals("ERR r3 NOT_FOUND", call(a, "SUBSCRIBE r3 st99"));
        assertEquals("ERR r4 NOT_FOUND", call(a, "HOLD r4 st1 Z99"));
        assertEquals("ERR r5 TOO_MANY_SEATS", call(a, "HOLD r5 st1 A1,A2,A3,A4,A5,A6,A7"));
    }

    @Test
    void catalogReplies() {
        Session a = login("alice");
        assertEquals("OK r1 m1:Northbound:Arctic%20drama:118:northbound,m2:Paper%20Moons:Animation:92:paper-moons,"
                + "m3:The%20Long%20Interval:Noir%20thriller:126:long-interval", call(a, "MOVIES r1"));
        String st = call(a, "SHOWTIMES r2 m1");
        assertTrue(st.matches("OK r2 st1:\\d+:Hall%202:88:88,st2:\\d+:Hall%202:88:88,st3:\\d+:Hall%202:88:88"), st);
        call(a, "HOLD r3 st1 A1,A2");
        assertTrue(call(a, "SHOWTIMES r4 m1").startsWith("OK r4 st1:"));
        assertTrue(call(a, "SHOWTIMES r4b m1").contains(":Hall%202:86:88,st2"), "free count drops by 2");
        assertEquals("OK r5", call(a, "MYBOOKINGS r5"), "no bookings: no payload");
    }

    /** T-36: invalid usernames; tokens are random UUIDs. */
    @Test
    void t36_usernamesAndTokens() {
        Session s = new Session(16);
        for (String bad : new String[]{"LOGIN r1 ", "LOGIN r1   ", "LOGIN r1 ab", "LOGIN r1 " + "a".repeat(21), "LOGIN r1 a b", "LOGIN r1", "LOGIN r1 al-ice"})
            assertEquals("ERR r1 BAD_REQUEST", call(s, bad), bad);
        assertNull(s.user());
        Set<String> tokens = new HashSet<>();
        for (int i = 0; i < 20; i++) {
            String tok = call(new Session(16), "LOGIN r2 user_" + i).substring("OK r2 ".length());
            assertEquals(4, UUID.fromString(tok).version(), "random (v4) UUID");
            assertTrue(tokens.add(tok));
        }
        assertTrue(call(s, "LOGIN r3 " + "a".repeat(20)).startsWith("OK r3 "));
    }

    /** T-05: the same HOLD reqId twice gives the identical reply and one hold. */
    @Test
    void t05_duplicateHold() {
        Session a = login("alice");
        String r1 = call(a, "HOLD r1 st1 E5");
        String r2 = call(a, "HOLD r1 st1 E5");
        assertTrue(r1.matches("OK r1 h\\d+ 30000"), r1);
        assertEquals(r1, r2);
        Snapshot snap = svc.snapshot(catalog.showtime("st1"));
        assertEquals(1, snap.count(SeatState.HELD));
        assertEquals(1, catalog.showtime("st1").seq());
        String r3 = call(a, "HOLD r3 st1 E6");
        assertTrue(r3.matches("ERR r3 HOLD_EXISTS h\\d+:30000:E5"), "a new reqId runs again: " + r3);
    }

    /** T-40: the same user's second phone learns the live hold from HOLD_EXISTS and can confirm it. */
    @Test
    void t40_secondPhoneConfirmsHoldFromHoldExists() {
        Session phone1 = login("alice");
        String token = call(phone1, "LOGIN l2 alice").substring(6);
        Session phone2 = new Session(64);
        assertEquals("OK r0 alice", call(phone2, "RESUME r0 " + token));
        String held = call(phone1, "HOLD r1 st1 E5,E6");
        String holdId = held.split(" ")[2];
        clock.advance(4_000);
        String r = call(phone2, "HOLD r2 st1 F1");
        assertEquals("ERR r2 HOLD_EXISTS " + holdId + ":26000:E5;E6", r);
        String confirmed = call(phone2, "CONFIRM r3 " + holdId);
        assertTrue(confirmed.matches("OK r3 b\\d+"), confirmed);
    }

    /** Reconnect race: cleanup of the old connection must not release a hold made by a connection attached after it. */
    @Test
    void disconnectCleanupKeepsHoldsFromLaterReconnect() {
        sessions.attach("alice");
        assertTrue(svc.hold("alice", "st1", List.of("A1")).ok());                // made before the disconnect
        long mark = sessions.detach("alice", svc::holdWatermark);              // last connection gone
        assertTrue(mark >= 0);
        sessions.attach("alice");                                              // phone reconnects at once ...
        assertTrue(svc.hold("alice", "st2", List.of("B1")).ok());               // ... and holds in another showtime
        assertEquals(1, svc.releaseAllHolds("alice", "disconnect", mark), "only the pre-disconnect hold goes");
        assertEquals(1, svc.activeHoldCount(), "the reconnected phone's hold survives");
    }

    /** T-06: the same CONFIRM reqId from 2 threads at once runs once; both get the same bookingId. */
    @Test
    @Timeout(30)
    void t06_concurrentDuplicateConfirm() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int iter = 0; iter < Fixtures.size(50, 200); iter++) {
                final int it = iter;
                String user = "user" + it;
                Session a = login(user), b = new Session(1024);
                String token = call(a, "LOGIN l2 " + user).substring(6);
                call(b, "RESUME l3 " + token);                   // same user, second connection
                String hold = call(a, "HOLD h" + it + " st" + (1 + it % 8) + " " + catalog.showtime("st1").plan.id(it / 8));
                String holdId = hold.split(" ")[2];
                CyclicBarrier gate = new CyclicBarrier(2);
                Future<String> fa = pool.submit(() -> { gate.await(); return call(a, "CONFIRM c" + it + " " + holdId); });
                Future<String> fb = pool.submit(() -> { gate.await(); return call(b, "CONFIRM c" + it + " " + holdId); });
                String ra = fa.get(), rb = fb.get();
                assertTrue(ra.matches("OK c" + it + " b\\d+"), ra);
                assertEquals(ra, rb);
                assertEquals("OK m" + it + " " + ra.split(" ")[2] + ":st" + (1 + it % 8) + ":" + catalog.showtime("st1").plan.id(it / 8),
                        call(a, "MYBOOKINGS m" + it));
            }
        } finally {
            pool.shutdownNow();
        }
        assertTrue(svc.checkInvariants().isEmpty());
    }

    @Test
    void subscribeSnapshotThenOrderedEvents() {
        Session a = login("alice"), b = login("bob");
        call(a, "HOLD r1 st1 A1");
        String snap = call(b, "SUBSCRIBE s1 st1");
        assertEquals("OK s1 1 " + edu.boun.cinema.protocol.Protocol.DEFAULT_PLAN + " H" + "F".repeat(87), snap);
        String mine = call(a, "SUBSCRIBE s2 st1");
        assertTrue(mine.endsWith(" M" + "F".repeat(87)), "M = held by me");
        List<String> evA = new ArrayList<>();
        String reply = call(a, "CONFIRM r2 h1", evA);
        assertTrue(reply.startsWith("OK r2 b"), reply);
        assertTrue(evA.isEmpty(), "the reply is queued before the EVENT it causes");
        assertEquals("EVENT st1 2 B A1", take(a));
        assertEquals("EVENT st1 2 B A1", take(b));
        assertTrue(call(a, "SUBSCRIBE s3 st1").endsWith(" Y" + "F".repeat(87)), "Y = booked by me");
        assertEquals("OK u1", call(b, "UNSUBSCRIBE u1 st1"));
        call(a, "HOLD r3 st1 A2");
        assertEquals("EVENT st1 3 H A2", take(a));
        assertTrue(b.outbox.isEmpty(), "unsubscribed");
    }

    @Test
    void eventBusDeliversInSeqOrder() {
        Session a = login("alice");
        bus.subscribe("stX", a, () -> 0);
        bus.publish(new Event("stX", 2, 'H', List.of("A2")));
        assertTrue(a.outbox.isEmpty(), "seq 2 is held back until seq 1 arrives");
        bus.publish(new Event("stX", 1, 'H', List.of("A1")));
        assertEquals("EVENT stX 1 H A1", take(a));
        assertEquals("EVENT stX 2 H A2", take(a));
    }

    @Test
    void outboxOverflowDropsClient() throws Exception {
        Outbox o = new Outbox(2);
        assertTrue(o.offer("a"));
        assertTrue(o.offer("b"));
        assertFalse(o.offer("c"), "offer never blocks");
        assertTrue(o.overflowed());
        assertNull(o.take(), "a dropped client gets nothing more");
        Outbox p = new Outbox(4);
        p.offer("x");
        p.close();
        assertEquals("x", p.take(), "close drains");
        assertNull(p.take());
    }

    @Test
    void disconnectReleasesOnlyAfterLastSession() {
        Session a1 = login("alice");
        String token = call(a1, "LOGIN l9 alice").substring(6);
        Session a2 = new Session(64);
        call(a2, "RESUME r1 " + token);
        call(a1, "HOLD r2 st1 A1");
        d.onDisconnect(a1);
        assertEquals(1, svc.activeHoldCount(), "alice is still online on a2");
        d.onDisconnect(a2);
        assertEquals(0, svc.activeHoldCount());
    }

    @Test
    void retryIsNotCached() {
        Session a = login("alice");
        Showtime st = catalog.showtime("st1");
        Thread blocker = new Thread(() -> {
            st.seats[0].lock.writeLock().lock();               // simulate a long critical section
            try { Thread.sleep(800); } catch (InterruptedException ignored) { }
            finally { st.seats[0].lock.writeLock().unlock(); }
        });
        blocker.start();
        try { Thread.sleep(50); } catch (InterruptedException ignored) { }
        assertEquals("ERR r1 RETRY", call(a, "HOLD r1 st1 A1"));
        try { blocker.join(); } catch (InterruptedException ignored) { }
        assertTrue(call(a, "HOLD r1 st1 A1").startsWith("OK r1 h"), "same reqId runs again after RETRY");
    }
}
