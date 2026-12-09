package edu.boun.cinema.clustertest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;

import static org.junit.jupiter.api.Assertions.*;

/** One test (or a few) per item of spec §4 "Observable behaviour in cluster mode". */
@Timeout(120)
class ClusterSpecTest extends ClusterTestBase {

    /** Slack on top of the spec's "--dmutex-timeout + 1 s" for process/JIT jitter on a loaded laptop. */
    static final long LATENCY_SLACK_MS = 500;

    // ---------------------------------------------------------------- §2 CLI

    @Test
    void spec2_nodeFlagWithoutPeersIsPlainSingleServer() throws Exception {
        assumeRealCluster();
        start(builder().singleNode().extra("--node", "2"));
        Client a = client(1, "alice");
        Client b = client(1, "bob");
        String h = holdId(a.call("HOLD", "st1", "A1"));
        assertEquals("SEAT_UNAVAILABLE", Client.code(b.call("HOLD", "st1", "A1")));
        assertTrue(a.call("CONFIRM", h).startsWith("OK "));
    }

    // ---------------------------------------------------------------- §4.1

    @Test
    void spec4_1_crossNodeSameSeatRaceHasOneWinner() throws Exception {
        startCluster();
        List<Client> cs = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int i = 0; i < 3; i++) cs.add(client(n, "u" + n + "x" + i));
        for (int round = 0; round < 8; round++) {
            String seat = seat(round);
            List<Callable<String>> tasks = new ArrayList<>();
            for (Client c : cs) tasks.add(() -> c.call("HOLD", "st1", seat));
            List<String> r = together(tasks);
            assertEquals(1, count(r, "OK"), "round " + round + " seat " + seat + ": exactly one OK expected, got " + r);
            for (String x : r)
                if (!x.startsWith("OK ")) assertTrue(Set.of("SEAT_UNAVAILABLE", "RETRY").contains(Client.code(x)), x);
            int w = indexOfOk(r);
            assertTrue(cs.get(w).call("CONFIRM", holdId(r.get(w))).startsWith("OK "));
        }
        Client.Snap s = assertConverged("st1");
        for (int round = 0; round < 8; round++) assertEquals('B', s.state(seat(round)));
    }

    @Test
    void spec4_1_overlappingMultiSeatHoldsAreAllOrNothing() throws Exception {
        startCluster();
        Client a = client(1, "alice");
        Client b = client(2, "bob");
        for (int round = 0; round < 10; round++) {
            String row = String.valueOf((char) ('D' + round % 5));
            int k = 1 + (round / 5) * 4;
            String s4 = row + k, s5 = row + (k + 1), s6 = row + (k + 2);
            List<String> r = together(List.of(
                    () -> a.call("HOLD", "st2", s4 + "," + s5),
                    () -> b.call("HOLD", "st2", s5 + "," + s6)));
            long ok = count(r, "OK");
            assertTrue(ok <= 1, "both overlapping holds succeeded: " + r);
            if (ok == 0) assertTrue(r.stream().anyMatch(x -> x.contains("RETRY")), "nobody won without RETRY: " + r);
            Client.Snap snap = assertConverged("st2");
            if (r.get(0).startsWith("OK ")) {
                assertEquals("HHF", "" + snap.state(s4) + snap.state(s5) + snap.state(s6));
                a.call("RELEASE", holdId(r.get(0)));
            } else if (r.get(1).startsWith("OK ")) {
                assertEquals("FHH", "" + snap.state(s4) + snap.state(s5) + snap.state(s6));
                b.call("RELEASE", holdId(r.get(1)));
            } else {
                assertEquals("FFF", "" + snap.state(s4) + snap.state(s5) + snap.state(s6));
            }
        }
    }

    // ---------------------------------------------------------------- §4.2

    @Test
    void spec4_2_sameSnapshotAndFreeSeatsOnEveryNode() throws Exception {
        startCluster();
        Client a = client(1, "alice"), b = client(2, "bob"), c = client(3, "carol");
        String ha = holdId(a.call("HOLD", "st1", "A1,A2,A3"));
        holdId(b.call("HOLD", "st1", "B1"));
        String hc = holdId(c.call("HOLD", "st4", "C5,C6"));
        assertTrue(a.call("CONFIRM", ha).startsWith("OK "));
        assertTrue(c.call("RELEASE", hc).startsWith("OK "));
        holdId(c.call("HOLD", "st1", "H12"));

        Client.Snap s1 = assertConverged("st1");
        assertEquals(4, s1.seq(), "4 changes in st1: hold, hold, confirm, hold");
        assertEquals("BBB", "" + s1.state("A1") + s1.state("A2") + s1.state("A3"));
        assertEquals('H', s1.state("B1"));
        assertEquals('H', s1.state("H12"));
        Client.Snap s4 = assertConverged("st4");
        assertEquals(2, s4.seq());
        assertEquals("F".repeat(88), s4.states());

        Map<String, Integer> free = assertFreeSeatsAgree();
        assertEquals(88 - 5, free.get("st1"));
        assertEquals(88, free.get("st4"));
    }

    // ---------------------------------------------------------------- §4.3

    @Test
    void spec4_3_eventsReachSubscribersOnEveryNodeInOrder() throws Exception {
        startCluster();
        List<Client> subs = new ArrayList<>();
        List<Long> base = new ArrayList<>();
        for (int n = 1; n <= 3; n++) {
            Client v = client(n, "viewer" + n);
            base.add(v.subscribe("st3").seq());
            subs.add(v);
        }
        Client a = client(1, "alice"), b = client(2, "bob"), c = client(3, "carol");
        String ha = holdId(a.call("HOLD", "st3", "D1,D2"));       // via S1
        String hb = holdId(b.call("HOLD", "st3", "E1"));          // via S2
        assertTrue(c.call("CONFIRM", holdId(c.call("HOLD", "st3", "F1"))).startsWith("OK "));  // via S3
        assertTrue(b.call("RELEASE", hb).startsWith("OK "));
        assertTrue(a.call("CONFIRM", ha).startsWith("OK "));
        int changes = 5;

        List<String> reference = null;
        for (int i = 0; i < 3; i++) {
            Client v = subs.get(i);
            List<String> got = new ArrayList<>();
            for (int k = 0; k < changes; k++) {
                Client.Event e = v.awaitEvent(ev -> ev.st().equals("st3"), Duration.ofSeconds(10));
                assertNotNull(e, v.label + " missed event " + (k + 1) + " of " + changes + "; got " + got);
                assertEquals(base.get(i) + k + 1, e.seq(), v.label + " seq gap/out of order; got so far " + got + " then " + e.line());
                got.add(e.line());
            }
            if (reference == null) reference = got;
            else assertEquals(reference, got, v.label + " saw different events than S1");
        }
        assertEquals('H', Client.Event.parse(reference.get(0)).state());
        assertEquals(List.of("D1", "D2"), Client.Event.parse(reference.get(0)).seats());
    }

    // ---------------------------------------------------------------- §4.4

    @Test
    void spec4_4_holdExistsIsClusterWide() throws Exception {
        startCluster();
        Client a1 = client(1, "alice");
        Client a2 = client(2, "alice");
        Client a3 = client(3, "alice");
        String h = holdId(a1.call("HOLD", "st5", "G3,G4"));
        String r2 = a2.call("HOLD", "st5", "A1");
        assertEquals("HOLD_EXISTS", Client.code(r2), r2);
        // detail <holdId>:<msLeft>:<seat>;<seat> names the hold from S1 (PROTOCOL.md)
        String[] d = r2.split(" ")[3].split(":");
        assertEquals(h, d[0]);
        assertTrue(Long.parseLong(d[1]) > 0 && Long.parseLong(d[1]) <= 30_000, r2);
        assertEquals("G3;G4", d[2]);
        assertEquals("HOLD_EXISTS", Client.code(a3.call("HOLD", "st5", "B2")));
        // a different showtime is not affected
        assertTrue(a2.call("HOLD", "st6", "A1").startsWith("OK "));
        // after a RELEASE (from S3) alice can hold again via S2
        assertTrue(a3.call("RELEASE", h).startsWith("OK "));
        assertTrue(a2.call("HOLD", "st5", "A1").startsWith("OK "));
    }

    // ---------------------------------------------------------------- §4.5

    @Test
    void spec4_5_confirmAndReleaseFromAnotherNode() throws Exception {
        startCluster();
        Client a1 = client(1, "alice"), a2 = client(2, "alice"), a3 = client(3, "alice");
        Client bob2 = client(2, "bob");
        String h = holdId(a1.call("HOLD", "st1", "C1,C2"));
        assertEquals("NOT_OWNER", Client.code(bob2.call("CONFIRM", h)));
        assertEquals("NOT_OWNER", Client.code(bob2.call("RELEASE", h)));
        String bk = a2.call("CONFIRM", h);
        assertTrue(bk.startsWith("OK "), bk);
        Client.Snap s = assertConverged("st1");
        assertEquals("BB", "" + s.state("C1") + s.state("C2"));
        assertEquals("NOT_FOUND", Client.code(a3.call("CONFIRM", h)), "already confirmed via S2");

        String h2 = holdId(a2.call("HOLD", "st1", "C3"));
        assertTrue(a3.call("RELEASE", h2).startsWith("OK "));
        assertEquals('F', assertConverged("st1").state("C3"));
        Client.Snap own = a1.subscribe("st1");
        assertEquals("YY", "" + own.state("C1") + own.state("C2"), "own booking made via another node shows as Y");
    }

    @Test
    void spec4_5_myBookingsAndCancelFromAnyNode() throws Exception {
        startCluster();
        Client a1 = client(1, "alice"), a2 = client(2, "alice"), a3 = client(3, "alice");
        Client bob3 = client(3, "bob");
        String b1 = a1.call("CONFIRM", holdId(a1.call("HOLD", "st1", "D1"))).split(" ")[2];
        String b2 = a2.call("CONFIRM", holdId(a2.call("HOLD", "st2", "D2"))).split(" ")[2];
        String b3 = a3.call("CONFIRM", holdId(a3.call("HOLD", "st3", "D3"))).split(" ")[2];
        assertEquals(3, Set.of(b1, b2, b3).size(), "bookingIds unique across nodes");
        Set<String> expected = Set.of(b1 + ":st1:D1", b2 + ":st2:D2", b3 + ":st3:D3");
        for (Client c : List.of(a1, a2, a3)) {
            await(Duration.ofSeconds(5), () -> new HashSet<>(c.myBookings()).equals(expected),
                    c.label + " MYBOOKINGS should list all 3 bookings, has " + c.myBookings());
        }
        assertEquals("NOT_OWNER", Client.code(bob3.call("CANCEL", b1)));
        assertTrue(a3.call("CANCEL", b1).startsWith("OK "), "cancel via S3 of a booking made via S1");
        assertEquals('F', assertConverged("st1").state("D1"));
        for (Client c : List.of(a1, a2, a3))
            await(Duration.ofSeconds(5), () -> c.myBookings().size() == 2, c.label + " still lists the cancelled booking");
        assertEquals("NOT_FOUND", Client.code(a2.call("CANCEL", b1)));
    }

    @Test
    void spec4_5_holdAndBookingIdsUniqueAcrossNodes() throws Exception {
        startCluster();
        List<Callable<String>> tasks = new ArrayList<>();
        List<Client> cs = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int i = 0; i < 6; i++) cs.add(client(n, "id" + n + "x" + i));
        for (int i = 0; i < cs.size(); i++) {
            Client c = cs.get(i);
            String st = "st" + (1 + i % 3), seat = seat(i);
            tasks.add(() -> {
                String r;
                do { r = c.call("HOLD", st, seat); } while (r.contains("RETRY"));
                String bk;
                do { bk = c.call("CONFIRM", holdId(r)); } while (bk.contains("RETRY"));
                return holdId(r) + " " + bk;
            });
        }
        List<String> r = together(tasks);
        Set<String> holds = new HashSet<>(), books = new HashSet<>();
        for (String x : r) {
            String[] f = x.split(" ");
            assertTrue(f[1].equals("OK"), x);
            holds.add(f[0]);
            books.add(f[3]);
        }
        assertEquals(cs.size(), holds.size(), "duplicate holdIds: " + r);
        assertEquals(cs.size(), books.size(), "duplicate bookingIds: " + r);
    }

    // ---------------------------------------------------------------- §4.6

    @Test
    void spec4_6_expiryFreesSeatsOnEveryNode() throws Exception {
        start(builder().holdTtl(2));
        List<Client> subs = new ArrayList<>();
        for (int n = 1; n <= 3; n++) {
            Client v = client(n, "viewer" + n);
            v.subscribe("st4");
            subs.add(v);
        }
        Client a = client(2, "alice");
        long t0 = System.nanoTime();
        String h = holdId(a.call("HOLD", "st4", "E5,E6"));
        for (Client v : subs) {
            long left = Duration.ofSeconds(2 + 3).toNanos() - (System.nanoTime() - t0);
            Client.Event e = v.awaitEvent(ev -> ev.state() == 'F', Duration.ofNanos(Math.max(left, 1)));
            assertNotNull(e, v.label + " got no EVENT F within TTL + 3 s");
            assertTrue(e.seats().containsAll(List.of("E5", "E6")), e.line());
        }
        Client.Snap s = assertConverged("st4");
        assertEquals("FF", "" + s.state("E5") + s.state("E6"));
        assertEquals("HOLD_EXPIRED", Client.code(client(3, "alice").call("CONFIRM", h)));
        // after expiry another user can take the seats via a third node
        assertTrue(client(1, "bob").call("HOLD", "st4", "E5,E6").startsWith("OK "));
    }

    @Test
    void spec4_6_confirmAfterExpiryOnOtherNodeIsHoldExpired() throws Exception {
        start(builder().holdTtl(1));
        Client a1 = client(1, "alice"), a3 = client(3, "alice");
        String h = holdId(a1.call("HOLD", "st2", "A7"));
        Thread.sleep(1_500);
        assertEquals("HOLD_EXPIRED", Client.code(a3.call("CONFIRM", h)));
        assertEquals('F', assertConverged("st2").state("A7"));
    }

    // ---------------------------------------------------------------- §4.7

    @Test
    void spec4_7_disconnectReleasesOnlyHoldsMadeViaThatNode() throws Exception {
        assumeRealCluster();
        startCluster();
        Client a1 = client(1, "alice");
        Client a2 = client(2, "alice");
        holdId(a1.call("HOLD", "st1", "E1,E2"));
        String h2 = holdId(a2.call("HOLD", "st2", "E1,E2"));
        Client v3 = client(3, "viewer");
        v3.subscribe("st1");
        a1.close();                                   // alice's last (only) connection on S1
        assertNotNull(v3.awaitEvent(e -> e.state() == 'F' && e.seats().contains("E1"), Duration.ofSeconds(8)),
                "S3 subscriber should see the S1 hold released after the disconnect");
        Client.Snap s1 = assertConverged("st1");
        assertEquals("FF", "" + s1.state("E1") + s1.state("E2"));
        Thread.sleep(1_000);
        Client.Snap s2 = assertConverged("st2");
        assertEquals("HH", "" + s2.state("E1") + s2.state("E2"), "the hold made via S2 must survive");
        assertTrue(a2.call("CONFIRM", h2).startsWith("OK "));
    }

    // ---------------------------------------------------------------- §4.8

    @Test
    void spec4_8_tokensAreNodeLocal() throws Exception {
        assumeRealCluster();
        startCluster();
        String token = client(1, "alice").login("alice");
        Client other = raw(2);
        assertEquals("UNAUTHORIZED", Client.code(other.call("RESUME", token)));
        assertEquals("UNAUTHORIZED", Client.code(other.call("MOVIES")), "still not logged in");
        Client same = raw(1);
        String r = same.call("RESUME", token);
        assertEquals("alice", r.split(" ")[2], r);
    }

    // ---------------------------------------------------------------- §4.9

    @Test
    void spec4_9_readsAnswerFromLocalCopyWhilePeerDown() throws Exception {
        assumeRealCluster();
        start(builder().dmutexTimeout(5));
        Client a = client(1, "alice");
        String bk = a.call("CONFIRM", holdId(a.call("HOLD", "st1", "A1")));
        assertTrue(bk.startsWith("OK "));
        cluster.node(3).kill();
        Client w = client(1, "writer");
        var pendingWrite = pool.submit(() -> w.call("HOLD", "st1", "A2"));   // blocks on the cluster lock
        Thread.sleep(300);
        for (int n = 1; n <= 2; n++) {
            Client r = client(n, "reader" + n);
            for (String[] q : List.of(new String[]{"MOVIES"}, new String[]{"SHOWTIMES", "m1"},
                    new String[]{"SUBSCRIBE", "st1"}, new String[]{"MYBOOKINGS"})) {
                long t = System.nanoTime();
                String rep = r.call(q[0], q.length > 1 ? new String[]{q[1]} : new String[0]);
                long ms = (System.nanoTime() - t) / 1_000_000;
                assertTrue(rep.startsWith("OK "), "S" + n + " " + q[0] + " -> " + rep);
                assertTrue(ms < 1_000, "S" + n + " " + q[0] + " took " + ms + " ms with a peer down");
            }
        }
        assertEquals(List.of(bk.split(" ")[2] + ":st1:A1"), client(2, "alice").myBookings());
        assertEquals("RETRY", Client.code(pendingWrite.get()));
    }

    // ---------------------------------------------------------------- §4.10

    @Test
    void spec4_10_writesReturnRetryWhenANodeIsDown() throws Exception {
        assumeRealCluster();
        int timeout = 3;
        start(builder().dmutexTimeout(timeout));
        Client a = client(1, "alice");
        String h = holdId(a.call("HOLD", "st1", "B5"));
        cluster.node(3).kill();
        for (int n = 1; n <= 2; n++) {
            Client c = client(n, "bob" + n);
            assertRetryInTime(c, timeout, "HOLD", "st1", "B6");
        }
        assertRetryInTime(client(2, "alice"), timeout, "CONFIRM", h);
        // nothing changed: the hold is still there, B6 still free
        Client.Snap s = assertConverged("st1");
        assertEquals('H', s.state("B5"));
        assertEquals('F', s.state("B6"));
    }

    // ---------------------------------------------------------------- §4.11

    @Test
    void spec4_11_staggeredStartupEventuallyWritable() throws Exception {
        assumeRealCluster();
        int timeout = 2;
        start(builder().dontStart().dmutexTimeout(timeout));
        cluster.node(3).start();
        Thread.sleep(1_000);
        cluster.node(1).start();
        Thread.sleep(1_000);
        // S2 is still missing: writes behave as with a node down
        assertRetryInTime(client(1, "early"), timeout, "HOLD", "st1", "A1");
        cluster.node(2).start();
        cluster.awaitWritable(Duration.ofSeconds(30));
        List<Client> cs = List.of(client(1, "stag1"), client(2, "stag2"), client(3, "stag3"));
        List<Callable<String>> t = new ArrayList<>();
        for (Client c : cs) t.add(() -> c.call("HOLD", "st1", "A1"));
        List<String> r = together(t);
        assertEquals(1, count(r, "OK"), r.toString());
        assertEquals('H', assertConverged("st1").state("A1"));
    }

    // ---------------------------------------------------------------- helpers

    private void assertRetryInTime(Client c, int timeoutS, String cmd, String... args) throws Exception {
        long t = System.nanoTime();
        String r = c.call(cmd, args);
        long ms = (System.nanoTime() - t) / 1_000_000;
        assertEquals("RETRY", Client.code(r), c.label + " " + cmd + " -> " + r);
        assertTrue(ms <= timeoutS * 1000L + 1000 + LATENCY_SLACK_MS,
                c.label + " " + cmd + " took " + ms + " ms; spec: within --dmutex-timeout (" + timeoutS + " s) + 1 s");
    }

    static int indexOfOk(List<String> r) {
        for (int i = 0; i < r.size(); i++) if (r.get(i).startsWith("OK ")) return i;
        return -1;
    }
}
