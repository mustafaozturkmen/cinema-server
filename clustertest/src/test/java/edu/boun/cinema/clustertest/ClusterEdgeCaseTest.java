package edu.boun.cinema.clustertest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/** Adversarial cases for distributed locking and replication (black box, from docs/07-c2-spec.md). */
@Timeout(180)
class ClusterEdgeCaseTest extends ClusterTestBase {

    // ------------------------------------------------------------ locking

    /**
     * One request per node released by a barrier, repeated: timestamps are often equal, so only the node-id
     * tie-break decides. A wrong tie-break (both defer, or both enter) shows up as RETRY for everyone
     * (deadlock until timeout) or two OKs.
     */
    @Test
    void simultaneousRequestsTieBreakWithoutDeadlock() throws Exception {
        int timeout = 5;
        start(builder().dmutexTimeout(timeout));
        List<Client> cs = List.of(client(1, "tie1"), client(2, "tie2"), client(3, "tie3"));
        for (int round = 0; round < 20; round++) {
            String seat = seat(round);
            List<Callable<long[]>> tasks = new ArrayList<>();
            List<String> replies = new CopyOnWriteArrayList<>(Collections.nCopies(3, ""));
            for (int i = 0; i < 3; i++) {
                int k = i;
                tasks.add(() -> {
                    long t = System.nanoTime();
                    replies.set(k, cs.get(k).call("HOLD", "st1", seat));
                    return new long[]{(System.nanoTime() - t) / 1_000_000};
                });
            }
            List<long[]> ms = together(tasks);
            assertEquals(1, count(replies, "OK"), "round " + round + ": " + replies);
            assertEquals(0, count(replies, "RETRY"), "round " + round + ": RETRY with all nodes up = lock starvation/deadlock: " + replies);
            for (long[] m : ms) assertTrue(m[0] < timeout * 1000L, "round " + round + " took " + m[0] + " ms");
            int w = ClusterSpecTest.indexOfOk(replies);
            assertTrue(cs.get(w).call("CONFIRM", holdId(replies.get(w))).startsWith("OK "));
        }
        assertConverged("st1");
    }

    /** 5 clients on each of 3 nodes race for one seat, 25 rounds: exactly one winner each round, copies identical. */
    @Test
    void manyClientsAllNodesManyRounds() throws Exception {
        startCluster();
        List<Client> cs = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int i = 0; i < 5; i++) cs.add(client(n, "m" + n + "x" + i));
        int rounds = 25;
        Set<String> won = new HashSet<>();
        for (int round = 0; round < rounds; round++) {
            String seat = seat(round * 3);
            List<Callable<String>> tasks = new ArrayList<>();
            for (Client c : cs) tasks.add(() -> c.call("HOLD", "st2", seat));
            List<String> r = together(tasks);
            assertEquals(1, count(r, "OK"), "round " + round + " seat " + seat + ": " + r);
            int w = ClusterSpecTest.indexOfOk(r);
            String bk = cs.get(w).call("CONFIRM", holdId(r.get(w)));
            assertTrue(bk.startsWith("OK "), bk);
            won.add(seat);
        }
        Client.Snap s = assertConverged("st2");
        long booked = s.states().chars().filter(ch -> ch == 'B').count();
        assertEquals(rounds, booked, "booked seats = rounds; states " + s.states());
        for (String seat : won) assertEquals('B', s.state(seat));
        assertEquals(2L * rounds, s.seq(), "one HOLD + one CONFIRM per round");
        assertFreeSeatsAgree();
    }

    /** Other cluster sizes: 2 nodes (one peer) and 5 nodes, same-seat race and convergence. */
    @Test
    void twoNodeCluster() throws Exception { raceOnClusterOf(2); }

    @Test
    void fiveNodeCluster() throws Exception { raceOnClusterOf(5); }

    private void raceOnClusterOf(int n) throws Exception {
        start(builder().nodes(n));
        List<Client> cs = new ArrayList<>();
        for (int i = 1; i <= n; i++) for (int j = 0; j < 2; j++) cs.add(client(i, "n" + n + "c" + i + "x" + j));
        for (int round = 0; round < 10; round++) {
            String seat = seat(round);
            List<Callable<String>> t = new ArrayList<>();
            for (Client c : cs) t.add(() -> c.call("HOLD", "st7", seat));
            List<String> r = together(t);
            assertEquals(1, count(r, "OK"), n + " nodes, round " + round + ": " + r);
            int w = ClusterSpecTest.indexOfOk(r);
            assertTrue(cs.get(w).call("CONFIRM", holdId(r.get(w))).startsWith("OK "));
        }
        Client.Snap s = assertConverged("st7");
        assertEquals(10, s.states().chars().filter(ch -> ch == 'B').count());
        assertFreeSeatsAgree();
    }

    /** A ring of overlapping pairs on 3 nodes: winners must be pairwise disjoint and all-or-nothing. */
    @Test
    void overlappingMultiSeatRingAcrossThreeNodes() throws Exception {
        startCluster();
        List<Client> cs = List.of(client(1, "ring1"), client(2, "ring2"), client(3, "ring3"));
        for (int round = 0; round < 15; round++) {
            String row = String.valueOf((char) ('D' + round % 5));
            int k = 1 + (round / 5) * 4;
            List<List<String>> want = List.of(List.of(row + k, row + (k + 1)), List.of(row + (k + 1), row + (k + 2)),
                    List.of(row + (k + 2), row + (k + 3)));
            List<Callable<String>> tasks = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                int j = i;
                tasks.add(() -> cs.get(j).call("HOLD", "st3", String.join(",", want.get(j))));
            }
            List<String> r = together(tasks);
            Set<String> held = new HashSet<>();
            for (int i = 0; i < 3; i++)
                if (r.get(i).startsWith("OK "))
                    for (String seat : want.get(i)) assertTrue(held.add(seat), "seat " + seat + " won twice: " + r);
            assertTrue(count(r, "OK") >= 1 || r.stream().anyMatch(x -> x.contains("RETRY")), "nobody won: " + r);
            Client.Snap s = assertConverged("st3");
            for (int i = 0; i < 4; i++) {
                String seat = row + (k + i);
                assertEquals(held.contains(seat) ? 'H' : 'F', s.state(seat), "round " + round + " seat " + seat + " " + r);
            }
            for (int i = 0; i < 3; i++) if (r.get(i).startsWith("OK ")) cs.get(i).call("RELEASE", holdId(r.get(i)));
        }
    }

    /** The same user on all three nodes holding different seats of one showtime at once: at most one live hold. */
    @Test
    void sameUserOnThreeNodesAtOnce() throws Exception {
        startCluster();
        List<Client> cs = List.of(client(1, "dana"), client(2, "dana"), client(3, "dana"));
        for (int round = 0; round < 15; round++) {
            List<String> seats = List.of(seat(round * 3), seat(round * 3 + 1), seat(round * 3 + 2));
            List<Callable<String>> tasks = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                int j = i;
                tasks.add(() -> cs.get(j).call("HOLD", "st4", seats.get(j)));
            }
            List<String> r = together(tasks);
            assertTrue(count(r, "OK") <= 1, "round " + round + ": two live holds for one user: " + r);
            for (String x : r)
                if (!x.startsWith("OK ")) assertTrue(Set.of("HOLD_EXISTS", "RETRY").contains(Client.code(x)), x);
            Client.Snap s = assertConverged("st4");
            int w = ClusterSpecTest.indexOfOk(r);
            for (int i = 0; i < 3; i++) assertEquals(i == w ? 'H' : 'F', s.state(seats.get(i)), r.toString());
            if (w >= 0) assertTrue(cs.get((w + 1) % 3).call("RELEASE", holdId(r.get(w))).startsWith("OK "));
        }
    }

    /** After a write is acknowledged on one node, any later write on another node must see it (UPDATE before OK). */
    @Test
    void acknowledgedWriteIsVisibleToNextWriterOnAnotherNode() throws Exception {
        startCluster();
        Client[] a = {client(1, "ann"), client(2, "ann"), client(3, "ann")};
        Client[] b = {client(1, "ben"), client(2, "ben"), client(3, "ben")};
        for (int i = 0; i < 30; i++) {
            String seat = seat(i);
            Client ah = a[i % 3], bh = b[(i + 1) % 3];
            String h = holdId(ah.call("HOLD", "st5", seat));
            String r = bh.call("HOLD", "st5", seat);
            assertEquals("SEAT_UNAVAILABLE", Client.code(r), "ben on " + bh.label + " right after ann's hold on " + ah.label + ": " + r);
            assertTrue(a[(i + 2) % 3].call("RELEASE", h).startsWith("OK "));
            String r2 = bh.call("HOLD", "st5", seat);
            assertTrue(r2.startsWith("OK "), "ben on " + bh.label + " right after the RELEASE: " + r2);
            assertTrue(b[i % 3].call("RELEASE", holdId(r2)).startsWith("OK "));
        }
        assertEquals("F".repeat(88), assertConverged("st5").states());
    }

    // ------------------------------------------------------------ holds, bookings, expiry

    /** CONFIRM via S2 of a hold made via S1, sent around the moment it expires: all nodes agree on the outcome. */
    @Test
    void confirmRacingExpiryOfHoldFromOtherNode() throws Exception {
        start(builder().holdTtl(2));
        long[] offsets = {1_700, 1_850, 1_950, 2_000, 2_050, 2_150, 2_300};
        for (int i = 0; i < offsets.length; i++) {
            String user = "exp" + i, seat = seat(10 + i);
            Client c1 = client(1, user), c2 = client(2, user);
            long t0 = System.nanoTime();
            String h = holdId(c1.call("HOLD", "st6", seat));
            long sleep = offsets[i] - (System.nanoTime() - t0) / 1_000_000;
            if (sleep > 0) Thread.sleep(sleep);
            String r = c2.call("CONFIRM", h);
            assertTrue(r.startsWith("OK ") || Client.code(r).equals("HOLD_EXPIRED"), "offset " + offsets[i] + ": " + r);
            Thread.sleep(2_500);                            // let any sweeper run
            Client.Snap s = assertConverged("st6");
            assertEquals(r.startsWith("OK ") ? 'B' : 'F', s.state(seat), "offset " + offsets[i] + " reply " + r);
            List<String> mine = client(3, user).myBookings();
            assertEquals(r.startsWith("OK ") ? 1 : 0, mine.size(), "MYBOOKINGS via S3: " + mine + " after " + r);
        }
    }

    /** Book via S1, CANCEL via S2, rebook the same seats by someone else via S3. */
    @Test
    void cancelOnOtherNodeThenRebook() throws Exception {
        startCluster();
        Client a1 = client(1, "amy"), a2 = client(2, "amy"), c3 = client(3, "cem");
        String bk = a1.call("CONFIRM", holdId(a1.call("HOLD", "st7", "F1,F2,F3")));
        String b = bk.split(" ")[2];
        assertEquals("SEAT_UNAVAILABLE", Client.code(c3.call("HOLD", "st7", "F2")));
        assertTrue(a2.call("CANCEL", b).startsWith("OK "));
        String r = c3.call("HOLD", "st7", "F1,F2,F3");
        assertTrue(r.startsWith("OK "), "rebook via S3 right after cancel via S2: " + r);
        assertTrue(c3.call("CONFIRM", holdId(r)).startsWith("OK "));
        assertEquals("NOT_FOUND", Client.code(a1.call("CANCEL", b)), "second cancel via S1");
        Client.Snap s = assertConverged("st7");
        assertEquals("BBB", "" + s.state("F1") + s.state("F2") + s.state("F3"));
        assertEquals(List.of(), client(3, "amy").myBookings());
    }

    /**
     * Idempotent retries after reconnecting to a different node (the app's failover). The spec does not say the
     * reply cache is replicated, so either the cached reply or the natural "already done" error is accepted,
     * but never a second hold or booking.
     */
    @Test
    void retrySameReqIdOnAnotherNodeDoesNotDoubleBook() throws Exception {
        startCluster();
        Client a1 = client(1, "rita");
        String holdReq = Client.newReqId();
        String r1 = a1.callWithId(holdReq, "HOLD", "st1", "G1,G2");
        String h = holdId(r1);
        // the app lost the reply and fails over to S2 (a1 stays open so disconnect cleanup does not interfere)
        Client a2 = client(2, "rita");
        String r2 = a2.callWithId(holdReq, "HOLD", "st1", "G1,G2");
        assertTrue(r2.startsWith("OK " + holdReq + " " + h + " ") || Client.code(r2).equals("HOLD_EXISTS"),
                "retry of HOLD on S2 must give the cached OK or HOLD_EXISTS, got: " + r2);
        if (Client.code(r2).equals("HOLD_EXISTS") && r2.split(" ").length > 3)
            assertTrue(r2.contains(" " + h + ":"), "HOLD_EXISTS should name the original hold: " + r2);
        Client.Snap s = assertConverged("st1");
        assertEquals(2, s.states().chars().filter(ch -> ch == 'H').count(), "G1,G2 held exactly once: " + s.states());
        String confReq = Client.newReqId();
        String c1 = a2.callWithId(confReq, "CONFIRM", h);
        assertTrue(c1.startsWith("OK "), c1);
        Client a3 = client(3, "rita");
        String c2 = a3.callWithId(confReq, "CONFIRM", h);
        assertTrue(c2.equals(c1) || Client.code(c2).equals("NOT_FOUND"), "retry of CONFIRM on S3: " + c2);
        assertEquals(1, a3.myBookings().size(), "exactly one booking: " + a3.myBookings());
        String b = c1.split(" ")[2];
        String cancelReq = Client.newReqId();
        assertTrue(a3.callWithId(cancelReq, "CANCEL", b).startsWith("OK "));
        String x = client(1, "rita").callWithId(cancelReq, "CANCEL", b);
        assertTrue(x.startsWith("OK ") || Client.code(x).equals("NOT_FOUND"), "retry of CANCEL on S1: " + x);
        Client.Snap s2 = assertConverged("st1");
        assertEquals("FF", "" + s2.state("G1") + s2.state("G2"));
    }

    /** A guessed holdId from another node's user: NOT_OWNER everywhere, and nothing changes. */
    @Test
    void foreignHoldAndBookingRejectedOnEveryNode() throws Exception {
        startCluster();
        Client o = client(1, "owner");
        String h = holdId(o.call("HOLD", "st2", "B3"));
        for (int n = 1; n <= 3; n++) {
            Client t = client(n, "thief" + n);
            assertEquals("NOT_OWNER", Client.code(t.call("CONFIRM", h)));
            assertEquals("NOT_OWNER", Client.code(t.call("RELEASE", h)));
        }
        String b = o.call("CONFIRM", h).split(" ")[2];
        for (int n = 1; n <= 3; n++) assertEquals("NOT_OWNER", Client.code(client(n, "thief" + n + "b").call("CANCEL", b)));
        assertEquals('B', assertConverged("st2").state("B3"));
    }

    /** Own holds/bookings made via another node show as M / Y in that user's snapshot on every node. */
    @Test
    void ownStateVisibleAsMineOnOtherNodes() throws Exception {
        startCluster();
        Client a1 = client(1, "mia");
        String h = holdId(a1.call("HOLD", "st3", "H1,H2"));
        Client a2 = client(2, "mia");
        await(Duration.ofSeconds(5), () -> a2.peek("st3").state("H1") == 'M', "S2 shows mia's hold as M");
        assertEquals('H', client(2, "other").peek("st3").state("H1"));
        assertTrue(a2.call("CONFIRM", h).startsWith("OK "));
        Client a3 = client(3, "mia");
        await(Duration.ofSeconds(5), () -> a3.peek("st3").state("H2") == 'Y', "S3 shows mia's booking as Y");
    }

    /** Validation errors are the same on every node (they need no lock, and nothing changes). */
    @Test
    void validationErrorsIdenticalOnEveryNode() throws Exception {
        startCluster();
        for (int n = 1; n <= 3; n++) {
            Client c = client(n, "val" + n);
            assertEquals("TOO_MANY_SEATS", Client.code(c.call("HOLD", "st1", "A1,A2,A3,A4,A5,A6,A7")));
            assertEquals("NOT_FOUND", Client.code(c.call("HOLD", "st1", "Z9")));
            assertEquals("NOT_FOUND", Client.code(c.call("HOLD", "st99", "A1")));
            assertEquals("BAD_REQUEST", Client.code(c.call("HOLD", "st1", "A1,A1")));
            assertEquals("NOT_FOUND", Client.code(c.call("CONFIRM", "h999999")));
            assertEquals("NOT_FOUND", Client.code(c.call("CANCEL", "b999999")));
        }
        assertEquals(0, assertConverged("st1").seq(), "rejected requests must not bump seq");
    }

    /** SEAT_UNAVAILABLE names exactly the seats blocked by holds/bookings made via other nodes, in plan order. */
    @Test
    void seatUnavailableDetailNamesSeatsFromOtherNodes() throws Exception {
        startCluster();
        Client b = client(1, "bob"), d = client(2, "dan"), c = client(3, "carol");
        holdId(b.call("HOLD", "st6", "D4,D2"));
        String bk = d.call("CONFIRM", holdId(d.call("HOLD", "st6", "D6")));
        assertTrue(bk.startsWith("OK "), bk);
        String r = c.call("HOLD", "st6", "D6,D1,D2,D3,D4");
        assertTrue(r.matches("ERR \\S+ SEAT_UNAVAILABLE D2,D4,D6"), r);
        Client.Snap s = assertConverged("st6");
        assertEquals("FHFHFB", "" + s.state("D1") + s.state("D2") + s.state("D3") + s.state("D4") + s.state("D5") + s.state("D6"));
    }

    /**
     * Read-your-writes across nodes, no sleeps: once a client has an OK from node A, the very next request on node B
     * must see the change (writes and reads alike). 300 iterations over all ordered node pairs.
     */
    @Test
    void readYourWritesAcrossNodesImmediately() throws Exception {
        startCluster();
        Client[] u = {null, client(1, "ryw_user"), client(2, "ryw_user"), client(3, "ryw_user")};
        Client[] v = {null, client(1, "ryw_view1"), client(2, "ryw_view2"), client(3, "ryw_view3")};
        int[][] pairs = {{1, 2}, {2, 3}, {3, 1}, {1, 3}, {3, 2}, {2, 1}};
        for (int i = 0; i < 300; i++) {
            int a = pairs[i % 6][0], b = pairs[i % 6][1];
            String seat = seat(i), other = seat(i + 44), it = "iter " + i + " S" + a + "->S" + b + ": ";

            String h = holdId(u[a].call("HOLD", "st1", seat));                       // HOLD on A
            String r = u[b].call("HOLD", "st1", other);                              // -> HOLD same showtime on B
            assertEquals("HOLD_EXISTS", Client.code(r), it + "HOLD on B after HOLD on A: " + r);
            char st = v[b].peek("st1").state(seat);                                  // -> SUBSCRIBE on B
            assertNotEquals('F', st, it + "SUBSCRIBE on B shows " + seat + " free right after HOLD OK on A");
            String bk = u[b].call("CONFIRM", h);                                     // -> CONFIRM on B
            assertTrue(bk.startsWith("OK "), it + "CONFIRM on B of a hold made on A: " + bk);
            String booking = bk.split(" ")[2];

            String item = booking + ":st1:" + seat;                                  // CONFIRM on B -> MYBOOKINGS on A
            assertTrue(u[a].myBookings().contains(item), it + "MYBOOKINGS on S" + a + " lacks " + item + " confirmed on S" + b);
            String c = u[a].call("CANCEL", booking);                                 // CONFIRM on B -> CANCEL on A
            assertTrue(c.startsWith("OK "), it + "CANCEL on S" + a + " of a booking confirmed on S" + b + ": " + c);
            assertEquals('F', v[b].peek("st1").state(seat), it + "SUBSCRIBE on S" + b + " right after CANCEL OK on S" + a);

            String bk2 = u[a].call("CONFIRM", holdId(u[a].call("HOLD", "st2", seat)));   // CONFIRM on A
            assertTrue(bk2.startsWith("OK "), it + bk2);
            String b2 = bk2.split(" ")[2];
            assertTrue(u[b].myBookings().contains(b2 + ":st2:" + seat), it + "MYBOOKINGS on B lacks " + b2 + " confirmed on A");
            String c2 = u[b].call("CANCEL", b2);                                     // -> CANCEL on B
            assertTrue(c2.startsWith("OK "), it + "CANCEL on B of a booking confirmed on A: " + c2);

            String h3 = holdId(u[a].call("HOLD", "st3", seat));                     // HOLD on A
            String rel = u[b].call("RELEASE", h3);                                   // -> RELEASE on B
            assertTrue(rel.startsWith("OK "), it + "RELEASE on B of a hold made on A: " + rel);
            String again = u[a].call("HOLD", "st3", seat);                           // RELEASE on B -> HOLD on A
            assertTrue(again.startsWith("OK "), it + "HOLD on A right after RELEASE OK on B: " + again);
            assertTrue(u[b].call("RELEASE", holdId(again)).startsWith("OK "));
        }
        for (String st : List.of("st1", "st2", "st3")) assertEquals("F".repeat(88), assertConverged(st).states(), st);
    }

    /** A user with two connections on one node: closing one must not release the hold (only the last one does). */
    @Test
    void closingOneOfTwoConnectionsOnANodeKeepsHold() throws Exception {
        startCluster();
        Client x = client(1, "duo"), y = client(1, "duo");
        String h = holdId(x.call("HOLD", "st4", "D7"));
        x.close();
        Thread.sleep(1_500);
        assertEquals('H', assertConverged("st4").state("D7"));
        assertTrue(y.call("CONFIRM", h).startsWith("OK "));
    }

    /** The same hold confirmed from two nodes at once: exactly one booking. */
    @Test
    void doubleConfirmFromTwoNodes() throws Exception {
        startCluster();
        for (int round = 0; round < 10; round++) {
            String user = "dc" + round;
            Client x = client(1, user), y = client(2, user);
            String h = holdId(x.call("HOLD", "st1", seat(round)));
            List<String> r = together(List.of(() -> x.call("CONFIRM", h), () -> y.call("CONFIRM", h)));
            assertEquals(1, count(r, "OK"), "round " + round + ": " + r);
            assertTrue(r.stream().allMatch(v -> v.startsWith("OK ") || Client.code(v).equals("NOT_FOUND") || Client.code(v).equals("RETRY")), r.toString());
            assertEquals(1, client(3, user).myBookings().size());
        }
        Client.Snap s = assertConverged("st1");
        assertEquals(10, s.states().chars().filter(ch -> ch == 'B').count());
        assertEquals(20, s.seq());
    }

    /** The same booking cancelled from two nodes at once: exactly one OK, seats freed once. */
    @Test
    void doubleCancelFromTwoNodes() throws Exception {
        startCluster();
        Client v = client(3, "watcher");
        long base = v.subscribe("st2").seq();
        for (int round = 0; round < 10; round++) {
            String user = "dk" + round;
            Client x = client(1, user), y = client(2, user);
            String b = x.call("CONFIRM", holdId(x.call("HOLD", "st2", seat(round)))).split(" ")[2];
            List<String> r = together(List.of(() -> x.call("CANCEL", b), () -> y.call("CANCEL", b)));
            assertEquals(1, count(r, "OK"), "round " + round + ": " + r);
        }
        Client.Snap s = assertConverged("st2");
        assertEquals("F".repeat(88), s.states());
        assertEquals(base + 30, s.seq(), "hold + confirm + one cancel per round");
    }

    /** RELEASE via one node races CONFIRM via another: one of them wins and every node agrees. */
    @Test
    void releaseRacesConfirmAcrossNodes() throws Exception {
        startCluster();
        for (int round = 0; round < 12; round++) {
            String user = "rc" + round, seat = seat(round);
            Client x = client(1 + round % 3, user), y = client(1 + (round + 1) % 3, user);
            String h = holdId(x.call("HOLD", "st3", seat));
            List<String> r = together(List.of(() -> x.call("RELEASE", h), () -> y.call("CONFIRM", h)));
            boolean confirmed = r.get(1).startsWith("OK ");
            if (confirmed) assertEquals("NOT_FOUND", Client.code(r.get(0)), "RELEASE after CONFIRM: " + r);
            else assertTrue(r.get(0).startsWith("OK ") && Client.code(r.get(1)).equals("NOT_FOUND"), r.toString());
            assertEquals(confirmed ? 'B' : 'F', assertConverged("st3").state(seat), r.toString());
            assertEquals(confirmed ? 1 : 0, client(1 + (round + 2) % 3, user).myBookings().size());
        }
    }

    /** Disconnect cleanup on S1 races a CONFIRM of the same hold via S2: either booked or freed, consistently. */
    @Test
    void disconnectCleanupRacesConfirmOnOtherNode() throws Exception {
        assumeRealCluster();
        startCluster();
        for (int round = 0; round < 10; round++) {
            String user = "dr" + round, seat = seat(round);
            Client x = client(1, user), y = client(2, user);
            String h = holdId(x.call("HOLD", "st4", seat));
            List<String> r = together(List.<Callable<String>>of(() -> { x.close(); return "closed"; }, () -> y.call("CONFIRM", h)));
            boolean confirmed = r.get(1).startsWith("OK ");
            if (!confirmed) assertTrue(Set.of("NOT_FOUND", "HOLD_EXPIRED").contains(Client.code(r.get(1))), r.get(1));
            Thread.sleep(1_000);
            assertEquals(confirmed ? 'B' : 'F', assertConverged("st4").state(seat), "CONFIRM -> " + r.get(1));
            assertEquals(confirmed ? 1 : 0, y.myBookings().size());
        }
    }

    /** After a hold made via S1 expires, the same user can hold again via S2 at once, and RELEASE of the expired hold is OK. */
    @Test
    void holdExistsClearsAfterExpiryAcrossNodes() throws Exception {
        start(builder().holdTtl(1));
        Client x = client(1, "eve"), y = client(2, "eve");
        String h = holdId(x.call("HOLD", "st5", "A3"));
        assertEquals("HOLD_EXISTS", Client.code(y.call("HOLD", "st5", "A4")));
        Thread.sleep(1_100);
        // PROTOCOL: HOLD_EXISTS only while the hold is valid; allow up to ~2 s for the expiry to reach S2 (spec 4.6)
        long deadline = System.nanoTime() + 3_000_000_000L;
        String r;
        do {
            r = y.call("HOLD", "st5", "A4");
            if (!r.startsWith("OK ")) Thread.sleep(100);
        } while (!r.startsWith("OK ") && Client.code(r).equals("HOLD_EXISTS") && System.nanoTime() < deadline);
        assertTrue(r.startsWith("OK "), "HOLD via S2 after the S1 hold expired: " + r);
        assertTrue(client(3, "eve").call("RELEASE", h).startsWith("OK "), "RELEASE of an expired hold is OK");
        Client.Snap s = assertConverged("st5");
        assertEquals("FH", "" + s.state("A3") + s.state("A4"));
    }

    // ------------------------------------------------------------ ordering, load

    /** Writers on all nodes hammer one showtime; every subscriber on every node sees the same gap-free seq stream. */
    @Test
    void eventSeqGapFreeAndIdenticalOnEveryNodeUnderLoad() throws Exception {
        startCluster();
        List<Client> subs = new ArrayList<>();
        List<Long> base = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int i = 0; i < 2; i++) {
            Client v = client(n, "sub" + n + "x" + i);
            base.add(v.subscribe("st5").seq());
            subs.add(v);
        }
        List<Client> writers = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int i = 0; i < 3; i++) writers.add(client(n, "w" + n + "x" + i));
        AtomicBoolean stop = new AtomicBoolean();
        AtomicLong ok = new AtomicLong();
        List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < writers.size(); i++) {
            Client w = writers.get(i);
            Random rnd = new Random(i);
            fs.add(pool.submit(() -> {
                while (!stop.get()) {
                    int k = 1 + rnd.nextInt(3), start = rnd.nextInt(80);
                    List<String> seats = new ArrayList<>();
                    for (int j = 0; j < k; j++) seats.add(seat(start + j));
                    String r = w.call("HOLD", "st5", String.join(",", seats));
                    if (r.startsWith("OK ")) {
                        ok.incrementAndGet();
                        String rel;
                        do { rel = w.call("RELEASE", holdId(r)); } while (rel.contains("RETRY"));
                    }
                }
                return null;
            }));
        }
        Thread.sleep(8_000);
        stop.set(true);
        for (Future<?> f : fs) f.get(60, TimeUnit.SECONDS);
        assertTrue(ok.get() > 0, "no write succeeded under load");
        Client.Snap fin = assertConverged("st5");
        List<String> ref = null;
        for (int i = 0; i < subs.size(); i++) {
            Client v = subs.get(i);
            List<String> seen = new ArrayList<>();
            long expect = base.get(i) + 1;
            while (expect <= fin.seq()) {
                Client.Event e = v.awaitEvent(ev -> ev.st().equals("st5"), Duration.ofSeconds(10));
                assertNotNull(e, v.label + " stopped at seq " + (expect - 1) + " of " + fin.seq());
                assertEquals(expect, e.seq(), v.label + " gap or reorder after " + (expect - 1) + ": " + e.line());
                seen.add(e.line());
                expect++;
            }
            if (base.get(i).equals(base.get(0))) {
                if (ref == null) ref = seen;
                else assertEquals(ref, seen, v.label + " saw a different event stream");
            }
        }
        System.out.println("[load] successful holds: " + ok.get() + ", final seq " + fin.seq());
    }

    /** Re-SUBSCRIBE on every node while writes from all nodes go on: the first EVENT after each snapshot is seq + 1. */
    @Test
    void resubscribeDuringReplicatedWritesNextEventIsSnapshotPlusOne() throws Exception {
        startCluster();
        AtomicBoolean stop = new AtomicBoolean();
        List<Future<?>> fs = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int i = 0; i < 2; i++) {
            Client w = client(n, "rw" + n + "x" + i);
            int base = (n - 1) * 24 + i * 12;
            fs.add(pool.submit(() -> {
                int k = 0;
                while (!stop.get()) {
                    String r = w.call("HOLD", "st6", seat(base + k++ % 12));
                    if (r.startsWith("OK ")) {
                        String rel;
                        do { rel = w.call("RELEASE", holdId(r)); } while (rel.contains("RETRY"));
                    }
                }
                return null;
            }));
        }
        try {
            for (int n = 1; n <= 3; n++) {
                Client v = client(n, "resub" + n);
                for (int i = 0; i < 15; i++) {
                    String req = Client.newReqId();
                    String r = v.callWithId(req, "SUBSCRIBE", "st6");
                    assertTrue(r.startsWith("OK "), r);
                    long snap = Long.parseLong(r.split(" ")[2]);
                    long mark = v.eventMark(req);
                    Client.Event e = v.awaitEvent(ev -> ev.idx() > mark && ev.st().equals("st6"), Duration.ofSeconds(10));
                    assertNotNull(e, v.label + ": no EVENT after snapshot seq " + snap);
                    assertEquals(snap + 1, e.seq(), v.label + ": first EVENT after snapshot " + snap + " was " + e.line());
                }
            }
        } finally {
            stop.set(true);
        }
        for (Future<?> f : fs) f.get(30, TimeUnit.SECONDS);
        assertConverged("st6");
    }

    /**
     * Randomised mix of HOLD/CONFIRM/RELEASE/CANCEL by 12 users on random nodes over 3 showtimes for 10 s, then
     * invariants: all nodes converge; every user's MYBOOKINGS is the same on every node; no seat is in two
     * bookings; the booked seats in the snapshots are exactly the seats of all listed bookings.
     */
    @Test
    void randomWorkloadInvariantsAcrossNodes() throws Exception {
        startCluster();
        List<String> sts = List.of("st1", "st2", "st3");
        AtomicBoolean stop = new AtomicBoolean();
        List<String> users = new ArrayList<>();
        List<Future<?>> fs = new ArrayList<>();
        for (int u = 0; u < 12; u++) {
            String user = "rand" + u;
            users.add(user);
            Client c1 = client(1 + u % 3, user), c2 = client(1 + (u + 1) % 3, user);
            Random rnd = new Random(42 + u);
            fs.add(pool.submit(() -> {
                List<String> myBookings = new ArrayList<>();
                while (!stop.get()) {
                    Client c = rnd.nextBoolean() ? c1 : c2;
                    String st = sts.get(rnd.nextInt(sts.size()));
                    int k = 1 + rnd.nextInt(3), start = rnd.nextInt(40);
                    List<String> seats = new ArrayList<>();
                    for (int j = 0; j < k; j++) seats.add(seat(start + j * 2));
                    String r = c.call("HOLD", st, String.join(",", seats));
                    if (r.startsWith("OK ")) {
                        Client other = rnd.nextBoolean() ? c1 : c2;
                        String h = holdId(r);
                        String x;
                        if (rnd.nextInt(3) > 0) {
                            do { x = other.call("CONFIRM", h); } while (x.contains("RETRY"));
                            if (x.startsWith("OK ")) myBookings.add(x.split(" ")[2]);
                        } else {
                            do { x = other.call("RELEASE", h); } while (x.contains("RETRY"));
                        }
                    }
                    if (!myBookings.isEmpty() && rnd.nextInt(4) == 0) {
                        String b = myBookings.remove(rnd.nextInt(myBookings.size()));
                        String x;
                        do { x = (rnd.nextBoolean() ? c1 : c2).call("CANCEL", b); } while (x.contains("RETRY"));
                        assertTrue(x.startsWith("OK "), "CANCEL " + b + " -> " + x);
                    }
                }
                return null;
            }));
        }
        Thread.sleep(10_000);
        stop.set(true);
        for (Future<?> f : fs) f.get(60, TimeUnit.SECONDS);

        Map<String, Client.Snap> snaps = new HashMap<>();
        for (String st : sts) snaps.put(st, assertConverged(st));
        Map<String, String> seatOwner = new HashMap<>();             // "st/seat" -> bookingId
        for (String user : users) {
            Set<String> ref = null;
            for (int n = 1; n <= 3; n++) {
                Client c = client(n, user);
                Set<String> mine = new HashSet<>(c.myBookings());
                if (ref == null) ref = mine;
                else assertEquals(ref, mine, user + " MYBOOKINGS differ between S1 and S" + n);
            }
            for (String item : ref) {
                String[] p = item.split(":");
                for (String seat : p[2].split(";")) {
                    String prev = seatOwner.put(p[1] + "/" + seat, p[0]);
                    assertNull(prev, "seat " + p[1] + "/" + seat + " in bookings " + prev + " and " + p[0]);
                }
            }
        }
        for (String st : sts) {
            Client.Snap s = snaps.get(st);
            for (int i = 0; i < Client.PLAN.capacity(); i++) {
                String id = Client.PLAN.id(i);
                boolean listed = seatOwner.containsKey(st + "/" + id);
                char ch = s.states().charAt(i);
                if (listed) assertEquals('B', ch, st + "/" + id + " is in a booking but shows " + ch);
                else assertNotEquals('B', ch, st + "/" + id + " shows B but is in no user's MYBOOKINGS");
            }
        }
        System.out.println("[random] booked seats: " + seatOwner.size());
    }

    /** Six showtimes written at once from all nodes: each one ends consistent, none is starved. */
    @Test
    void differentShowtimesProgressInParallel() throws Exception {
        startCluster();
        List<String> sts = List.of("st1", "st2", "st3", "st4", "st5", "st6");
        Map<String, AtomicLong> booked = new ConcurrentHashMap<>();
        sts.forEach(st -> booked.put(st, new AtomicLong()));
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int si = 0; si < sts.size(); si++) {
            Client c = client(n, "p" + n + "s" + si);
            String st = sts.get(si);
            int node = n;
            tasks.add(() -> {
                for (int i = 0; i < 8; i++) {
                    String seat = seat((node - 1) * 20 + i);         // disjoint seats per node
                    String r;
                    do { r = c.call("HOLD", st, seat); } while (r.contains("RETRY"));
                    String b;
                    do { b = c.call("CONFIRM", holdId(r)); } while (b.contains("RETRY"));
                    assertTrue(b.startsWith("OK "), b);
                    booked.get(st).incrementAndGet();
                }
                return null;
            });
        }
        long t = System.nanoTime();
        together(tasks);
        System.out.println("[parallel] 6 showtimes x 3 nodes x 8 bookings in " + (System.nanoTime() - t) / 1_000_000 + " ms");
        for (String st : sts) {
            Client.Snap s = assertConverged(st);
            assertEquals(24, booked.get(st).get());
            assertEquals(24, s.states().chars().filter(ch -> ch == 'B').count(), st + " " + s.states());
            assertEquals(48, s.seq(), st);
        }
        assertFreeSeatsAgree();
    }

    /** Readers flood every node with reads while writers race; reads always answer fast and correctly. */
    @Test
    void readFloodWhileWriting() throws Exception {
        startCluster();
        AtomicBoolean stop = new AtomicBoolean();
        AtomicLong maxReadMs = new AtomicLong(), reads = new AtomicLong();
        List<String> bad = new CopyOnWriteArrayList<>();
        List<Future<?>> fs = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int i = 0; i < 4; i++) {
            Client r = client(n, "rd" + n + "x" + i);
            fs.add(pool.submit(() -> {
                int k = 0;
                while (!stop.get()) {
                    long t = System.nanoTime();
                    String x = switch (k++ % 4) {
                        case 0 -> r.call("MOVIES");
                        case 1 -> r.call("SHOWTIMES", "m1");
                        case 2 -> r.call("SUBSCRIBE", "st1");
                        default -> r.call("MYBOOKINGS");
                    };
                    maxReadMs.accumulateAndGet((System.nanoTime() - t) / 1_000_000, Math::max);
                    reads.incrementAndGet();
                    if (!x.startsWith("OK ")) bad.add(x);
                    r.drain();
                }
                return null;
            }));
        }
        List<Client> ws = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int i = 0; i < 2; i++) ws.add(client(n, "wr" + n + "x" + i));
        for (int round = 0; round < 15; round++) {
            String seat = seat(round);
            List<Callable<String>> t = new ArrayList<>();
            for (Client w : ws) t.add(() -> w.call("HOLD", "st1", seat));
            List<String> r = together(t);
            assertEquals(1, count(r, "OK"), r.toString());
            int w = ClusterSpecTest.indexOfOk(r);
            ws.get(w).call("CONFIRM", holdId(r.get(w)));
        }
        stop.set(true);
        for (Future<?> f : fs) f.get(30, TimeUnit.SECONDS);
        assertEquals(List.of(), bad);
        assertTrue(maxReadMs.get() < 2_000, "slowest read " + maxReadMs.get() + " ms");
        System.out.println("[reads] " + reads.get() + " reads, slowest " + maxReadMs.get() + " ms");
        assertEquals(15, assertConverged("st1").states().chars().filter(ch -> ch == 'B').count());
    }

    // ------------------------------------------------------------ failures

    /** S3 is killed in the middle of a 3-node race: nobody hangs, never two winners for a seat, reads go on. */
    @Test
    void nodeKilledMidRace() throws Exception {
        assumeRealCluster();
        int timeout = 3;
        start(builder().dmutexTimeout(timeout));
        List<Client> cs = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int i = 0; i < 4; i++) cs.add(client(n, "k" + n + "x" + i));
        Map<String, List<String>> oks = new ConcurrentHashMap<>();
        AtomicLong worst = new AtomicLong();
        AtomicLong killedAt = new AtomicLong();
        Future<?> killer = pool.submit(() -> {              // kills S3 while a round is in flight
            Thread.sleep(1_500);
            cluster.node(3).kill();
            killedAt.set(System.nanoTime());
            return null;
        });
        // time-based: keep racing until well after the kill (writes may fail fast once a link is down, §3),
        // walking (showtime, seat) over st1..st6 and wrapping when they run out; st7 is kept for the check below
        long hardStop = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        for (int round = 0; ; round++) {
            long now = System.nanoTime();
            if (killer.isDone() && killedAt.get() != 0
                    && now > killedAt.get() + Duration.ofSeconds(timeout + 4).toNanos()) break;
            if (now > hardStop) fail("race loop did not finish within 60 s");
            String st = "st" + (1 + (round / 88) % 6), seat = seat(round), key = st + "/" + seat;
            List<Callable<String>> tasks = new ArrayList<>();
            for (Client c : cs) tasks.add(() -> {
                if (c.isClosed()) return "CLOSED";
                long t = System.nanoTime();
                try {
                    String r = c.call("HOLD", st, seat);
                    worst.accumulateAndGet((System.nanoTime() - t) / 1_000_000, Math::max);
                    if (r.startsWith("OK ")) {
                        oks.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>()).add(c.label);
                        c.call("CONFIRM", holdId(r));
                    }
                    return r;
                } catch (java.io.IOException closed) {
                    return "CLOSED";                         // a client of the killed node
                }
            });
            together(tasks);
            if (killer.isDone()) Thread.sleep(20);           // writes may now fail fast; don't spin
        }
        killer.get(10, TimeUnit.SECONDS);
        for (var e : oks.entrySet()) assertEquals(1, e.getValue().size(), "seat " + e.getKey() + " won by " + e.getValue());
        assertTrue(worst.get() <= (timeout + 2) * 1000L, "a write took " + worst.get() + " ms (timeout " + timeout + " s)");
        for (int n = 1; n <= 2; n++) {
            Client r = client(n, "after" + n);
            assertTrue(r.call("SHOWTIMES", "m3").startsWith("OK "));
            assertTrue(r.call("SUBSCRIBE", "st6").startsWith("OK "));
            long t = System.nanoTime();
            assertEquals("RETRY", Client.code(r.call("HOLD", "st7", "H12")));
            assertTrue((System.nanoTime() - t) / 1_000_000 <= timeout * 1000L + 1500);
        }
    }

    /** Requests already waiting for the lock when S3 dies (on S1 and S2, many showtimes) all come back as RETRY/OK in time. */
    @Test
    void nodeKilledWhileOthersWait() throws Exception {
        assumeRealCluster();
        int timeout = 3;
        start(builder().dmutexTimeout(timeout));
        AtomicBoolean stop = new AtomicBoolean();
        AtomicLong worst = new AtomicLong();
        List<String> replies = new CopyOnWriteArrayList<>();
        List<Future<?>> fs = new ArrayList<>();
        for (int n = 1; n <= 2; n++) for (int i = 0; i < 6; i++) {
            Client c = client(n, "q" + n + "x" + i);
            String st = "st" + (1 + i % 3);
            fs.add(pool.submit(() -> {
                int k = 0;
                while (!stop.get()) {
                    long t = System.nanoTime();
                    String r = c.call("HOLD", st, seat(k++ % 88));
                    worst.accumulateAndGet((System.nanoTime() - t) / 1_000_000, Math::max);
                    replies.add(Client.code(r));
                    if (r.startsWith("OK ")) replies.add(Client.code(c.call("RELEASE", holdId(r))));
                }
                return null;
            }));
        }
        Thread.sleep(1_500);
        cluster.node(3).kill();
        Thread.sleep((timeout + 3) * 1000L);
        stop.set(true);
        for (Future<?> f : fs) f.get((timeout + 5), TimeUnit.SECONDS);
        assertTrue(worst.get() <= (timeout + 2) * 1000L, "a request took " + worst.get() + " ms");
        assertTrue(replies.contains("RETRY"), "no RETRY after the kill");
        Set<String> allowed = Set.of("OK", "SEAT_UNAVAILABLE", "RETRY", "HOLD_EXISTS");  // HOLD_EXISTS: a RELEASE got RETRY
        for (String r : replies) assertTrue(allowed.contains(r), "unexpected reply " + r);
        // afterwards: both survivors answer reads and RETRY writes
        for (int n = 1; n <= 2; n++) {
            Client c = client(n, "late" + n);
            assertTrue(c.call("MOVIES").startsWith("OK "));
            assertEquals("RETRY", Client.code(c.call("HOLD", "st4", "A1")));
        }
    }

    /**
     * S3 is frozen with SIGSTOP (links stay open), writes on S1/S2 time out with RETRY, then S3 resumes and
     * answers the stale REQUESTs: those late OKs must be ignored (spec §3), and the cluster must work normally again.
     */
    @Test
    void frozenNodeThenResumedLateOksIgnored() throws Exception {
        assumeRealCluster();
        int timeout = 2;
        start(builder().dmutexTimeout(timeout));
        Client a = client(1, "frozen1"), b = client(2, "frozen2"), c = client(3, "frozen3");
        for (int cycle = 0; cycle < 2; cycle++) {
            cluster.node(3).pause();
            try {
                for (int i = 0; i < 3; i++) {
                    String seat = seat(cycle * 10 + i);
                    long t = System.nanoTime();
                    List<String> r = together(List.of(() -> a.call("HOLD", "st1", seat), () -> b.call("HOLD", "st1", seat)));
                    long ms = (System.nanoTime() - t) / 1_000_000;
                    assertEquals(List.of("RETRY", "RETRY"), r.stream().map(Client::code).toList(), "with S3 frozen: " + r);
                    assertTrue(ms <= timeout * 1000L + 1500, "RETRY took " + ms + " ms");
                }
            } finally {
                cluster.node(3).resume();
            }
            // right after the resume the stale OKs arrive; a fresh race must still have exactly one winner
            for (int i = 0; i < 5; i++) {
                String seat = seat(40 + cycle * 10 + i);
                List<String> r = together(List.of(() -> a.call("HOLD", "st2", seat), () -> b.call("HOLD", "st2", seat),
                        () -> c.call("HOLD", "st2", seat)));
                assertTrue(count(r, "OK") <= 1, "two winners after the resume: " + r);
                if (count(r, "OK") == 0) {
                    assertTrue(i < 2, "no winner long after the resume: " + r);   // allow the links a moment
                    continue;
                }
                List<Client> cl = List.of(a, b, c);
                int w = ClusterSpecTest.indexOfOk(r);
                assertTrue(cl.get(w).call("CONFIRM", holdId(r.get(w))).startsWith("OK "));
            }
            Client.Snap s1 = assertConverged("st1");
            for (int i = 0; i < 3; i++) assertEquals('F', s1.state(seat(cycle * 10 + i)), "a RETRYed hold was applied");
            assertConverged("st2");
        }
    }

    /** Two nodes up, one never started: writes RETRY within timeout + 1 s and nothing is applied anywhere. */
    @Test
    void missingNodeAtStartupBlocksWritesOnly() throws Exception {
        assumeRealCluster();
        int timeout = 2;
        start(builder().dontStart().dmutexTimeout(timeout));
        cluster.node(1).start();
        cluster.node(2).start();
        Client a = client(1, "solo"), v = client(2, "view");
        assertTrue(a.call("MOVIES").startsWith("OK "));
        long t = System.nanoTime();
        assertEquals("RETRY", Client.code(a.call("HOLD", "st1", "A1")));
        assertTrue((System.nanoTime() - t) / 1_000_000 <= timeout * 1000L + 1500);
        assertEquals(0, v.subscribe("st1").seq());
        assertEquals("F".repeat(88), v.subscribe("st1").states());
    }

    /** Node logs carry the S<N> prefix and Lamport clock of spec §5 (only checked loosely). */
    @Test
    void logsShowNodeIdAndLamportClock() throws Exception {
        assumeRealCluster();
        startCluster();
        Client a = client(1, "logger");
        holdId(a.call("HOLD", "st2", "A1"));
        await(Duration.ofSeconds(5), () -> noAnsi(cluster.node(1).tail(500)).contains("[S1 L="), "S1 log has '[S1 L=' lines");
        await(Duration.ofSeconds(5), () -> noAnsi(cluster.node(2).tail(500)).contains("[S2 L="), "S2 log has '[S2 L=' lines");
    }

    /** Spec §5: --quiet hides per-step lines but the dmutex stats are still printed (at the latest at shutdown). */
    @Test
    void quietKeepsStatsLine() throws Exception {
        assumeRealCluster();
        start(builder().extra("--quiet"));
        Client a = client(1, "quiet");
        holdId(a.call("HOLD", "st2", "A2"));
        a.close();
        Cluster c = cluster;
        c.close();                                           // SIGTERM: stats at shutdown
        String log = noAnsi(c.node(1).tail(2_000));
        assertTrue(log.contains("dmutex stats"), "S1 log has no 'dmutex stats' line:\n" + log);
        assertFalse(log.contains("ENTER CS"), "--quiet should hide per-step lines:\n" + log);
    }

    private static String noAnsi(String s) { return s.replaceAll("\u001B\\[[0-9;]*m", ""); }
}
