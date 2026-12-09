package edu.boun.cinema.clustertest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;

import static org.junit.jupiter.api.Assertions.*;

/** Spec §2: without --peers the server behaves exactly as today. Must pass on main's jar too. */
@Timeout(60)
class SingleNodeTest extends ClusterTestBase {

    @Test
    void basicFlowWithoutPeers() throws Exception {
        start(builder().singleNode());
        Client a = client(1, "alice");
        Client b = client(1, "bob");
        assertTrue(a.call("MOVIES").contains("m1:Northbound:"));
        assertEquals(88, a.freeSeats().get("st1"));
        Client.Snap s = b.subscribe("st1");
        assertEquals(0, s.seq());
        assertEquals("F".repeat(88), s.states());

        String hold = a.call("HOLD", "st1", "A1,A2");
        String h = holdId(hold);
        Client.Event e = b.awaitEvent(ev -> true, Duration.ofSeconds(5));
        assertNotNull(e, "bob gets an EVENT for alice's hold");
        assertEquals(1, e.seq());
        assertEquals('H', e.state());
        assertEquals(List.of("A1", "A2"), e.seats());
        assertTrue(a.call("HOLD", "st1", "A3").contains("HOLD_EXISTS " + h + ":"));
        assertEquals("SEAT_UNAVAILABLE", Client.code(b.call("HOLD", "st1", "A2,A3")));

        String bk = a.call("CONFIRM", h);
        assertTrue(bk.startsWith("OK "), bk);
        String bookingId = bk.split(" ")[2];
        assertEquals('B', b.awaitEvent(ev -> true, Duration.ofSeconds(5)).state());
        assertEquals(List.of(bookingId + ":st1:A1;A2"), a.myBookings());
        assertEquals(86, a.freeSeats().get("st1"));
        assertEquals("NOT_OWNER", Client.code(b.call("CANCEL", bookingId)));
        assertTrue(a.call("CANCEL", bookingId).startsWith("OK "));
        Client.Event f = b.awaitEvent(ev -> true, Duration.ofSeconds(5));
        assertEquals(3, f.seq());
        assertEquals('F', f.state());
    }

    @Test
    void sameSeatRaceOnOneNode() throws Exception {
        start(builder().singleNode());
        List<Client> cs = new ArrayList<>();
        for (int i = 0; i < 12; i++) cs.add(client(1, "racer" + i));
        for (int round = 0; round < 10; round++) {
            String seat = seat(round);
            List<Callable<String>> tasks = new ArrayList<>();
            for (Client c : cs) tasks.add(() -> c.call("HOLD", "st2", seat));
            List<String> r = together(tasks);
            assertEquals(1, count(r, "OK"), "round " + round + ": " + r);
            for (String x : r) if (x.startsWith("OK ")) assertTrue(cs.get(r.indexOf(x)).call("RELEASE", holdId(x)).startsWith("OK"));
        }
    }

    @Test
    void holdExpiresWithShortTtl() throws Exception {
        start(builder().singleNode().holdTtl(2));
        Client a = client(1, "alice");
        Client v = client(1, "viewer");
        v.subscribe("st3");
        holdId(a.call("HOLD", "st3", "C1"));
        assertNotNull(v.awaitEvent(e -> e.state() == 'F' && e.seats().contains("C1"), Duration.ofSeconds(6)),
                "expiry EVENT F within TTL + slack");
    }

    /** Harness check: a SIGKILLed node makes its clients' calls fail at once instead of hanging, and can restart. */
    @Test
    void killedNodeFailsCallsFastAndRestarts() throws Exception {
        start(builder().singleNode());
        Client a = client(1, "alice");
        cluster.node(1).kill();
        assertFalse(cluster.node(1).alive());
        long t = System.nanoTime();
        assertThrows(java.io.IOException.class, () -> a.call("MOVIES"));
        assertTrue((System.nanoTime() - t) / 1_000_000 < 2_000);
        cluster.node(1).start();
        assertTrue(client(1, "bob").call("MOVIES").startsWith("OK "));
    }

    /** Harness check: SIGSTOP freezes a node (no reply), SIGCONT lets it answer the queued request. */
    @Test
    void pausedNodeAnswersAfterResume() throws Exception {
        start(builder().singleNode());
        Client a = client(1, "alice");
        cluster.node(1).pause();
        var f = pool.submit(() -> a.call("MOVIES"));
        Thread.sleep(700);
        assertFalse(f.isDone(), "a frozen node answered");
        cluster.node(1).resume();
        assertTrue(f.get(5, java.util.concurrent.TimeUnit.SECONDS).startsWith("OK "));
    }
}
