package edu.boun.cinema.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** C2: three in-process nodes linked by Ricart-Agrawala; cross-node race, replication, node down. */
class ClusterTest {
    private final List<Server> nodes = new ArrayList<>();

    @BeforeEach
    void start() throws Exception {
        int[] peer = {freePort(), freePort(), freePort()};
        for (int n = 1; n <= 3; n++) {
            ServerConfig cfg = new ServerConfig();
            cfg.port = 0;
            cfg.nodeId = n;
            cfg.peerPort = peer[n - 1];
            List<String> ps = new ArrayList<>();
            for (int m = 1; m <= 3; m++) if (m != n) ps.add("127.0.0.1:" + peer[m - 1]);
            cfg.peers = ps;
            cfg.dmutexTimeoutMs = 2_000;
            nodes.add(new Server(cfg).start());
        }
        awaitLinks();
    }

    @AfterEach
    void stop() {
        nodes.forEach(Server::close);
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) { return s.getLocalPort(); }
    }

    /** Waits until a write succeeds on every node (all peer links up). */
    private void awaitLinks() throws Exception {
        long end = System.currentTimeMillis() + 10_000;
        for (Server s : nodes) {
            try (TestClient c = new TestClient(s.port())) {
                c.login("probe" + s.port() % 1000);
                while (true) {
                    String h = c.call("HOLD p" + System.nanoTime() + " st8 A1");   // RETRY until every link is up
                    if (h.startsWith("OK")) { c.call("RELEASE p3 " + h.split(" ")[2]); break; }
                    assertTrue(System.currentTimeMillis() < end, "links never came up: " + h);
                    Thread.sleep(100);
                }
            }
        }
    }

    @Test
    void crossNodeRaceHasOneWinnerAndAllNodesAgree() throws Exception {
        int perNode = 4;
        List<TestClient> cs = new ArrayList<>();
        for (int i = 0; i < 3 * perNode; i++) {
            TestClient c = new TestClient(nodes.get(i % 3).port());
            c.login("racer" + i);
            cs.add(c);
        }
        ExecutorService pool = Executors.newFixedThreadPool(cs.size());
        try {
            for (int round = 1; round <= 5; round++) {
                String seat = "E" + round;
                CyclicBarrier go = new CyclicBarrier(cs.size());
                List<Future<String>> fs = new ArrayList<>();
                for (TestClient c : cs) fs.add(pool.submit(() -> { go.await(); return c.call("HOLD x" + seat + " st1 " + seat); }));
                int ok = 0;
                for (int i = 0; i < fs.size(); i++) {
                    String r = fs.get(i).get(10, TimeUnit.SECONDS);
                    if (r.startsWith("OK")) {
                        ok++;
                        assertTrue(cs.get(i).call("RELEASE y" + round + " " + r.split(" ")[2]).startsWith("OK"));
                    } else {
                        assertTrue(r.contains("SEAT_UNAVAILABLE") || r.contains("RETRY"), r);
                    }
                }
                assertEquals(1, ok, "round " + round);
            }
            Thread.sleep(300);
            List<String> views = new ArrayList<>();
            for (Server s : nodes) {
                try (TestClient v = new TestClient(s.port())) {
                    v.login("viewer");
                    String r = v.call("SUBSCRIBE s st1");
                    views.add(r.substring(r.indexOf(' ', 3) + 1));
                }
            }
            assertEquals(views.get(0), views.get(1));
            assertEquals(views.get(0), views.get(2));
        } finally {
            pool.shutdownNow();
            for (TestClient c : cs) c.close();
        }
    }

    @Test
    void holdFromOneNodeIsConfirmedAndCancelledFromOthers() throws Exception {
        try (TestClient a = new TestClient(nodes.get(0).port()); TestClient b = new TestClient(nodes.get(1).port());
             TestClient c = new TestClient(nodes.get(2).port()); TestClient sub = new TestClient(nodes.get(2).port())) {
            a.login("alice");
            b.login("alice");
            c.login("bob");
            sub.login("watcher");
            sub.call("SUBSCRIBE s0 st3");
            String h = a.call("HOLD h1 st3 F4,F5");
            assertTrue(h.startsWith("OK h1 "), h);
            String holdId = h.split(" ")[2];
            assertTrue(b.call("HOLD h2 st3 A1").startsWith("ERR h2 HOLD_EXISTS " + holdId));
            assertEquals("ERR h3 SEAT_UNAVAILABLE F5", c.call("HOLD h3 st3 F5,F6"));
            assertEquals("ERR h4 NOT_OWNER", c.call("RELEASE h4 " + holdId));
            String conf = b.call("CONFIRM h5 " + holdId);
            assertTrue(conf.startsWith("OK h5 b"), conf);
            String bookingId = conf.split(" ")[2];
            Thread.sleep(200);
            try (TestClient a3 = new TestClient(nodes.get(2).port())) {
                a3.login("alice");
                assertEquals("OK m1 " + bookingId + ":st3:F4;F5", a3.call("MYBOOKINGS m1"));
                assertEquals("OK m2", a3.call("CANCEL m2 " + bookingId));
            }
            assertEquals("EVENT st3 1 H F4,F5", sub.nextEvent());
            assertEquals("EVENT st3 2 B F4,F5", sub.nextEvent());
            assertEquals("EVENT st3 3 F F4,F5", sub.nextEvent());
        }
    }

    /** Read-your-writes: an id returned by one node is usable on another node immediately (synchronous UPDATE acks). */
    @Test
    void idFromOneNodeWorksAtOnceOnAnother() throws Exception {
        try (TestClient a = new TestClient(nodes.get(0).port()); TestClient b = new TestClient(nodes.get(1).port());
             TestClient c = new TestClient(nodes.get(2).port())) {
            a.login("dora");
            b.login("dora");
            c.login("dora");
            for (int i = 0; i < 100; i++) {
                String seat = "C" + (i % 10 + 1);
                String h = a.call("HOLD a" + i + " st6 " + seat);
                assertTrue(h.startsWith("OK"), h);
                String conf = b.call("CONFIRM b" + i + " " + h.split(" ")[2]);
                assertTrue(conf.startsWith("OK"), conf);
                String bookingId = conf.split(" ")[2];
                assertTrue(c.call("MYBOOKINGS m" + i).contains(bookingId));
                assertEquals("OK c" + i, c.call("CANCEL c" + i + " " + bookingId));
            }
        }
    }

    @Test
    void writesAnswerRetryWhenANodeIsDown() throws Exception {
        nodes.get(2).close();
        try (TestClient a = new TestClient(nodes.get(0).port())) {
            a.login("carol");
            long t0 = System.nanoTime();
            String r = a.call("HOLD r1 st5 A1");
            long ms = (System.nanoTime() - t0) / 1_000_000;
            assertEquals("ERR r1 RETRY", r);
            assertTrue(ms < 3_000, "took " + ms + " ms");
            assertTrue(a.call("SUBSCRIBE r2 st5").startsWith("OK r2 "));   // reads still work
        }
    }
}
