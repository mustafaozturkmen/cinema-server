package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

/** The real server on an ephemeral port, driven over TCP sockets. */
@Timeout(30)
class ServerIntegrationTest {

    private static Server start(int maxClients) throws IOException {
        ServerConfig cfg = new ServerConfig();
        cfg.port = 0;
        cfg.maxClients = maxClients;
        cfg.preLoginTimeoutMs = 200;
        return new Server(cfg).start();
    }

    @Test
    void loginSubscribeHoldConfirmCancel() throws Exception {
        try (Server srv = start(8); TestClient a = new TestClient(srv.port())) {
            assertEquals("ERR r0 UNAUTHORIZED", a.call("MOVIES r0"));
            a.login("alice");
            assertTrue(a.call("MOVIES r1").startsWith("OK r1 m1:Northbound:"));
            assertTrue(a.call("SHOWTIMES r2 m2").startsWith("OK r2 st4:"));
            String snap = a.call("SUBSCRIBE r3 st1");
            String[] f = snap.split(" ");
            assertEquals(5, f.length);
            assertEquals(Protocol.DEFAULT_PLAN, f[3]);
            assertEquals("F".repeat(88), f[4]);
            long seq0 = Long.parseLong(f[2]);
            String hold = a.call("HOLD r4 st1 E6,E5");
            assertTrue(hold.matches("OK r4 h\\d+ 30000"), hold);
            assertEquals("EVENT st1 " + (seq0 + 1) + " H E5,E6", a.nextEvent(), "own change pushed too, after the reply");
            String conf = a.call("CONFIRM r5 " + hold.split(" ")[2]);
            assertTrue(conf.matches("OK r5 b\\d+"), conf);
            assertEquals("EVENT st1 " + (seq0 + 2) + " B E5,E6", a.nextEvent());
            String bid = conf.split(" ")[2];
            assertEquals("OK r6 " + bid + ":st1:E5;E6", a.call("MYBOOKINGS r6"));
            assertEquals("OK r7", a.call("CANCEL r7 " + bid));
            assertEquals("EVENT st1 " + (seq0 + 3) + " F E5,E6", a.nextEvent());
            assertEquals("OK r8", a.call("MYBOOKINGS r8"));
        }
    }

    @Test
    void eventsReachSecondClientInSeqOrder() throws Exception {
        try (Server srv = start(8); TestClient a = new TestClient(srv.port()); TestClient b = new TestClient(srv.port())) {
            a.login("alice");
            b.login("bob");
            long seq = Long.parseLong(b.call("SUBSCRIBE s1 st2").split(" ")[2]);
            List<String> holds = new ArrayList<>();
            for (int i = 1; i <= 5; i++) {
                String h = a.call("HOLD h" + i + " st2 C" + i);
                holds.add(h.split(" ")[2]);
                a.call("RELEASE x" + i + " " + holds.get(i - 1));
            }
            for (int i = 1; i <= 5; i++) {
                String[] e1 = b.nextEvent().split(" "), e2 = b.nextEvent().split(" ");
                assertEquals(List.of("EVENT", "st2", "" + (++seq), "H", "C" + i), List.of(e1));
                assertEquals(List.of("EVENT", "st2", "" + (++seq), "F", "C" + i), List.of(e2));
            }
            a.call("HOLD h9 st2 D1");
            assertTrue(b.call("SUBSCRIBE s2 st2").endsWith(" " + "F".repeat(28) + "H" + "F".repeat(59)), "D1 = index 28, H for bob");
        }
    }

    /** T-25: CONFIRM, drop the socket before reading the reply, reconnect, RESUME and resend the same reqId. */
    @Test
    void t25_retryAfterLostReplyIsIdempotent() throws Exception {
        try (Server srv = start(8)) {
            String token, holdId;
            try (TestClient a = new TestClient(srv.port())) {
                token = a.login("alice");
                holdId = a.call("HOLD r1 st3 F1,F2").split(" ")[2];
                a.send("CONFIRM r2 " + holdId);                  // reply never read
            }
            try (TestClient a2 = new TestClient(srv.port())) {
                assertEquals("OK r0 alice", a2.call("RESUME r0 " + token));
                String conf = a2.call("CONFIRM r2 " + holdId);
                String again = a2.call("CONFIRM r2 " + holdId);
                assertTrue(conf.matches("OK r2 b\\d+"), conf + " (the hold may only be released on disconnect if it was not confirmed)");
                assertEquals(conf, again);
                assertEquals(1, srv.booking().bookingsOf("alice").size());
            }
        }
    }

    /** T-30: session semaphore. Client N+1 gets BUSY at once; after one leaves a new client is served. */
    @Test
    void t30_busyWhenFull() throws Exception {
        try (Server srv = start(2); TestClient b = new TestClient(srv.port())) {
            TestClient a = new TestClient(srv.port());
            a.login("alice");
            b.login("bob");
            long t0 = System.nanoTime();
            try (TestClient c = new TestClient(srv.port())) {
                assertEquals(Protocol.BUSY, c.readLine());
                assertNull(c.readLine(), "closed after BUSY");
            }
            assertTrue((System.nanoTime() - t0) / 1_000_000 < 1_000, "BUSY within 1 s");
            a.close();
            String reply = null;
            for (int i = 0; i < 50 && reply == null; i++) {
                try (TestClient d = new TestClient(srv.port())) {
                    String first = d.call("LOGIN q carol");
                    if (first.startsWith("OK")) reply = first;
                } catch (IOException busy) {
                    Thread.sleep(20);                            // permit not back yet
                }
            }
            assertNotNull(reply, "a new client is served after one left");
        }
    }

    /** T-32 / T-33: garbage and a 1 MB line give BAD_REQUEST; the connection and the server keep working. */
    @Test
    void t32_t33_badInput() throws Exception {
        try (Server srv = start(8); TestClient a = new TestClient(srv.port())) {
            for (String junk : new String[]{"hello", "{", "{\"cmd\":\"HOLD\"}", "HOLD", "seats:\"abc\"", "NOPE r1 x"}) {
                a.send(junk);
                String r = a.readLine();
                assertTrue(r.equals("ERR - BAD_REQUEST") || r.equals("ERR r1 BAD_REQUEST"), junk + " -> " + r);
            }
            a.send("x".repeat(1 << 20));
            assertEquals("ERR - BAD_REQUEST", a.readLine(), "1 MB line rejected");
            byte[] noise = new byte[2000];
            new Random(1).nextBytes(noise);
            for (int i = 0; i < noise.length; i++) if (noise[i] == '\n') noise[i] = 'x';
            a.out.write(noise);
            a.out.write('\n');
            a.out.flush();
            assertTrue(a.readLine().startsWith("ERR "), "binary noise");
            a.login("alice");
            assertTrue(a.call("HOLD r9 st1 A1").startsWith("OK r9 "), "same connection still works");
            try (TestClient b = new TestClient(srv.port())) {
                b.login("bob");
                assertEquals("ERR r1 SEAT_UNAVAILABLE A1", b.call("HOLD r1 st1 A1,A2"));
            }
        }
    }

    /** Disconnect releases holds (doc 05), but only when the user has no other open connection. */
    @Test
    void t26_disconnectReleasesHolds() throws Exception {
        try (Server srv = start(8); TestClient watcher = new TestClient(srv.port())) {
            watcher.login("watcher");
            watcher.call("SUBSCRIBE w1 st5");
            TestClient a1 = new TestClient(srv.port());
            String token = a1.login("alice");
            TestClient a2 = new TestClient(srv.port());
            a2.call("RESUME r0 " + token);
            a1.call("HOLD r1 st5 B3,B4");
            assertTrue(watcher.nextEvent().endsWith(" H B3,B4"));
            a1.close();
            Thread.sleep(150);
            assertEquals(1, srv.booking().activeHoldCount(), "alice still has a2 open: hold kept");
            a2.close();
            assertTrue(watcher.nextEvent().endsWith(" F B3,B4"), "released when the last connection closed");
            assertEquals(0, srv.booking().activeHoldCount());
        }
    }

    /** T-31: a connection that never logs in is dropped after the read timeout and its permit comes back. */
    @Test
    void t31_slowlorisDropped() throws Exception {
        try (Server srv = start(30)) {
            List<Socket> idle = new ArrayList<>();
            for (int i = 0; i < 10; i++) idle.add(new Socket("127.0.0.1", srv.port()));
            for (Socket s : idle) {
                s.setSoTimeout(3_000);
                InputStream in = s.getInputStream();
                assertEquals(-1, in.read(), "server closed the idle connection");
                s.close();
            }
            for (int i = 0; i < 100 && srv.openSessions() > 0; i++) Thread.sleep(20);
            assertEquals(0, srv.openSessions(), "all permits released");
        }
    }

    /** T-35: identity comes only from LOGIN/RESUME on this connection. */
    @Test
    void t35_identityFromTokenOnly() throws Exception {
        try (Server srv = start(8); TestClient a = new TestClient(srv.port()); TestClient b = new TestClient(srv.port())) {
            assertEquals("ERR r1 UNAUTHORIZED", b.call("HOLD r1 st1 A1"));
            assertEquals("ERR r2 UNAUTHORIZED", b.call("RESUME r2 00000000-0000-4000-8000-000000000000"));
            a.login("alice");
            b.login("bob");
            String holdId = a.call("HOLD r3 st1 A1").split(" ")[2];
            assertEquals("ERR r4 NOT_OWNER", b.call("CONFIRM r4 " + holdId));
            assertEquals("ERR r5 BAD_REQUEST", b.call("CONFIRM r5 " + holdId + " alice"), "no user field accepted");
            assertTrue(a.call("CONFIRM r6 " + holdId).startsWith("OK r6 "));
        }
    }

    @Test
    void shutdownClosesClients() throws Exception {
        Server srv = start(8);
        try (TestClient a = new TestClient(srv.port())) {
            a.login("alice");
            a.call("HOLD r1 st1 A1");
            srv.close();
            assertNull(a.readLine(), "server closed the connection");
            assertEquals(0, srv.booking().activeHoldCount(), "holds released on the way out");
        }
    }

    @Test
    void blankLinesAreIgnored() throws Exception {
        try (Server srv = start(8); TestClient a = new TestClient(srv.port())) {
            a.out.write("\n\r\n".getBytes(StandardCharsets.UTF_8));
            assertTrue(a.call("LOGIN r1 alice").startsWith("OK r1 "));
        }
    }
}
