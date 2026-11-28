package edu.boun.cinema.server;

import edu.boun.cinema.server.BookingService.Result;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static edu.boun.cinema.server.Fixtures.*;
import static org.junit.jupiter.api.Assertions.*;

/** Shows that the demo-only modes really break. Tagged "demo": run with ./gradlew :server:demoTest. */
@Tag("demo")
class DemoModesTest {

    /** --unordered: [A1,A2] vs [A2,A1] in tap order with lock() deadlocks; ThreadMXBean finds the cycle. */
    @Test
    void unorderedModeDeadlocks() throws Exception {
        Catalog c = new Catalog();
        BookingService svc = new BookingService(c, new MutableClock(0), TTL, LockMode.UNORDERED, EventSink.NONE);
        Showtime st = showtime(c, "st1");
        Runnable a = () -> loop(svc, st, "alice", seats("A1", "A2"));
        Runnable b = () -> loop(svc, st, "bob", seats("A2", "A1"));
        Thread ta = new Thread(a, "booker-alice"), tb = new Thread(b, "booker-bob");
        ta.setDaemon(true);                                    // they never return; let the JVM exit
        tb.setDaemon(true);
        ta.start();
        tb.start();
        ThreadMXBean mx = ManagementFactory.getThreadMXBean();
        long[] ids = null;
        for (int i = 0; i < 200 && ids == null; i++) {
            Thread.sleep(50);
            ids = mx.findDeadlockedThreads();
        }
        assertNotNull(ids, "expected a deadlock within 10 s");
        for (ThreadInfo ti : mx.getThreadInfo(ids)) {
            System.out.println("DEADLOCK: \"" + ti.getThreadName() + "\" waits for " + ti.getLockName()
                    + " owned by \"" + ti.getLockOwnerName() + "\"  [" + svc.describeWait(ti.getThreadName()) + "]");
        }
        assertEquals(2, ids.length);
    }

    private static void loop(BookingService svc, Showtime st, String user, List<String> seats) {
        while (true) {
            Result r = svc.hold(user, st.id, seats);
            if (r.ok()) svc.release(user, r.id());
        }
    }

    /** --unsafe: no locks + yield between check and set; some round gives the same seat to several users. */
    @Test
    void unsafeModeDoubleBooks() throws Exception {
        final int n = 50;
        Catalog c = new Catalog();
        BookingService svc = new BookingService(c, new MutableClock(0), TTL, LockMode.UNSAFE, EventSink.NONE);
        ExecutorService pool = Executors.newFixedThreadPool(n);
        int maxWinners = 0;
        try {
            for (int round = 0; round < 200 && maxWinners < 2; round++) {
                Showtime st = showtime(c, "u" + round);
                CountDownLatch go = new CountDownLatch(1);
                List<Future<Result>> fs = new ArrayList<>();
                for (int i = 0; i < n; i++) {
                    String user = "u" + i;
                    fs.add(pool.submit(() -> { go.await(); return svc.hold(user, st.id, seats("E5")); }));
                }
                go.countDown();
                int winners = 0;
                for (Future<Result> f : fs) if (f.get().ok()) winners++;
                maxWinners = Math.max(maxWinners, winners);
            }
        } finally {
            pool.shutdownNow();
        }
        System.out.println("UNSAFE: up to " + maxWinners + " users got OK for the same seat");
        assertTrue(maxWinners >= 2, "unsafe mode should double-book");
    }
}
