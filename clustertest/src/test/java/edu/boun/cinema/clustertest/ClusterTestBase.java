package edu.boun.cinema.clustertest;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInfo;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.fail;

/** Starts/stops the cluster per test and offers the shared assertions. */
abstract class ClusterTestBase {
    protected Cluster cluster;
    private final List<Client> clients = new CopyOnWriteArrayList<>();
    private String testName;
    protected final ExecutorService pool = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "test-worker");
        t.setDaemon(true);
        return t;
    });

    @BeforeEach
    void name(TestInfo info) {
        testName = info.getTestClass().map(Class::getSimpleName).orElse("T") + "." + info.getTestMethod().map(m -> m.getName()).orElse("m");
    }

    @AfterEach
    void tearDown() {
        for (Client c : clients) c.close();
        clients.clear();
        pool.shutdownNow();
        if (cluster != null) {
            System.out.println("[" + testName + "] node logs: " + cluster.logDir.toAbsolutePath());
            cluster.close();
            cluster = null;
        }
    }

    /** Skips the test in the harness self-check, where all "nodes" are one process. */
    protected static void assumeRealCluster() {
        org.junit.jupiter.api.Assumptions.assumeFalse(Cluster.SELFTEST, "needs separate node processes");
    }

    protected Cluster.Builder builder() { return Cluster.builder(testName); }

    protected Cluster start(Cluster.Builder b) throws Exception {
        cluster = b.start();
        return cluster;
    }

    protected Cluster startCluster() throws Exception { return start(builder()); }

    /** A logged-in client on node {@code id}, closed automatically after the test. */
    protected Client client(int id, String user) throws Exception {
        Client c = cluster.node(id).client();
        clients.add(c);
        if (user != null) c.login(user);
        return c;
    }

    protected Client raw(int id) throws Exception { return client(id, null); }

    // ------------------------------------------------------------ assertions

    /**
     * Waits until a fresh viewer (no holds) on every live node sees the same seq and seat states for {@code st}
     * (spec 4.2), and returns that snapshot.
     */
    protected Client.Snap assertConverged(String st) throws Exception {
        return assertConverged(st, Duration.ofSeconds(10));
    }

    protected Client.Snap assertConverged(String st, Duration timeout) throws Exception {
        List<Client> obs = new ArrayList<>();
        try {
            for (Cluster.Node n : cluster.live()) {
                Client c = n.client();
                c.login("obs" + n.id);
                obs.add(c);
            }
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                List<Client.Snap> snaps = new ArrayList<>();
                for (Client c : obs) snaps.add(c.peek(st));
                boolean same = snaps.stream().allMatch(s -> s.seq() == snaps.get(0).seq() && s.states().equals(snaps.get(0).states()));
                if (same) return snaps.get(0);
                if (System.nanoTime() > deadline) {
                    StringBuilder sb = new StringBuilder("nodes disagree on " + st + " after " + timeout.toSeconds() + " s:\n");
                    for (int i = 0; i < obs.size(); i++)
                        sb.append("  ").append(obs.get(i).label).append(" seq=").append(snaps.get(i).seq())
                                .append(' ').append(snaps.get(i).states()).append('\n');
                    fail(sb.toString());
                }
                Thread.sleep(100);
            }
        } finally {
            obs.forEach(Client::close);
        }
    }

    /** SHOWTIMES freeSeats is the same on every live node (spec 4.2). */
    protected Map<String, Integer> assertFreeSeatsAgree() throws Exception {
        List<Client> obs = new ArrayList<>();
        try {
            for (Cluster.Node n : cluster.live()) {
                Client c = n.client();
                c.login("fs" + n.id);
                obs.add(c);
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (true) {
                List<Map<String, Integer>> all = new ArrayList<>();
                for (Client c : obs) all.add(c.freeSeats());
                if (all.stream().allMatch(m -> m.equals(all.get(0)))) return all.get(0);
                if (System.nanoTime() > deadline) fail("SHOWTIMES freeSeats differ across nodes: " + all);
                Thread.sleep(100);
            }
        } finally {
            obs.forEach(Client::close);
        }
    }

    /** Polls {@code cond} every 50 ms until true, or fails with {@code msg}. */
    protected static void await(Duration timeout, Callable<Boolean> cond, String msg) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!cond.call()) {
            if (System.nanoTime() > deadline) fail(msg + " (waited " + timeout.toMillis() + " ms)");
            Thread.sleep(50);
        }
    }

    /** Runs every task at the same moment (CyclicBarrier) and returns their results in order. */
    protected <T> List<T> together(List<Callable<T>> tasks) throws Exception {
        CyclicBarrier gate = new CyclicBarrier(tasks.size());
        List<Future<T>> fs = new ArrayList<>();
        for (Callable<T> t : tasks) fs.add(pool.submit(() -> { gate.await(10, TimeUnit.SECONDS); return t.call(); }));
        List<T> out = new ArrayList<>();
        for (Future<T> f : fs) out.add(f.get(60, TimeUnit.SECONDS));
        return out;
    }

    protected static long count(List<String> replies, String code) {
        return replies.stream().filter(r -> Client.code(r).equals(code)).count();
    }

    protected static String holdId(String okReply) {
        if (!okReply.startsWith("OK ")) fail("expected OK, got " + okReply);
        return okReply.split(" ")[2];
    }

    /** Seat id for round r (0..87), walking the plan. */
    protected static String seat(int r) { return Client.PLAN.id(r % Client.PLAN.capacity()); }
}
