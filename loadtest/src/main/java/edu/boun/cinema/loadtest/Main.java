package edu.boun.cinema.loadtest;

import edu.boun.cinema.protocol.Protocol;
import edu.boun.cinema.protocol.SeatPlan;

import java.io.IOException;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Load-test bots against a running server.
 * <pre>
 *   race          --bots 200 --seat E6 --rounds 20 [--st st1]      same-seat race, exactly 1 winner per round (T-02)
 *   random        --users 100 --seconds 60 [--sts st1,st2]        random multi-seat ops, then invariants (T-29/T-43)
 *   readers       --readers 50 --bookers 5 --seconds 10           snapshot flood while booking (readers-writers)
 *   deadlock-demo --pairs 4 --seconds 15                          opposite-order holds; run against --unordered
 * common: --host 127.0.0.1 --port 5050 [--pid serverPid] (thread counts from /proc)
 * </pre>
 */
public final class Main {
    private Main() {}

    private static final SeatPlan PLAN = new SeatPlan(Protocol.DEFAULT_PLAN);
    /** --ports 5050,5051,5052: bot i connects to PORTS[i % n] (null = everyone on --port). */
    private static List<Integer> PORTS;

    public static void main(String[] args) throws Exception {
        if (args.length == 0 || args[0].startsWith("-")) { usage(); System.exit(2); }
        Map<String, String> o = options(args);
        String host = o.getOrDefault("host", "127.0.0.1");
        int port = Integer.parseInt(o.getOrDefault("port", "" + Protocol.DEFAULT_PORT));
        if (o.containsKey("ports")) {                               // C2 cluster: bots round-robin over the nodes
            List<Integer> ps = new ArrayList<>();
            for (String x : o.get("ports").split(",")) ps.add(Integer.parseInt(x.trim()));
            PORTS = List.copyOf(ps);
            port = PORTS.get(0);
            System.out.println("cluster mode: bots spread round-robin over ports " + PORTS);
        }
        long pid = Long.parseLong(o.getOrDefault("pid", "0"));
        int code;
        try {
            code = run(args[0], o, host, port, pid);
        } catch (Exception e) {
            System.out.println("loadtest failed: " + e);
            code = 1;
        }
        System.exit(code);                                         // also stops any stuck bot threads
    }

    private static int run(String cmd, Map<String, String> o, String host, int port, long pid) throws Exception {
        return switch (cmd) {
            case "race" -> race(host, port, pid, num(o, "bots", 200), o.getOrDefault("seat", "E6"), num(o, "rounds", 20), o.getOrDefault("st", "st1"));
            case "random" -> random(host, port, pid, num(o, "users", 100), num(o, "seconds", 60),
                    List.of(o.getOrDefault("sts", "st1,st2").split(",")), num(o, "seats", 30), num(o, "settle", 0), num(o, "think-ms", 10));
            case "readers" -> readers(host, port, pid, num(o, "readers", 50), num(o, "bookers", 5), num(o, "seconds", 10), o.getOrDefault("st", "st1"));
            case "deadlock-demo" -> deadlock(host, port, num(o, "pairs", 4), num(o, "seconds", 15), o.getOrDefault("st", "st1"));
            default -> { usage(); yield 2; }
        };
    }

    // ---------------------------------------------------------------- race (T-02 over the network)

    static int race(String host, int port, long pid, int n, String seat, int rounds, String st) throws Exception {
        System.out.printf("race: %d bots, seat %s of %s, %d rounds, server threads=%s%n", n, seat, st, rounds, threads(pid));
        List<Bot> bots = connect(host, port, "racer", n);
        if (bots == null) return 1;
        ExecutorService pool = Executors.newFixedThreadPool(n);
        int exact = 0, maxWinners = 0;
        try {
            Bot first = bots.get(0);
            String snap = first.call(Protocol.SUBSCRIBE, st);
            first.call(Protocol.UNSUBSCRIBE, st);
            int idx = PLAN.indexOf(seat);
            if (!snap.startsWith("OK") || idx < 0 || snap.split(" ")[4].charAt(idx) != Protocol.FREE) {
                System.out.println("seat " + seat + " of " + st + " is not free (" + snap + "), pick another --seat");
                return 1;
            }
            for (int r = 1; r <= rounds; r++) {
                CountDownLatch ready = new CountDownLatch(n), go = new CountDownLatch(1);
                List<Future<String>> fs = new ArrayList<>();
                for (Bot b : bots) {
                    fs.add(pool.submit(() -> {
                        ready.countDown();
                        go.await();                             // all bots fire at the same instant
                        return b.call(Protocol.HOLD, st, seat);
                    }));
                }
                ready.await();
                long t0 = System.nanoTime();
                go.countDown();
                List<String> winners = new ArrayList<>();
                Map<String, Integer> other = new HashMap<>();
                int unavailable = 0;
                for (int i = 0; i < n; i++) {
                    String reply;
                    try {
                        reply = fs.get(i).get(30, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        reply = "ERR - " + e.getClass().getSimpleName();
                    }
                    String code = Stats.code(reply);
                    if (code.equals("OK")) winners.add(bots.get(i).name + ":" + reply.split(" ")[2]);
                    else if (code.equals("SEAT_UNAVAILABLE")) unavailable++;
                    else other.merge(code, 1, Integer::sum);
                }
                long ms = (System.nanoTime() - t0) / 1_000_000;
                System.out.printf("round %3d: winners=%d %s  unavailable=%d  other=%s  (%d ms)%n",
                        r, winners.size(), winners.size() <= 3 ? winners : winners.subList(0, 3) + "...", unavailable, other, ms);
                if (winners.size() == 1) exact++;
                maxWinners = Math.max(maxWinners, winners.size());
                for (String w : winners) {                      // free the seat for the next round
                    String[] p = w.split(":");
                    bots.get(Integer.parseInt(p[0].substring("racer_".length()))).call(Protocol.RELEASE, p[1]);
                }
            }
        } finally {
            pool.shutdownNow();
            bots.forEach(Bot::close);
        }
        if (exact == rounds) {
            System.out.printf("RACE RESULT: %d/%d rounds had exactly 1 winner -> no double booking%n", exact, rounds);
            return 0;
        }
        System.out.printf("RACE RESULT: only %d/%d rounds had exactly 1 winner; up to %d bots got %s -> DOUBLE BOOKING%n",
                exact, rounds, maxWinners, seat);
        return 1;
    }

    // ---------------------------------------------------------------- random (T-29, T-43 over the network)

    static int random(String host, int port, long pid, int users, int seconds, List<String> sts, int seatPool, int settle,
                      int thinkMs) throws Exception {
        int threadsBefore = Stats.threads(pid);
        System.out.printf("random: %d users for %d s on %s (first %d seats, think %d ms), server threads before=%s%n",
                users, seconds, sts, seatPool, thinkMs, threadsBefore < 0 ? "? (pass --pid)" : threadsBefore);
        List<Bot> bots = connect(host, port, "rnd", users);
        if (bots == null) return 1;
        List<String> seats = PLAN.ids().subList(0, Math.min(seatPool, PLAN.capacity()));
        Stats stats = new Stats();
        Map<String, String[]> ledger = new ConcurrentHashMap<>();   // bookingId -> {stId, seats}, confirmed minus cancelled
        AtomicLong timeouts = new AtomicLong();
        AtomicLong peakThreads = new AtomicLong(Stats.threads(pid));
        long seed = System.nanoTime();
        System.out.println("seed=" + seed);
        long end = System.nanoTime() + seconds * 1_000_000_000L;
        ExecutorService pool = Executors.newFixedThreadPool(users);
        List<Future<Integer>> fs = new ArrayList<>();
        for (int u = 0; u < users; u++) {
            Bot b = bots.get(u);
            Random rnd = new Random(seed + u);
            fs.add(pool.submit(() -> userLoop(b, rnd, sts, seats, end, stats, ledger, timeouts, thinkMs)));
        }
        while (System.nanoTime() < end) {
            Thread.sleep(Math.min(5_000, Math.max(1, (end - System.nanoTime()) / 1_000_000)));
            int t = Stats.threads(pid);
            peakThreads.accumulateAndGet(t, Math::max);
            System.out.printf("  ... ops=%d %s server threads=%s%n", stats.ops(), stats.codes(), t < 0 ? "?" : t);
        }
        int mismatches = 0;
        for (Future<Integer> f : fs) mismatches += f.get(30, TimeUnit.SECONDS);
        pool.shutdown();
        long events = 0, gaps = 0;
        for (Bot b : bots) { events += b.events.get(); gaps += b.seqGaps.get(); b.close(); }
        Thread.sleep(1_500);                                     // server releases holds of closed connections

        List<String> bad = new ArrayList<>();
        if (mismatches > 0) bad.add(mismatches + " users: MYBOOKINGS != client ledger");
        Set<String> ledgerSeats = new HashSet<>();
        for (String[] b : ledger.values())
            for (String s : b[1].split(";")) if (!ledgerSeats.add(b[0] + ":" + s)) bad.add("seat " + b[0] + ":" + s + " in two bookings");
        Map<String, String> firstSnap = new HashMap<>();
        for (int checkPort : PORTS == null ? List.of(port) : PORTS)
        try (Bot checker = new Bot(host, checkPort, "checker_" + (seed % 1000))) {
            checker.login();
            if (PORTS != null) System.out.println(" node on port " + checkPort + ":");
            for (String st : sts) {
                String snap = checker.call(Protocol.SUBSCRIBE, st);
                String view = snap.substring(snap.indexOf(' ', 3) + 1);   // seq, plan, seat states
                String prev = firstSnap.putIfAbsent(st, view);
                if (prev != null && !prev.equals(view))
                    bad.add(st + ": port " + checkPort + " shows a different seq/seat map than port " + PORTS.get(0));
                String states = snap.split(" ")[4];
                int f = 0, h = 0, bk = 0;
                Set<String> booked = new HashSet<>();
                for (int i = 0; i < states.length(); i++) {
                    char c = states.charAt(i);
                    if (c == 'F') f++;
                    else if (c == 'H') h++;
                    else if (c == 'B') { bk++; booked.add(st + ":" + PLAN.id(i)); }
                    else bad.add(st + " " + PLAN.id(i) + ": unexpected state " + c);
                }
                Set<String> mine = new HashSet<>();
                for (String s : ledgerSeats) if (s.startsWith(st + ":")) mine.add(s);
                System.out.printf("  %s: free=%d held=%d booked=%d (capacity %d), ledger booked=%d%n", st, f, h, bk, states.length(), mine.size());
                if (f + h + bk != PLAN.capacity()) bad.add(st + ": free+held+booked != capacity");
                if (h != 0) bad.add(st + ": " + h + " seats still HELD after every user disconnected");
                if (!booked.equals(mine)) bad.add(st + ": booked seats != union of client ledgers");
            }
        }
        if (stats.get("INTERNAL_ERROR") > 0) bad.add(stats.get("INTERNAL_ERROR") + " INTERNAL_ERROR replies");
        if (timeouts.get() > 0) bad.add(timeouts.get() + " requests timed out");
        if (gaps > 0) bad.add(gaps + " EVENT seq gaps");
        System.out.printf("ops=%d codes=%s%nlatency %s%nevents received=%d, seq gaps=%d, timeouts=%d%n",
                stats.ops(), stats.codes(), stats.latency(), events, gaps, timeouts.get());
        if (settle > 0) {
            System.out.printf("waiting %d s for idle pool threads to time out...%n", settle);
            Thread.sleep(settle * 1000L);
        }
        if (pid > 0) System.out.printf("server threads: before=%d peak=%d after=%d%n", threadsBefore, peakThreads.get(), Stats.threads(pid));
        if (bad.isEmpty()) {
            System.out.println("INVARIANTS: OK (no seat with two owners, free+held+booked=capacity, booked == ledgers, no INTERNAL_ERROR)");
            return 0;
        }
        System.out.println("INVARIANTS: VIOLATED");
        bad.forEach(x -> System.out.println("  " + x));
        return 1;
    }

    /** 60% HOLD 1-4 shuffled seats (then 70% CONFIRM / 20% RELEASE / 10% abandon), 20% CANCEL, 20% snapshot. */
    private static int userLoop(Bot b, Random rnd, List<String> sts, List<String> seats, long end, Stats stats,
                                Map<String, String[]> ledger, AtomicLong timeouts, int thinkMs) throws IOException, InterruptedException {
        List<String> mine = new ArrayList<>();
        while (System.nanoTime() < end && !b.closed) {
            if (thinkMs > 0) Thread.sleep(rnd.nextInt(2 * thinkMs + 1));   // user think time, avg thinkMs
            try {
                double p = rnd.nextDouble();
                String st = sts.get(rnd.nextInt(sts.size()));
                if (p < 0.6) {
                    List<String> pick = new ArrayList<>(seats);
                    Collections.shuffle(pick, rnd);
                    long t0 = System.nanoTime();
                    String h = b.call(Protocol.HOLD, st, String.join(",", pick.subList(0, 1 + rnd.nextInt(4))));
                    if (!stats.record(h, t0).equals("OK")) continue;
                    String holdId = h.split(" ")[2];
                    double q = rnd.nextDouble();
                    if (q < 0.7) {
                        t0 = System.nanoTime();
                        String c = b.call(Protocol.CONFIRM, holdId);
                        if (stats.record(c, t0).equals("OK")) {
                            String bid = c.split(" ")[2];
                            mine.add(bid);
                            ledger.put(bid, new String[]{st, null});
                        }
                    } else if (q < 0.9) {
                        t0 = System.nanoTime();
                        stats.record(b.call(Protocol.RELEASE, holdId), t0);
                    }
                } else if (p < 0.8) {
                    if (mine.isEmpty()) continue;
                    String bid = mine.remove(rnd.nextInt(mine.size()));
                    long t0 = System.nanoTime();
                    if (stats.record(b.call(Protocol.CANCEL, bid), t0).equals("OK")) ledger.remove(bid);
                } else {
                    long t0 = System.nanoTime();
                    stats.record(b.call(Protocol.SUBSCRIBE, st), t0);
                    b.call(Protocol.UNSUBSCRIBE, st);
                }
            } catch (TimeoutException e) {
                timeouts.incrementAndGet();
            }
        }
        // Compare the server's MYBOOKINGS with this user's ledger, and fill in the seats.
        try {
            String r = b.call(Protocol.MYBOOKINGS);
            Set<String> server = new HashSet<>();
            String[] f = r.split(" ");
            if (f.length > 2) for (String item : f[2].split(",")) {
                String[] p = item.split(":");
                server.add(p[0]);
                String[] l = ledger.get(p[0]);
                if (l != null) l[1] = p[2];
            }
            return server.equals(new HashSet<>(mine)) ? 0 : 1;
        } catch (TimeoutException e) {
            timeouts.incrementAndGet();
            return 1;
        }
    }

    // ---------------------------------------------------------------- readers (L3 readers-writers)

    static int readers(String host, int port, long pid, int nReaders, int nBookers, int seconds, String st) throws Exception {
        System.out.printf("readers: %d snapshot readers + %d bookers on %s for %d s, server threads=%s%n", nReaders, nBookers, st, seconds, threads(pid));
        List<Bot> readers = connect(host, port, "reader", nReaders), bookers = connect(host, port, "booker", nBookers);
        if (readers == null || bookers == null) return 1;
        Stats reads = new Stats(), books = new Stats();
        long end = System.nanoTime() + seconds * 1_000_000_000L;
        ExecutorService pool = Executors.newFixedThreadPool(nReaders + nBookers);
        List<Future<?>> fs = new ArrayList<>();
        for (Bot r : readers) fs.add(pool.submit(() -> {
            while (System.nanoTime() < end) {
                long t0 = System.nanoTime();
                reads.record(r.call(Protocol.SUBSCRIBE, st), t0);
                r.call(Protocol.UNSUBSCRIBE, st);
            }
            return null;
        }));
        for (int i = 0; i < nBookers; i++) {
            Bot b = bookers.get(i);
            String seats = PLAN.id(40 + 2 * i) + "," + PLAN.id(41 + 2 * i);   // own seats: no conflicts between bookers
            fs.add(pool.submit(() -> {
                while (System.nanoTime() < end) {
                    long t0 = System.nanoTime();
                    String h = b.call(Protocol.HOLD, st, seats);
                    if (books.record(h, t0).equals("OK")) b.call(Protocol.RELEASE, h.split(" ")[2]);
                }
                return null;
            }));
        }
        for (Future<?> f : fs) f.get(seconds + 30L, TimeUnit.SECONDS);
        pool.shutdown();
        readers.forEach(Bot::close);
        bookers.forEach(Bot::close);
        System.out.printf("snapshots: %d (%.0f/s) %s  latency %s%n", reads.ops(), reads.ops() / (double) seconds, reads.codes(), reads.latency());
        System.out.printf("holds:     %d (%.0f/s) %s  latency %s%n", books.ops(), books.ops() / (double) seconds, books.codes(), books.latency());
        System.out.println("fair ReentrantReadWriteLock: booker latency stays bounded while readers flood");
        return books.get("INTERNAL_ERROR") + reads.get("INTERNAL_ERROR") == 0 ? 0 : 1;
    }

    // ---------------------------------------------------------------- deadlock demo (run against --unordered)

    static int deadlock(String host, int port, int pairs, int seconds, String st) throws Exception {
        System.out.printf("deadlock-demo: %d bot pairs hold [x,y] vs [y,x] on %s for %d s%n", pairs, st, seconds);
        List<Bot> bots = connect(host, port, "dl", 2 * pairs);
        if (bots == null) return 1;
        AtomicBoolean stalled = new AtomicBoolean();
        AtomicLong rounds = new AtomicLong();
        long end = System.nanoTime() + seconds * 1_000_000_000L;
        ExecutorService pool = Executors.newFixedThreadPool(2 * pairs);
        List<Future<?>> fs = new ArrayList<>();
        for (int p = 0; p < pairs; p++) {
            String x = PLAN.id(60 + 2 * p), y = PLAN.id(61 + 2 * p);
            CyclicBarrier gate = new CyclicBarrier(2);
            for (int k = 0; k < 2; k++) {
                Bot b = bots.get(2 * p + k);
                String order = k == 0 ? x + "," + y : y + "," + x;
                fs.add(pool.submit(() -> {
                    while (System.nanoTime() < end && !stalled.get()) {
                        try {
                            gate.await(10, TimeUnit.SECONDS);      // both of the pair fire together
                        } catch (Exception e) {
                            return null;                         // partner finished or stalled
                        }
                        try {
                            String h = b.call(Protocol.HOLD, st, order);
                            if (h.startsWith("OK")) b.call(Protocol.RELEASE, h.split(" ")[2]);
                            rounds.incrementAndGet();
                        } catch (TimeoutException e) {               // no reply in 5 s: the server thread is stuck
                            if (stalled.compareAndSet(false, true))
                                System.out.printf("STALL: %s sent HOLD %s %s and got no reply in %d s%n", b.name, st, order, Bot.TIMEOUT_MS / 1000);
                            gate.reset();
                            return null;
                        }
                    }
                    return null;
                }));
            }
        }
        for (Future<?> f : fs) f.get(seconds + 30L, TimeUnit.SECONDS);
        pool.shutdownNow();
        bots.forEach(Bot::close);
        if (stalled.get()) {
            System.out.println("DEADLOCK: server threads are stuck in a circular wait after " + rounds.get()
                    + " holds; look for 'DEADLOCK detected' in the server log (watchdog). Restart the server without --unordered.");
            return 3;
        }
        System.out.println("no deadlock: " + rounds.get() + " opposite-order holds in " + seconds + " s (sorted locks break circular wait)");
        return 0;
    }

    // ---------------------------------------------------------------- helpers

    private static List<Bot> connect(String host, int port, String prefix, int n) throws Exception {
        List<Bot> bots = new ArrayList<>();
        try {
            for (int i = 0; i < n; i++) {
                Bot b = new Bot(host, PORTS == null ? port : PORTS.get(i % PORTS.size()), String.format("%s_%03d", prefix, i));
                bots.add(b);
                b.login();
            }
            return bots;
        } catch (IOException | TimeoutException e) {
            System.out.println("could not log in " + n + " bots (" + bots.size() + " connected): " + e.getMessage()
                    + (bots.isEmpty() || !bots.get(bots.size() - 1).busy ? "" : " -- server said BUSY, raise --max-clients"));
            bots.forEach(Bot::close);
            return null;
        }
    }

    private static String threads(long pid) {
        int t = Stats.threads(pid);
        return t < 0 ? "? (pass --pid)" : Integer.toString(t);
    }

    private static Map<String, String> options(String[] args) {
        Map<String, String> o = new HashMap<>();
        for (int i = 1; i < args.length; i++) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) throw new IllegalArgumentException("bad option " + args[i]);
            o.put(args[i].substring(2), args[++i]);
        }
        return o;
    }

    private static int num(Map<String, String> o, String k, int def) { return Integer.parseInt(o.getOrDefault(k, "" + def)); }

    private static void usage() {
        System.err.println("""
                usage: loadtest <command> [--host 127.0.0.1] [--port 5050 | --ports 5050,5051,5052] [--pid serverPid] [options]
                  --ports: C2 cluster, bots spread round-robin over the nodes
                  race          --bots 200 --seat E6 --rounds 20 [--st st1]
                  random        --users 100 --seconds 60 [--sts st1,st2] [--seats 30] [--think-ms 10] [--settle 35]
                  readers       --readers 50 --bookers 5 --seconds 10 [--st st1]
                  deadlock-demo --pairs 4 --seconds 15 [--st st1]   (start the server with --unordered)""");
    }
}
