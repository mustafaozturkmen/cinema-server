package edu.boun.cinema.server;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.Arrays;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** L4-1 deadlock detection: every 2 s ask the JVM for a cycle in the wait-for graph and print it. */
final class Watchdog implements AutoCloseable {
    private final ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "watchdog");
        t.setDaemon(true);
        return t;
    });
    private final ThreadMXBean mx = ManagementFactory.getThreadMXBean();
    private final BookingService booking;
    private final Supplier<String> stats;
    private long[] lastCycle = new long[0];
    private String lastStats = "";
    private int ticks;

    Watchdog(BookingService booking, Supplier<String> stats, long intervalMs) {
        this.booking = booking;
        this.stats = stats;
        exec.scheduleAtFixedRate(this::tick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    private void tick() {
        try {
            long[] ids = mx.findDeadlockedThreads();             // monitors + ownable synchronizers (our seat locks)
            if (ids != null) {
                Arrays.sort(ids);
                if (!Arrays.equals(ids, lastCycle) || ticks % 5 == 0) Log.warn(describe(ids));
                lastCycle = ids;
            } else {
                lastCycle = new long[0];
            }
            if (++ticks % 5 == 0) {                               // every ~10 s, only if something changed
                String s = stats.get();
                if (!s.equals(lastStats)) Log.info("STATS " + s);
                lastStats = s;
            }
        } catch (RuntimeException e) {
            Log.warn("watchdog error: " + e);
        }
    }

    /** The cycle as a resource-allocation graph: thread -> lock -> owning thread. */
    String describe(long[] ids) {
        StringBuilder sb = new StringBuilder("DEADLOCK detected: " + ids.length + " threads in a wait-for cycle (L4-1 RAG)");
        for (ThreadInfo ti : mx.getThreadInfo(ids)) {
            if (ti == null) continue;
            String trace = booking.describeWait(ti.getThreadName());
            sb.append("\n    \"").append(ti.getThreadName()).append("\" ")
                    .append(trace != null ? trace : "waits")
                    .append("  -> lock ").append(ti.getLockName())
                    .append(" is held by \"").append(ti.getLockOwnerName()).append('"');
        }
        sb.append("\n    fix: lock seats in ascending order (resource ordering breaks circular wait); restart without --unordered");
        return sb.toString();
    }

    static int threadCount() { return ManagementFactory.getThreadMXBean().getThreadCount(); }

    @Override
    public void close() {
        exec.shutdownNow();
    }
}
