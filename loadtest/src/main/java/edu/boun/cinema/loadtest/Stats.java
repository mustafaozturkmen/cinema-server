package edu.boun.cinema.loadtest;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/** Reply-code counters and latency percentiles, shared by the bot threads. */
final class Stats {
    private final ConcurrentHashMap<String, AtomicLong> codes = new ConcurrentHashMap<>();
    private final List<Long> latUs = Collections.synchronizedList(new ArrayList<>());

    /** Counts "OK" or the ERR code of a reply line. */
    String record(String reply, long startNanos) {
        latUs.add((System.nanoTime() - startNanos) / 1_000);
        String code = code(reply);
        codes.computeIfAbsent(code, k -> new AtomicLong()).incrementAndGet();
        return code;
    }

    void count(String what) { codes.computeIfAbsent(what, k -> new AtomicLong()).incrementAndGet(); }

    long get(String code) { AtomicLong n = codes.get(code); return n == null ? 0 : n.get(); }

    static String code(String reply) {
        String[] f = reply.split(" ", 4);
        return f[0].equals("OK") ? "OK" : f.length > 2 ? f[2] : reply;
    }

    String codes() { return new TreeMap<>(Map.copyOf(codes)).toString(); }

    long ops() { return latUs.size(); }

    String latency() {
        List<Long> l;
        synchronized (latUs) { l = new ArrayList<>(latUs); }
        if (l.isEmpty()) return "n/a";
        Collections.sort(l);
        return String.format("p50=%.1fms p95=%.1fms p99=%.1fms max=%.1fms", pct(l, 50), pct(l, 95), pct(l, 99), l.get(l.size() - 1) / 1000.0);
    }

    private static double pct(List<Long> sorted, int p) {
        return sorted.get(Math.min(sorted.size() - 1, (int) Math.ceil(p / 100.0 * sorted.size()) - 1)) / 1000.0;
    }

    /** Live thread count of the server process (Linux /proc), or -1 if unknown. */
    static int threads(long pid) {
        if (pid <= 0) return -1;
        try {
            for (String line : Files.readAllLines(Path.of("/proc/" + pid + "/status")))
                if (line.startsWith("Threads:")) return Integer.parseInt(line.substring(8).trim());
        } catch (IOException | NumberFormatException e) {
            return -1;
        }
        return -1;
    }
}
