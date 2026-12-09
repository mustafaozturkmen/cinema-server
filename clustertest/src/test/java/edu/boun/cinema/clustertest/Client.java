package edu.boun.cinema.clustertest;

import edu.boun.cinema.protocol.Protocol;
import edu.boun.cinema.protocol.SeatPlan;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * A phone-protocol client with its own reader thread: replies are matched to requests by reqId,
 * EVENT lines are queued, so one client can be used from a test thread while events keep arriving.
 */
final class Client implements AutoCloseable {
    static final Duration CALL_TIMEOUT = Duration.ofSeconds(20);
    static final SeatPlan PLAN = new SeatPlan(Protocol.DEFAULT_PLAN);
    private static final AtomicInteger IDS = new AtomicInteger();

    /** {@code idx} counts EVENT lines on this connection in arrival order (1, 2, ...). */
    record Event(String st, long seq, char state, List<String> seats, String line, long idx) {
        static Event parse(String line) { return parse(line, 0); }

        static Event parse(String line, long idx) {
            String[] f = line.split(" ");
            return new Event(f[1], Long.parseLong(f[2]), f[3].charAt(0), List.of(f[4].split(",")), line, idx);
        }
    }

    private final java.util.concurrent.atomic.AtomicLong eventsSeen = new java.util.concurrent.atomic.AtomicLong();
    private final Map<String, Long> eventMarkAtReply = new ConcurrentHashMap<>();

    record Snap(long seq, String plan, String states) {
        char state(String seat) { return states.charAt(PLAN.indexOf(seat)); }
    }

    final String label;
    private final Socket socket;
    private final OutputStream out;
    private final Map<String, CompletableFuture<String>> pending = new ConcurrentHashMap<>();
    final LinkedBlockingQueue<Event> events = new LinkedBlockingQueue<>();
    final List<String> other = java.util.Collections.synchronizedList(new ArrayList<>());
    private volatile boolean closed;
    volatile String user;

    private Client(String label, int port) throws IOException {
        this.label = label;
        socket = new Socket("127.0.0.1", port);
        socket.setTcpNoDelay(true);
        out = socket.getOutputStream();
        BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        Thread t = new Thread(() -> readLoop(in), "client-" + label);
        t.setDaemon(true);
        t.start();
    }

    static Client connect(Cluster.Node node) throws IOException { return new Client(node.name(), node.port); }

    private void readLoop(BufferedReader in) {
        try {
            String l;
            while ((l = in.readLine()) != null) {
                if (l.startsWith("EVENT ")) {
                    events.add(Event.parse(l, eventsSeen.incrementAndGet()));
                } else if (l.startsWith("OK ") || l.startsWith("ERR ")) {
                    String[] f = l.split(" ", 3);
                    eventMarkAtReply.put(f[1], eventsSeen.get());
                    CompletableFuture<String> fu = pending.remove(f[1]);
                    if (fu != null) fu.complete(l);
                    else other.add(l);
                } else {
                    other.add(l);
                }
            }
        } catch (IOException e) {
            // socket closed
        } finally {
            closed = true;
            IOException eof = new IOException("connection to " + label + " closed");
            pending.values().forEach(f -> f.completeExceptionally(eof));
        }
    }

    boolean isClosed() { return closed; }

    static String newReqId() { return "r" + IDS.incrementAndGet(); }

    /** Sends {@code cmd reqId args...} with a fresh reqId and returns the reply line. */
    String call(String cmd, String... args) throws IOException {
        return callWithId(newReqId(), cmd, args);
    }

    String callWithId(String reqId, String cmd, String... args) throws IOException {
        StringBuilder sb = new StringBuilder(cmd).append(' ').append(reqId);
        for (String a : args) sb.append(' ').append(a);
        return raw(reqId, sb.toString(), CALL_TIMEOUT);
    }

    /** Sends a line whose reqId is {@code reqId} and waits for the matching reply. */
    String raw(String reqId, String line, Duration timeout) throws IOException {
        CompletableFuture<String> f = new CompletableFuture<>();
        pending.put(reqId, f);
        if (closed) throw new IOException("connection to " + label + " closed");
        synchronized (out) {
            out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
        }
        try {
            return f.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            pending.remove(reqId);
            throw new AssertionError("no reply from " + label + " to '" + line + "' within " + timeout.toMillis() + " ms");
        } catch (ExecutionException e) {
            throw new IOException(e.getCause().getMessage() + " while waiting for '" + line + "'", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted");
        }
    }

    // ------------------------------------------------------------ typed helpers

    String login(String username) throws IOException {
        if (!Protocol.USERNAME.matcher(username).matches())
            throw new AssertionError("test bug: username '" + username + "' breaks PROTOCOL.md (3-20 chars [A-Za-z0-9_])");
        String r = call("LOGIN", username);
        if (!r.startsWith("OK ")) fail(label + " LOGIN " + username + " -> " + r);
        this.user = username;
        return r.split(" ")[2];
    }

    Snap subscribe(String st) throws IOException {
        String r = call("SUBSCRIBE", st);
        if (!r.startsWith("OK ")) fail(label + " SUBSCRIBE " + st + " -> " + r);
        String[] f = r.split(" ");
        return new Snap(Long.parseLong(f[2]), f[3], f[4]);
    }

    /** Number of EVENT lines that had arrived when the reply to {@code reqId} arrived. */
    long eventMark(String reqId) { return eventMarkAtReply.getOrDefault(reqId, -1L); }

    /** SUBSCRIBE then UNSUBSCRIBE: a one-off look at the seat map. */
    Snap peek(String st) throws IOException {
        Snap s = subscribe(st);
        call("UNSUBSCRIBE", st);
        events.removeIf(e -> e.st().equals(st));
        return s;
    }

    /** stId -> freeSeats, from SHOWTIMES of every movie. */
    Map<String, Integer> freeSeats() throws IOException {
        Map<String, Integer> m = new HashMap<>();
        for (String movie : List.of("m1", "m2", "m3")) {
            String r = call("SHOWTIMES", movie);
            if (!r.startsWith("OK ")) fail(label + " SHOWTIMES -> " + r);
            String[] f = r.split(" ");
            if (f.length < 3) continue;
            for (String item : f[2].split(",")) {
                String[] p = item.split(":");
                m.put(p[0], Integer.parseInt(p[3]));
            }
        }
        return m;
    }

    /** Booking ids listed by MYBOOKINGS (bookingId:stId:seats). */
    List<String> myBookings() throws IOException {
        String r = call("MYBOOKINGS");
        if (!r.startsWith("OK ")) fail(label + " MYBOOKINGS -> " + r);
        String[] f = r.split(" ");
        return f.length < 3 ? List.of() : List.of(f[2].split(","));
    }

    /** Next event matching {@code p}, waiting up to {@code timeout}; earlier non-matching events are dropped. */
    Event awaitEvent(Predicate<Event> p, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            long left = deadline - System.nanoTime();
            Event e = left <= 0 ? null : events.poll(left, TimeUnit.NANOSECONDS);
            if (e == null) return null;
            if (p.test(e)) return e;
        }
    }

    /** Drains and returns the queued events. */
    List<Event> drain() {
        List<Event> l = new ArrayList<>();
        events.drainTo(l);
        return l;
    }

    static String code(String reply) {
        String[] f = reply.split(" ");
        return f[0].equals("OK") ? "OK" : f.length > 2 ? f[2] : "?";
    }

    @Override
    public void close() {
        closed = true;
        try {
            socket.close();
        } catch (IOException ignored) {
            // closing anyway
        }
    }

    @Override public String toString() { return label + "/" + user; }
}
