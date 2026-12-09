package edu.boun.cinema.server;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * C2 cluster mode: peer links plus a per-showtime Ricart-Agrawala lock with Lamport clocks (L5-2, L6).
 *
 * <p>Peer wire format (one line each, never seen by phones):
 * {@code HELLO <id>}, {@code REQUEST <st> <ts> <from>}, {@code OK <st> <reqTs> <from> <clock>},
 * {@code UPDATE <from> <clock> <updId> <payload>}, {@code ACK <updId> <from>} (sent after the UPDATE is applied). Every node sends on its own outgoing link and receives on the
 * link the peer opened, so each direction is one FIFO TCP stream: an UPDATE queued before a deferred OK
 * is processed first by the receiver.
 *
 * <p>All Ricart-Agrawala state is guarded by this object's monitor. Reader threads only update the state
 * machine and never wait for the lock; sending is a non-blocking queue offer (one writer thread per link).
 */
final class Cluster implements AutoCloseable {
    private enum State { IDLE, REQUESTING, IN_CS }

    /** Per-showtime Ricart-Agrawala state. {@code local} serialises this node's own requesters first. */
    private static final class Ra {
        final ReentrantLock local = new ReentrantLock(true);
        State state = State.IDLE;                 // guarded by Cluster.this
        long myTs;                                // guarded by Cluster.this
        final Set<Integer> oks = new HashSet<>(); // guarded by Cluster.this
        final List<long[]> deferred = new ArrayList<>();   // {node, ts}, guarded by Cluster.this
    }

    /** One outgoing link: a queue drained by a single writer thread. */
    private static final class Out {
        final Socket socket;
        final LinkedBlockingQueue<String> q = new LinkedBlockingQueue<>();
        Out(Socket socket) { this.socket = socket; }
        void send(String line) { q.offer(line); }
    }

    private static final String RESET = "\u001b[0m";
    private static final String[] COLORS = {"\u001b[37m", "\u001b[1;36m", "\u001b[1;33m", "\u001b[1;35m",
            "\u001b[1;32m", "\u001b[1;34m", "\u001b[1;31m", "\u001b[36m", "\u001b[33m", "\u001b[35m"};

    private final int me;
    private final int peerPort;
    private final List<InetSocketAddress> peers;
    private final long timeoutMs;
    private final boolean noDmutex;
    private final BookingService booking;

    private long clock;                                         // Lamport clock, guarded by this
    private final Map<String, Ra> ras = new HashMap<>();         // guarded by this
    private final Map<Integer, Out> out = new HashMap<>();      // guarded by this
    private final Set<Integer> in = new HashSet<>();            // guarded by this: peers whose link to us is up
    private final Set<Integer> seen = new TreeSet<>();          // guarded by this: every peer id ever connected
    /** OKs for a peer whose REQUEST arrived before our link to it was up (startup); sent once it is. */
    private final Map<Integer, List<String>> backlog = new HashMap<>();   // guarded by this
    /** Synchronous replication: update id -> peers that have not acked it yet. */
    private final Map<Long, Set<Integer>> acks = new HashMap<>();   // guarded by this
    private long updIds;                                        // guarded by this
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();

    // stats, guarded by this
    private long entries, requests, oksSent, updates, timeouts, waitNs, ackWaits, ackNs, ackTimeouts;
    private String lastStats = "";

    private volatile boolean closed;
    private ServerSocket listener;
    private final List<Thread> threads = new ArrayList<>();
    private final ScheduledExecutorService statsExec =
            Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "dmutex-stats"));

    Cluster(ServerConfig cfg, BookingService booking) {
        this.me = cfg.nodeId;
        this.peerPort = cfg.peerPort;
        this.peers = new ArrayList<>();
        for (String hp : cfg.peers) {
            int c = hp.lastIndexOf(':');
            peers.add(new InetSocketAddress(hp.substring(0, c), Integer.parseInt(hp.substring(c + 1))));
        }
        this.timeoutMs = cfg.dmutexTimeoutMs;
        this.noDmutex = cfg.noDmutex;
        this.booking = booking;
    }

    static String color(int node) { return COLORS[node % COLORS.length]; }

    int nodeId() { return me; }
    boolean noDmutex() { return noDmutex; }

    void start() throws IOException {
        listener = new ServerSocket();
        listener.setReuseAddress(true);
        listener.bind(new InetSocketAddress(peerPort), 16);
        spawn("peer-listener", this::acceptLoop);
        for (InetSocketAddress a : peers) spawn("peer-connect-" + a.getPort(), () -> connectLoop(a));
        synchronized (this) { lastStats = statsLine(); }     // print only once something happened
        statsExec.scheduleAtFixedRate(() -> printStats(false), 10, 10, TimeUnit.SECONDS);
        step("NODE     S" + me + " peer-port=" + listener.getLocalPort() + " peers=" + peers.size()
                + (noDmutex ? "  !!! --no-dmutex: NO distributed lock, cross-node double booking possible" : "")
                + " dmutex-timeout=" + timeoutMs / 1000 + "s");
    }

    int peerPort() { return listener.getLocalPort(); }

    private void spawn(String name, Runnable r) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        threads.add(t);
        t.start();
    }

    // ---------------------------------------------------------------- Ricart-Agrawala

    private Ra ra(String st) { return ras.computeIfAbsent(st, k -> new Ra()); }

    /** Enters the cluster-wide critical section of {@code st}; false on timeout or a down link (caller answers RETRY). */
    boolean acquire(String st) {
        if (noDmutex) return true;
        long t0 = System.nanoTime();
        long deadline = t0 + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        Ra ra;
        synchronized (this) { ra = ra(st); }
        try {
            if (!ra.local.tryLock(timeoutMs, TimeUnit.MILLISECONDS)) {
                synchronized (this) { timeouts++; step("TIMEOUT  st=" + st + ": local queue busy -> RETRY"); }
                return false;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        boolean entered = false;
        try {
            synchronized (this) {
                if (!allUp()) {
                    timeouts++;
                    step("RETRY    st=" + st + ": peer link down " + downList());
                    return false;
                }
                clock++;
                ra.myTs = clock;
                ra.state = State.REQUESTING;
                ra.oks.clear();
                String msg = "REQUEST " + st + " " + ra.myTs + " " + me;
                for (Out o : out.values()) { o.send(msg); requests++; }
                step("REQUEST  st=" + st + " ts=" + ra.myTs + " -> " + names(out.keySet()));
                while (ra.oks.size() < peers.size()) {
                    long left = deadline - System.nanoTime();
                    if (left <= 0 || !allUp()) {
                        timeouts++;
                        String why = left <= 0 ? "no lock after " + timeoutMs + " ms" : "peer link down " + downList();
                        String sent = flushDeferred(st, ra);
                        ra.state = State.IDLE;
                        step("TIMEOUT  st=" + st + " ts=" + ra.myTs + ": " + why + ", withdraw"
                                + (sent.isEmpty() ? "" : ", deferred OK -> " + sent) + " -> RETRY");
                        return false;
                    }
                    TimeUnit.NANOSECONDS.timedWait(this, left);
                }
                ra.state = State.IN_CS;
                entries++;
                waitNs += System.nanoTime() - t0;
                step("ENTER CS st=" + st);
                entered = true;
                return true;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            synchronized (this) { flushDeferred(st, ra); ra.state = State.IDLE; }
            return false;
        } finally {
            if (!entered) ra.local.unlock();
        }
    }

    /**
     * Leaves the critical section: UPDATE to every peer first, then the deferred OKs (same FIFO links).
     * Returns the update id to pass to {@link #awaitAcks} (0 = nothing was sent).
     */
    long release(String st, String update, String what) {
        synchronized (this) {
            long id = 0;
            if (update != null && !out.isEmpty()) {
                clock++;
                id = ++updIds;
                String msg = "UPDATE " + me + " " + clock + " " + id + " " + update;
                Set<Integer> waiting = new HashSet<>();
                for (Map.Entry<Integer, Out> e : out.entrySet()) {
                    e.getValue().send(msg);
                    updates++;
                    if (in.contains(e.getKey())) waiting.add(e.getKey());   // live peer: it will ack
                }
                if (!waiting.isEmpty()) acks.put(id, waiting);
                else id = 0;
                step("UPDATE   " + what + " -> " + names(out.keySet()));
            }
            if (noDmutex) return id;
            Ra ra = ra(st);
            String sent = flushDeferred(st, ra);
            ra.state = State.IDLE;
            step("EXIT  CS st=" + st + (sent.isEmpty() ? "" : ", deferred OK -> " + sent));
            ra.local.unlock();
            return id;
        }
    }

    /**
     * Read-your-writes across nodes: after the CS (no RA lock, no seat lock held) wait until every live peer has
     * applied the UPDATE, so the client's next request on another node sees it. A peer whose link drops stops
     * counting; after --dmutex-timeout we give up waiting. The write is committed either way, so the caller
     * still answers OK.
     */
    void awaitAcks(long id) {
        if (id == 0) return;
        long t0 = System.nanoTime();
        long deadline = t0 + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        synchronized (this) {
            Set<Integer> waiting = acks.get(id);
            try {
                while (waiting != null && !waiting.isEmpty()) {
                    long left = deadline - System.nanoTime();
                    if (left <= 0) {
                        ackTimeouts++;
                        step("ACK      timeout for update #" + id + ", no ack from " + names(waiting) + " -> reply anyway");
                        break;
                    }
                    TimeUnit.NANOSECONDS.timedWait(this, left);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                acks.remove(id);
                ackWaits++;
                ackNs += System.nanoTime() - t0;
            }
        }
    }

    private synchronized void onAck(long id, int j) {
        Set<Integer> waiting = acks.get(id);
        if (waiting != null && waiting.remove(j) && waiting.isEmpty()) notifyAll();
    }

    /** A peer is gone: stop waiting for its acks. Caller holds this. */
    private void forgetAcks(int j) {
        for (Set<Integer> w : acks.values()) w.remove(j);
        notifyAll();
    }

    /** Caller holds this. Sends the OKs deferred for st; returns the receivers for the log. */
    private String flushDeferred(String st, Ra ra) {
        StringJoiner j = new StringJoiner(",");
        for (long[] d : ra.deferred) {
            clock++;
            Out o = out.get((int) d[0]);
            String ok = "OK " + st + " " + d[1] + " " + me + " " + clock;
            if (o != null) o.send(ok);
            else backlog.computeIfAbsent((int) d[0], k -> new ArrayList<>()).add(ok);
            oksSent++;
            j.add("S" + d[0]);
        }
        ra.deferred.clear();
        return j.toString();
    }

    private synchronized void onRequest(String st, long ts, int j) {
        clock = Math.max(clock, ts) + 1;
        Ra ra = ra(st);
        boolean mineFirst = ra.state == State.REQUESTING && (ra.myTs < ts || (ra.myTs == ts && me < j));
        if (ra.state == State.IN_CS || mineFirst) {
            ra.deferred.add(new long[]{j, ts});
            step("DEFER    S" + j + " st=" + st + ": " + (ra.state == State.IN_CS ? "I am in CS"
                    : "mine (" + ra.myTs + ",S" + me + ") < (" + ts + ",S" + j + ")"));
            return;
        }
        clock++;
        Out o = out.get(j);
        String ok = "OK " + st + " " + ts + " " + me + " " + clock;
        if (o != null) o.send(ok);
        else backlog.computeIfAbsent(j, k -> new ArrayList<>()).add(ok);   // our link to j is not up yet
        oksSent++;
        step("OK       -> S" + j + " st=" + st + " for ts=" + ts + (o == null ? " (queued until the link is up)" : ""));
    }

    private synchronized void onOk(String st, long reqTs, int j, long ts) {
        clock = Math.max(clock, ts) + 1;
        Ra ra = ra(st);
        if (ra.state != State.REQUESTING || ra.myTs != reqTs) {
            step("OK       <- S" + j + " st=" + st + " for old ts=" + reqTs + " (ignored)");
            return;
        }
        ra.oks.add(j);
        step("OK       <- S" + j + " for ts=" + reqTs + " (" + ra.oks.size() + "/" + peers.size() + ")");
        notifyAll();
    }

    private void onUpdate(int j, long ts, long id, String payload) {
        synchronized (this) {
            clock = Math.max(clock, ts) + 1;
            step("UPDATE   <- S" + j + " " + BookingService.describeUpdate(payload));
        }
        booking.applyRemote(payload, () -> sendAck(j, id));     // before this link's next message (FIFO)
    }

    /** After the UPDATE is applied (it may wait in the hold-back buffer for an earlier one). */
    private synchronized void sendAck(int j, long id) {
        Out o = out.get(j);
        if (o != null) o.send("ACK " + id + " " + me);
    }

    // ---------------------------------------------------------------- links

    private boolean allUp() { return out.size() >= peers.size() && in.containsAll(out.keySet()) && in.size() >= peers.size(); }

    private String downList() {
        Set<Integer> known = seen;
        StringJoiner j = new StringJoiner(",", "(", ")");
        for (int k : known) if (!out.containsKey(k) || !in.contains(k)) j.add("S" + k);
        return known.size() < peers.size() ? j + " +" + (peers.size() - known.size()) + " never connected" : j.toString();
    }

    private static String names(Set<Integer> ids) {
        StringJoiner j = new StringJoiner(",");
        for (int i : new TreeSet<>(ids)) j.add("S" + i);
        return j.toString();
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket s = listener.accept();
                spawn("peer-in", () -> readLoop(s));
            } catch (IOException e) {
                if (!closed) Log.warn("peer accept failed: " + e.getMessage());
            }
        }
    }

    private void readLoop(Socket s) {
        sockets.add(s);
        int j = -1;
        try (s) {
            s.setTcpNoDelay(true);
            BufferedReader r = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
            Writer w = new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8);
            String hello = r.readLine();
            if (hello == null || !hello.startsWith("HELLO ")) return;
            j = Integer.parseInt(hello.substring(6).trim());
            w.write("HELLO " + me + "\n");
            w.flush();
            synchronized (this) {
                in.add(j);
                seen.add(j);
                step("LINK     <- S" + j + " up" + (allUp() ? "  (all " + peers.size() + " peers connected)" : ""));
                notifyAll();
            }
            for (String line; (line = r.readLine()) != null; ) {
                String[] f = line.split(" ", 4);
                switch (f[0]) {
                    case "REQUEST" -> onRequest(f[1], Long.parseLong(f[2]), Integer.parseInt(f[3]));
                    case "OK" -> {
                        String[] g = line.split(" ");
                        onOk(g[1], Long.parseLong(g[2]), Integer.parseInt(g[3]), Long.parseLong(g[4]));
                    }
                    case "UPDATE" -> {
                        String[] g = line.split(" ", 5);
                        onUpdate(Integer.parseInt(g[1]), Long.parseLong(g[2]), Long.parseLong(g[3]), g[4]);
                    }
                    case "ACK" -> onAck(Long.parseLong(f[1]), Integer.parseInt(f[2]));
                    default -> { }                              // heartbeat / unknown: ignore
                }
            }
        } catch (IOException | RuntimeException e) {
            if (!closed && !(e instanceof IOException)) Log.warn("peer link error from S" + j + ": " + e);
        } finally {
            sockets.remove(s);
            if (j >= 0) {
                Out o;
                synchronized (this) {
                    in.remove(j);
                    forgetAcks(j);
                    o = out.remove(j);                          // the peer is gone: drop our link to it too
                    if (!closed) step("LINK     <- S" + j + " DOWN: writes on this node now answer RETRY");
                    notifyAll();
                }
                if (o != null) closeQuietly(o.socket);
            }
        }
    }

    private void connectLoop(InetSocketAddress a) {
        boolean warned = false;
        while (!closed) {
            Socket s = new Socket();
            try {
                s.connect(a, 1000);
                s.setTcpNoDelay(true);
                s.setSoTimeout(3000);
                Writer w = new BufferedWriter(new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8));
                BufferedReader r = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
                w.write("HELLO " + me + "\n");
                w.flush();
                String hello = r.readLine();
                if (hello == null || !hello.startsWith("HELLO ")) throw new IOException("bad handshake");
                int j = Integer.parseInt(hello.substring(6).trim());
                s.setSoTimeout(0);
                sockets.add(s);
                Out o = new Out(s);
                synchronized (this) {
                    List<String> queued = backlog.remove(j);
                    if (queued != null) queued.forEach(o::send);
                    out.put(j, o);
                    seen.add(j);
                    step("LINK     -> S" + j + " up (" + a.getHostString() + ":" + a.getPort() + ")"
                            + (allUp() ? "  (all " + peers.size() + " peers connected)" : ""));
                    notifyAll();
                }
                warned = false;
                writeLoop(o, w);
            } catch (IOException | RuntimeException e) {
                if (!warned && !closed) {
                    step("LINK     -> " + a.getHostString() + ":" + a.getPort() + " not reachable, retrying");
                    warned = true;
                }
            } finally {
                sockets.remove(s);
                closeQuietly(s);
            }
            synchronized (this) {
                out.values().removeIf(o -> o.socket == s);
                notifyAll();
            }
            if (closed) return;
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    private void writeLoop(Out o, Writer w) throws IOException {
        try {
            while (!closed && !o.socket.isClosed()) {
                String line = o.q.poll(1, TimeUnit.SECONDS);
                if (line == null) line = "";                    // heartbeat: notices a dead socket
                w.write(line);
                w.write('\n');
                if (o.q.isEmpty()) w.flush();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // closing anyway
        }
    }

    // ---------------------------------------------------------------- logs and stats

    /** One protocol step: "[S1 L=12] REQUEST ...", coloured per node; hidden by --quiet. */
    private void step(String msg) {
        if (Log.quiet) return;
        System.out.println(color(me) + "[S" + me + " L=" + clock + "] " + msg + RESET);
    }

    synchronized String statsLine() {
        double avg = entries == 0 ? 0 : waitNs / 1e6 / entries;
        return "dmutex stats: entries=" + entries + " REQUEST=" + requests + " OK=" + oksSent + " UPDATE=" + updates
                + " avg wait=" + String.format(java.util.Locale.ROOT, "%.2f", avg) + " ms"
                + " avg ack=" + String.format(java.util.Locale.ROOT, "%.2f", ackWaits == 0 ? 0 : ackNs / 1e6 / ackWaits) + " ms"
                + " retries=" + timeouts + (ackTimeouts > 0 ? " ackTimeouts=" + ackTimeouts : "");
    }

    void printStats(boolean always) {
        String s = statsLine();
        synchronized (this) {
            if (!always && s.equals(lastStats)) return;
            lastStats = s;
        }
        System.out.println(color(me) + "[S" + me + "] " + s + RESET);
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        statsExec.shutdownNow();
        try {
            if (listener != null) listener.close();
        } catch (IOException ignored) {
            // closing anyway
        }
        for (Socket s : sockets) closeQuietly(s);
        printStats(true);
    }
}
