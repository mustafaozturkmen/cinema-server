package edu.boun.cinema.loadtest;

import edu.boun.cinema.protocol.Protocol;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One simulated phone: a socket, a reader thread that matches replies to requests by reqId
 * (like the app's Connection), and a per-showtime seq check on pushed EVENTs.
 */
final class Bot implements Closeable {
    static final long TIMEOUT_MS = 5_000;

    final String name;
    private final Socket socket;
    private final BufferedReader in;
    private final OutputStream out;
    private final ConcurrentHashMap<String, CompletableFuture<String>> pending = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> subscribing = new ConcurrentHashMap<>();  // reqId -> stId
    private final ConcurrentHashMap<String, Long> lastSeq = new ConcurrentHashMap<>();       // stId -> last applied seq
    private final AtomicLong reqIds = new AtomicLong();
    /** Differs per loadtest run, so a rerun against the same server never hits its 10-min reply cache for (user, reqId). */
    private static final String RUN = Long.toString(System.currentTimeMillis() % 2_000_000_000L, 36);
    final AtomicLong events = new AtomicLong();
    final AtomicLong seqGaps = new AtomicLong();
    volatile boolean busy;
    volatile boolean closed;

    Bot(String host, int port, String name) throws IOException {
        this.name = name;
        socket = new Socket();
        socket.connect(new InetSocketAddress(host, port), 5_000);
        socket.setTcpNoDelay(true);
        in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        out = socket.getOutputStream();
        Thread t = new Thread(this::readLoop, "reader-" + name);
        t.setDaemon(true);
        t.start();
    }

    private void readLoop() {
        try {
            for (String l; (l = in.readLine()) != null; ) {
                if (l.startsWith("EVENT ")) { onEvent(l); continue; }
                if (l.equals(Protocol.BUSY)) { busy = true; continue; }
                String[] f = l.split(" ", 4);
                if (f.length < 2) continue;
                String st = subscribing.remove(f[1]);
                if (st != null && f[0].equals(Protocol.OK)) lastSeq.put(st, Long.parseLong(f[2]));
                CompletableFuture<String> cf = pending.remove(f[1]);
                if (cf != null) cf.complete(l);
            }
        } catch (IOException ignored) {
            // closed
        } finally {
            closed = true;
            pending.values().forEach(cf -> cf.completeExceptionally(new IOException("connection closed")));
        }
    }

    /** L10 check: within a subscription, seq must go up by exactly one. */
    private void onEvent(String line) {
        events.incrementAndGet();
        String[] f = line.split(" ");
        Long last = lastSeq.get(f[1]);
        if (last == null) return;
        long seq = Long.parseLong(f[2]);
        if (seq != last + 1) seqGaps.incrementAndGet();
        lastSeq.put(f[1], Math.max(seq, last));
    }

    /** Sends {@code cmd reqId args...} and waits up to 5 s for the reply line. */
    String call(String cmd, String... args) throws IOException, TimeoutException {
        return callWithId(name.replace("_", "") + "-" + RUN + "-" + reqIds.incrementAndGet(), cmd, args);   // reqId: [A-Za-z0-9-]
    }

    String callWithId(String reqId, String cmd, String... args) throws IOException, TimeoutException {
        StringBuilder sb = new StringBuilder(cmd).append(' ').append(reqId);
        for (String a : args) sb.append(' ').append(a);
        CompletableFuture<String> cf = new CompletableFuture<>();
        pending.put(reqId, cf);
        if (cmd.equals(Protocol.SUBSCRIBE)) subscribing.put(reqId, args[0]);
        if (cmd.equals(Protocol.UNSUBSCRIBE)) lastSeq.remove(args[0]);
        send(sb.append('\n').toString());
        try {
            return cf.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted");
        } catch (ExecutionException e) {
            throw new IOException(e.getCause().getMessage());
        } catch (TimeoutException e) {
            pending.remove(reqId);
            throw e;
        }
    }

    private synchronized void send(String line) throws IOException {
        out.write(line.getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    /** LOGIN; throws if the server answered BUSY or an error. */
    String login() throws IOException, TimeoutException {
        String r = call(Protocol.LOGIN, name);
        if (!r.startsWith(Protocol.OK + " ")) throw new IOException(name + ": " + r);
        return r.split(" ")[2];
    }

    @Override
    public void close() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // closing anyway
        }
    }
}
