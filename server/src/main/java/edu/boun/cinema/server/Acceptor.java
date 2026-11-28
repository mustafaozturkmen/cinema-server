package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.function.Function;

/**
 * Accept loop. L3 counting semaphore: one permit per session. When none is left the client gets
 * BUSY at once instead of waiting silently in the pool queue.
 */
final class Acceptor implements Runnable {
    private final ServerSocket server;
    private final Semaphore sessions;
    private final ExecutorService pool;
    private final Set<Socket> live;
    private final Function<Socket, ClientHandler> handlers;
    private final int maxClients;
    private volatile boolean running = true;

    Acceptor(ServerSocket server, int maxClients, Semaphore sessions, ExecutorService pool, Set<Socket> live,
             Function<Socket, ClientHandler> handlers) {
        this.server = server;
        this.maxClients = maxClients;
        this.sessions = sessions;
        this.pool = pool;
        this.live = live;
        this.handlers = handlers;
    }

    void stop() { running = false; }

    @Override
    public void run() {
        while (running) {
            Socket sock;
            try {
                sock = server.accept();
            } catch (IOException e) {
                if (running) Log.warn("accept failed: " + e);
                if (server.isClosed()) break;
                continue;
            }
            if (!sessions.tryAcquire()) {                        // never blocks the accept loop
                Log.info("BUSY " + sock.getRemoteSocketAddress() + ": all " + maxClients + " sessions in use");
                Thread.ofVirtual().name("busy-reply").start(() -> sendBusy(sock));
                continue;
            }
            live.add(sock);
            try {
                pool.execute(handlers.apply(sock));
            } catch (RejectedExecutionException e) {             // shutting down
                live.remove(sock);
                sessions.release();
                closeQuietly(sock);
            }
        }
    }

    /** Sole writer of a rejected socket: BUSY, half-close, let the client read it, then close. */
    private static void sendBusy(Socket sock) {
        try (sock) {
            sock.setSoTimeout(1_000);
            OutputStream out = sock.getOutputStream();
            out.write((Protocol.BUSY + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            sock.shutdownOutput();
            InputStream in = sock.getInputStream();              // drain so close() does not reset the line away
            byte[] junk = new byte[512];
            long end = System.currentTimeMillis() + 1_000;
            while (System.currentTimeMillis() < end && in.read(junk) != -1) { /* discard */ }
        } catch (IOException ignored) {
            // client already gone
        }
    }

    private static void closeQuietly(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // already closed
        }
    }
}
