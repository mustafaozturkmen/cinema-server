package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;

/**
 * One per connection, run on the fixed pool. This thread only reads and dispatches; replies and
 * events go through the session's Outbox, drained by a dedicated writer thread (rule 6: one writer).
 */
final class ClientHandler implements Runnable {
    private final Socket socket;
    private final Dispatcher dispatcher;
    private final ServerConfig cfg;
    private final Runnable onExit;

    ClientHandler(Socket socket, Dispatcher dispatcher, ServerConfig cfg, Runnable onExit) {
        this.socket = socket;
        this.dispatcher = dispatcher;
        this.cfg = cfg;
        this.onExit = onExit;
    }

    @Override
    public void run() {
        Session s = new Session(cfg.outboxCapacity);
        Thread writer = new Thread(() -> writeLoop(s), "writer-" + s.id);
        String why = "closed by client";
        try {
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(cfg.preLoginTimeoutMs);         // N-04: never hang on a dead socket
            writer.start();
            Log.info("CONNECT " + s + " from " + socket.getRemoteSocketAddress());
            LineReader in = new LineReader(socket.getInputStream(), Protocol.MAX_LINE_LENGTH);
            boolean loggedIn = false;
            for (String line; (line = in.readLine()) != null; ) {
                String reply;
                if (in.wasTooLong()) reply = Dispatcher.err(Dispatcher.NO_REQ_ID, Protocol.Code.BAD_REQUEST);
                else if (line.isEmpty()) continue;              // blank line: keep-alive, ignored
                else reply = dispatcher.handle(s, line);
                if (reply != null && !s.send(reply)) { why = "outbox full"; break; }
                if (!loggedIn && s.user() != null) {
                    loggedIn = true;
                    socket.setSoTimeout(cfg.idleTimeoutMs);
                }
            }
        } catch (SocketTimeoutException e) {
            why = s.user() == null ? "no LOGIN within timeout" : "idle timeout";
        } catch (IOException e) {
            why = s.outbox.overflowed() ? "outbox full" : "connection lost (" + e.getMessage() + ")";
        } catch (RuntimeException e) {
            why = "handler error " + e;
            e.printStackTrace(System.out);
        } finally {
            try {
                dispatcher.onDisconnect(s);                     // unsubscribe; release holds if last session
            } finally {
                s.outbox.close();
                try {
                    writer.join(1_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                closeQuietly();
                onExit.run();                                   // session semaphore permit back
                Log.info("DISCONNECT " + s + ": " + why);
            }
        }
    }

    /** The only code that writes to this socket. */
    private void writeLoop(Session s) {
        try {
            Writer w = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
            for (String line; (line = s.outbox.take()) != null; ) {
                w.write(line);
                w.write('\n');
                if (s.outbox.isEmpty()) w.flush();               // batch while lines are queued
            }
            w.flush();
        } catch (IOException | InterruptedException e) {
            // peer gone; the reader notices too
        } finally {
            if (s.outbox.overflowed()) closeQuietly();          // wake the blocked reader
        }
    }

    void closeQuietly() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // already closed
        }
    }
}
