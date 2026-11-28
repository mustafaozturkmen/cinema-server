package edu.boun.cinema.server;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Blocking line client for the socket tests. EVENT lines seen while waiting for a reply are kept. */
final class TestClient implements AutoCloseable {
    final Socket socket;
    final BufferedReader in;
    final OutputStream out;
    final List<String> events = new ArrayList<>();

    TestClient(int port) throws IOException {
        socket = new Socket("127.0.0.1", port);
        socket.setSoTimeout(5_000);
        in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        out = socket.getOutputStream();
    }

    void send(String line) throws IOException {
        out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    String readLine() throws IOException { return in.readLine(); }

    /** Sends a request and returns the OK/ERR line carrying its reqId. */
    String call(String line) throws IOException {
        send(line);
        String reqId = line.split(" ", 3).length > 1 ? line.split(" ", 3)[1] : "-";
        return replyTo(reqId);
    }

    String replyTo(String reqId) throws IOException {
        while (true) {
            String l = in.readLine();
            if (l == null) throw new IOException("closed while waiting for " + reqId);
            if (l.startsWith("EVENT ")) { events.add(l); continue; }
            if (l.startsWith("OK " + reqId) || l.startsWith("ERR " + reqId)) return l;
            throw new IOException("unexpected line " + l);
        }
    }

    /** Next EVENT (already buffered or read now). */
    String nextEvent() throws IOException {
        if (!events.isEmpty()) return events.remove(0);
        String l = in.readLine();
        if (l == null || !l.startsWith("EVENT ")) throw new IOException("expected EVENT, got " + l);
        return l;
    }

    String login(String user) throws IOException {
        String r = call("LOGIN li " + user);
        if (!r.startsWith("OK li ")) throw new IOException(r);
        return r.substring(6);
    }

    @Override
    public void close() throws IOException { socket.close(); }
}
