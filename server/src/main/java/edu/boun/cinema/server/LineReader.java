package edu.boun.cinema.server;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

/** Reads '\n'-terminated UTF-8 lines with a length cap; an oversized line is skipped without buffering it (V-02). */
final class LineReader {
    private final InputStream in;
    private final int max;
    private final ByteArrayOutputStream buf = new ByteArrayOutputStream(256);
    private boolean tooLong;

    LineReader(InputStream in, int max) {
        this.in = in;
        this.max = max;
    }

    /** Next line without the terminator ('\r' stripped), or null at end of stream. Check {@link #wasTooLong()}. */
    String readLine() throws IOException {
        buf.reset();
        tooLong = false;
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') return finish();
            if (tooLong) continue;                  // discard the rest of an oversized line
            if (buf.size() >= max) { tooLong = true; buf.reset(); continue; }
            buf.write(b);
        }
        return buf.size() > 0 || tooLong ? finish() : null;
    }

    boolean wasTooLong() { return tooLong; }

    private String finish() {
        String s = buf.toString(StandardCharsets.UTF_8);
        return s.endsWith("\r") ? s.substring(0, s.length() - 1) : s;
    }
}
