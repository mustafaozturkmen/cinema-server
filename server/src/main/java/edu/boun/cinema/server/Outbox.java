package edu.boun.cinema.server;

/**
 * L3 bounded buffer, written by hand as a monitor (synchronized + while/wait + notifyAll).
 * Producers (booking threads, the client's reader) call {@link #offer}, which never waits (rule 7).
 * The client's writer thread is the only consumer and the only socket writer (rule 6).
 * When the buffer is full the client is too slow: the outbox closes and the client is dropped;
 * it reconnects and re-subscribes for a fresh snapshot.
 */
final class Outbox {
    private final String[] buf;     // guarded by this
    private int head, count;        // guarded by this
    private boolean closed;         // guarded by this
    private boolean overflowed;     // guarded by this

    Outbox(int capacity) { buf = new String[capacity]; }

    /** Non-blocking put. False if the outbox is closed or full (full also drops the client). */
    synchronized boolean offer(String line) {
        if (closed) return false;
        if (count == buf.length) {
            overflowed = true;
            closed = true;
            notifyAll();
            return false;
        }
        buf[(head + count) % buf.length] = line;
        count++;
        notifyAll();                 // wake the writer (notifyAll: a monitor may have several waiters)
        return true;
    }

    /** Blocks until a line is available. Null once closed and drained, or right away after an overflow. */
    synchronized String take() throws InterruptedException {
        while (count == 0 && !closed) wait();   // while, not if: re-check the condition after every wake-up
        if (count == 0 || overflowed) return null;
        String line = buf[head];
        buf[head] = null;
        head = (head + 1) % buf.length;
        count--;
        return line;
    }

    synchronized boolean isEmpty() { return count == 0; }
    synchronized boolean overflowed() { return overflowed; }
    synchronized int size() { return count; }

    /** No more offers; the writer sends what is queued and stops. */
    synchronized void close() {
        closed = true;
        notifyAll();
    }
}
