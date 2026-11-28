package edu.boun.cinema.server;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * Producer side of the seat-update push (L3 producer-consumer). Per showtime, a channel keeps its
 * subscribers and a hold-back queue, so events go out in seq order even when two booking threads
 * publish out of order after unlocking (L10 total order from a central sequencer).
 * Delivery is a non-blocking {@link Session#send} into each subscriber's outbox.
 */
public final class EventBus implements EventSink {
    private static final int MAX_PENDING = 1024;

    private static final class Channel {
        long next = 1;                                          // guarded by this: next seq to deliver
        final TreeMap<Long, Event> pending = new TreeMap<>();    // guarded by this: hold-back queue
        final Map<Session, Long> subs = new LinkedHashMap<>();   // guarded by this: session -> its snapshot seq
    }

    private final ConcurrentHashMap<String, Channel> channels = new ConcurrentHashMap<>();

    private Channel channel(String stId) { return channels.computeIfAbsent(stId, k -> new Channel()); }

    @Override
    public void publish(Event e) {
        Channel ch = channel(e.stId());
        synchronized (ch) {
            if (e.seq() < ch.next) { deliver(ch, e); return; }  // not expected: seqs are unique
            ch.pending.put(e.seq(), e);
            drain(ch);
            if (ch.pending.size() > MAX_PENDING) {              // safety net: never stall a showtime forever
                Log.warn("EVENTBUS " + e.stId() + ": seq " + ch.next + " never arrived, skipping ahead");
                ch.next = ch.pending.firstKey();
                drain(ch);
            }
        }
    }

    private static void drain(Channel ch) {
        for (Event ev; (ev = ch.pending.remove(ch.next)) != null; ch.next++) deliver(ch, ev);
    }

    private static void deliver(Channel ch, Event ev) {
        String line = ev.line();
        for (Map.Entry<Session, Long> s : ch.subs.entrySet())
            if (ev.seq() > s.getValue()) s.getKey().send(line);  // skip what the subscriber's snapshot already shows
    }

    /**
     * Subscribes {@code s}. {@code snapshotAndReply} runs under the channel monitor: it takes the snapshot,
     * queues the OK reply and returns the snapshot's seq. So no EVENT for this showtime can be queued
     * before the reply, and every later change (seq > snapshot seq) is delivered exactly once.
     */
    public void subscribe(String stId, Session s, LongSupplier snapshotAndReply) {
        Channel ch = channel(stId);
        synchronized (ch) {
            long seq = snapshotAndReply.getAsLong();
            ch.subs.put(s, seq);
            s.subscriptions.add(stId);
        }
    }

    public void unsubscribe(String stId, Session s) {
        Channel ch = channels.get(stId);
        if (ch != null) synchronized (ch) { ch.subs.remove(s); }
        s.subscriptions.remove(stId);
    }

    public void unsubscribeAll(Session s) {
        for (String stId : s.subscriptions) unsubscribe(stId, s);
    }

    public int subscriberCount(String stId) {
        Channel ch = channels.get(stId);
        if (ch == null) return 0;
        synchronized (ch) { return ch.subs.size(); }
    }
}
