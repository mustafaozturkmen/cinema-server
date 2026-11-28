package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol;

/** Immutable copy of a showtime's seats, taken under the read locks of all seats (C-05). */
public final class Snapshot {
    public final String stId;
    public final long seq;
    private final SeatState[] states;
    private final String[] owners;
    private final String[] holdIds;
    private final String[] bookingIds;

    Snapshot(String stId, long seq, SeatState[] states, String[] owners, String[] holdIds, String[] bookingIds) {
        this.stId = stId;
        this.seq = seq;
        this.states = states;
        this.owners = owners;
        this.holdIds = holdIds;
        this.bookingIds = bookingIds;
    }

    public int capacity() { return states.length; }
    public SeatState state(int i) { return states[i]; }
    public String owner(int i) { return owners[i]; }
    public String holdId(int i) { return holdIds[i]; }
    public String bookingId(int i) { return bookingIds[i]; }

    public int count(SeatState s) {
        int n = 0;
        for (SeatState x : states) if (x == s) n++;
        return n;
    }

    /** One state char per seat in plan order, from {@code viewer}'s side (M/Y = mine). */
    public String render(String viewer) {
        StringBuilder sb = new StringBuilder(states.length);
        for (int i = 0; i < states.length; i++) {
            boolean mine = viewer != null && viewer.equals(owners[i]);
            sb.append(switch (states[i]) {
                case FREE -> Protocol.FREE;
                case HELD -> mine ? Protocol.HELD_BY_ME : Protocol.HELD;
                case BOOKED -> mine ? Protocol.BOOKED_BY_ME : Protocol.BOOKED;
            });
        }
        return sb.toString();
    }
}
