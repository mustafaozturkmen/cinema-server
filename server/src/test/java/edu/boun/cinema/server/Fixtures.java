package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Small helpers shared by the BookingService tests. */
final class Fixtures {
    private Fixtures() {}

    static final long TTL = 30_000;

    /** Quick sizes by default; full-strength sizes (slides/demo) with -Dcinema.full=true (./gradlew :server:fullTest). */
    static final boolean FULL = Boolean.getBoolean("cinema.full");

    static int size(int quick, int full) { return FULL ? full : quick; }

    /** Records every published event, in publish order. */
    static final class Events implements EventSink {
        final List<Event> list = new CopyOnWriteArrayList<>();
        @Override public void publish(Event e) { list.add(e); }
        List<Event> of(String stId) {
            List<Event> out = new ArrayList<>();
            for (Event e : list) if (e.stId().equals(stId)) out.add(e);
            return out;
        }
    }

    static Showtime showtime(Catalog c, String id) {
        return c.addShowtime(new Showtime(id, "m1", "Hall 1", 0, Protocol.DEFAULT_PLAN));
    }

    static List<String> seats(String... ids) { return List.of(ids); }

    static SeatState state(BookingService svc, Showtime st, String seatId) {
        return svc.snapshot(st).state(st.plan.indexOf(seatId));
    }

    static void assertNoViolations(BookingService svc) {
        List<String> bad = svc.checkInvariants();
        if (!bad.isEmpty()) throw new AssertionError("invariant violations: " + bad.subList(0, Math.min(10, bad.size())));
    }
}
