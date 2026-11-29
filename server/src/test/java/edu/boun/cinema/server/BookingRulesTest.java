package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol.Code;
import edu.boun.cinema.server.BookingService.Result;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static edu.boun.cinema.server.Fixtures.*;
import static org.junit.jupiter.api.Assertions.*;

/** Single-threaded state-model rules, with a fake clock (doc 03 section 2). */
class BookingRulesTest {
    MutableClock clock;
    Catalog catalog;
    Events events;
    BookingService svc;
    Showtime st;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(1_000_000);
        catalog = new Catalog();
        events = new Events();
        svc = new BookingService(catalog, clock, TTL, LockMode.SORTED, events);
        st = showtime(catalog, "st1");
    }

    @Test
    void holdConfirmCancelHappyPath() {
        Result h = svc.hold("alice", "st1", seats("A6", "A5"));
        assertTrue(h.ok());
        assertEquals(List.of("A5", "A6"), h.seats(), "server sorts the seats");
        assertEquals("MM", render("alice", "A5", "A6"));
        assertEquals("HH", render("bob", "A5", "A6"));
        Result c = svc.confirm("alice", h.id());
        assertTrue(c.ok());
        assertEquals("YY", render("alice", "A5", "A6"));
        assertEquals("BB", render("bob", "A5", "A6"));
        assertEquals(1, svc.bookingsOf("alice").size());
        assertNoViolations(svc);
    }

    @Test
    void t04_allOrNothing() {
        assertTrue(svc.hold("alice", "st1", seats("E7")).ok());
        long seq = st.seq();
        Result r = svc.hold("bob", "st1", seats("E6", "E7", "E8"));
        assertEquals(Code.SEAT_UNAVAILABLE, r.error());
        assertEquals(List.of("E7"), r.seats());
        assertEquals(SeatState.FREE, state(svc, st, "E6"));
        assertEquals(SeatState.FREE, state(svc, st, "E8"));
        assertEquals(seq, st.seq(), "a failed hold changes nothing");
        assertNoViolations(svc);
    }

    @Test
    void t08_confirmAfterTtlIsExpired() {
        Result h = svc.hold("alice", "st1", seats("E5"));
        clock.advance(TTL + 1);
        assertEquals(Code.HOLD_EXPIRED, svc.confirm("alice", h.id()).error());
        assertEquals(SeatState.FREE, state(svc, st, "E5"));
        assertTrue(svc.bookingsOf("alice").isEmpty());
        assertNoViolations(svc);
    }

    @Test
    void t09_expiryBoundary() {
        Result h1 = svc.hold("alice", "st1", seats("E5"));
        clock.advance(TTL - 1);
        assertTrue(svc.confirm("alice", h1.id()).ok(), "valid at expiresAt - 1 ms");
        Result h2 = svc.hold("alice", "st1", seats("E6"));
        clock.advance(TTL);
        assertEquals(Code.HOLD_EXPIRED, svc.confirm("alice", h2.id()).error(), "expired at exactly expiresAt");
        assertNoViolations(svc);
    }

    @Test
    void t11_lateConfirmAfterSomeoneElseTookTheSeat() {
        Result a = svc.hold("alice", "st1", seats("E5", "E6"));
        clock.advance(TTL);
        Result b = svc.hold("bob", "st1", seats("E5"));             // lazy expiry: no sweep ran
        assertTrue(b.ok());
        assertEquals(Code.HOLD_EXPIRED, svc.confirm("alice", a.id()).error());
        Snapshot s = svc.snapshot(st);
        assertEquals(SeatState.HELD, s.state(st.plan.indexOf("E5")));
        assertEquals("bob", s.owner(st.plan.indexOf("E5")));
        assertEquals(SeatState.FREE, s.state(st.plan.indexOf("E6")), "alice's other seat is freed");
        assertTrue(svc.confirm("bob", b.id()).ok());
        assertNoViolations(svc);
    }

    @Test
    void t12_notOwnerOfHold() {
        Result a = svc.hold("alice", "st1", seats("E5"));
        assertEquals(Code.NOT_OWNER, svc.confirm("bob", a.id()).error());
        assertEquals(Code.NOT_OWNER, svc.release("bob", a.id()).error());
        assertEquals("M", render("alice", "E5"));
        assertTrue(svc.confirm("alice", a.id()).ok());
    }

    @Test
    void t13_validation() {
        assertTrue(svc.hold("alice", "st1", seats("E5")).ok());
        assertEquals(Code.HOLD_EXISTS, svc.hold("alice", "st1", seats("E6")).error());
        assertEquals(Code.TOO_MANY_SEATS, svc.hold("bob", "st1", seats("F1", "F2", "F3", "F4", "F5", "F6", "F7")).error());
        assertEquals(Code.BAD_REQUEST, svc.hold("bob", "st1", seats("E5", "E5")).error());
        assertEquals(Code.BAD_REQUEST, svc.hold("bob", "st1", List.of()).error());
        assertTrue(svc.hold("bob", "st1", seats("F1", "F2", "F3", "F4", "F5", "F6")).ok(), "6 seats is the max");
        assertNoViolations(svc);
    }

    @Test
    void t14_multiSeatConfirmAndCancelAreAtomic() {
        long seq0 = st.seq();
        Result h = svc.hold("alice", "st1", seats("C3", "C1", "C2"));
        assertEquals(seq0 + 1, h.seq());
        Result c = svc.confirm("alice", h.id());
        assertEquals(seq0 + 2, c.seq());
        assertEquals("YYY", render("alice", "C1", "C2", "C3"));
        assertEquals(1, svc.bookingsOf("alice").size());
        assertEquals(List.of("C1", "C2", "C3"), svc.bookingsOf("alice").get(0).seatIds());
        Result x = svc.cancel("alice", c.id());
        assertTrue(x.ok());
        assertEquals(seq0 + 3, x.seq());
        assertEquals("FFF", render("alice", "C1", "C2", "C3"));
        assertTrue(svc.bookingsOf("alice").isEmpty());
        List<Event> ev = events.of("st1");
        assertEquals(List.of('H', 'B', 'F'), ev.stream().map(Event::state).toList());
        assertEquals(List.of(seq0 + 1, seq0 + 2, seq0 + 3), ev.stream().map(Event::seq).toList());
        assertEquals("EVENT st1 " + (seq0 + 2) + " B C1,C2,C3", ev.get(1).line());
        assertNoViolations(svc);
    }

    @Test
    void t15_notOwnerOfBooking() {
        Result h = svc.hold("alice", "st1", seats("E5"));
        Result b = svc.confirm("alice", h.id());
        assertEquals(Code.NOT_OWNER, svc.cancel("bob", b.id()).error());
        assertEquals("Y", render("alice", "E5"));
        assertEquals(1, svc.bookingsOf("alice").size());
    }

    @Test
    void t34_notFound() {
        assertEquals(Code.NOT_FOUND, svc.hold("alice", "nope", seats("E5")).error());
        assertEquals(Code.NOT_FOUND, svc.hold("alice", "st1", seats("Z99")).error());
        assertEquals(Code.NOT_FOUND, svc.hold("alice", "st1", seats("A5", "A0")).error());
        assertEquals(Code.NOT_FOUND, svc.confirm("alice", "h" + 987654).error());
        assertEquals(Code.NOT_FOUND, svc.release("alice", "4d3c2b1a").error());
        assertEquals(Code.NOT_FOUND, svc.cancel("alice", "b" + 987654).error());
        assertEquals(0, st.seq());
    }

    @Test
    void sweeperFreesExpiredHoldsAndPublishes() {
        Result h = svc.hold("alice", "st1", seats("B1", "B2"));
        assertEquals(0, svc.sweepExpired(), "not expired yet");
        clock.advance(TTL);
        assertEquals(1, svc.sweepExpired());
        assertEquals("FF", render("alice", "B1", "B2"));
        Event last = events.list.get(events.list.size() - 1);
        assertEquals('F', last.state());
        assertEquals(h.seq() + 1, last.seq());
        assertEquals(0, svc.sweepExpired(), "nothing left");
        assertEquals(Code.HOLD_EXPIRED, svc.confirm("alice", h.id()).error());
        assertTrue(svc.hold("alice", "st1", seats("B1")).ok(), "an expired hold no longer counts for HOLD_EXISTS");
        assertNoViolations(svc);
    }

    @Test
    void releaseAndRepeatedRelease() {
        Result h = svc.hold("alice", "st1", seats("B1"));
        Result r = svc.release("alice", h.id());
        assertTrue(r.ok());
        assertEquals(h.seq() + 1, r.seq());
        assertEquals("F", render("bob", "B1"));
        assertTrue(svc.release("alice", h.id()).ok(), "releasing again is a no-op");
        assertEquals(h.seq() + 1, st.seq());
        assertEquals(Code.NOT_FOUND, svc.confirm("alice", h.id()).error(), "a released hold is gone");
        Result h2 = svc.hold("alice", "st1", seats("B1"));
        Result b = svc.confirm("alice", h2.id());
        assertEquals(Code.NOT_FOUND, svc.release("alice", h2.id()).error(), "a confirmed hold is a booking now");
        assertTrue(svc.cancel("alice", b.id()).ok());
        assertEquals(Code.NOT_FOUND, svc.cancel("alice", b.id()).error(), "already cancelled");
    }

    @Test
    void disconnectReleasesAllHoldsOfUser() {
        Showtime st2 = showtime(catalog, "st2");
        svc.hold("alice", "st1", seats("A1"));
        svc.hold("alice", "st2", seats("A1", "A2"));
        svc.hold("bob", "st1", seats("A2"));
        assertEquals(2, svc.releaseAllHolds("alice", "disconnect"));
        assertEquals("FH", render("carol", "A1", "A2"));
        assertEquals(0, svc.snapshot(st2).count(SeatState.HELD));
        assertNoViolations(svc);
    }

    @Test
    void finishedRecordsArePurgedAfterRetention() {
        Result h = svc.hold("alice", "st1", seats("A1"));
        Result live = svc.hold("bob", "st1", seats("A2"));
        svc.release("alice", h.id());
        Result b = svc.confirm("bob", live.id());
        svc.cancel("bob", b.id());
        assertEquals(0, svc.purgeFinished(), "kept for a while");
        clock.advance(BookingService.KEEP_FINISHED_MS);
        assertEquals(3, svc.purgeFinished(), "released hold, confirmed hold, cancelled booking");
        assertEquals(Code.NOT_FOUND, svc.release("alice", h.id()).error());
        assertNoViolations(svc);
    }

    @Test
    void holdIdsAndBookingIdsAreUnique() {
        Result a = svc.hold("alice", "st1", seats("A1"));
        Result b = svc.hold("bob", "st1", seats("A2"));
        assertNotEquals(a.id(), b.id());
        assertNotEquals(svc.confirm("alice", a.id()).id(), svc.confirm("bob", b.id()).id());
    }

    private String render(String viewer, String... ids) {
        Snapshot s = svc.snapshot(st);
        String all = s.render(viewer);
        StringBuilder sb = new StringBuilder();
        for (String id : ids) sb.append(all.charAt(st.plan.indexOf(id)));
        return sb.toString();
    }
}
