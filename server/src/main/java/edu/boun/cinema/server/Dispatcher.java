package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol;
import edu.boun.cinema.protocol.Protocol.Code;
import edu.boun.cinema.server.BookingService.Result;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.Consumer;
import java.util.function.Predicate;

/** Parses one request line, checks the session, runs the command and returns the reply line (PROTOCOL.md). */
final class Dispatcher {
    private static final Set<String> COMMANDS = Set.of(Protocol.LOGIN, Protocol.RESUME, Protocol.MOVIES,
            Protocol.SHOWTIMES, Protocol.SUBSCRIBE, Protocol.UNSUBSCRIBE, Protocol.HOLD, Protocol.CONFIRM,
            Protocol.RELEASE, Protocol.CANCEL, Protocol.MYBOOKINGS);
    /** Used in ERR when the line has no valid reqId. */
    static final String NO_REQ_ID = "-";

    private final Catalog catalog;
    private final BookingService booking;
    private final EventBus bus;
    private final SessionRegistry sessions;
    private final IdempotencyCache cache;

    Dispatcher(Catalog catalog, BookingService booking, EventBus bus, SessionRegistry sessions, IdempotencyCache cache) {
        this.catalog = catalog;
        this.booking = booking;
        this.bus = bus;
        this.sessions = sessions;
        this.cache = cache;
    }

    /** Returns the reply, or null when the reply was already queued on the session (SUBSCRIBE). */
    String handle(Session s, String line) {
        String[] f = line.split(" ", -1);
        String cmd = f[0];
        if (f.length < 2 || !Protocol.REQ_ID.matcher(f[1]).matches()) return err(NO_REQ_ID, Code.BAD_REQUEST);
        String reqId = f[1];
        if (!COMMANDS.contains(cmd)) return err(reqId, Code.BAD_REQUEST);
        try {
            if (cmd.equals(Protocol.LOGIN)) return login(s, reqId, f);
            if (cmd.equals(Protocol.RESUME)) return resume(s, reqId, f);
            String user = s.user();
            if (user == null) return err(reqId, Code.UNAUTHORIZED);
            return switch (cmd) {
                case Protocol.MOVIES -> f.length == 2 ? movies(reqId) : err(reqId, Code.BAD_REQUEST);
                case Protocol.SHOWTIMES -> f.length == 3 ? showtimes(reqId, f[2]) : err(reqId, Code.BAD_REQUEST);
                case Protocol.SUBSCRIBE -> f.length == 3 ? subscribe(s, user, reqId, f[2]) : err(reqId, Code.BAD_REQUEST);
                case Protocol.UNSUBSCRIBE -> f.length == 3 ? unsubscribe(s, reqId, f[2]) : err(reqId, Code.BAD_REQUEST);
                case Protocol.MYBOOKINGS -> f.length == 2 ? myBookings(user, reqId) : err(reqId, Code.BAD_REQUEST);
                default -> mutate(s, user, reqId, cmd, f);
            };
        } catch (BookingService.RetryException e) {
            return err(reqId, Code.RETRY);
        } catch (RuntimeException e) {
            Log.warn("INTERNAL_ERROR on '" + cmd + " " + reqId + "': " + e);
            e.printStackTrace(System.out);
            return err(reqId, Code.INTERNAL_ERROR);
        }
    }

    // ---------------------------------------------------------------- session commands

    private String login(Session s, String reqId, String[] f) {
        if (f.length != 3 || !Protocol.USERNAME.matcher(f[2]).matches()) return err(reqId, Code.BAD_REQUEST);
        String user = f[2];
        String token = sessions.issueToken(user);
        bind(s, user, token);
        Log.info("LOGIN " + user + " on " + s + " -> token " + Log.token(token));
        return ok(reqId, token);
    }

    private String resume(Session s, String reqId, String[] f) {
        if (f.length != 3) return err(reqId, Code.BAD_REQUEST);
        String user = sessions.userOf(f[2]);
        if (user == null) {
            Log.info("RESUME token " + Log.token(f[2]) + " on " + s + " -> UNAUTHORIZED");
            return err(reqId, Code.UNAUTHORIZED);
        }
        bind(s, user, f[2]);
        Log.info("RESUME " + user + " on " + s + " (" + sessions.connectionsOf(user) + " open)");
        return ok(reqId, user);
    }

    private void bind(Session s, String user, String token) {
        String old = s.user();
        if (!user.equals(old)) {
            sessions.attach(user);
            if (old != null) leave(old, "re-login");
        }
        s.bind(user, token);
    }

    /** Disconnect cleanup: unsubscribe, and release holds if this was the user's last connection. */
    void onDisconnect(Session s) {
        bus.unsubscribeAll(s);
        String user = s.user();
        if (user != null) leave(user, "disconnect");
    }

    private void leave(String user, String why) {
        long mark = sessions.detach(user, booking::holdWatermark);
        if (mark >= 0) {
            int n = booking.releaseAllHolds(user, why, mark);
            if (n > 0) Log.info("released " + n + " hold(s) of " + user + " (" + why + ", no other open session)");
        }
    }

    // ---------------------------------------------------------------- reads

    private String movies(String reqId) {
        StringJoiner j = new StringJoiner(",");
        for (Movie m : catalog.movies())
            j.add(m.id() + ":" + Text.enc(m.title()) + ":" + Text.enc(m.genre()) + ":" + m.minutes() + ":" + m.theme());
        return ok(reqId, j.toString());
    }

    private String showtimes(String reqId, String movieId) {
        if (catalog.movie(movieId) == null) return err(reqId, Code.NOT_FOUND);
        StringJoiner j = new StringJoiner(",");
        for (Showtime st : catalog.showtimesOf(movieId)) {
            int free = booking.snapshot(st).count(SeatState.FREE);
            j.add(st.id + ":" + st.startEpochMs + ":" + Text.enc(st.hall) + ":" + free + ":" + st.capacity());
        }
        return ok(reqId, j.toString());
    }

    private String subscribe(Session s, String user, String reqId, String stId) {
        Showtime st = catalog.showtime(stId);
        if (st == null) return err(reqId, Code.NOT_FOUND);
        long[] seq = new long[1];
        bus.subscribe(st.id, s, () -> {                         // runs under the channel monitor
            Snapshot snap = booking.snapshot(st);
            s.send(Protocol.OK + " " + reqId + " " + snap.seq + " " + st.plan.plan() + " " + snap.render(user));
            seq[0] = snap.seq;
            return snap.seq;
        });
        Log.info("SUBSCRIBE " + stId + " by " + user + " on " + s + " -> seq=" + seq[0]);
        return null;
    }

    private String unsubscribe(Session s, String reqId, String stId) {
        if (catalog.showtime(stId) == null) return err(reqId, Code.NOT_FOUND);
        bus.unsubscribe(stId, s);
        return Protocol.OK + " " + reqId;
    }

    private String myBookings(String user, String reqId) {
        StringJoiner j = new StringJoiner(",");
        for (Booking b : booking.bookingsOf(user)) j.add(b.id() + ":" + b.showtimeId() + ":" + String.join(";", b.seatIds()));
        return ok(reqId, j.toString());
    }

    // ---------------------------------------------------------------- mutations (idempotent)

    private String mutate(Session s, String user, String reqId, String cmd, String[] f) {
        int want = cmd.equals(Protocol.HOLD) ? 4 : 3;
        if (f.length != want) return err(reqId, Code.BAD_REQUEST);
        boolean[] sent = {false};
        String reply = cache.run(user, reqId, () -> execute(s, user, reqId, cmd, f, sent), CACHEABLE);
        if (sent[0]) return null;                               // already queued, ahead of the EVENT it caused
        return reply != null ? reply : err(reqId, Code.RETRY);  // duplicate: the cached reply
    }

    /** RETRY and INTERNAL_ERROR are not cached: nothing changed, so a resend must run again. */
    private static final Predicate<String> CACHEABLE = r -> {
        String[] f = r.split(" ", 4);
        return !(f[0].equals(Protocol.ERR) && f.length > 2
                && (f[2].equals(Code.RETRY.name()) || f[2].equals(Code.INTERNAL_ERROR.name())));
    };

    private String execute(Session s, String user, String reqId, String cmd, String[] f, boolean[] sent) {
        String[] reply = new String[1];
        Consumer<Result> early = r -> {                         // queue the reply before the EVENT goes out
            reply[0] = format(reqId, cmd, r);
            s.send(reply[0]);
            sent[0] = true;
        };
        try {
            switch (cmd) {
                case Protocol.HOLD -> {
                    List<String> seats = new ArrayList<>(Arrays.asList(f[3].split(",", -1)));
                    if (seats.contains("")) return err(reqId, Code.BAD_REQUEST);
                    booking.hold(user, f[2], seats, early);
                }
                case Protocol.CONFIRM -> booking.confirm(user, f[2], early);
                case Protocol.RELEASE -> booking.release(user, f[2], early);
                case Protocol.CANCEL -> booking.cancel(user, f[2], early);
                default -> { return err(reqId, Code.BAD_REQUEST); }
            }
            return reply[0];
        } catch (RuntimeException e) {
            Log.warn("INTERNAL_ERROR on '" + cmd + " " + reqId + "': " + e);
            e.printStackTrace(System.out);
            return reply[0] != null ? reply[0] : err(reqId, Code.INTERNAL_ERROR);
        }
    }

    private String format(String reqId, String cmd, Result r) {
        if (!r.ok()) {
            if (r.error() == Code.SEAT_UNAVAILABLE) return err(reqId, r.error(), String.join(",", r.seats()));
            if (r.error() == Code.HOLD_EXISTS && r.id() != null)   // T-40: "<holdId>:<msLeft>:<seat>;<seat>..."
                return err(reqId, r.error(), r.id() + ":" + booking.remainingMs(r.id()) + ":" + String.join(";", r.seats()));
            return err(reqId, r.error());
        }
        return switch (cmd) {
            case Protocol.HOLD -> ok(reqId, r.id() + " " + booking.holdTtlMs());
            case Protocol.CONFIRM -> ok(reqId, r.id());
            default -> Protocol.OK + " " + reqId;
        };
    }

    // ---------------------------------------------------------------- formatting

    /** "OK reqId payload"; an empty payload (e.g. no bookings) gives just "OK reqId". */
    private static String ok(String reqId, String payload) {
        return payload.isEmpty() ? Protocol.OK + " " + reqId : Protocol.OK + " " + reqId + " " + payload;
    }

    static String err(String reqId, Code c) { return Protocol.ERR + " " + reqId + " " + c.name(); }

    static String err(String reqId, Code c, String detail) { return err(reqId, c) + " " + detail; }
}
