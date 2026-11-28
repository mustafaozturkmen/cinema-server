package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol;

import java.time.Clock;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/** Movies and showtimes. Built at startup, then only read (thread-safe registries). */
public final class Catalog {
    private final List<Movie> movies = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, Showtime> showtimes = new ConcurrentHashMap<>();

    public void addMovie(Movie m) { movies.add(m); }

    public Showtime addShowtime(Showtime st) {
        if (showtimes.putIfAbsent(st.id, st) != null) throw new IllegalArgumentException("duplicate showtime " + st.id);
        return st;
    }

    public List<Movie> movies() { return List.copyOf(movies); }

    public Movie movie(String id) {
        for (Movie m : movies) if (m.id().equals(id)) return m;
        return null;
    }

    public Showtime showtime(String id) { return showtimes.get(id); }

    public Collection<Showtime> showtimes() { return showtimes.values(); }

    /** Showtimes of one movie, earliest first. */
    public List<Showtime> showtimesOf(String movieId) {
        return showtimes.values().stream().filter(s -> s.movieId.equals(movieId))
                .sorted(Comparator.comparingLong((Showtime s) -> s.startEpochMs).thenComparing(s -> s.id)).toList();
    }

    /** Seed data: 3 movies with theme keys, 2-3 showtimes each, every hall on the 88-seat default plan. */
    public static Catalog seed(Clock clock) {
        Catalog c = new Catalog();
        c.addMovie(new Movie("m1", "Northbound", "Arctic drama", 118, "northbound"));
        c.addMovie(new Movie("m2", "Paper Moons", "Animation", 92, "paper-moons"));
        c.addMovie(new Movie("m3", "The Long Interval", "Noir thriller", 126, "long-interval"));
        ZoneId zone = ZoneId.of("Europe/Istanbul");
        LocalDate day = LocalDate.now(clock.withZone(zone)).plusDays(1);
        int n = 0;
        Object[][] seed = {
                {"m1", "Hall 2", 0, "18:00"}, {"m1", "Hall 2", 0, "21:15"}, {"m1", "Hall 2", 1, "19:30"},
                {"m2", "Hall 1", 0, "14:00"}, {"m2", "Hall 1", 0, "16:30"},
                {"m3", "Hall 3", 0, "20:00"}, {"m3", "Hall 3", 0, "22:45"}, {"m3", "Hall 3", 1, "21:00"},
        };
        for (Object[] s : seed) {
            long start = day.plusDays((Integer) s[2]).atTime(LocalTime.parse((String) s[3])).atZone(zone)
                    .toInstant().toEpochMilli();
            c.addShowtime(new Showtime("st" + (++n), (String) s[0], (String) s[1], start, Protocol.DEFAULT_PLAN));
        }
        return c;
    }
}
