package edu.boun.cinema.server;

import java.util.List;

/** Immutable seat-change event, built inside the critical section and published after unlocking. */
public record Event(String stId, long seq, char state, List<String> seatIds) {
    public String line() {
        return "EVENT " + stId + " " + seq + " " + state + " " + String.join(",", seatIds);
    }
}
