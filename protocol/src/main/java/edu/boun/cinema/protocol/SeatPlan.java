package edu.boun.cinema.protocol;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Immutable parsed hall plan. Rows are joined by '/', 'X' = seat, '.' = gap.
 * Seat id = row letter + position among that row's X's (gaps not counted), e.g. "A1".
 * Seat index = position in plan order (row by row, X's only).
 */
public final class SeatPlan {
    private final String plan;
    private final List<String> ids;
    private final Map<String, Integer> index;

    public SeatPlan(String plan) {
        String[] rows = plan.split("/", -1);
        if (rows.length == 0 || rows.length > 26) throw new IllegalArgumentException("bad plan: " + plan);
        List<String> list = new ArrayList<>();
        Map<String, Integer> map = new HashMap<>();
        for (int r = 0; r < rows.length; r++) {
            String row = rows[r];
            if (row.length() != rows[0].length() || !row.matches("[X.]+"))
                throw new IllegalArgumentException("bad plan row " + r + ": " + row);
            int n = 0;
            for (int c = 0; c < row.length(); c++) {
                if (row.charAt(c) != 'X') continue;
                String id = (char) ('A' + r) + Integer.toString(++n);
                map.put(id, list.size());
                list.add(id);
            }
        }
        this.plan = plan;
        this.ids = Collections.unmodifiableList(list);
        this.index = Map.copyOf(map);
    }

    public String plan() { return plan; }
    public int capacity() { return ids.size(); }
    public String id(int i) { return ids.get(i); }
    public List<String> ids() { return ids; }

    /** Index of a seat id, or -1 if the hall has no such seat. */
    public int indexOf(String seatId) {
        Integer i = index.get(seatId);
        return i == null ? -1 : i;
    }
}
