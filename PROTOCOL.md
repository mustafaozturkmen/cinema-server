# Cinema booking line protocol

This is the contract between `cinema-server` and `cinema-app`. Both sides must implement this file exactly. The design reasoning is in `../docs/05-design.md`.

## Framing

- There is one TCP connection per client, carrying UTF-8 text with one message per line, each ending in `\n`. Lines longer than 4 KB are rejected.
- **Fields** are separated by single spaces. **Lists** are comma-separated, and the parts of one list item are separated by `:`.
- Free text (titles, genres) is **percent-encoded** (UTF-8, as in `URLEncoder` with `%20` for spaces), so it never contains a space, `,` or `:`.
- Every request carries a client-chosen `reqId` (≤ 36 characters, `[A-Za-z0-9-]`, a UUID is typical). The reply to it is either `OK <reqId> …` or `ERR <reqId> <CODE> [detail]`.
- Requests other than `LOGIN` are only valid after a successful `LOGIN` on the same connection. The token identifies the user after a reconnect.

## Seat plans and seat ids

- A hall's **plan** is a list of row strings joined with `/`. In each row, `X` is a seat and `.` is an empty spot (a gap or the aisle). All rows have the same length. Rows are lettered `A`, `B`, … from the screen backwards.
- A **seat id** is the row letter followed by the seat's position among the `X`s in that row, counted from 1 on the left. Gaps are not counted, so in row `..XXXX.XXXX..` the ids are `A1` to `A8`.
- **Seat states**, one character per seat in plan order (row by row, `X`s only):

| Char | Meaning |
|---|---|
| `F` | free |
| `H` | held by someone else |
| `B` | booked by someone else |
| `M` | held by me |
| `Y` | booked by me |

The current seed plan, the same for every hall, has 88 seats:

```
..XXXX.XXXX../.XXXXX.XXXXX./.XXXXX.XXXXX./XXXXXX.XXXXXX/XXXXXX.XXXXXX/XXXXXX.XXXXXX/XXXXXX.XXXXXX/XXXXXX.XXXXXX
```

## Messages

```
C→S  LOGIN <reqId> <username>
S→C  OK <reqId> <token>
       username: 3–20 chars [A-Za-z0-9_]

C→S  RESUME <reqId> <token>                       (after a reconnect)
S→C  OK <reqId> <username>       | ERR <reqId> UNAUTHORIZED

C→S  MOVIES <reqId>
S→C  OK <reqId> <movieId>:<title>:<genre>:<minutes>:<theme>,...
       theme: a key the app maps to its colours and font: northbound | paper-moons | long-interval

C→S  SHOWTIMES <reqId> <movieId>
S→C  OK <reqId> <stId>:<startEpochMs>:<hall>:<freeSeats>:<capacity>,...

C→S  SUBSCRIBE <reqId> <stId>
S→C  OK <reqId> <seq> <plan> <seatStates>
       From now on, the server pushes EVENTs for this showtime to this connection.
C→S  UNSUBSCRIBE <reqId> <stId>
S→C  OK <reqId>

C→S  HOLD <reqId> <stId> <seatId>,...             (1–6 distinct seats; any order, the server sorts them)
S→C  OK <reqId> <holdId> <ttlMs>
     ERR <reqId> SEAT_UNAVAILABLE <seatId>,...    (the seats that blocked it; nothing is held)
     ERR <reqId> HOLD_EXISTS | TOO_MANY_SEATS | NOT_FOUND | BAD_REQUEST | RETRY

C→S  CONFIRM <reqId> <holdId>
S→C  OK <reqId> <bookingId>      | ERR <reqId> HOLD_EXPIRED | NOT_OWNER | NOT_FOUND

C→S  RELEASE <reqId> <holdId>
S→C  OK <reqId>                  | ERR <reqId> NOT_OWNER | NOT_FOUND

C→S  CANCEL <reqId> <bookingId>
S→C  OK <reqId>                  | ERR <reqId> NOT_OWNER | NOT_FOUND

C→S  MYBOOKINGS <reqId>
S→C  OK <reqId> <bookingId>:<stId>:<seatId>;<seatId>...,...   (seats inside one booking are separated by ';')

S→C  EVENT <stId> <seq> <F|H|B> <seatId>,...      (pushed after a state change; the seats are given from the viewer's side, see below)
S→C  BUSY                                         (session limit reached; the server closes the socket after this line)
```

## Rules for both sides

- **EVENT from the viewer's side.** The server sends the new state as `F`, `H` or `B`. When a change is the receiving user's own, the app shows it as `M` or `Y`, because it already knows its own holds and bookings from the OK replies.
- **Ordering.** `seq` goes up by one for every state change of a showtime, and is assigned while the seat locks are held.
  - The app ignores any EVENT whose `seq` ≤ the last seq it applied.
  - On a gap (for example it receives 45 after 43), the app sends `SUBSCRIBE` again to get a fresh snapshot.
- **Retries.** A request times out after 5 s on the client. A **mutating** request (`HOLD`, `CONFIRM`, `RELEASE`, `CANCEL`) is retried with the **same** `reqId`. The server returns the cached reply instead of running it twice.
- **Server time only.** `ttlMs` counts from when the server sent the reply. The app counts it down with a monotonic clock, never the phone's wall clock.

## Error codes

| Code | Meaning |
|---|---|
| `SEAT_UNAVAILABLE` | At least one requested seat is not free. The detail lists them. |
| `HOLD_EXPIRED` | The hold timed out before `CONFIRM` arrived. |
| `HOLD_EXISTS` | The user already holds seats in this showtime. |
| `NOT_OWNER` | The hold or booking belongs to another user. |
| `NOT_FOUND` | Unknown movie, showtime, seat, hold or booking. |
| `TOO_MANY_SEATS` | More than 6 seats in one `HOLD`. |
| `BAD_REQUEST` | Malformed line, unknown command or invalid username. |
| `UNAUTHORIZED` | No valid `LOGIN` on this connection, or an unknown token. |
| `SERVER_BUSY` | The server is overloaded (pool queue full). |
| `RETRY` | A seat lock could not be taken within 500 ms. Nothing changed, so it is safe to send again. |
| `INTERNAL_ERROR` | A bug on the server. The request had no effect. |
