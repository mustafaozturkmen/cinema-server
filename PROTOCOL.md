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
     ERR <reqId> HOLD_EXISTS <holdId>:<msLeft>:<seatId>;<seatId>...   (the user's live hold here; detail omitted while it is being created)
     ERR <reqId> TOO_MANY_SEATS | NOT_FOUND | BAD_REQUEST | RETRY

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
| `HOLD_EXISTS` | The user already holds seats in this showtime. The detail names that hold, so another of the user's phones can show its countdown and `CONFIRM` or `RELEASE` it. |
| `NOT_OWNER` | The hold or booking belongs to another user. |
| `NOT_FOUND` | Unknown movie, showtime, seat, hold or booking. |
| `TOO_MANY_SEATS` | More than 6 seats in one `HOLD`. |
| `BAD_REQUEST` | Malformed line, unknown command or invalid username. |
| `UNAUTHORIZED` | No valid `LOGIN` on this connection, or an unknown token. |
| `SERVER_BUSY` | The server is overloaded (pool queue full). |
| `RETRY` | A seat lock could not be taken within 500 ms. Nothing changed, so it is safe to send again. |
| `INTERNAL_ERROR` | A bug on the server. The request had no effect. |

## Notes (server implementation, 29 Nov)

These are additive clarifications of the server's behaviour. Nothing above changed.

**Ordering**
- For a mutating request, the requester's connection gets the `OK`/`ERR` reply **before** the `EVENT` that the change causes. If that connection is subscribed, it then receives the `EVENT` for its own change too. Other connections, including other connections of the same user, only get the `EVENT`.
- After `SUBSCRIBE`, no `EVENT` for that showtime arrives before the `OK` snapshot reply. Events with `seq` ≤ the snapshot's `seq` are never sent after it, so the next one has exactly `snapshot seq + 1`. Sending `SUBSCRIBE` again (for a re-sync) replaces the subscription.
- `seq` starts at 0 for a fresh showtime, so the first change is seq 1.
- An expired hold shows as `F` in a snapshot even before the sweeper runs. The sweeper's `EVENT … F` for it can then repeat `F` for a seat already shown free, which is harmless.
- `EVENT … F` after a `RELEASE`, `CANCEL` or expiry lists only the seats that were actually freed.

**Framing and errors**
- Fields are separated by exactly one space. An empty field (e.g. a double space) makes the line malformed.
- A line with no valid `reqId` (missing, longer than 36 characters, bad characters, or a line over 4 KB) gets `ERR - BAD_REQUEST`, with `-` in place of the reqId.
- An empty line is ignored. It can be sent as a keep-alive.
- `ERR` carries a detail only for `SEAT_UNAVAILABLE`: the blocked seats, comma-separated, in plan order.
- An empty list reply has no trailing field, e.g. `OK <reqId>` from `MYBOOKINGS` when the user has no bookings.
- `<hall>` in `SHOWTIMES` is percent-encoded free text, like titles: `Hall%202`.

**Connections**
- A connection that sends no `LOGIN`/`RESUME` within 15 s is closed. A logged-in connection that sends nothing for 5 minutes is closed; the app reconnects, `RESUME`s and `SUBSCRIBE`s again (an empty line every minute or so keeps it open).
- When the user's **last** open connection closes or times out, their active holds are released (others see `EVENT … F`). Bookings are never released this way.
- `BUSY` is sent as the only line when `--max-clients` sessions (default 256) are open, then the socket is closed. `SERVER_BUSY` is never sent at present, because the pool is sized to the session limit.
- `LOGIN` on an already logged-in connection switches that connection to the new user. Every `LOGIN` issues a new token; old tokens stay valid until the server restarts.

**Holds, bookings and ids**
- `<token>` is a random UUID. `<holdId>` is `h<n>` and `<bookingId>` is `b<n>`. They are sequential so the server log reads well, but every request is checked against the token's user, so a guessed id only gets `NOT_OWNER`.
- `ttlMs` in the `HOLD` reply is the full hold TTL (30000 by default; `--hold-ttl` changes it).
- `HOLD` checks run in this order: an empty list or empty item gives `BAD_REQUEST`, an unknown showtime gives `NOT_FOUND`, more than 6 seats gives `TOO_MANY_SEATS`, duplicate seats give `BAD_REQUEST`, an unknown seat gives `NOT_FOUND`, then `HOLD_EXISTS`, then `RETRY` or `SEAT_UNAVAILABLE`.
- `HOLD_EXISTS` applies while the user's hold in that showtime is still valid (not expired), across all of the user's connections. Any of the user's connections may `CONFIRM` or `RELEASE` it.
- `CONFIRM` of an expired hold gives `HOLD_EXPIRED`. `CONFIRM` of a released or already confirmed hold gives `NOT_FOUND`.
- `RELEASE` of an expired or already released hold gives `OK` (no change, no `EVENT`). `RELEASE` of a confirmed hold gives `NOT_FOUND`; use `CANCEL`.
- `CANCEL` of an already cancelled booking gives `NOT_FOUND`.
- `UNSUBSCRIBE` of an unknown showtime gives `NOT_FOUND`. Of a showtime the connection is not subscribed to, it gives `OK`.
- `SHOWTIMES` lists a movie's showtimes by start time. `freeSeats` is counted on a consistent snapshot.

**Idempotency**
- Replies to `HOLD`, `CONFIRM`, `RELEASE` and `CANCEL` are cached per (user, reqId) for 10 minutes, across connections, so a retry after `RESUME` on a new connection gets the cached reply.
- The cached reply is returned unchanged, including the original `ttlMs` of a `HOLD`, even if the resent line has different arguments.
- `RETRY` and `INTERNAL_ERROR` replies are not cached. Resending the same reqId runs the request again.
