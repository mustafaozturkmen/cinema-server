# Cinema booking line protocol

This is the contract between `cinema-server` and `cinema-app`. Both sides must implement this file exactly. The design reasoning is in `../docs/05-design.md`.

Fields are separated by spaces. Lists are comma-separated. Free text, such as movie titles, is percent-encoded.

```
C→S  LOGIN <reqId> <username>                 S→C  OK <reqId> <token>
C→S  MOVIES <reqId>                           S→C  OK <reqId> <id>:<title>,...
C→S  SHOWTIMES <reqId> <movieId>              S→C  OK <reqId> <stId>:<epochMs>,...
C→S  SUBSCRIBE <reqId> <stId>                 S→C  OK <reqId> <seq> <rows> <cols> <seatStates>
                                                    (seatStates = one char per seat: F/H/B, plus 'M' = mine)
C→S  UNSUBSCRIBE <reqId> <stId>
C→S  HOLD <reqId> <stId> A5,A6                S→C  OK <reqId> <holdId> <ttlMs>  | ERR <reqId> SEAT_UNAVAILABLE A6
C→S  CONFIRM <reqId> <holdId>                 S→C  OK <reqId> <bookingId>       | ERR <reqId> HOLD_EXPIRED
C→S  RELEASE <reqId> <holdId>    C→S  CANCEL <reqId> <bookingId>    C→S  MYBOOKINGS <reqId>
S→C  EVENT <stId> <seq> <F|H|B> A5,A6         (pushed; the client ignores seq ≤ last seen and re-SUBSCRIBEs on a gap)
S→C  BUSY                                     (session semaphore full, then the server closes the socket)
```

Error codes are the ones listed in 03 §0. Every request has a client-side timeout of 5 s. On a timeout the client retries with the **same** reqId.
