# cinema-server

A multithreaded Java booking server for **Concurrent Cinema Seat Booking**, the CMPE436 term project. It uses only the plain JDK (`java.net` sockets) and no third-party libraries at runtime.

| Module | Contents |
|---|---|
| `protocol/` | Command names, codes and constants of the wire protocol (`PROTOCOL.md`) |
| `server/` | Acceptor, thread pool, `ClientHandler`, `BookingService` (per-seat locks taken in sorted order), push outboxes, hold sweeper, deadlock watchdog |
| `loadtest/` | Bots that race the real server: a same-seat race, random multi-seat holds, a reader flood, and the unordered-lock deadlock demo |

## Build and run

```bash
./gradlew build                       # compile and run the JUnit tests
./gradlew :server:run                 # start the server (default port 5050)
./gradlew :server:jar && java -jar server/build/libs/server.jar --port 5050
./gradlew :loadtest:run --args="..."  # bots
```

These server flags are planned (see `../docs/05-design.md` §3):
- `--port`
- `--max-clients N`
- `--hold-ttl S`
- `--unsafe` (demo only: no locking)
- `--unordered` (demo only: deadlock-prone lock order)

Requires JDK 21.
