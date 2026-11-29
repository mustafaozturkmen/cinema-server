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

Server flags:
- `--port N` (default 5050)
- `--max-clients N`: session semaphore size; client N+1 gets `BUSY` (default 256)
- `--hold-ttl S`: hold timeout in seconds (default 30)
- `--unsafe`: demo only, no seat locks (double booking)
- `--unordered`: demo only, locks taken in tap order without a timeout (deadlock)
- `--quiet`: log only warnings, deadlocks and stats (for long load tests)

## Tests

```bash
./gradlew build                  # quick sizes, a few seconds of tests
./gradlew :server:fullTest       # full strength: T-02 with 200 threads x 100 rounds, T-03 10 000 iterations, T-43 10 seeds
./gradlew :server:demoTest       # shows that --unordered deadlocks and --unsafe double-books (in-process)
```

## Demo commands

Build both jars once, then use one terminal for the server and one for the bots.

```bash
./gradlew :server:jar :loadtest:jar
java -jar server/build/libs/server.jar                      # prints the laptop IPs the phones connect to
LT="java -jar loadtest/build/libs/loadtest.jar"

# 1. Mutual exclusion: 200 bots race for one seat, exactly 1 winner per round
$LT race --bots 200 --seat E6 --rounds 20
# 2. The same race with locks off: several winners per round (restart the server with --unsafe)
java -jar server/build/libs/server.jar --unsafe
$LT race --bots 200 --seat E6 --rounds 10
# 3. Deadlock: opposite-order holds stall, the server watchdog prints the cycle (restart with --unordered)
java -jar server/build/libs/server.jar --unordered
$LT deadlock-demo --pairs 4 --seconds 15                    # against a normal server: "no deadlock"
# 4. Readers-writers: snapshot flood while bookers keep low latency
$LT readers --readers 50 --bookers 5 --seconds 10
# 5. T-29: 100 random users, then the invariants; --pid shows server thread counts (Linux)
java -jar server/build/libs/server.jar --quiet
$LT random --users 100 --seconds 60 --pid $(pgrep -f server.jar) --settle 35
# 6. Session semaphore: client 4 gets BUSY at once
java -jar server/build/libs/server.jar --max-clients 3
```

All bot commands accept `--host H --port P`. Stop the server with Ctrl+C, which shuts it down gracefully.

Requires JDK 21.
