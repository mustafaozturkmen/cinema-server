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

## Cluster mode (C2): several servers, one seat map

Each node keeps a full copy of the seats. Before it changes showtime X, a node takes a cluster-wide lock for X with
**Ricart–Agrawala** and **Lamport clocks**, runs the usual seat logic, and sends an `UPDATE` to the other nodes before
its deferred `OK`s. Contract: `../docs/07-c2-spec.md`. The phone protocol (`PROTOCOL.md`) is unchanged.

```bash
./gradlew :server:jar :loadtest:jar
scripts/run-cluster.sh                     # S1 5050/6050, S2 5051/6051, S3 5052/6052; combined coloured log; Ctrl-C stops all
scripts/run-cluster.sh --hold-ttl 10       # shorter holds for the expiry demo
scripts/run-cluster.sh --no-dmutex         # DEMO ONLY: no distributed lock -> cross-node double booking
scripts/run-cluster.sh --quiet             # only the dmutex stats lines (load tests)
scripts/run-cluster.sh --windows           # each node in its own ptyxis window (stop with scripts/kill-node.sh all)
scripts/kill-node.sh 3                     # crash demo: SIGKILL S3; writes on S1/S2 answer RETRY, reads keep working
```

**Read-your-writes across nodes.** After a write the node leaves the critical section, releases its locks, and
waits until every live peer has *applied* its `UPDATE` (each peer answers `ACK` after applying). Only then does the
client get its `OK`, so a holdId or bookingId returned by one node works on any other node at once (`CONFIRM`,
`RELEASE`, `CANCEL`, `MYBOOKINGS`). A peer whose link drops stops counting. If an ack is still missing after
`--dmutex-timeout`, the node logs `ACK timeout` and still answers `OK`: the write is already committed on this node
and was sent to the peers. The stats line shows the average wait as `avg ack=… ms`.

Per-node logs are in `logs/S1.log` .. `logs/S3.log`. One node by hand:

```bash
java -jar server/build/libs/server.jar --node 1 --port 5050 --peer-port 6050 --peers 127.0.0.1:6051,127.0.0.1:6052
```

New flags: `--node N` (1..9), `--peer-port P`, `--peers h:p,...` (the other nodes; turns cluster mode on),
`--dmutex-timeout S` (default 5, then `RETRY`), `--no-dmutex` (demo only). Without `--peers` the server is unchanged.

Bots spread over the nodes:

```bash
LT="java -jar loadtest/build/libs/loadtest.jar"
$LT race --ports 5050,5051,5052 --bots 60 --rounds 10     # exactly 1 winner per round (run-cluster.sh)
$LT race --ports 5050,5051,5052 --bots 60 --rounds 10     # several winners (run-cluster.sh --no-dmutex)
$LT random --ports 5050,5051,5052 --users 30 --seconds 20 # invariants on every node + same seat map everywhere
```

The app (1.1) takes `5050-5052` (or `5050,5051,5052`) in Settings: it picks a random node first, and after a
disconnect it tries its last node, then the others.
