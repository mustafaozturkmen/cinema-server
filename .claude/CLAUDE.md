# cinema-server — agent guide

This is the **multithreaded Java booking server** for the CMPE436 (Concurrent & Distributed Programming, Boğaziçi, Fall 2026) term project **"Concurrent Cinema Seat Booking"**.

- **Client:** the Android app in the sibling repo `cinema-app` (github.com/mustafaozturkmen/cinema-app).
- **What is graded:** the concurrency design on the server. No seat may ever be double-booked, nothing may deadlock, and every phone must see the same live seat map.
- **Deadline:** presentations start **Thu 3 Dec 2026**, and a student who isn't ready fails the course. The instructor installs the APK on his phone and tests it.
- **Where the server runs:** on the student's laptop (`java -jar`). Phones join the student's phone hotspot and connect to `laptop-ip:5050`. There is no public host.

## Design documents

The full design lives **outside this repo**, at `../docs/` (local only, not on GitHub):

| File | What it holds |
|---|---|
| `01-requirements-and-rules.md` | Sourced requirements and 25 MUST/SHOULD rules |
| `02-course-concepts.md` | Lecture → code mapping and presentation hooks |
| `03-behaviors-and-test-checklist.md` | 72 behaviors (IDs like C-01) and 43 tests (T-01..T-43) |
| `04-environment.md` | Toolchain |
| `05-design.md` | The design. **It wins wherever it disagrees with 03.** |
| `design-diagram.html` | Diagrams |

03 was written before two decisions were made. Use 05's version of both:
- updates are **pushed** over the socket, not polled
- locking is **one lock per seat taken in sorted order**, not one lock per showtime

If `../docs` is missing (for example in a fresh clone), this file and `PROTOCOL.md` are enough to work from.

## Hard rules (course requirements)

- **Java only.** Use the plain JDK (`java.net` sockets, `java.util.concurrent`).
  - No frameworks (Spring, Netty, gRPC), no web server, and no database deciding the booking race.
  - No third-party runtime dependencies. JUnit is allowed for tests only.
- **The concurrency logic must be visible and written by us.** That is the graded part, so don't hide it behind a library abstraction.
- **Academic honesty.** The code must be the student's own, and this repo **must stay private**: the syllabus forbids showing project code to other students.

## Concurrency rules (do not break these)

1. **Only `BookingService` changes seat state**, and only while holding the **write locks of those seats**. Every mutable `Seat` field is guarded by that seat's own lock (the lockset rule). Add a comment saying so on each field.
2. **Lock order:**
   - Lock seats in **ascending seat index**, whatever order the user tapped them.
   - Unlock in reverse order inside `finally`.
   - Take each lock with `tryLock(500, MILLISECONDS)`. On a timeout, release everything you hold and answer `RETRY`.
3. **Check-then-act runs inside one critical section.** Validate every seat, then mutate every seat, with no unlock in between. Multi-seat requests are all-or-nothing.
4. **Keep the critical section free of blocking work.** No socket I/O, no `Thread.sleep` and no blocking queue `put` while you hold a seat lock. Build the event inside the lock, then call `EventBus.publish` **after** unlocking.
5. **Assign `seq` inside the critical section.** Use `showtime.seq.incrementAndGet()`, so seq order matches the order of state changes. This is the total order every client relies on.
6. **Each socket has exactly one writer**, its client's `Outbox` writer thread. Replies and events both go through the outbox. No other thread writes to a socket.
7. **Producers never block on a slow client.** `Outbox` is a bounded, hand-written monitor (`synchronized`, a `while`-guarded `wait()`, `notifyAll()`). Producers call `offer()`, which never waits. When the outbox is full, mark the client as needing a re-sync, or drop it.
8. **Use server time only**, through an injectable `java.time.Clock` (tests pass a fake one). Never trust a time sent by a client.
9. **The sweeper re-checks under the lock.** Before freeing a seat, it must confirm the seat still has the same `holdId` and that the hold is still expired. Otherwise it races with a `confirm`.
10. **Shared state uses thread-safe types:** `ConcurrentHashMap` registries, `AtomicLong` ids and counters, immutable message and snapshot objects, and `volatile` for shutdown flags. Never share a plain `HashMap` or `ArrayList` between threads.
11. **Mutations are idempotent.** Every mutating request carries a `reqId`. Cache the response per `(user, reqId)`, using `putIfAbsent` with a placeholder so two copies arriving at once still run once.
12. **Identity comes only from the session token** issued at `LOGIN`. Ignore any user id sent in a request.
13. **The demo-only flags `--unsafe` and `--unordered` are off by default.**
    - `--unsafe` turns off locking and adds `Thread.yield()` between the check and the set, to show double booking.
    - `--unordered` takes locks in tap order, to show a deadlock.
    - Keep their code paths small, clearly marked, and never active unless the flag is passed.
14. **Log state changes with the thread name**, e.g. `[pool-1-thread-3] HOLD st1 A5,A6 by u7 -> OK h42 seq=43`. These logs go on the slides.

## Layout

```
protocol/   pure Java, no deps. Protocol.java = command names, codes, constants. Shared by server + loadtest.
server/     the server (application plugin, main = edu.boun.cinema.server.Main, fat jar)
  planned classes (package edu.boun.cinema.server):
    Main         parse flags (--port, --max-clients, --hold-ttl, --unsafe, --unordered), wire everything
    Acceptor     ServerSocket accept loop; Semaphore sessions.tryAcquire() → else send BUSY and close
    ClientHandler  one per socket, runs on the fixed thread pool; reads lines, parses, dispatches
    Session      user, token, subscriptions, Outbox
    Outbox       bounded monitor queue + its writer thread (the only socket writer)
    EventBus     showtime → subscribers; publish() = offer() to each Outbox
    BookingService hold / confirm / release / cancel / snapshot (all locking lives here)
    Catalog      seed data (ConcurrentHashMap): 3 movies with theme keys —
                 m1 Northbound (Arctic drama, 118 min, theme northbound, Hall 2),
                 m2 Paper Moons (Animation, 92 min, theme paper-moons, Hall 1),
                 m3 The Long Interval (Noir thriller, 126 min, theme long-interval, Hall 3);
                 2–3 showtimes each; every hall uses Protocol.DEFAULT_PLAN (88 seats, curved-row plan)
    Showtime, Seat, Hold, Booking   domain; Seat holds a fair ReentrantReadWriteLock
    Sweeper      ScheduledExecutorService, every 1 s, frees expired holds
    Watchdog     ThreadMXBean.findDeadlockedThreads() every 2 s, prints the cycle
  src/test/java  JUnit 5 tests (run with -ea)
loadtest/   bots against a running server (main = edu.boun.cinema.loadtest.Main):
            same-seat race, random multi-seat users, reader flood, unordered-deadlock demo
PROTOCOL.md the wire contract with cinema-app. Read it before touching the protocol.
```

## Protocol

There is one TCP socket per client, carrying UTF-8 text lines that end with `\n`. Fields are separated by spaces and lists by commas. Every request carries a `reqId`, and the reply is `OK <reqId> …` or `ERR <reqId> <CODE> …`. Pushed updates have the form `EVENT <stId> <seq> <F|H|B> <seats>`.

A hall plan is rows joined by `/` (`X` = seat, `.` = gap). A seat id is the row letter plus the seat's position among that row's `X`s. `PROTOCOL.md` has the full list, including `RESUME` after a reconnect and the `RETRY` code.

**Changing the protocol** means updating `PROTOCOL.md`, `protocol/.../Protocol.java` **and** `cinema-app/app/src/main/java/edu/boun/cinema/app/net/Protocol.java`, committed separately in each repo.

The UI (mockups at https://claude.ai/artifact/RkeVcCV1Z5hNCMZk67kazF) relies on four things from the server:
- `MOVIES` sends each movie's **theme key**.
- `SHOWTIMES` sends the **free-seat count** per showtime.
- `SUBSCRIBE` sends the hall **plan string**.
- Seat states include `M` (held by me) and `Y` (booked by me) for the requesting user.

The hold TTL defaults to **30 s**, because the UI's countdown ring is designed around it (`--hold-ttl` changes it).

## Build and run (JDK 21, Gradle wrapper 9.9.3)

```bash
./gradlew build                                   # compile + quick tests
./gradlew :server:fullTest                        # full-strength sizes (T-02 200 threads, T-03 10 000 iterations)
./gradlew :server:demoTest                        # --unordered deadlocks, --unsafe double-books
./gradlew :server:test --tests '*SameSeat*'       # one test class
./gradlew :server:run --args="--port 5050 --hold-ttl 30"
./gradlew :server:jar && java -jar server/build/libs/server.jar --port 5050
./gradlew :loadtest:run --args="race --host 127.0.0.1 --port 5050 --bots 200"
./gradlew --stop                                  # free RAM (the laptop is memory-tight)
```

## Tests this repo owns

Test IDs come from `../docs/03`. [J] means a JUnit test against `BookingService` with a fake clock. [L] means a load-test bot against the real server.

**Must pass before the presentation:**
- **T-02:** N threads race to hold the same seat. Exactly 1 `OK`, N−1 `SEAT_UNAVAILABLE`, and a consistent final state.
- **T-03:** A holds `[A1..A10]` while B holds `[A10..A1]`, 10 000 iterations with a 20 s timeout. It must never hang.
- **T-43:** randomized multi-user holds, confirms and cancels. After every run, check these invariants:
  - no seat has two owners
  - free + held + booked = capacity
- **T-29:** 100 clients for 60 s. No crash, and the thread count returns to its starting value.

Also covered by tests: expiry with the fake clock (T-08..T-11), ownership (T-12, T-15), validation (T-13, T-34, T-36), idempotency (T-05, T-06, T-25), snapshot consistency (T-16), the busy and timeout paths (T-30, T-31), and bad input (T-32, T-33, T-35).

A test that only passes with luck is a failing test. Start racing threads with a `CountDownLatch` or `CyclicBarrier`, and repeat each race many times.

## Plan and status

| Day | Work | Done when | Status |
|---|---|---|---|
| Sat 28 Nov | Skeleton, protocol constants, design | builds | ✅ done |
| Sat 28–Sun 29 | `Seat`/`Showtime`/`BookingService` with sorted locks, the fake `Clock`, JUnit T-01..T-03 and T-08..T-16 | T-02 and T-03 green | ✅ done (21 JUnit tests green, plus `demoTest`) |
| Sun 29 | Acceptor + semaphore, ClientHandler, Outbox/EventBus push, sweeper, idempotency, watchdog, demo flags, loadtest bots | 200-bot race shows exactly 1 winner. `--unsafe` double-books and `--unordered` deadlocks, as intended. || ✅ done (42 JUnit tests incl. socket tests; race 20/20 exactly 1 winner; `--unsafe` up to 20 winners; `--unordered` deadlock printed by the watchdog; random 100 users: invariants OK) |
| Mon 30–Tue 1 | Support the app's integration (in cinema-app) | phone + emulator book against the laptop | ⬜ |
| Wed 2 | Full checklist, README, fat jar, slides, rehearsal on the hotspot | — | ⬜ |

Update the status column as work lands.

**Stretch, only after Tue:**
- Lamport timestamps in the logs (reuse A2's `LamportClock`)
- a bookings checkpoint file
- a waitlist built on `Condition`

## Conventions

- **Commits:** one line, conventional style (`feat: …`, `fix: …`, `test: …`, `docs: …`, `chore: …`). Never add a `Co-Authored-By` trailer. Split unrelated changes into separate commits.
- **Branch and remote:** `main`, pushed to the private `origin` (github.com/mustafaozturkmen/cinema-server).
- **Code layout:** package `edu.boun.cinema.<module>`, Java release 21, with `-Xlint:all` warnings kept clean.
- **Comments:** keep them short. Where a lecture concept is used, name it (e.g. `// L3 resource ordering: breaks circular wait`). The presentation maps code back to lectures.
