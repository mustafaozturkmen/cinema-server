# clustertest — black-box tests for C2 (multi-node cluster)

The tests start real server processes from a jar
(`java -jar server.jar --node N --port P --peer-port Q --peers ... --dmutex-timeout S --hold-ttl T`)
on free ephemeral ports (never 5050–5052 / 6050–6052), and talk to every node over TCP with the
phone protocol (`PROTOCOL.md`). They were written from `docs/07-c2-spec.md` only, without looking at the
implementation.

## Running

```bash
./gradlew :clustertest:test                                       # jar: server/build/libs/server.jar (built first)
./gradlew :clustertest:test -DCINEMA_SERVER_JAR=/abs/path/server.jar   # any jar (or env CINEMA_SERVER_JAR=...)
./gradlew :clustertest:test --tests '*EdgeCase*nodeKilled*'       # one test
./gradlew :clustertest:demoTest                                   # §4.12 --no-dmutex demo (logs only, never fails on the count)
./gradlew :clustertest:selfTest                                   # harness self-check, see below
```

- The module's tests only run when a `clustertest` task is named on the command line, so `./gradlew test`
  or `./gradlew build` for the other modules does not start server processes.
- Each node's stdout/stderr goes to `clustertest/build/cluster-logs/<TestClass>.<method>/S<N>.log`
  (the first line is the exact command). The path is printed after every test.
- Processes are killed in `@AfterEach` (SIGTERM, then SIGKILL after 3 s), and a JVM shutdown hook kills any
  leftovers. If a node exits during startup (e.g. an unknown flag), the test fails at once with the
  exit code and the tail of its log.
- Readiness: after starting, every node must complete one write (HOLD + RELEASE on `st8`, which the tests
  never use otherwise); `RETRY` is polled for up to 30 s while peer links come up (§4.11).
- Timeouts: replies are awaited up to 20 s; tests poll for conditions (convergence, events) instead of
  sleeping. Latency limits allow 0.5 s of slack on top of the spec's "`--dmutex-timeout` + 1 s".

**selfTest.** With `-Dcluster.selftest=true` every "node" is the same plain single server (today's
behaviour). The cross-node tests must then pass on `main`'s jar, which checks the test logic itself;
tests that need separate processes (kill, staggered start, node-local tokens, per-node disconnect, logs)
are skipped there.

## Tests

### Single node (§2: without `--peers` nothing changes) — `SingleNodeTest`
| Test | Checks |
|---|---|
| `basicFlowWithoutPeers` | LOGIN, MOVIES, SHOWTIMES, SUBSCRIBE, HOLD, EVENT, HOLD_EXISTS, SEAT_UNAVAILABLE, CONFIRM, MYBOOKINGS, NOT_OWNER, CANCEL |
| `sameSeatRaceOnOneNode` | 12 clients, 10 rounds: exactly 1 OK |
| `holdExpiresWithShortTtl` | `--hold-ttl 2`: EVENT F after expiry |
| `killedNodeFailsCallsFastAndRestarts`, `pausedNodeAnswersAfterResume` | harness checks: kill, restart, SIGSTOP/SIGCONT |

### Spec §4 — `ClusterSpecTest`
| Test | Spec |
|---|---|
| `spec2_nodeFlagWithoutPeersIsPlainSingleServer` | §2 `--node` without `--peers` = single server |
| `spec4_1_crossNodeSameSeatRaceHasOneWinner` | §4.1, 3 clients × 3 nodes, 8 rounds, exactly 1 OK, others SEAT_UNAVAILABLE/RETRY |
| `spec4_1_overlappingMultiSeatHoldsAreAllOrNothing` | §4.1 `X4,X5` on S1 vs `X5,X6` on S2: at most one, seat map all-or-nothing |
| `spec4_2_sameSnapshotAndFreeSeatsOnEveryNode` | §4.2 same seq + states (fresh viewer) and same SHOWTIMES freeSeats |
| `spec4_3_eventsReachSubscribersOnEveryNodeInOrder` | §4.3 changes from S1/S2/S3 reach subscribers on all nodes, same seq, in order, no gaps, identical lines |
| `spec4_4_holdExistsIsClusterWide` | §4.4 HOLD_EXISTS via S2/S3 naming the S1 hold (`holdId:msLeft:seats`); other showtime OK |
| `spec4_5_confirmAndReleaseFromAnotherNode` | §4.5 CONFIRM/RELEASE via other node; NOT_OWNER for others; own booking shows `Y` |
| `spec4_5_myBookingsAndCancelFromAnyNode` | §4.5 MYBOOKINGS lists bookings of all nodes everywhere; CANCEL from any node |
| `spec4_5_holdAndBookingIdsUniqueAcrossNodes` | §4.5 18 concurrent hold+confirm on 3 nodes: ids unique |
| `spec4_6_expiryFreesSeatsOnEveryNode` | §4.6 EVENT F on every node within TTL + 3 s; HOLD_EXPIRED via another node; rebook |
| `spec4_6_confirmAfterExpiryOnOtherNodeIsHoldExpired` | §4.6 + PROTOCOL: HOLD_EXPIRED via another node |
| `spec4_7_disconnectReleasesOnlyHoldsMadeViaThatNode` | §4.7 closing S1 frees the S1 hold everywhere; the S2 hold survives and confirms |
| `spec4_8_tokensAreNodeLocal` | §4.8 RESUME with S1's token on S2 = UNAUTHORIZED; on S1 = OK |
| `spec4_9_readsAnswerFromLocalCopyWhilePeerDown` | §4.9 MOVIES/SHOWTIMES/SUBSCRIBE/MYBOOKINGS < 1 s with a peer down and a write waiting |
| `spec4_10_writesReturnRetryWhenANodeIsDown` | §4.10 HOLD and CONFIRM give RETRY within timeout + 1 s; nothing changed |
| `spec4_11_staggeredStartupEventuallyWritable` | §4.11 start S3, S1, (RETRY meanwhile), S2; then a normal race |
| `NoDmutexDemoTest` (tag `demo`) | §4.12 `--no-dmutex` race, logs how many rounds had > 1 OK |

### Edge cases — `ClusterEdgeCaseTest`
| Test | Case |
|---|---|
| `simultaneousRequestsTieBreakWithoutDeadlock` | barrier-released request per node, 20 rounds (often equal Lamport ts): 1 OK, **no RETRY** (a bad tie-break deadlocks until timeout) |
| `manyClientsAllNodesManyRounds` | 5 clients × 3 nodes × 25 rounds: 1 winner each; copies identical; seq = 2 × rounds |
| `overlappingMultiSeatRingAcrossThreeNodes` | S1 `k,k+1`, S2 `k+1,k+2`, S3 `k+2,k+3`: winners disjoint, map all-or-nothing |
| `sameUserOnThreeNodesAtOnce` | one user HOLDs on 3 nodes at once: ≤ 1 live hold (HOLD_EXISTS cluster-wide under a race) |
| `readYourWritesAcrossNodesImmediately` | 300 iterations over all node pairs, no sleeps: after an OK on A, the next request on B sees it (HOLD→CONFIRM, HOLD→RELEASE, CONFIRM→CANCEL, CONFIRM→MYBOOKINGS, HOLD→HOLD_EXISTS, HOLD→SUBSCRIBE not free) |
| `acknowledgedWriteIsVisibleToNextWriterOnAnotherNode` | after an acked HOLD/RELEASE on one node, the next write on another node sees it (UPDATE before deferred OK) |
| `confirmRacingExpiryOfHoldFromOtherNode` | CONFIRM via S2 around the TTL of an S1 hold: OK ⇒ B everywhere + 1 booking; HOLD_EXPIRED ⇒ F everywhere |
| `cancelOnOtherNodeThenRebook` | book via S1, cancel via S2, rebook via S3 at once; second cancel NOT_FOUND |
| `retrySameReqIdOnAnotherNodeDoesNotDoubleBook` | same reqId re-sent on another node for HOLD/CONFIRM/CANCEL: cached reply or the natural error, never a second hold/booking |
| `seatUnavailableDetailNamesSeatsFromOtherNodes` | SEAT_UNAVAILABLE detail lists exactly the seats held/booked via other nodes, in plan order; nothing held |
| `foreignHoldAndBookingRejectedOnEveryNode` | NOT_OWNER for CONFIRM/RELEASE/CANCEL on all nodes |
| `ownStateVisibleAsMineOnOtherNodes` | own hold via S1 shows `M` on S2, booking shows `Y` on S3 |
| `validationErrorsIdenticalOnEveryNode` | TOO_MANY_SEATS / NOT_FOUND / BAD_REQUEST everywhere, seq unchanged |
| `closingOneOfTwoConnectionsOnANodeKeepsHold` | only the user's last connection on a node triggers cleanup |
| `doubleConfirmFromTwoNodes` | the same hold CONFIRMed via S1 and S2 at once: exactly one booking |
| `doubleCancelFromTwoNodes` | the same booking CANCELled via S1 and S2 at once: one OK, seq +1 only |
| `releaseRacesConfirmAcrossNodes` | RELEASE via one node vs CONFIRM via another: one wins, the other NOT_FOUND, all agree |
| `disconnectCleanupRacesConfirmOnOtherNode` | S1 disconnect cleanup vs CONFIRM via S2: booked or freed, consistently |
| `holdExistsClearsAfterExpiryAcrossNodes` | after the S1 hold expires the user can hold via S2 (≤ ~2 s); RELEASE of the expired hold is OK |
| `eventSeqGapFreeAndIdenticalOnEveryNodeUnderLoad` | 9 writers for 8 s, 6 subscribers: gap-free, in order, identical on every node |
| `resubscribeDuringReplicatedWritesNextEventIsSnapshotPlusOne` | re-SUBSCRIBE on every node during writes from all nodes: first EVENT after the snapshot is seq + 1 |
| `twoNodeCluster`, `fiveNodeCluster` | other cluster sizes (one peer; four peers): one winner per round, converged |
| `randomWorkloadInvariantsAcrossNodes` | 12 users, 2 nodes each, random HOLD/CONFIRM/RELEASE/CANCEL for 10 s: converged; MYBOOKINGS equal on every node; no seat in two bookings; B seats = booked seats |
| `differentShowtimesProgressInParallel` | 6 showtimes × 3 nodes at once: each consistent, seq/booked counts exact |
| `readFloodWhileWriting` | 12 readers flood reads during a 6-writer race: all OK, slowest < 2 s |
| `nodeKilledMidRace` | SIGKILL S3 during a race (time-based loop over st1..st6, seats wrap; writes may fail fast after the kill): ≤ 1 winner per seat, every write ≤ timeout + 2 s, survivors read and RETRY |
| `nodeKilledWhileOthersWait` | SIGKILL S3 with 12 writers waiting on S1/S2: nobody hangs, RETRY afterwards |
| `frozenNodeThenResumedLateOksIgnored` | SIGSTOP S3: S1/S2 writes RETRY in time; SIGCONT: stale OKs arrive, the next races still have ≤ 1 winner, RETRYed holds never applied |
| `missingNodeAtStartupBlocksWritesOnly` | 2 of 3 nodes up: reads OK, write RETRY in time, nothing applied |
| `logsShowNodeIdAndLamportClock` | §5 log lines contain `[S1 L=` / `[S2 L=` (ANSI stripped) |
| `quietKeepsStatsLine` | §5 `--quiet` hides `ENTER CS` lines but prints `dmutex stats` (at shutdown) |

## Interpretations of the spec
- **Same user on several nodes** = same username (tokens are node-local, §4.8).
- **Error codes** stay as in `PROTOCOL.md` in cluster mode (e.g. `HOLD_EXPIRED` for CONFIRM of an expired
  hold from any node, `NOT_FOUND` for an already confirmed one).
- **§4.10 timing** applies to every write, including one queued behind other local writes on the same node.
- **Idempotency across nodes** is not specified; the tests only demand no double effect.
- **Read-your-writes across nodes**: once a client has an OK from any node, every other live node reflects it,
  for reads too (stricter than §4.2's "after changes settle"; the node must not reply OK before its UPDATEs
  have reached the peers).
- **§4.7** cleanup is per node: a connection the user still has on another node does not stop it.
- A node killed inside its critical section can leave the survivors' copies different; the kill tests
  therefore check safety (≤ 1 winner) and liveness (RETRY in time), not convergence.
