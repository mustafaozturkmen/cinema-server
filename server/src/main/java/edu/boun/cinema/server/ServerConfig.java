package edu.boun.cinema.server;

import edu.boun.cinema.protocol.Protocol;

import java.time.Clock;

/** Server settings. Main fills it from flags; tests set short timeouts. */
public final class ServerConfig {
    public int port = Protocol.DEFAULT_PORT;
    public int maxClients = 256;                 // session semaphore permits = pool size
    public long holdTtlMs = 30_000;              // the app's countdown ring is designed around 30 s
    public LockMode mode = LockMode.SORTED;
    public int preLoginTimeoutMs = 15_000;       // slowloris guard (T-31)
    public int idleTimeoutMs = 5 * 60_000;       // drop a logged-in connection silent for 5 min
    public int outboxCapacity = 1024;
    public long sweepIntervalMs = 1_000;
    public long watchdogIntervalMs = 2_000;
    public Clock clock = Clock.systemUTC();
    // C2 cluster mode (on when peers is non-empty)
    public int nodeId = 1;
    public int peerPort = 0;
    public java.util.List<String> peers = java.util.List.of();
    public long dmutexTimeoutMs = 5_000;
    public boolean noDmutex = false;

    public boolean clustered() { return !peers.isEmpty(); }
}
