package edu.boun.cinema.server;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Wires the server together: catalog, booking service, event bus, acceptor, pool, sweeper, watchdog. */
public final class Server implements AutoCloseable {
    private final ServerConfig cfg;
    private final Catalog catalog;
    private final EventBus bus = new EventBus();
    private final BookingService booking;
    private final SessionRegistry sessions = new SessionRegistry();
    private final IdempotencyCache cache;
    private final Dispatcher dispatcher;
    private final Semaphore permits;
    private final ThreadPoolExecutor pool;
    private final Set<Socket> live = ConcurrentHashMap.newKeySet();
    private ServerSocket serverSocket;
    private Acceptor acceptor;
    private Thread acceptorThread;
    private Sweeper sweeper;
    private Watchdog watchdog;
    private final Cluster cluster;                              // null unless --peers was given (C2)
    private volatile boolean closed;

    public Server(ServerConfig cfg) {
        this.cfg = cfg;
        this.catalog = Catalog.seed(cfg.clock);
        this.booking = new BookingService(catalog, cfg.clock, cfg.holdTtlMs, cfg.mode, bus);
        this.cache = new IdempotencyCache(cfg.clock);
        this.cluster = cfg.clustered() ? new Cluster(cfg, booking) : null;
        if (cluster != null) booking.attachCluster(cluster);
        this.dispatcher = new Dispatcher(catalog, booking, bus, sessions, cache);
        this.permits = new Semaphore(cfg.maxClients, true);
        // Fixed-size pool (L2/L4-2 thread-pool server). Idle threads time out so the thread count returns to baseline.
        this.pool = new ThreadPoolExecutor(cfg.maxClients, cfg.maxClients, 30, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(), Executors.defaultThreadFactory());
        this.pool.allowCoreThreadTimeOut(true);
    }

    public Server start() throws IOException {
        serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new InetSocketAddress(cfg.port), 128);
        acceptor = new Acceptor(serverSocket, cfg.maxClients, permits, pool, live, sock ->
                new ClientHandler(sock, dispatcher, cfg, () -> { live.remove(sock); permits.release(); }));
        acceptorThread = new Thread(acceptor, "acceptor");
        acceptorThread.start();
        if (cluster != null) cluster.start();
        sweeper = new Sweeper(booking, cache, cfg.sweepIntervalMs);
        watchdog = new Watchdog(booking, this::stats, cfg.watchdogIntervalMs);
        return this;
    }

    public int port() { return serverSocket.getLocalPort(); }
    public int peerPort() { return cluster == null ? -1 : cluster.peerPort(); }
    public BookingService booking() { return booking; }
    public Catalog catalog() { return catalog; }
    public int openSessions() { return cfg.maxClients - permits.availablePermits(); }

    String stats() {
        return "threads=" + Watchdog.threadCount() + " sessions=" + openSessions() + " users=" + sessions.onlineUsers()
                + " activeHolds=" + booking.activeHoldCount() + " bookings=" + booking.activeBookingCount();
    }

    /** Graceful shutdown: stop accepting, close every connection (their handlers clean up), drain the pool. */
    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        Log.warn("shutting down: " + stats());
        if (acceptor != null) acceptor.stop();
        try {
            if (serverSocket != null) serverSocket.close();
        } catch (IOException ignored) {
            // closing anyway
        }
        for (Socket s : live) {
            try {
                s.close();
            } catch (IOException ignored) {
                // closing anyway
            }
        }
        pool.shutdown();
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) pool.shutdownNow();
            if (acceptorThread != null) acceptorThread.join(2_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (sweeper != null) sweeper.close();
        if (cluster != null) cluster.close();
        if (watchdog != null) watchdog.close();
        Log.warn("server stopped");
    }
}
