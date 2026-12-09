package edu.boun.cinema.clustertest;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * A set of real server processes started from the jar under test (black box).
 * Ports are free ephemeral ports. Every node's stdout+stderr goes to build/cluster-logs/<test>/S<N>.log.
 * close() kills everything; a JVM shutdown hook is the last safety net against leaked processes.
 */
final class Cluster implements AutoCloseable {

    /** Every process any test started, so the shutdown hook can kill leftovers. */
    private static final Set<Process> ALL = ConcurrentHashMap.newKeySet();
    static {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> ALL.forEach(Process::destroyForcibly), "kill-nodes"));
    }

    /**
     * Harness self-check (-Dcluster.selftest=true, task :clustertest:selfTest): every "node" is the same plain
     * single server, so cross-node tests run against today's server and validate the test logic itself.
     * Tests that need really separate processes skip themselves (assumeRealCluster).
     */
    static final boolean SELFTEST = Boolean.getBoolean("cluster.selftest");

    static final Duration START_TIMEOUT = Duration.ofSeconds(20);
    /** Showtime used only for the readiness probe; tests leave it alone. */
    static final String WARMUP_ST = "st8";

    final List<Node> nodes = new ArrayList<>();
    final Path logDir;
    final boolean clusterMode;
    private final int requested;
    final int holdTtlS;
    final int dmutexTimeoutS;

    // ---------------------------------------------------------------- node

    final class Node {
        final int id;
        final int port;
        final int peerPort;
        final List<String> args;
        final Path log;
        volatile Process proc;

        Node(int id, int port, int peerPort, List<String> args) {
            this.id = id;
            this.port = port;
            this.peerPort = peerPort;
            this.args = args;
            this.log = logDir.resolve("S" + id + ".log");
        }

        String name() { return "S" + id; }

        boolean alive() { return proc != null && proc.isAlive(); }

        /** Starts the process and waits until its phone port accepts connections. */
        void start() throws IOException, InterruptedException {
            launch();
            awaitPort();
        }

        void launch() throws IOException {
            if (alive()) throw new IllegalStateException(name() + " already running");
            List<String> cmd = new ArrayList<>();
            cmd.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
            cmd.add("-Xmx256m");
            cmd.add("-jar");
            cmd.add(jar().toString());
            cmd.addAll(args);
            Files.writeString(log, "# " + String.join(" ", cmd) + "\n", StandardCharsets.UTF_8,
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
            ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
            proc = pb.start();
            ALL.add(proc);
        }

        void awaitPort() throws InterruptedException {
            long deadline = System.nanoTime() + START_TIMEOUT.toNanos();
            while (true) {
                if (!proc.isAlive()) {
                    fail(name() + " exited with code " + proc.exitValue() + " before opening port " + port
                            + " (args: " + String.join(" ", args) + "). Does this jar support these flags?\n--- "
                            + log + " ---\n" + tail(30));
                }
                try (Socket s = new Socket()) {
                    s.connect(new InetSocketAddress("127.0.0.1", port), 200);
                    return;
                } catch (IOException notYet) {
                    // keep polling
                }
                if (System.nanoTime() > deadline) {
                    kill();
                    fail(name() + " did not open port " + port + " within " + START_TIMEOUT.toSeconds() + " s\n" + tail(30));
                }
                Thread.sleep(100);
            }
        }

        /** SIGKILL, like pulling the plug. */
        void kill() throws InterruptedException {
            Process p = proc;
            if (p == null) return;
            p.destroyForcibly();
            p.waitFor(10, TimeUnit.SECONDS);
            ALL.remove(p);
        }

        /** SIGSTOP / SIGCONT: a frozen (very slow) node whose TCP links stay open. */
        void pause() throws Exception { signal("-STOP"); }

        void resume() throws Exception { signal("-CONT"); }

        private void signal(String sig) throws Exception {
            Process k = new ProcessBuilder("kill", sig, String.valueOf(proc.pid())).inheritIO().start();
            if (k.waitFor() != 0) fail("kill " + sig + " " + proc.pid() + " failed");
        }

        String tail(int lines) {
            try {
                List<String> all = Files.readAllLines(log, StandardCharsets.UTF_8);
                return String.join("\n", all.subList(Math.max(0, all.size() - lines), all.size()));
            } catch (IOException e) {
                return "(no log: " + e + ")";
            }
        }

        Client client() throws IOException { return Client.connect(this); }

        @Override public String toString() { return name() + "(port " + port + ")"; }
    }

    // ---------------------------------------------------------------- building

    private Cluster(String testName, int n, boolean clusterMode, int holdTtlS, int dmutexTimeoutS, List<String> extra)
            throws IOException {
        this.holdTtlS = holdTtlS;
        this.dmutexTimeoutS = dmutexTimeoutS;
        this.logDir = Paths.get(System.getProperty("cluster.logDir", "build/cluster-logs"))
                .resolve(testName.replaceAll("[^A-Za-z0-9_.-]", "_"));
        Files.createDirectories(logDir);
        this.clusterMode = clusterMode && !SELFTEST;
        try (var st = Files.list(logDir)) {
            for (Path p : st.toList()) Files.deleteIfExists(p);
        }
        this.requested = n;
        if (SELFTEST && clusterMode) {
            clusterMode = false;
            n = 1;
            extra = List.of();
        }
        int[] ports = freePorts(2 * n);
        for (int i = 1; i <= n; i++) {
            int port = ports[2 * (i - 1)], peerPort = ports[2 * (i - 1) + 1];
            List<String> a = new ArrayList<>();
            a.add("--port"); a.add(String.valueOf(port));
            a.add("--hold-ttl"); a.add(String.valueOf(holdTtlS));
            if (clusterMode) {
                List<String> peers = new ArrayList<>();
                for (int j = 1; j <= n; j++) if (j != i) peers.add("127.0.0.1:" + ports[2 * (j - 1) + 1]);
                a.add("--node"); a.add(String.valueOf(i));
                a.add("--peer-port"); a.add(String.valueOf(peerPort));
                a.add("--peers"); a.add(String.join(",", peers));
                a.add("--dmutex-timeout"); a.add(String.valueOf(dmutexTimeoutS));
            }
            a.addAll(extra);
            nodes.add(new Node(i, port, peerPort, a));
        }
    }

    static Builder builder(String testName) { return new Builder(testName); }

    static final class Builder {
        private final String testName;
        private int n = 3;
        private boolean cluster = true;
        private int holdTtl = 30;
        private int dmutexTimeout = 5;
        private boolean startAll = true;
        private boolean awaitReady = true;
        private final List<String> extra = new ArrayList<>();

        Builder(String testName) { this.testName = testName; }
        Builder nodes(int n) { this.n = n; return this; }
        /** One plain server, no cluster flags at all (today's behaviour). */
        Builder singleNode() { this.n = 1; this.cluster = false; return this; }
        Builder holdTtl(int s) { this.holdTtl = s; return this; }
        Builder dmutexTimeout(int s) { this.dmutexTimeout = s; return this; }
        Builder extra(String... args) { extra.addAll(List.of(args)); return this; }
        /** Create the nodes but do not start them (staggered-start tests). */
        Builder dontStart() { this.startAll = false; this.awaitReady = false; return this; }
        Builder noReadyProbe() { this.awaitReady = false; return this; }

        Cluster start() throws Exception {
            Cluster c = new Cluster(testName, n, cluster, holdTtl, dmutexTimeout, extra);
            try {
                if (startAll) {
                    for (Node node : c.nodes) node.launch();         // all at once, then wait for each port
                    for (Node node : c.nodes) node.awaitPort();
                }
                if (awaitReady && c.clusterMode) c.awaitWritable(Duration.ofSeconds(30));
                return c;
            } catch (Throwable t) {
                c.close();
                throw t;
            }
        }
    }

    Node node(int id) {
        if (id < 1 || id > requested) throw new IllegalArgumentException("no node " + id);
        return nodes.get(Math.min(id, nodes.size()) - 1);
    }

    int size() { return requested; }

    List<Node> live() { return nodes.stream().filter(Node::alive).toList(); }

    /**
     * Readiness probe: every live node can complete a write (HOLD + RELEASE on WARMUP_ST), i.e. its peer
     * links are up. RETRY is expected while links come up (spec 4.11); anything else is a failure.
     */
    void awaitWritable(Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        for (Node node : live()) {
            try (Client c = node.client()) {
                c.login("warmup" + node.id);
                String seat = "H" + node.id;
                String last = null;
                while (true) {
                    last = c.call("HOLD", WARMUP_ST, seat);
                    if (last.startsWith("OK ")) {
                        String r;
                        while (!(r = c.call("RELEASE", last.split(" ")[2])).startsWith("OK ")) {
                            if (!r.contains(" RETRY") || System.nanoTime() > deadline)
                                fail(node + " warm-up RELEASE failed: " + r + "\n" + node.tail(20));
                            Thread.sleep(200);
                        }
                        break;
                    }
                    if (!last.contains(" RETRY")) fail(node + " warm-up HOLD gave " + last + "\n" + node.tail(20));
                    if (System.nanoTime() > deadline)
                        fail("cluster not writable within " + timeout.toSeconds() + " s; " + node + " still answers "
                                + last + "\n" + node.tail(30));
                    Thread.sleep(200);
                }
            }
        }
    }

    @Override
    public void close() {
        for (Node node : nodes) {
            Process p = node.proc;
            if (p == null || !p.isAlive()) continue;
            try {
                node.resume();                 // a SIGSTOPped node would ignore SIGTERM
            } catch (Throwable ignored) {
                // best effort
            }
            p.destroy();                       // SIGTERM first so shutdown stats reach the log
        }
        for (Node node : nodes) {
            Process p = node.proc;
            if (p == null) continue;
            try {
                if (!p.waitFor(3, TimeUnit.SECONDS)) {
                    p.destroyForcibly();
                    p.waitFor(5, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                p.destroyForcibly();
                Thread.currentThread().interrupt();
            }
            ALL.remove(p);
        }
    }

    // ---------------------------------------------------------------- helpers

    static Path jar() {
        String s = System.getProperty("CINEMA_SERVER_JAR");
        if (s == null || s.isBlank()) s = System.getenv("CINEMA_SERVER_JAR");
        if (s == null || s.isBlank()) s = "../server/build/libs/server.jar";
        Path p = Paths.get(s).toAbsolutePath().normalize();
        if (!Files.isRegularFile(p)) fail("server jar not found: " + p + " (set -DCINEMA_SERVER_JAR or env CINEMA_SERVER_JAR)");
        return p;
    }

    /** Distinct free ports, avoiding the demo ports 5050-5052/6050-6052. Sockets are held open until all are picked. */
    static int[] freePorts(int k) throws IOException {
        List<ServerSocket> held = new ArrayList<>();
        try {
            int[] out = new int[k];
            int i = 0;
            while (i < k) {
                ServerSocket ss = new ServerSocket(0);
                held.add(ss);
                int p = ss.getLocalPort();
                if ((p >= 5050 && p <= 5052) || (p >= 6050 && p <= 6052)) continue;
                out[i++] = p;
            }
            return out;
        } finally {
            for (ServerSocket ss : held) ss.close();
        }
    }
}
