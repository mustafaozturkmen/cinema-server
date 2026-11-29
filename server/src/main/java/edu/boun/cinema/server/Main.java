package edu.boun.cinema.server;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Entry point: java -jar server.jar [--port N] [--max-clients N] [--hold-ttl S] [--unsafe | --unordered] [--quiet] */
public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        ServerConfig cfg;
        try {
            cfg = parse(args);
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            usage();
            System.exit(2);
            return;
        }
        Server server = new Server(cfg).start();
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "shutdown"));
        Log.warn("cinema-server listening on port " + server.port() + "  max-clients=" + cfg.maxClients
                + "  hold-ttl=" + cfg.holdTtlMs / 1000 + "s  locks=" + cfg.mode);
        for (String[] ip : lanAddresses()) Log.warn("  phones connect to " + ip[0] + ":" + server.port() + "  (" + ip[1] + ")");
        if (cfg.mode == LockMode.UNSAFE)
            Log.warn("  !!! DEMO MODE --unsafe: seat locks are OFF, seats WILL be double-booked");
        if (cfg.mode == LockMode.UNORDERED)
            Log.warn("  !!! DEMO MODE --unordered: locks taken in tap order without timeout, opposite-order holds WILL deadlock");
    }

    static ServerConfig parse(String[] args) {
        ServerConfig cfg = new ServerConfig();
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            switch (a) {
                case "--port" -> cfg.port = intArg(args, ++i, a, 0, 65535);
                case "--max-clients" -> cfg.maxClients = intArg(args, ++i, a, 1, 10_000);
                case "--hold-ttl" -> cfg.holdTtlMs = intArg(args, ++i, a, 1, 86_400) * 1000L;
                case "--unsafe" -> cfg.mode = mode(cfg, LockMode.UNSAFE);
                case "--unordered" -> cfg.mode = mode(cfg, LockMode.UNORDERED);
                case "--quiet" -> Log.quiet = true;              // no per-request log lines (long load tests)
                case "-h", "--help" -> { usage(); System.exit(0); }
                default -> throw new IllegalArgumentException("unknown flag " + a);
            }
        }
        return cfg;
    }

    private static LockMode mode(ServerConfig cfg, LockMode m) {
        if (cfg.mode != LockMode.SORTED && cfg.mode != m) throw new IllegalArgumentException("--unsafe and --unordered are exclusive");
        return m;
    }

    private static int intArg(String[] args, int i, String flag, int min, int max) {
        if (i >= args.length) throw new IllegalArgumentException(flag + " needs a value");
        try {
            int v = Integer.parseInt(args[i]);
            if (v < min || v > max) throw new IllegalArgumentException(flag + " must be in " + min + ".." + max);
            return v;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(flag + " needs a number, got " + args[i]);
        }
    }

    private static void usage() {
        System.err.println("""
                usage: java -jar server.jar [options]
                  --port N          TCP port (default 5050)
                  --max-clients N   session limit; client N+1 gets BUSY (default 256)
                  --hold-ttl S      hold timeout in seconds (default 30)
                  --unsafe          DEMO ONLY: no seat locks (double booking)
                  --unordered       DEMO ONLY: locks in tap order, no timeout (deadlock)
                  --quiet           log only warnings, deadlocks and stats (for long load tests)""");
    }

    private static List<String[]> lanAddresses() {
        List<String[]> out = new ArrayList<>();
        try {
            for (NetworkInterface ni : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                if (!ni.isUp() || ni.isLoopback()) continue;
                for (InetAddress a : Collections.list(ni.getInetAddresses()))
                    if (a instanceof Inet4Address) out.add(new String[]{a.getHostAddress(), ni.getName()});
            }
        } catch (Exception e) {
            // best effort
        }
        if (out.isEmpty()) out.add(new String[]{"127.0.0.1", "loopback"});
        return out;
    }
}
