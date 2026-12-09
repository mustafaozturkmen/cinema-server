package edu.boun.cinema.server;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/** Console log with the thread name, e.g. "[pool-1-thread-3] HOLD st1 A5,A6 by u7 -> OK h42 seq=43". */
public final class Log {
    private Log() {}

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    /** Tests set -Dcinema.log=quiet; volatile so a flip is seen by every thread. */
    public static volatile boolean quiet = "quiet".equals(System.getProperty("cinema.log"));
    /** C2: "[S1] " in the node's colour, so the combined cluster log shows which node said what ("" otherwise). */
    public static volatile String prefix = "";
    public static volatile String suffix = "";

    public static void info(String msg) {
        if (!quiet) System.out.println(prefix + LocalTime.now().format(TIME) + " [" + Thread.currentThread().getName() + "] " + msg + suffix);
    }

    /** Always printed (deadlock reports, startup banner, warnings). */
    public static void warn(String msg) {
        System.out.println(prefix + LocalTime.now().format(TIME) + " [" + Thread.currentThread().getName() + "] " + msg + suffix);
    }

    /** Never log a full session token. */
    public static String token(String t) {
        return t == null ? "-" : t.substring(0, Math.min(4, t.length())) + "...";
    }
}
