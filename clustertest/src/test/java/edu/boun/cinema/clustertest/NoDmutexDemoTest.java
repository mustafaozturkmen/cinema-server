package edu.boun.cinema.clustertest;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;

/**
 * Spec §4.12, demo only: with --no-dmutex a cross-node race on one seat can give more than one OK.
 * Excluded from :clustertest:test; run it with :clustertest:demoTest. It only logs, never fails on the count.
 */
@Tag("demo")
@Timeout(120)
class NoDmutexDemoTest extends ClusterTestBase {

    @Test
    void crossNodeRaceWithoutDistributedLockCanDoubleBook() throws Exception {
        start(builder().extra("--no-dmutex"));
        List<Client> cs = new ArrayList<>();
        for (int n = 1; n <= 3; n++) for (int i = 0; i < 5; i++) cs.add(client(n, "d" + n + "x" + i));
        int rounds = 30, multi = 0, maxOk = 0;
        for (int round = 0; round < rounds; round++) {
            String seat = seat(round);
            List<Callable<String>> t = new ArrayList<>();
            for (Client c : cs) t.add(() -> c.call("HOLD", "st7", seat));
            List<String> r = together(t);
            int ok = (int) count(r, "OK");
            if (ok > 1) multi++;
            maxOk = Math.max(maxOk, ok);
            for (int i = 0; i < r.size(); i++) if (r.get(i).startsWith("OK ")) cs.get(i).call("RELEASE", holdId(r.get(i)));
            System.out.println("[no-dmutex] round " + round + " seat " + seat + ": " + ok + " OK");
        }
        System.out.println("[no-dmutex] rounds with more than one OK: " + multi + "/" + rounds + ", max OKs in one round: " + maxOk);
    }
}
