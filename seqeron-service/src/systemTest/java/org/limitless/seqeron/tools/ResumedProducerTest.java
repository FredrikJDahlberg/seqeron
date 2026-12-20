package org.limitless.seqeron.tools;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * An application that derives what it publishes from the log has every payload sequenced exactly once, in order, however
 * its processes and the leader die (spec A-10). Three {@code TestApplication} replicas, with {@code probe.resume},
 * number their markers from the last one sequenced; nothing resends what is lost, so a marker missing or sequenced
 * twice would show as one out of sequence on every replica. While 50,000 markers a second flow:
 *
 * <ol>
 *   <li>The leader's replica is SIGKILLed mid-send and started again beside the same leader.
 *   <li>The leader is SIGSTOPped until deposed, so its replica's frames in flight are lost with the process alive, and
 *       another replica goes on.
 *   <li>The leader and its replica are SIGKILLed together, mid-send.
 * </ol>
 */
class ResumedProducerTest {
    private static final String TEST_APPLICATION = "org.limitless.seqeron.tools.TestApplication";
    private static final int MARKERS = Integer.parseInt(System.getenv().getOrDefault("RESUME_MARKERS", "300000"));
    /** Longer than the cluster's leader heartbeat timeout, so the followers elect. */
    private static final long LEADER_PAUSE_MS = 4_500;
    private static final long FLOW_MS = 1_000;
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    @TempDir
    Path baseDir;

    private ClusterProcesses cluster;
    private final ClusterProcesses.Child[] replicas = new ClusterProcesses.Child[ClusterProcesses.MEMBERS];
    private final List<ClusterProcesses.Child> everyReplica = new ArrayList<>();

    @BeforeEach
    void startCluster(final TestInfo test) {
        cluster = new ClusterProcesses(baseDir, Path.of(System.getProperty("seqeron.systemTestLogs"),
                                                        test.getTestClass().orElseThrow().getSimpleName()));
        cluster.startAll();
        cluster.loadTopology(Path.of(System.getProperty("seqeron.topologyGroups")));
    }

    @AfterEach
    void stopCluster() {
        cluster.close();
    }

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    void everyMarkerIsSequencedOnceAcrossKillsAndElections() throws Exception {
        int leader = cluster.awaitLeader();
        for (int m = 0; m < ClusterProcesses.MEMBERS; m++) {
            replicas[m] = replica(m, "app-" + m);
        }
        replicas[leader].awaitLine("resumes after", TIMEOUT);

        Thread.sleep(FLOW_MS);
        assertUnfinished("the replica's kill", replicas[leader]);
        replicas[leader].kill();
        replicas[leader] = replica(leader, "app-" + leader + "-restarted");
        replicas[leader].awaitLine("resumes after", TIMEOUT);
        final long resumedAfterKill = resumedAfter(replicas[leader]);

        Thread.sleep(FLOW_MS);
        assertUnfinished("the leader's pause", replicas[leader]);
        final ClusterProcesses.Child deposed = cluster.memberLog(leader);
        final int before = openings();
        try {
            deposed.pause();
            Thread.sleep(LEADER_PAUSE_MS);
        } finally {
            deposed.resume();
        }
        cluster.await("a gate opening after the pause", TIMEOUT, () -> openings() > before);

        Thread.sleep(FLOW_MS);
        leader = cluster.awaitLeader();
        assertUnfinished("the leader's kill", replicas[leader]);
        cluster.kill(leader);
        replicas[leader].kill();

        final List<ClusterProcesses.Child> survivors = new ArrayList<>(List.of(replicas));
        survivors.remove(replicas[leader]);
        for (final ClusterProcesses.Child survivor : survivors) {
            survivor.awaitLine("ALL SEQUENCED", Duration.ofSeconds(120));
        }
        // Long enough for a marker past the last, or a duplicate of one, to arrive.
        Thread.sleep(2 * FLOW_MS);

        int dropped = 0;
        for (final ClusterProcesses.Child replica : everyReplica) {
            dropped += replica.lines("unconfirmed frames are not resent").size();
            replica.lines("resumes after").forEach(System.out::println);
            replica.lines("unconfirmed frames are not resent").forEach(System.out::println);
        }
        System.out.printf("%s%nreplicas that dropped frames: %d%n", survivors.get(0).lastLine("ALL SEQUENCED"), dropped);
        assertAll(
            () -> assertTrue(resumedAfterKill > 0, "the restarted replica resumed from nothing"),
            () -> assertEquals(List.of(), everyReplica.stream().flatMap(r -> r.lines("OUT OF SEQUENCE").stream()).toList(),
                               "markers lost, duplicated or out of order"),
            () -> assertEquals(List.of(), everyReplica.stream().flatMap(r -> r.lines("FENCED").stream()).toList(),
                               "replicas fenced"),
            () -> assertEquals(digest(survivors.get(0)), digest(survivors.get(1)), "the replicas' states differ"));
    }

    private ClusterProcesses.Child replica(final int member, final String name) {
        final ClusterProcesses.Child replica =
            cluster.harness(name, member, TEST_APPLICATION, null, "probe.resume=true", "probe.maxMarkers=" + MARKERS,
                            "probe.intervalMicros=20", "probe.snapshotDir=" + baseDir.resolve("snap-" + name));
        everyReplica.add(replica);
        replica.awaitLine("Caught up", TIMEOUT);
        return replica;
    }

    /** A kill after the last marker would test nothing. */
    private static void assertUnfinished(final String fault, final ClusterProcesses.Child replica) {
        assertTrue(replica.lastLine("ALL SEQUENCED") == null, "the markers ran out before " + fault);
    }

    private int openings() {
        int openings = 0;
        for (final ClusterProcesses.Child replica : everyReplica) {
            openings += replica.lines("resumes after").size();
        }
        return openings;
    }

    private static long resumedAfter(final ClusterProcesses.Child replica) {
        final String line = replica.lastLine("resumes after marker");
        return Long.parseLong(line.substring(line.lastIndexOf(' ') + 1).trim());
    }

    private static String digest(final ClusterProcesses.Child replica) {
        final String line = replica.lastLine("ALL SEQUENCED");
        return line.substring(line.indexOf("ALL SEQUENCED"));
    }
}
