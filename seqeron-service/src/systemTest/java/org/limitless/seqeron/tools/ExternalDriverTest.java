package org.limitless.seqeron.tools;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.limitless.seqeron.protocol.SeqeronCounters;
import org.limitless.seqeron.sequencer.NodeDriver;

/**
 * Members that attach to media drivers of their own processes, {@code sequencer.externalDriver}. The leader's driver is
 * SIGKILLed while a producer on a follower streams, and a follower's is stopped in order: each member must exit as
 * failed, for its supervisor to restart, and rejoin on a new driver. The producer must see every frame once, in order.
 */
class ExternalDriverTest {
    private static final int COUNT = 20_000;
    /** Aeron's driver timeout, 10 s, then the member's shutdown. */
    private static final Duration DRIVER_LOSS = Duration.ofSeconds(30);

    @TempDir
    Path baseDir;

    private ClusterProcesses cluster;
    private final ClusterProcesses.Child[] drivers = new ClusterProcesses.Child[ClusterProcesses.MEMBERS];

    @BeforeEach
    void startCluster(final TestInfo test) {
        cluster = new ClusterProcesses(baseDir, Path.of(System.getProperty("seqeron.systemTestLogs"),
                                                        test.getTestClass().orElseThrow().getSimpleName()));
        for (int m = 0; m < ClusterProcesses.MEMBERS; m++) {
            drivers[m] = cluster.startDriver(m, "driver-" + m);
        }
        cluster.startAll("sequencer.externalDriver=true");
        cluster.loadTopology(Path.of(System.getProperty("seqeron.topologyGroups")));
    }

    @AfterEach
    void stopCluster() {
        cluster.close();
    }

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void aMemberFailsWithItsDriverAndRejoinsOnANewOne() {
        final int oldLeader = cluster.awaitLeader();
        final int producerMember = (oldLeader + 1) % ClusterProcesses.MEMBERS;
        final int otherMember = (oldLeader + 2) % ClusterProcesses.MEMBERS;
        final long sequencedBefore = cluster.counter(oldLeader, SeqeronCounters.SEQUENCER_INGRESS_MESSAGES_TYPE_ID);
        final ClusterProcesses.Child confirm = cluster.probe("confirm", producerMember, "confirm", "probe.count=" + COUNT,
                                                             "probe.pacingMicros=100", "probe.clientId=11");
        cluster.await("the producer mid-stream", Duration.ofSeconds(30), () ->
            cluster.counter(oldLeader, SeqeronCounters.SEQUENCER_INGRESS_MESSAGES_TYPE_ID) - sequencedBefore >= COUNT / 4);

        cluster.expectExit(oldLeader);
        drivers[oldLeader].kill();
        assertEquals(NodeDriver.EXIT_FATAL, cluster.memberLog(oldLeader).awaitExit(DRIVER_LOSS), "driver killed");
        assertNotEquals(oldLeader, cluster.awaitLeader());
        assertEquals(0, confirm.awaitExit(Duration.ofSeconds(60)), "producer: " + confirm.lastLine("confirm:"));
        rejoin(oldLeader);

        cluster.expectExit(otherMember);
        drivers[otherMember].terminate(Duration.ofSeconds(10));
        assertEquals(NodeDriver.EXIT_FATAL, cluster.memberLog(otherMember).awaitExit(DRIVER_LOSS), "driver stopped");
        rejoin(otherMember);
    }

    /** The member's clients outlive it here, on its driver, as they cannot when it embeds one. */
    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void aClientOutlivesItsMembersRestartOnTheSameDriver() {
        final int member = (cluster.awaitLeader() + 1) % ClusterProcesses.MEMBERS;
        final ClusterProcesses.Child confirm = cluster.probe("confirm-across", member, "confirm",
                                                             "probe.count=" + COUNT, "probe.pacingMicros=1000",
                                                             "probe.clientId=12");
        final long sequencedBefore = cluster.counter(member, SeqeronCounters.SEQUENCER_INGRESS_MESSAGES_TYPE_ID);
        cluster.await("the producer mid-stream", Duration.ofSeconds(30), () ->
            cluster.counter(member, SeqeronCounters.SEQUENCER_INGRESS_MESSAGES_TYPE_ID) - sequencedBefore >= COUNT / 10);

        cluster.kill(member);
        LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(11)); // its archive's mark file holds for 10 s
        cluster.startMember(member, "seq-" + member + "-again").awaitLine("serving replay", Duration.ofSeconds(60));
        assertEquals(0, confirm.awaitExit(Duration.ofSeconds(90)), "producer: " + confirm.lastLine("confirm:"));
    }

    /** Restarts member {@code m} on a new driver, and has a new consumer on it catch up. */
    private void rejoin(final int m) {
        drivers[m] = cluster.startDriver(m, "driver-" + m + "-restarted");
        cluster.startMember(m, "seq-" + m + "-restarted").awaitLine("serving replay", Duration.ofSeconds(60));
        final ClusterProcesses.Child follow = cluster.probe("follow-" + m, m, "follow", "probe.clientId=9");
        follow.awaitLine("following live", Duration.ofSeconds(30));
        follow.terminate(Duration.ofSeconds(10));
    }
}
