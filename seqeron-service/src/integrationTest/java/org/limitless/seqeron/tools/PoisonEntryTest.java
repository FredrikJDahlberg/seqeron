package org.limitless.seqeron.tools;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.aeron.Aeron;
import io.aeron.Subscription;
import io.aeron.test.InterruptAfter;
import io.aeron.test.InterruptingTestCallback;
import io.aeron.test.SystemTestWatcher;
import io.aeron.test.Tests;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.agrona.CloseHelper;
import org.agrona.concurrent.status.CountersReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.limitless.seqeron.protocol.FrameLayer;
import org.limitless.seqeron.protocol.SeqeronCounters;
import org.limitless.seqeron.protocol.SequencedFrameDecoder;
import org.limitless.seqeron.sequencer.Sequencer;

/**
 * A deterministic fault in the {@link Sequencer}, injected at one heartbeat, stops every member and the gateway host
 * at that entry (doc/records/plans/open-issues-plan.md, 2.1 and 2.2): each raises a fatal, each member's Replayer
 * raises its own, and no queue carries a frame of that entry or a later one, though the heartbeat had reached the
 * first of its two queues when it threw.
 */
@ExtendWith(InterruptingTestCallback.class)
class PoisonEntryTest {
    /** Heartbeats ahead of the newest frame seen, so the fault lands on one not yet sequenced. */
    private static final int HEARTBEATS_AHEAD = 3;
    private static final long FATAL_TIMEOUT_MS = 30_000;
    /** How long the queues are watched after the fatals, for a frame that should not come. */
    private static final long QUIET_MS = 2_000;

    @RegisterExtension final SystemTestWatcher watcher = new SystemTestWatcher();

    @TempDir Path baseDir;

    private InProcessCluster cluster;
    private final List<Aeron> clients = new ArrayList<>();
    /** The members and the gateway host, {@link InProcessCluster#GATEWAY_HOST} the last. */
    private static final int NODES = InProcessCluster.MEMBERS + 1;

    /** Node n's queue of group g at index n * groups + g - 1. */
    private final List<Subscription> queues = new ArrayList<>();
    private final long[] newest = new long[NODES * InProcessCluster.GROUP_IDS.size()];
    private final SequencedFrameDecoder decoder = new SequencedFrameDecoder();

    @BeforeEach
    void startCluster() {
        watcher.dataCollector().add(baseDir);
        cluster = new InProcessCluster(baseDir);
        cluster.startAll();
        cluster.startGatewayHost();
        for (int n = 0; n < NODES; n++) {
            final Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(cluster.aeronDir(n)));
            clients.add(aeron);
            for (final int groupId : InProcessCluster.GROUP_IDS) {
                queues.add(aeron.addSubscription(FrameLayer.QUEUE_CHANNEL + "|tether=false",
                                                 FrameLayer.queueStreamId(groupId)));
            }
        }
    }

    @AfterEach
    void stopCluster() {
        Sequencer.injectFault(null);
        CloseHelper.closeAll(clients);
        cluster.close();
    }

    static Stream<Throwable> errors() {
        return Stream.of(new IllegalStateException("injected"), new InternalError("injected"));
    }

    @ParameterizedTest
    @MethodSource("errors")
    @InterruptAfter(120)
    void everyMemberStopsAtTheEntryThatThrows(final Throwable error) {
        while (min(newest) == 0 || !allReplayersReady(1)) {
            poll();
        }
        final long poison = max(newest) + HEARTBEATS_AHEAD;
        Sequencer.injectFault(new Sequencer.Fault(poison, error));

        final long deadline = System.currentTimeMillis() + FATAL_TIMEOUT_MS;
        // A member's fatal may come from its service or queue agent before its Replayer reaches the entry.
        while ((!allFatal() || !allReplayersReady(0)) && System.currentTimeMillis() < deadline) {
            poll();
        }
        for (int n = 0; n < NODES; n++) {
            assertTrue(cluster.fatal(n), "node " + n + " carried on past clusterSeqNo " + poison);
        }
        assertTrue(allReplayersReady(0), "a member's Replayer did not raise its own fatal");
        final long quietUntil = System.currentTimeMillis() + QUIET_MS;
        while (System.currentTimeMillis() < quietUntil) {
            poll();
        }
        for (int i = 0; i < newest.length; i++) {
            assertTrue(newest[i] < poison,
                       "node " + i / InProcessCluster.GROUP_IDS.size() + "'s queue of group " +
                           InProcessCluster.GROUP_IDS.get(i % InProcessCluster.GROUP_IDS.size()) +
                           " carried clusterSeqNo " + newest[i] + ", at or past " + poison);
        }
    }

    private void poll() {
        int work = 0;
        for (int i = 0; i < queues.size(); i++) {
            final int index = i;
            work += queues.get(i).poll((buffer, offset, length, header) -> {
                if (decoder.wrap(buffer, offset, length)) {
                    newest[index] = Math.max(newest[index], decoder.clusterSeqNo());
                }
            }, 16);
        }
        if (work == 0) {
            Tests.yield();
        }
    }

    private boolean allFatal() {
        for (int n = 0; n < NODES; n++) {
            if (!cluster.fatal(n)) {
                return false;
            }
        }
        return true;
    }

    /** Whether every member's Replayer reports readiness {@code ready}, which its fatal clears. */
    private boolean allReplayersReady(final long ready) {
        for (int m = 0; m < InProcessCluster.MEMBERS; m++) {
            final CountersReader counters = clients.get(m).countersReader();
            final long[] value = { -1 };
            counters.forEach((counterId, typeId, keyBuffer, label) -> {
                if (typeId == SeqeronCounters.REPLAYER_READY_TYPE_ID) {
                    value[0] = counters.getCounterValue(counterId);
                }
            });
            if (value[0] != ready) {
                return false;
            }
        }
        return true;
    }

    private static long min(final long[] values) {
        long min = Long.MAX_VALUE;
        for (final long value : values) {
            min = Math.min(min, value);
        }
        return min;
    }

    private static long max(final long[] values) {
        long max = 0;
        for (final long value : values) {
            max = Math.max(max, value);
        }
        return max;
    }
}
