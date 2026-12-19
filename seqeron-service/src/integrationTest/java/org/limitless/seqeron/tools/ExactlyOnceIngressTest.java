package org.limitless.seqeron.tools;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.aeron.Aeron;
import io.aeron.cluster.service.Cluster;
import io.aeron.test.InterruptAfter;
import io.aeron.test.InterruptingTestCallback;
import io.aeron.test.SystemTestWatcher;
import io.aeron.test.Tests;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.agrona.CloseHelper;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.limitless.seqeron.app.Application;
import org.limitless.seqeron.app.ClusterError;
import org.limitless.seqeron.app.Gateway;
import org.limitless.seqeron.app.OutstandingWork;
import org.limitless.seqeron.app.Payload;
import org.limitless.seqeron.protocol.PortLayout;
import org.limitless.seqeron.protocol.Publish;
import org.limitless.seqeron.sequencer.client.ClusterStreamSender;
import org.limitless.seqeron.sequencer.client.IngressPublisher;

/**
 * Duplicates a producer's frames could suffer across a failover or a restart (doc/records/plans/open-issues-plan.md,
 * 2.3, cases 2 to 4). Each leaves a frame appended on the leader and uncommitted, by cutting the leader off, and then
 * gives the next writer the chance to act before that frame's fate is known.
 *
 * <p>A restarted process is modelled by a successor started, and connected, before the cut and left idle until its
 * predecessor closes: while the leader commits nothing, no new session could open. It knows nothing its predecessor
 * sent, as a restarted process would not.
 */
@ExtendWith(InterruptingTestCallback.class)
class ExactlyOnceIngressTest {
    private static final int APP_SOURCE_ID = 30;
    private static final int GATEWAY_ID = 1;
    private static final int GATEWAY_SOURCE_ID = 40;
    private static final String GATEWAY_NAME = "gateway-1";
    private static final int REQUESTER_SOURCE_ID = 50;
    private static final int REQUEST_ID = 6;
    private static final int REPLY_ID = 7;
    private static final int GATEWAY_PAYLOAD_ID = 8;
    private static final long TIMEOUT_MS = 30_000;
    /** Long enough for a frame sent over local UDP to reach the leader. */
    private static final long SEND_MS = 500;
    /** Long enough for a successor to catch up and act, which it must not do before its predecessor's frame lands. */
    private static final long ACT_MS = 3_000;
    /** How long to keep reading once the frames have settled, for a duplicate that comes late. */
    private static final long QUIET_MS = 5_000;

    @RegisterExtension final SystemTestWatcher watcher = new SystemTestWatcher();

    @TempDir Path baseDir;

    private InProcessCluster cluster;
    private final List<Aeron> clients = new ArrayList<>();
    private final List<AutoCloseable> closeables = new ArrayList<>();
    /** Every reply on member {@link #observer}'s queue, by the request it answers. */
    private final Map<Long, Integer> replies = new HashMap<>();
    private int observer;
    private int nextClientId = 70;

    @BeforeEach
    void createCluster() {
        watcher.dataCollector().add(baseDir);
        cluster = new InProcessCluster(baseDir);
    }

    @AfterEach
    void stopCluster() {
        CloseHelper.closeAll(closeables);
        CloseHelper.closeAll(clients);
        cluster.close();
    }

    @Test
    @InterruptAfter(120)
    void aReplyLostWithItsLeaderIsSentOnceByTheNext() {
        final Replica[] replicas = startApplication();
        final int leader = cluster.awaitLeader();
        final long request = sendRequest(replicas);

        cluster.cut(leader, true);
        replicas[leader].dispatching = true;
        drive(() -> replicas[leader].work.isDispatched(request), replicas);
        for (final Replica replica : replicas) {
            replica.dispatching = true;
        }
        drive(() -> newLeader(leader) != InProcessCluster.NO_MEMBER && replies.containsKey(request), replicas);
        cluster.cut(leader, false);
        drive(() -> replicas[leader].isCaughtUp() && replicas[leader].work.size() == 0, replicas);
        quiet(replicas);

        assertEquals(1, replies.get(request), "the reply lost with the old leader was sent by both replicas");
    }

    @Test
    @InterruptAfter(120)
    void aRestartedReplicaDoesNotReplyAgainToWhatItsPredecessorAnswered() {
        final Replica[] replicas = startApplication();
        final int leader = cluster.awaitLeader();
        final Replica successor = new Replica(leader);
        final long request = sendRequest(replicas);

        cluster.cutAllButConsensus(leader, true);
        replicas[leader].dispatching = true;
        drive(() -> replicas[leader].work.isDispatched(request), replicas, successor::keepAlive);
        replicas[leader].close();
        replicas[leader] = successor;
        successor.dispatching = true;
        final long actUntil = System.currentTimeMillis() + ACT_MS;
        drive(() -> System.currentTimeMillis() >= actUntil, replicas);
        cluster.cutAllButConsensus(leader, false);
        drive(() -> successor.work.size() == 0 && replies.containsKey(request), replicas);
        quiet(replicas);

        assertEquals(1, replies.get(request), "the predecessor's reply in flight was answered again");
    }

    @Test
    @InterruptAfter(120)
    void aRestartedGatewayServesOnlyOnceItsPredecessorsFramesAreOnItsQueue() {
        cluster.withGateway(GATEWAY_ID, GATEWAY_SOURCE_ID, GATEWAY_NAME, true);
        cluster.startAll();
        final int leader = cluster.awaitLeader();
        final Instance predecessor = new Instance(leader);
        drive(() -> predecessor.gateway.canPublish(), predecessor::doWork);
        final Instance successor = new Instance(leader);

        // A gateway's ingress is UDP, so the leader keeps taking it; its followers copy none of the log, and vote on.
        followersCopyNoLog(leader, true);
        final UnsafeBuffer body = new UnsafeBuffer(new byte[Long.BYTES]);
        assertEquals(Publish.PUBLISHED,
                     predecessor.gateway.publish(Gateway.NO_CONNECTION, GATEWAY_PAYLOAD_ID, body, 0, Long.BYTES));
        final long sentUntil = System.currentTimeMillis() + SEND_MS;
        drive(() -> System.currentTimeMillis() >= sentUntil, predecessor::doWork);
        predecessor.close();
        // The successor's GatewayStarted commits behind the predecessor's frame, so it cannot serve before the
        // followers copy the log again.
        final long closedUntil = System.currentTimeMillis() + SEND_MS;
        drive(() -> System.currentTimeMillis() >= closedUntil, successor::doWork);
        assertEquals(-1, successor.seenAtActivation, "it served with the predecessor's frame uncommitted");
        followersCopyNoLog(leader, false);
        drive(() -> successor.seenAtActivation >= 0 && successor.predecessorFrame >= 0, successor::doWork);

        assertTrue(successor.predecessorFrame <= successor.seenAtActivation,
                   "it served at clusterSeqNo " + successor.seenAtActivation + ", before its predecessor's frame at " +
                       successor.predecessorFrame + " was on its queue");
    }

    /** Launches the cluster with the application listed and a replica on each member, the leader's leading. */
    private Replica[] startApplication() {
        cluster.withApplication(APP_SOURCE_ID);
        cluster.startAll();
        final Replica[] replicas = new Replica[InProcessCluster.MEMBERS];
        for (int m = 0; m < replicas.length; m++) {
            replicas[m] = new Replica(m);
        }
        final int leader = cluster.awaitLeader();
        observer = (leader + 1) % InProcessCluster.MEMBERS;
        drive(() -> replicas[leader].app.isLeading() && allCaughtUp(replicas), replicas);
        return replicas;
    }

    /** Sends one request from a producer of its own, and waits until every replica holds it outstanding. */
    private long sendRequest(final Replica[] replicas) {
        final IngressPublisher publisher = new IngressPublisher();
        final UnsafeBuffer body = new UnsafeBuffer(new byte[Long.BYTES]);
        try (Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(cluster.aeronDir(observer)));
             ClusterStreamSender sender = new ClusterStreamSender()) {
            sender.connect(aeron, "aeron:udp?endpoint=" + PortLayout.DEFAULT_HOST + ":0",
                           PortLayout.ingressEndpoints(InProcessCluster.MEMBERS));
            while (publisher.publishPayload(sender, REQUESTER_SOURCE_ID, -1, REQUEST_ID, 1, body, Long.BYTES) !=
                   Publish.PUBLISHED) {
                Tests.yield();
            }
        }
        drive(() -> {
            for (final Replica replica : replicas) {
                if (replica.work.size() != 1) {
                    return false;
                }
            }
            return true;
        }, replicas);
        return replicas[observer].lastRequest;
    }

    /**
     * Stops or resumes every follower copying the leader's log, which leaves the leader appending and committing
     * nothing.
     */
    private void followersCopyNoLog(final int leader, final boolean cut) {
        for (int m = 0; m < InProcessCluster.MEMBERS; m++) {
            if (m != leader) {
                cluster.cutAllButConsensus(m, cut);
            }
        }
    }

    /** The one member other than {@code old} that reports itself leader, or {@link InProcessCluster#NO_MEMBER}. */
    private int newLeader(final int old) {
        for (int m = 0; m < InProcessCluster.MEMBERS; m++) {
            if (m != old && cluster.role(m) == Cluster.Role.LEADER) {
                return m;
            }
        }
        return InProcessCluster.NO_MEMBER;
    }

    private static boolean allCaughtUp(final Replica[] replicas) {
        for (final Replica replica : replicas) {
            if (!replica.isCaughtUp()) {
                return false;
            }
        }
        return true;
    }

    private void drive(final BooleanSupplier until, final Replica[] replicas, final Runnable... also) {
        drive(until, () -> {
            int work = 0;
            for (final Replica replica : replicas) {
                work += replica.doWork();
            }
            for (final Runnable runnable : also) {
                runnable.run();
            }
            return work;
        });
    }

    /** Runs {@code duty} until {@code until} holds, failing past the timeout. */
    private static void drive(final BooleanSupplier until, final Duty duty) {
        final long deadline = System.currentTimeMillis() + TIMEOUT_MS;
        while (!until.getAsBoolean()) {
            assertTrue(System.currentTimeMillis() < deadline, "timed out");
            if (duty.doWork() == 0) {
                Tests.yield();
            }
        }
    }

    private void quiet(final Replica[] replicas) {
        final long until = System.currentTimeMillis() + QUIET_MS;
        drive(() -> System.currentTimeMillis() >= until, replicas);
    }

    @FunctionalInterface
    private interface Duty {
        int doWork();
    }

    private Aeron client(final int member) {
        final Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(cluster.aeronDir(member)));
        clients.add(aeron);
        return aeron;
    }

    /** One replica answering each request with its {@code clusterSeqNo}, through {@link OutstandingWork}. */
    private final class Replica implements Application.Listener, AutoCloseable {
        final int member;
        final Application app;
        final OutstandingWork<long[]> work = new OutstandingWork<>(() -> new long[1]);
        final UnsafeBuffer reply = new UnsafeBuffer(new byte[Long.BYTES]);
        boolean dispatching;
        long lastRequest;
        ClusterError fence;
        boolean closed;

        Replica(final int member) {
            this.member = member;
            app = Application.builder()
                      .sourceId(APP_SOURCE_ID)
                      .clientId(nextClientId++)
                      .memberId(member)
                      .egressChannel("aeron:udp?endpoint=" + PortLayout.DEFAULT_HOST + ":0")
                      .ingressEndpoints(PortLayout.ingressEndpoints(InProcessCluster.MEMBERS))
                      .listener(this)
                      .build();
            app.start(client(member));
            closeables.add(this);
        }

        int doWork() {
            if (closed) {
                return 0;
            }
            assertNull(fence, "member " + member + "'s replica fenced");
            int done = app.doWork();
            if (dispatching && app.isLeading()) {
                done += work.dispatchUndispatched((key, request) -> {
                    reply.putLong(0, request[0]);
                    return app.publish(REPLY_ID, reply, 0, Long.BYTES) == Publish.PUBLISHED;
                });
            }
            return done;
        }

        void keepAlive() {
            app.keepAlive();
        }

        boolean isCaughtUp() {
            return closed || app.isCaughtUp();
        }

        @Override
        public void onLeadershipChanged(final boolean leading) {
            if (!leading) {
                work.onNotLeader();
            }
        }

        @Override
        public void onSequenced(final Payload payload) {
            if (payload.payloadId() == REQUEST_ID) {
                lastRequest = payload.clusterSeqNo();
                work.onRequest(lastRequest)[0] = lastRequest;
            } else if (payload.payloadId() == REPLY_ID) {
                final long request = payload.buffer().getLong(payload.payloadOffset());
                work.onReply(request);
                if (member == observer) {
                    replies.merge(request, 1, Integer::sum);
                }
            }
        }

        @Override
        public void onFenced(final ClusterError fence, final String detail) {
            this.fence = fence;
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                app.close();
            }
        }
    }

    /** One process of the gateway instance, recording where it stood when it began to serve. */
    private final class Instance implements Gateway.Listener, AutoCloseable {
        final Gateway gateway;
        long seenAtActivation = -1;
        long predecessorFrame = -1;
        boolean closed;

        Instance(final int member) {
            gateway = Gateway.builder()
                          .gatewayName(GATEWAY_NAME)
                          .clientId(nextClientId++)
                          .memberId(member)
                          .egressChannel("aeron:udp?endpoint=" + PortLayout.DEFAULT_HOST + ":0")
                          .ingressEndpoints(PortLayout.ingressEndpoints(InProcessCluster.MEMBERS))
                          .sourceId(GATEWAY_SOURCE_ID)
                          .listener(this)
                          .build();
            gateway.start(client(member));
            closeables.add(this);
        }

        int doWork() {
            return closed ? 0 : gateway.doWork();
        }

        @Override
        public boolean onActivated(final int firstConnectionId) {
            seenAtActivation = gateway.lastClusterSeqNo();
            return true;
        }

        @Override
        public void onStandby() {
        }

        @Override
        public void onSequenced(final Payload payload) {
            if (payload.payloadId() == GATEWAY_PAYLOAD_ID) {
                predecessorFrame = payload.clusterSeqNo();
            }
        }

        @Override
        public void onFenced(final ClusterError fence, final String detail) {
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                gateway.close();
            }
        }
    }
}
