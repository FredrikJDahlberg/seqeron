package org.limitless.seqeron.sequencer;

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.archive.Archive;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.logbuffer.FragmentHandler;
import io.aeron.logbuffer.Header;
import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.NoOpLock;
import org.agrona.concurrent.UnsafeBuffer;
import org.limitless.seqeron.protocol.FrameLayer;
import org.limitless.seqeron.protocol.PortLayout;
import org.limitless.seqeron.sbe.frame.ApplicationRegisteredEncoder;
import org.limitless.seqeron.util.Logger;

/**
 * A one-member cluster flooded over shared memory, running seqeron or a service that only echoes, on the same driver,
 * archive and consensus settings: the difference is seqeron's. With one member there is no replication.
 *
 * <pre>
 *   EchoBench node   seqeron|echo                                   runs until killed; reads sequencer.* properties
 *   EchoBench client seqeron|echo clients window payload warm-s run-s
 * </pre>
 *
 * <p>Each client is a thread with an Aeron client and a cluster session of its own, and keeps {@code window} messages
 * in flight. It counts a message once it is back: on its egress from the echo, on the group's queue from seqeron. The
 * node prints the CPU time of each busy thread every second, as a share of the second.
 *
 * <p>With {@code busyspin} the seqeron node spins on ten threads, the echo on eight, and each client on one more. On a
 * machine with fewer free cores the rates fall, seqeron's most, and vary between runs.
 */
public final class EchoBench {
    private static final int GROUP_ID = 1;
    private static final int[] SOURCE_IDS = { 16, 17 };
    private static final short MAX_PAYLOAD = 1024;

    private EchoBench() {
    }

    public static void main(final String[] args) throws Exception {
        final boolean seqeron = args[1].equals("seqeron");
        if (args[0].equals("node")) {
            runNode(seqeron);
        } else {
            runClients(seqeron, Integer.parseInt(args[2]), Integer.parseInt(args[3]), Integer.parseInt(args[4]),
                       Integer.parseInt(args[5]), Integer.parseInt(args[6]));
        }
    }

    // ── The node ──────────────────────────────────────────────────────────────

    private static void runNode(final boolean seqeron) throws Exception {
        final SequencerServer.Config config = SequencerServer.Config.fromProperties();
        final Runnable stop = () -> {
            System.out.println("the node terminated");
            Runtime.getRuntime().halt(1);
        };
        if (seqeron) {
            SequencerServer.launch(config, stop, stop);
            loadTopology(config.aeronDir());
        } else {
            launchEcho(config, stop);
            connect(config.aeronDir(), 0, null).close(); // waits for the leader
        }
        System.out.println("READY");
        final ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        final Map<Long, Long> before = new HashMap<>();
        for (long last = System.nanoTime();;) {
            Thread.sleep(1000);
            final long now = System.nanoTime();
            final StringBuilder line = new StringBuilder("CPU");
            for (final ThreadInfo info : threads.getThreadInfo(threads.getAllThreadIds())) {
                if (info == null) {
                    continue;
                }
                final long cpu = threads.getThreadCpuTime(info.getThreadId());
                final Long previous = before.put(info.getThreadId(), cpu);
                final long percent = previous == null ? 0 : 100 * (cpu - previous) / (now - last);
                if (percent >= 5) {
                    line.append(" | ").append(info.getThreadName()).append(' ').append(percent);
                }
            }
            last = now;
            System.out.println(line);
        }
    }

    /** {@link SequencerServer#launch}'s driver, archive, consensus module and container, around {@link Echo}. */
    private static void launchEcho(final SequencerServer.Config config, final Runnable stop) {
        final int member = config.memberId();
        final Supplier<IdleStrategy> idle = config.idleStrategies();
        final File clusterDir = new File(config.baseDir() + "/cluster-" + member);
        final AeronArchive.Context archiveClient =
            new AeronArchive.Context()
                .lock(NoOpLock.INSTANCE)
                .controlRequestChannel(PortLayout.ARCHIVE_CONTROL_CHANNEL)
                .controlRequestStreamId(PortLayout.ARCHIVE_CONTROL_STREAM_ID)
                .controlResponseChannel(PortLayout.ARCHIVE_CONTROL_CHANNEL)
                .controlResponseStreamId(NodeDriver.SEQUENCER_ARCHIVE_RESPONSE_STREAM_ID)
                .aeronDirectoryName(config.aeronDir());
        final Archive.Context archive = new Archive.Context()
                                            .aeronDirectoryName(config.aeronDir())
                                            .archiveDir(new File(config.baseDir() + "/archive-" + member))
                                            .controlChannel(udp(config.host(), PortLayout.archivePort(member)))
                                            .controlStreamId(PortLayout.ARCHIVE_CONTROL_STREAM_ID)
                                            .localControlChannel(PortLayout.ARCHIVE_CONTROL_CHANNEL)
                                            .localControlStreamId(PortLayout.ARCHIVE_CONTROL_STREAM_ID)
                                            .replicationChannel(udp(config.host(), 0))
                                            .recordingEventsEnabled(false)
                                            .idleStrategySupplier(idle);
        NodeDriver.recordChecksums(archive, Logger.CoreComponent.SequencerServer, member);
        final ConsensusModule.Context consensus =
            new ConsensusModule.Context()
                .aeronDirectoryName(config.aeronDir())
                .clusterMemberId(member)
                .clusterMembers(SequencerServer.buildClusterMembers(config.hosts()))
                .clusterClock(new io.aeron.cluster.NanosecondClusterClock())
                .clusterDir(clusterDir)
                .ingressChannel(udp(config.host(), PortLayout.ingressPort(member)))
                .replicationChannel(udp(config.host(), 0))
                .archiveContext(archiveClient.clone())
                .isIpcIngressAllowed(true)
                .terminationHook(stop)
                .sessionTimeoutNs(TimeUnit.MILLISECONDS.toNanos(config.sessionTimeoutMs()))
                .idleStrategySupplier(idle);
        ClusteredMediaDriver.launch(NodeDriver.context(config.aeronDir(), idle), archive, consensus);
        ClusteredServiceContainer.launch(new ClusteredServiceContainer.Context()
                                             .aeronDirectoryName(config.aeronDir())
                                             .archiveContext(archiveClient.clone())
                                             .clusterDir(clusterDir)
                                             .clusteredService(new Echo())
                                             .terminationHook(stop)
                                             .idleStrategySupplier(idle));
    }

    private static String udp(final String host, final int port) {
        return "aeron:udp?endpoint=" + host + ":" + port;
    }

    /** Registers the group and the two sources, as {@code clusterctl load-topology} does. */
    private static void loadTopology(final String aeronDir) {
        final UnsafeBuffer frame = new UnsafeBuffer(ByteBuffer.allocateDirect(4096));
        try (AeronCluster cluster = connect(aeronDir, 0, null)) {
            offer(cluster, frame, SequencerTest.encodeIngressGroupsRegistered(frame, 0, "test"));
            for (final int sourceId : SOURCE_IDS) {
                final int length = SequencerTest.encodeIngressApplicationRegistered(frame, 0, sourceId, GROUP_ID);
                frame.putShort(length - ApplicationRegisteredEncoder.BLOCK_LENGTH +
                                   ApplicationRegisteredEncoder.maxPayloadLengthEncodingOffset(),
                               MAX_PAYLOAD, ByteOrder.LITTLE_ENDIAN);
                offer(cluster, frame, length);
            }
        }
    }

    private static void offer(final AeronCluster cluster, final DirectBuffer frame, final int length) {
        while (cluster.offer(frame, 0, length) < 0) {
            Thread.onSpinWait();
        }
    }

    /** Sends each message back to its session. */
    private static final class Echo implements ClusteredService {
        private Cluster cluster;

        @Override
        public void onStart(final Cluster cluster, final Image snapshotImage) {
            this.cluster = cluster;
        }

        @Override
        public void onSessionMessage(final ClientSession session, final long timestamp, final DirectBuffer buffer,
                                     final int offset, final int length, final Header header) {
            long result;
            while ((result = session.offer(buffer, offset, length)) == Publication.BACK_PRESSURED ||
                   result == Publication.ADMIN_ACTION) {
                cluster.idleStrategy().idle();
            }
        }

        @Override
        public void onSessionOpen(final ClientSession session, final long timestamp) {
        }
        @Override
        public void onSessionClose(final ClientSession session, final long timestamp, final CloseReason reason) {
        }
        @Override
        public void onTimerEvent(final long correlationId, final long timestamp) {
        }
        @Override
        public void onTakeSnapshot(final ExclusivePublication snapshotPublication) {
        }
        @Override
        public void onRoleChange(final Cluster.Role newRole) {
        }
        @Override
        public void onTerminate(final Cluster cluster) {
        }
    }

    // ── The clients ───────────────────────────────────────────────────────────

    /**
     * A session over shared memory, on an egress stream of its own: the clients share a driver, and 2001 on are
     * queues.
     */
    private static AeronCluster connect(final String aeronDir, final int index, final EgressListener listener) {
        final AeronCluster.Context context = new AeronCluster.Context()
                                                 .aeron(Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir)))
                                                 .ownsAeronClient(true)
                                                 .ingressChannel("aeron:ipc")
                                                 .egressChannel("aeron:ipc")
                                                 .egressStreamId(3000 + index)
                                                 .messageTimeoutNs(TimeUnit.SECONDS.toNanos(20));
        return AeronCluster.connect(listener == null ? context : context.egressListener(listener));
    }

    private static void runClients(final boolean seqeron, final int clients, final int window, final int payload,
                                   final int warmSeconds, final int runSeconds) throws Exception {
        final String aeronDir = SequencerServer.Config.fromProperties().aeronDir();
        final List<Client> all = new ArrayList<>();
        final List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            all.add(new Client(i + 1, seqeron, aeronDir, window, payload));
        }
        final long start = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500);
        final long measureFrom = start + TimeUnit.SECONDS.toNanos(warmSeconds);
        final long end = measureFrom + TimeUnit.SECONDS.toNanos(runSeconds);
        for (final Client client : all) {
            threads.add(Thread.ofPlatform().start(() -> client.run(start, measureFrom, end)));
        }
        double total = 0;
        final StringBuilder each = new StringBuilder();
        for (int i = 0; i < clients; i++) {
            threads.get(i).join();
            final Client client = all.get(i);
            if (client.failure != null) {
                System.out.println("FAILED client " + (i + 1) + ": " + client.failure);
                System.exit(1);
            }
            total += client.rate;
            each.append(String.format(Locale.ROOT, " %.0fk(window full %d%%, cpu %d%%)", client.rate / 1000,
                                      client.windowFull, client.cpu));
        }
        System.out.printf(Locale.ROOT, "RESULT %s clients=%d window=%d payload=%d total=%.0fk/s each=%s%n",
                          seqeron ? "seqeron" : "echo", clients, window, payload, total / 1000, each);
        System.exit(0);
    }

    private static final class Client {
        private final long tag;
        private final int window;
        private final UnsafeBuffer frame = new UnsafeBuffer(ByteBuffer.allocateDirect(4096));
        private final int length;
        private final AeronCluster cluster;
        private final Subscription queue;
        private final FragmentHandler onQueue = (buffer, offset, length, header) -> onBack(buffer, offset, length);
        private long sent;
        private volatile long back;
        private double rate;
        private long windowFull;
        private long cpu;
        private volatile Throwable failure;

        Client(final int index, final boolean seqeron, final String aeronDir, final int window, final int payload) {
            this.tag = (long)index << 40;
            this.window = window;
            this.length = SequencerTest.encodeIngressPayload(frame, 0, new byte[payload]);
            this.cluster =
                connect(aeronDir, index,
                        (sessionId, timestamp, buffer, offset, length, header) -> onBack(buffer, offset, length));
            if (seqeron) {
                final Aeron aeron = cluster.context().aeron();
                queue = aeron.addSubscription(FrameLayer.QUEUE_CHANNEL, FrameLayer.queueStreamId(GROUP_ID));
                while (!queue.isConnected()) {
                    cluster.sendKeepAlive();
                    Thread.onSpinWait();
                }
            } else {
                queue = null;
            }
        }

        /** The marker is the payload's last eight bytes, which end the frame on either path. */
        private void onBack(final DirectBuffer buffer, final int offset, final int length) {
            if (length < 100) {
                return; // a heartbeat
            }
            final long marker = buffer.getLong(offset + length - Long.BYTES, ByteOrder.LITTLE_ENDIAN);
            if ((marker & ~((1L << 40) - 1)) == tag) {
                if ((marker & ((1L << 40) - 1)) != back) {
                    throw new IllegalStateException("message " + (marker & ((1L << 40) - 1)) + " after " + back);
                }
                back++;
            }
        }

        private int poll() {
            return queue == null ? cluster.pollEgress() : queue.poll(onQueue, 64);
        }

        void run(final long start, final long measureFrom, final long end) {
            try {
                final ThreadMXBean threads = ManagementFactory.getThreadMXBean();
                while (System.nanoTime() < start) {
                    Thread.onSpinWait();
                }
                long backBefore = -1;
                long cpuBefore = 0;
                long loops = 0;
                long full = 0;
                long from = 0;
                while (true) {
                    final long now = System.nanoTime();
                    if (backBefore < 0 && now >= measureFrom) {
                        backBefore = back;
                        from = now;
                        loops = 0;
                        full = 0;
                        cpuBefore = threads.getCurrentThreadCpuTime();
                    }
                    if (now >= end) {
                        rate = (back - backBefore) * 1e9 / (now - from);
                        windowFull = 100 * full / loops;
                        cpu = 100 * (threads.getCurrentThreadCpuTime() - cpuBefore) / (now - from);
                        break;
                    }
                    loops++;
                    if (sent - back >= window) {
                        full++;
                    }
                    for (int i = 0; i < 16 && sent - back < window; i++) {
                        frame.putLong(length - Long.BYTES, tag | sent, ByteOrder.LITTLE_ENDIAN);
                        final long result = cluster.offer(frame, 0, length);
                        if (result == Publication.CLOSED || result == Publication.NOT_CONNECTED) {
                            throw new IllegalStateException("the ingress refused: " + result);
                        }
                        if (result < 0) {
                            break;
                        }
                        sent++;
                    }
                    poll();
                }
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (back < sent) {
                    poll();
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException((sent - back) + " messages never came back");
                    }
                }
            } catch (final Throwable ex) {
                failure = ex;
            }
        }
    }
}
