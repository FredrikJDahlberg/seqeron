package org.limitless.seqeron.sequencer;

import io.aeron.Aeron;
import io.aeron.CommonContext;
import io.aeron.DirectBufferVector;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.cluster.codecs.NewLeadershipTermEventEncoder;
import io.aeron.cluster.codecs.SessionMessageHeaderEncoder;
import io.aeron.cluster.codecs.SessionOpenEventEncoder;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.BufferClaim;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.BusySpinIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * What seqeron's own code costs per message, with no cluster, network, archive or queue: one thread applies a
 * prepared log to the member's two consumers of it, in turn.
 *
 * <ul>
 *   <li>{@code service}: {@link SequencerService#onSessionMessage}, as the service container calls it, with its
 *       operator counters on a real driver.</li>
 *   <li>{@code deriver}: {@link LogDeriver#onLogEntry}, as the queue agent calls it. Each frame is copied to a
 *       16 MiB ring, in place of the queue's publication.</li>
 * </ul>
 *
 * <p>The log is 64 MiB, so messages are read from memory and not from the nearest cache.
 *
 * <pre>
 *   ServiceBench [payload bytes, 100] [rounds, 10] [messages a round, 20000000]
 * </pre>
 */
public final class ServiceBench {
    private static final int LOG_LENGTH = 64 * 1024 * 1024;
    private static final int RING_LENGTH = 16 * 1024 * 1024;
    private static final int MTU = 1408;
    private static final int WARMUP_ROUNDS = 5;
    private static final long TOPOLOGY_SESSION = 1000;
    private static final long CLIENT_SESSION = 1001;
    private static final int SOURCE_ID = 16;
    private static final long TERM = 1;

    private final UnsafeBuffer log = new UnsafeBuffer(ByteBuffer.allocateDirect(LOG_LENGTH));
    private final UnsafeBuffer scratch = new UnsafeBuffer(ByteBuffer.allocateDirect(4096));
    private final MessageHeaderEncoder header = new MessageHeaderEncoder();
    private final SessionMessageHeaderEncoder sessionHeader = new SessionMessageHeaderEncoder();
    private final int entryLength;
    private final int stride;
    private final int entries;

    private ServiceBench(final int payload) {
        final byte[] body = new byte[payload];
        Arrays.fill(body, (byte)7);
        entryLength = sessionMessage(
            CLIENT_SESSION, SequencerTest.encodeIngressPayload(scratch, AeronCluster.SESSION_HEADER_LENGTH, body));
        stride = BitUtil.align(entryLength + 32, 32); // Aeron's frame header and alignment
        entries = LOG_LENGTH / stride;
        for (int i = 0; i < entries; i++) {
            log.putBytes(i * stride + 32, scratch, 0, entryLength);
        }
    }

    public static void main(final String[] args) throws Exception {
        final int payload = args.length > 0 ? Integer.parseInt(args[0]) : 100;
        final int rounds = args.length > 1 ? Integer.parseInt(args[1]) : 10;
        final int messages = args.length > 2 ? Integer.parseInt(args[2]) : 20_000_000;
        final Path dir = Files.createTempDirectory("service-bench");
        final MediaDriver.Context context = new MediaDriver.Context()
                                                .aeronDirectoryName(CommonContext.generateRandomDirName())
                                                .threadingMode(ThreadingMode.SHARED)
                                                .dirDeleteOnShutdown(true);
        try (MediaDriver driver = MediaDriver.launch(context);
             Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName()));
             RestartSafeLog safeLog = RestartSafeLog.open(dir)) {
            new ServiceBench(payload).run(aeron, safeLog, rounds, messages);
        }
    }

    private void run(final Aeron aeron, final RestartSafeLog safeLog, final int rounds, final int messages) {
        final BenchCluster cluster = new BenchCluster(aeron);
        final SequencerService service =
            new SequencerService(0, new ArrayDeque<>(),
                                 ()
                                     -> { throw new IllegalStateException("the service halted"); },
                                 safeLog, new ArrayDeque<>(), new AtomicReference<>(), RING_LENGTH, MTU,
                                 SequencerServer.DEFAULT_SESSION_TIMEOUT_MS);
        service.onStart(cluster, null);
        final Ring ring = new Ring();
        final LogDeriver deriver = new LogDeriver(0, ring);
        prepare(service, deriver);

        System.out.printf(Locale.ROOT, "ingress=%d entry=%d log_entries=%d messages_a_round=%d%n",
                          entryLength - AeronCluster.SESSION_HEADER_LENGTH, entryLength, entries, messages);
        final double[] serviceNs = new double[rounds];
        final double[] deriverNs = new double[rounds];
        final com.sun.management.ThreadMXBean threads =
            (com.sun.management.ThreadMXBean)java.lang.management.ManagementFactory.getThreadMXBean();
        long allocated = 0;
        for (int round = -WARMUP_ROUNDS; round < rounds; round++) {
            final long bytes = threads.getCurrentThreadAllocatedBytes();
            final long sequenced = aeron.countersReader().getCounterValue(cluster.seqNoCounterId(aeron));
            final long start = System.nanoTime();
            applyToService(service, messages);
            final long middle = System.nanoTime();
            final long derived = deriver.clusterSeqNo();
            final long deriverStart = System.nanoTime();
            applyToDeriver(deriver, messages);
            final long end = System.nanoTime();
            check("service", aeron.countersReader().getCounterValue(cluster.seqNoCounterId(aeron)) - sequenced,
                  messages);
            check("deriver", deriver.clusterSeqNo() - derived, messages);
            if (round >= 0) {
                serviceNs[round] = (double)(middle - start) / messages;
                deriverNs[round] = (double)(end - deriverStart) / messages;
                allocated += threads.getCurrentThreadAllocatedBytes() - bytes;
            }
        }
        report("service", serviceNs);
        report("deriver", deriverNs);
        System.out.printf("allocated=%d bytes over %d messages, ring frames=%d%n", allocated, 2L * rounds * messages,
                          ring.frames);
    }

    private void applyToService(final SequencerService service, final int messages) {
        final BenchSession session = new BenchSession(CLIENT_SESSION);
        final int length = entryLength - AeronCluster.SESSION_HEADER_LENGTH;
        for (int i = 0, entry = 0; i < messages; i++) {
            service.onSessionMessage(session, i, log, entry * stride + 32 + AeronCluster.SESSION_HEADER_LENGTH, length,
                                     null);
            entry = entry + 1 == entries ? 0 : entry + 1;
        }
    }

    private void applyToDeriver(final LogDeriver deriver, final int messages) {
        for (int i = 0, entry = 0; i < messages; i++) {
            deriver.onLogEntry(log, entry * stride + 32, entryLength);
            entry = entry + 1 == entries ? 0 : entry + 1;
        }
    }

    /** The log's first entries, applied to both: a leader, one group, the client's row and its ApplicationStarted. */
    private void prepare(final SequencerService service, final LogDeriver deriver) {
        final UnsafeBuffer entry = new UnsafeBuffer(ByteBuffer.allocateDirect(4096));
        final NewLeadershipTermEventEncoder term = new NewLeadershipTermEventEncoder();
        term.wrapAndApplyHeader(entry, 0, header).leadershipTermId(TERM).leaderMemberId(0).timestamp(0);
        deriver.onLogEntry(entry, 0, MessageHeaderEncoder.ENCODED_LENGTH + term.encodedLength());
        service.onNewLeadershipTermEvent(TERM, 0, 0, 0, 0, 0, TimeUnit.NANOSECONDS, LogVersion.APP_VERSION);

        for (final long id : new long[] { TOPOLOGY_SESSION, CLIENT_SESSION }) {
            final SessionOpenEventEncoder open = new SessionOpenEventEncoder();
            open.wrapAndApplyHeader(entry, 0, header)
                .clusterSessionId(id)
                .responseChannel("")
                .putEncodedPrincipal(new byte[0], 0, 0);
            deriver.onLogEntry(entry, 0, MessageHeaderEncoder.ENCODED_LENGTH + open.encodedLength());
        }
        final int body = AeronCluster.SESSION_HEADER_LENGTH;
        both(service, deriver, TOPOLOGY_SESSION, SequencerTest.encodeIngressGroupsRegistered(scratch, body, "test"));
        both(service, deriver, TOPOLOGY_SESSION,
             SequencerTest.encodeIngressApplicationRegistered(scratch, body, SOURCE_ID, 1));
        both(service, deriver, CLIENT_SESSION,
             SequencerTest.encodeIngressApplicationStarted(scratch, body, SOURCE_ID, SOURCE_ID, 0, TERM));
    }

    private void both(final SequencerService service, final LogDeriver deriver, final long sessionId,
                      final int length) {
        final long before = deriver.clusterSeqNo();
        final int whole = sessionMessage(sessionId, length);
        service.onSessionMessage(new BenchSession(sessionId), 0, scratch, AeronCluster.SESSION_HEADER_LENGTH, length,
                                 null);
        deriver.onLogEntry(scratch, 0, whole);
        check("set-up", deriver.clusterSeqNo() - before, 1);
    }

    /** Puts the cluster's session header before the ingress message in {@link #scratch}. */
    private int sessionMessage(final long sessionId, final int length) {
        sessionHeader.wrapAndApplyHeader(scratch, 0, header)
            .leadershipTermId(TERM)
            .clusterSessionId(sessionId)
            .timestamp(0);
        return AeronCluster.SESSION_HEADER_LENGTH + length;
    }

    private static void check(final String arm, final long sequenced, final long expected) {
        if (sequenced != expected) {
            throw new IllegalStateException(arm + " sequenced " + sequenced + " of " + expected);
        }
    }

    private static void report(final String arm, final double[] ns) {
        final double[] sorted = ns.clone();
        Arrays.sort(sorted);
        final double median = sorted[sorted.length / 2];
        System.out.printf(Locale.ROOT, "%s ns/message median=%.1f best=%.1f worst=%.1f rate=%.1fM/s%n", arm, median,
                          sorted[0], sorted[sorted.length - 1], 1000 / median);
    }

    /** Copies each frame into a ring the size of a queue's term. */
    private static final class Ring implements Sequencer.FrameSink {
        private final UnsafeBuffer buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(RING_LENGTH + 4096));
        private int end;
        private long frames;

        @Override
        public void activate(final int[] groupIds) {
        }

        @Override
        public void publish(final int groupId, final DirectBuffer frame, final int length) {
            buffer.putBytes(end, frame, 0, length);
            end = (end + BitUtil.align(length + 32, 32)) & (RING_LENGTH - 1);
            frames++;
        }
    }

    /** The cluster a leader's service sees. Its clock stands still. */
    private static final class BenchCluster implements Cluster {
        private final ClusteredServiceContainer.Context context;
        private int seqNoCounterId = -1;

        BenchCluster(final Aeron aeron) {
            context = new ClusteredServiceContainer.Context().aeron(aeron);
        }

        int seqNoCounterId(final Aeron aeron) {
            if (seqNoCounterId < 0) {
                aeron.countersReader().forEach((counterId, typeId, key, label) -> {
                    if (typeId == org.limitless.seqeron.protocol.SeqeronCounters.SEQUENCER_CLUSTER_SEQ_NO_TYPE_ID) {
                        seqNoCounterId = counterId;
                    }
                });
            }
            return seqNoCounterId;
        }

        @Override
        public int memberId() {
            return 0;
        }
        @Override
        public Role role() {
            return Role.LEADER;
        }
        @Override
        public long logPosition() {
            return 0;
        }
        @Override
        public Aeron aeron() {
            return context.aeron();
        }
        @Override
        public ClusteredServiceContainer.Context context() {
            return context;
        }
        @Override
        public ClientSession getClientSession(final long id) {
            return null;
        }
        @Override
        public Collection<ClientSession> clientSessions() {
            return List.of();
        }
        @Override
        public void forEachClientSession(final Consumer<? super ClientSession> action) {
        }
        @Override
        public boolean closeClientSession(final long id) {
            return false;
        }
        @Override
        public long time() {
            return 0;
        }
        @Override
        public TimeUnit timeUnit() {
            return TimeUnit.NANOSECONDS;
        }
        @Override
        public boolean scheduleTimer(final long id, final long deadline) {
            return true;
        }
        @Override
        public boolean cancelTimer(final long id) {
            return true;
        }
        @Override
        public long offer(final DirectBuffer buffer, final int offset, final int length) {
            return 1;
        }
        @Override
        public long offer(final DirectBufferVector[] vectors) {
            return 1;
        }
        @Override
        public long tryClaim(final int length, final BufferClaim claim) {
            return 1;
        }
        @Override
        public IdleStrategy idleStrategy() {
            return BusySpinIdleStrategy.INSTANCE;
        }
    }

    private record BenchSession(long id) implements ClientSession {
        @Override
        public int responseStreamId() {
            return 0;
        }
        @Override
        public String responseChannel() {
            return "";
        }
        @Override
        public byte[] encodedPrincipal() {
            return new byte[0];
        }
        @Override
        public void close() {
        }
        @Override
        public boolean isClosing() {
            return false;
        }
        @Override
        public long offer(final DirectBuffer buffer, final int offset, final int length) {
            return 1;
        }
        @Override
        public long offer(final DirectBufferVector[] vectors) {
            return 1;
        }
        @Override
        public long tryClaim(final int length, final BufferClaim claim) {
            return 1;
        }
    }
}
