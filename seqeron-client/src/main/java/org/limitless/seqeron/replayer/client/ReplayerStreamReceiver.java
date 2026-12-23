package org.limitless.seqeron.replayer.client;

import io.aeron.Aeron;
import io.aeron.Counter;
import io.aeron.FragmentAssembler;
import io.aeron.Image;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import io.aeron.logbuffer.LogBufferDescriptor;
import java.util.function.BooleanSupplier;
import java.util.function.LongPredicate;
import org.agrona.concurrent.SystemEpochNanoClock;
import org.agrona.concurrent.UnsafeBuffer;
import org.limitless.seqeron.protocol.FrameLayer;
import org.limitless.seqeron.protocol.ReplayProtocol;
import org.limitless.seqeron.protocol.SeqeronCounters;
import org.limitless.seqeron.sbe.replay.MessageHeaderDecoder;
import org.limitless.seqeron.sbe.replay.MessageHeaderEncoder;
import org.limitless.seqeron.sbe.replay.ReplayRequestEncoder;
import org.limitless.seqeron.sbe.replay.SnapshotConfirmedEncoder;
import org.limitless.seqeron.sbe.replay.SnapshotJoinedEncoder;
import org.limitless.seqeron.sbe.replay.SnapshotRoundDecoder;
import org.limitless.seqeron.util.Clocks;
import org.limitless.seqeron.util.Logger;

/**
 * App-replica side of the per-node {@code ReplayerService} — the Java twin of
 * {@code replayer/client/ReplayerStreamReceiver.hpp}. Reads the co-located queue live and asks the Replayer
 * for history and gaps. The Aeron adapter only: every decision lives in {@link ReplayerRecovery}.
 *
 * <p>Single-threaded: every method runs on the one duty-cycle thread.
 */
public final class ReplayerStreamReceiver implements AutoCloseable {
    /** The queue as a consumer addresses it: untethered, so a slow app is dropped and heals via replay. */
    public static final String QUEUE_CONSUMER_CHANNEL = FrameLayer.QUEUE_CHANNEL + "|tether=false";

    /**
     * Untethered like the queue: the Replayer answers every app from one thread, so an app that stops polling
     * must not back-pressure the others' replies. A dropped reply costs one resend interval.
     */
    private static final String CONTROL_CHANNEL = ReplayProtocol.IPC_CHANNEL + "|tether=false";

    private static final int FRAGMENT_LIMIT = 16;

    /** Scratch for the two control messages this client sends; each is well under 64 bytes. */
    private static final int REQUEST_BUFFER_LENGTH = 64;

    private final int clientId;
    private final Actions actions = new Actions();
    private final ReplayerRecovery recovery;
    private final BooleanSupplier queueFaults;
    private final BooleanSupplier controlFaults;
    private final LongPredicate replayFaults;

    private final MessageHeaderEncoder requestHeader = new MessageHeaderEncoder();
    private final ReplayRequestEncoder replayRequest = new ReplayRequestEncoder();
    private final SnapshotJoinedEncoder snapshotJoined = new SnapshotJoinedEncoder();
    private final SnapshotConfirmedEncoder snapshotConfirmed = new SnapshotConfirmedEncoder();
    private final MessageHeaderDecoder controlHeader = new MessageHeaderDecoder();
    private final SnapshotRoundDecoder snapshotRound = new SnapshotRoundDecoder();
    private final UnsafeBuffer requestBuffer = new UnsafeBuffer(new byte[REQUEST_BUFFER_LENGTH]);

    private final FragmentHandler queueHandler;
    private final FragmentHandler replayHandler;
    private final FragmentHandler controlFragmentHandler;

    private SnapshotRoundHandler snapshotRoundHandler;

    private Aeron aeron;
    private Integer memberId;
    private int groupId;

    /** The id the Replayer addresses this receiver's replies to, drawn from the driver at start; -1 before. */
    private long replyId = -1;
    private Subscription queueSubscription;
    private Subscription replaySubscription;
    private Subscription controlSubscription;
    private Publication requestPublication;
    private Image replayImage;
    private boolean hasQueueImage;
    private Counter recoveryStalledCounter;

    /**
     * A receiver that injects no queue faults.
     *
     * @param clientId            this replica's id on the node, its counters' {@code client} label; replicas
     *                            sharing one share their counters' series
     * @param onSequenced         receives every in-order frame
     * @param onLeadershipChanged receives each leadership change, or null to have it reach onSequenced
     * @param onCaughtUp          fires on every transition to caught-up, or null
     * @throws NullPointerException if onSequenced is null
     */
    public ReplayerStreamReceiver(final int clientId, final SequencedHandler onSequenced,
                                  final LeadershipHandler onLeadershipChanged, final CaughtUpHandler onCaughtUp) {
        this(clientId, onSequenced, onLeadershipChanged, onCaughtUp, null);
    }

    /**
     * As above, dropping a live queue frame whenever {@code queueFaults} answers true. Test harnesses only.
     * @param queueFaults polled once per live queue frame, on the poll thread; null drops nothing
     */
    public ReplayerStreamReceiver(final int clientId, final SequencedHandler onSequenced,
                                  final LeadershipHandler onLeadershipChanged, final CaughtUpHandler onCaughtUp,
                                  final BooleanSupplier queueFaults) {
        this(clientId, onSequenced, onLeadershipChanged, onCaughtUp, queueFaults, null, null);
    }

    /**
     * As above, also dropping a Replayer reply whenever {@code controlFaults} answers true, and a replay frame
     * whenever {@code replayFaults} does. Test harnesses only.
     * @param controlFaults polled once per {@code Replaying} or {@code ReplayPending}, on the poll thread; null drops
     *                      nothing. A {@code SnapshotRound} is not a reply and is never dropped.
     * @param replayFaults  polled once per replay frame with where it starts in the recording, on the poll thread;
     *                      null drops nothing
     */
    public ReplayerStreamReceiver(final int clientId, final SequencedHandler onSequenced,
                                  final LeadershipHandler onLeadershipChanged, final CaughtUpHandler onCaughtUp,
                                  final BooleanSupplier queueFaults, final BooleanSupplier controlFaults,
                                  final LongPredicate replayFaults) {
        this.clientId = clientId;
        this.queueFaults = queueFaults;
        this.controlFaults = controlFaults;
        this.replayFaults = replayFaults;
        this.recovery = new ReplayerRecovery(actions, onSequenced, onLeadershipChanged, onCaughtUp);
        this.queueHandler = new FragmentAssembler(this::onQueueFragment);
        this.replayHandler = new FragmentAssembler(this::onReplayFragment);
        this.controlFragmentHandler = new FragmentAssembler(this::onControlFragment);
    }

    /** What a cut round is told to: the Replayer says a round was cut, to every replica. */
    @FunctionalInterface
    public interface SnapshotRoundHandler {
        /**
         * @param round        the round's number
         * @param clusterSeqNo the round's cut
         */
        void onSnapshotRound(long round, long clusterSeqNo);
    }

    /** Hands each {@code SnapshotRound} the Replayer sends to {@code handler}; none is delivered without one. */
    public void onSnapshotRound(final SnapshotRoundHandler handler) {
        snapshotRoundHandler = handler;
    }

    /**
     * Tells the Replayer this replica takes part in {@code round}. Best-effort: the offer may not land.
     * @return whether it was placed
     */
    public boolean sendSnapshotJoined(final int sourceId, final long round) {
        if (requestPublication == null || !requestPublication.isConnected()) {
            return false;
        }
        snapshotJoined.wrapAndApplyHeader(requestBuffer, 0, requestHeader)
            .clientId(replyId)
            .sourceId(sourceId)
            .round(round);
        return requestPublication.offer(requestBuffer, 0,
                                        MessageHeaderEncoder.ENCODED_LENGTH + snapshotJoined.encodedLength()) > 0;
    }

    /**
     * Tells the Replayer this replica's file for {@code round} is durable under its name. Best-effort: the offer may
     * not land.
     * @return whether it was placed
     */
    public boolean sendSnapshotConfirmed(final int sourceId, final long round) {
        if (requestPublication == null || !requestPublication.isConnected()) {
            return false;
        }
        snapshotConfirmed.wrapAndApplyHeader(requestBuffer, 0, requestHeader)
            .clientId(replyId)
            .sourceId(sourceId)
            .round(round);
        return requestPublication.offer(requestBuffer, 0,
                                        MessageHeaderEncoder.ENCODED_LENGTH + snapshotConfirmed.encodedLength()) > 0;
    }

    /** A {@code SnapshotRound} is no one's reply, so it never reaches {@link ReplayerRecovery}. */
    private void onControlFragment(final org.agrona.DirectBuffer buffer, final int offset, final int length,
                                   final io.aeron.logbuffer.Header header) {
        if (length >= MessageHeaderDecoder.ENCODED_LENGTH
            && controlHeader.wrap(buffer, offset).templateId() == SnapshotRoundDecoder.TEMPLATE_ID) {
            if (snapshotRoundHandler != null) {
                snapshotRound.wrap(buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH, controlHeader.blockLength(),
                                   controlHeader.version());
                snapshotRoundHandler.onSnapshotRound(snapshotRound.round(), snapshotRound.clusterSeqNo());
            }
            return;
        }
        if (controlFaults != null && controlFaults.getAsBoolean()) {
            return;
        }
        recovery.onControl(buffer, offset, length);
    }

    /**
     * Restores the newest snapshot in {@code store} on {@link #start}, before anything is dispatched, once a replay
     * shows the log holds its cut. Call before {@link #start}; {@link #restoreFailure()} reports
     * a snapshot that cannot be restored.
     */
    public void restoreFrom(final SnapshotStore store, final SnapshotRestoreHandler handler) {
        recovery.restoreFrom(store, handler);
    }

    /**
     * Subscribes the queue of {@code groupId} and the control stream, opens the request publication and the
     * convergence counter, and requests the cold-start replay from the recording's start, or the snapshot to
     * restore first.
     * @param aeron    client sharing the co-located node's media driver
     * @param memberId this app's node, to label the counter
     * @param groupId  the group whose queue to read: a consumer names its own, a façade passes the one the
     *                 Replayer resolved (spec R-6)
     */
    public void start(final Aeron aeron, final int memberId, final int groupId) {
        this.aeron = aeron;
        this.memberId = memberId;
        this.groupId = groupId;
        replyId = aeron.nextCorrelationId();
        Logger.info(Logger.CoreComponent.ReplayerStreamReceiver, memberId,
                    "clientId %d reads group %d's queue and requests replays as client %d", clientId, groupId, replyId);
        recoveryStalledCounter = SeqeronCounters.addAppCounter(
            aeron, SeqeronCounters.APP_RECOVERY_STALLED_TYPE_ID,
            "seqeron.app.recoveryStalled member=" + memberId + " client=" + clientId, memberId, clientId);
        queueSubscription = aeron.addSubscription(QUEUE_CONSUMER_CHANNEL, FrameLayer.queueStreamId(groupId));
        controlSubscription = aeron.addSubscription(CONTROL_CHANNEL, ReplayProtocol.CONTROL_STREAM_ID);
        requestPublication = aeron.addPublication(ReplayProtocol.IPC_CHANNEL, ReplayProtocol.REQUEST_STREAM_ID);
        recovery.start();
    }

    /**
     * One duty-cycle iteration: drain control, ride an attached replay image, and always drain and dispatch
     * the queue — {@link ReplayerRecovery}'s contiguity check, not the poll routing, decides what a queue frame is
     * worth mid-walk.
     * @return fragments consumed and snapshot records restored
     * @throws IllegalStateException on the poll after {@link #fault()} was set
     */
    public int poll() {
        if (recovery.fault() != null) {
            throw new IllegalStateException("[ReplayerStreamReceiver] " + recovery.fault());
        }

        int work = 0;
        if (controlSubscription != null) {
            work += controlSubscription.poll(controlFragmentHandler, FRAGMENT_LIMIT);
        }

        // An image that goes away is an eviction; a queue not yet activated has never had one.
        final boolean queueImage = queueSubscription != null && queueSubscription.imageCount() > 0;
        if (queueImage != hasQueueImage) {
            hasQueueImage = queueImage;
            recovery.onQueueImage(queueImage);
        }

        if (recovery.replaySessionId() >= 0) {
            if (replayImage == null && replaySubscription != null) {
                replayImage = replaySubscription.imageBySessionId((int)recovery.replaySessionId());
            }
            if (replayImage != null) {
                final Image image = replayImage;
                if (!image.isClosed()) {
                    work += image.poll(replayHandler, FRAGMENT_LIMIT);
                    if (replayImage == image) {
                        recovery.onReplayPosition(image.position());
                    }
                } else {
                    recovery.onReplayImageClosed(image.position());
                }
            }
        }

        // After the image: a duty cycle that was itself held up reads it before the stall watchdog judges the replay.
        final boolean requestPubPending = requestPublication != null && !requestPublication.isConnected();
        work += recovery.doTimers(requestPubPending);

        if (queueSubscription != null) {
            work += queueSubscription.poll(queueHandler, FRAGMENT_LIMIT);
        }

        recovery.checkRecoveryProgress();
        return work;
    }

    /**
     * Whether this client is following the live tail; revoked on a queue gap or an eviction from the queue,
     * re-established at the seam.
     */
    public boolean isCaughtUp() {
        return recovery.isCaughtUp();
    }

    /**
     * Why this node's recording does not hold what recovery asked of it, or null. Latched: recovery has stopped, and the
     * next {@link #poll} raises it.
     */
    public String fault() {
        return recovery.fault();
    }

    /** Whether the replayed history has a hole after the last frame dispatched, which a retry has not closed yet. */
    public boolean hasHistoryHole() {
        return recovery.hasHistoryHole();
    }

    /** Whether this node's queue does not start at {@code groupSeqNo} 1, which the next {@link #poll} raises. */
    public boolean isQueueStartMissing() {
        return recovery.isQueueStartMissing();
    }

    /**
     * Highest clusterSeqNo dispatched in order, 0 before the first. The frontier a consumer measures its own
     * recovery progress by.
     */
    public long lastClusterSeqNo() {
        return recovery.lastClusterSeqNo();
    }

    /**
     * memberId of the current leader per the last {@code LeadershipChanged} processed, or -1 until one is
     * seen. A replica emits iff its own node is this leader.
     */
    public int currentLeaderMemberId() {
        return recovery.currentLeaderMemberId();
    }

    /** Why the snapshot given to {@link #restoreFrom} cannot be restored, or null. Latched: recovery has stopped. */
    public String restoreFailure() {
        return recovery.restoreFailure();
    }

    @Override
    public void close() {
        actions.closeReplay();
        recovery.close();
        if (queueSubscription != null) {
            queueSubscription.close();
            queueSubscription = null;
        }
        if (controlSubscription != null) {
            controlSubscription.close();
            controlSubscription = null;
        }
        if (requestPublication != null) {
            requestPublication.close();
            requestPublication = null;
        }
        if (recoveryStalledCounter != null) {
            recoveryStalledCounter.close();
            recoveryStalledCounter = null;
        }
    }

    /**
     * Stream position of the first byte of the frame {@code header} describes. Not {@code header.position()
     * - frameLength}: {@code position()} is the next frame's, aligned to 32 bytes, and a replay position must
     * sit on a frame boundary.
     */
    private void onQueueFragment(final org.agrona.DirectBuffer buffer, final int offset, final int length,
                                 final io.aeron.logbuffer.Header header) {
        if (queueFaults != null && queueFaults.getAsBoolean()) {
            return;
        }
        recovery.onFrame(buffer, offset, length, frameStartPosition(header), nowNs(), false);
    }

    /** Drops the rest of a poll's batch once a frame in it has superseded the replay, which closes the image. */
    private void onReplayFragment(final org.agrona.DirectBuffer buffer, final int offset, final int length,
                                  final io.aeron.logbuffer.Header header) {
        if (replayImage != null) {
            final long position = frameStartPosition(header);
            if (replayFaults == null || !replayFaults.test(position)) {
                recovery.onFrame(buffer, offset, length, position, nowNs(), true);
            }
        }
    }

    private static long frameStartPosition(final io.aeron.logbuffer.Header header) {
        return LogBufferDescriptor.computePosition(header.termId(), header.termOffset(),
                                                   header.positionBitsToShift(), header.initialTermId());
    }

    /**
     * The wall-clock stamp every frame is delivered with, in epoch nanoseconds like the consensus timestamp
     * it is measured against; millisecond resolution would be coarser than the latency measured.
     */
    static long nowNs() {
        return SystemEpochNanoClock.INSTANCE.nanoTime();
    }

    /** The recovery state machine's transport. Private, so a consumer cannot drive the replay protocol. */
    private final class Actions implements ReplayerRecoveryActions {
        @Override
        public void sendReplayRequest(final long requestId, final long fromPosition, final long cutClusterSeqNo) {
            if (requestPublication == null || !requestPublication.isConnected()) {
                return; // Replayer not up yet; the resend timer retries
            }
            replayRequest.wrapAndApplyHeader(requestBuffer, 0, requestHeader)
                .clientId(replyId)
                .requestId(requestId)
                .fromPosition(fromPosition)
                .queueId(groupId)
                .cutClusterSeqNo(cutClusterSeqNo);
            requestPublication.offer(requestBuffer, 0,
                                     MessageHeaderEncoder.ENCODED_LENGTH + replayRequest.encodedLength());
        }

        /**
         * Subscribes to exactly one replay, this one, and to nothing on the replay stream otherwise. A standing
         * subscription would make every idle app a tethered, never-polled subscriber of every other app's
         * replay on the shared stream, and wedge the archive's replay one window in.
         */
        @Override
        public void openReplay(final long replaySessionId) {
            closeReplay();
            if (aeron == null) {
                return;
            }

            final String channel = ReplayProtocol.IPC_CHANNEL + "|session-id=" + (int)replaySessionId;
            replaySubscription = aeron.addSubscription(channel, ReplayProtocol.REPLAY_STREAM_ID);
        }

        @Override
        public void closeReplay() {
            replayImage = null;
            if (replaySubscription != null) {
                replaySubscription.close();
                replaySubscription = null;
            }
        }

        @Override
        public void recoveryStalled(final boolean stalled) {
            if (recoveryStalledCounter != null) {
                recoveryStalledCounter.set(stalled ? 1 : 0);
            }
        }

        @Override
        public Integer memberId() {
            return memberId;
        }

        @Override
        public long clientId() {
            return replyId;
        }

        @Override
        public long nowMs() {
            return Clocks.monotonicMs();
        }
    }
}
