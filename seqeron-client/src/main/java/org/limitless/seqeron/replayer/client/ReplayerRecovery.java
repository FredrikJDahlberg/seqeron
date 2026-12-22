package org.limitless.seqeron.replayer.client;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.limitless.seqeron.protocol.ReplayProtocol;
import org.limitless.seqeron.protocol.SnapshotHeader;
import org.limitless.seqeron.protocol.SystemFrame;
import org.limitless.seqeron.sbe.frame.LeadershipChangedDecoder;
import org.limitless.seqeron.sbe.replay.ReplayPendingDecoder;
import org.limitless.seqeron.sbe.replay.ReplayingDecoder;
import org.limitless.seqeron.util.Logger;

/**
 * The state machine of {@link ReplayerStreamReceiver}. A cold start walks the node's active recording of its queue
 * from its start, which must be the queue's: a recording that starts at a cut or was purged stops the walk at its
 * first frame. Catch-up is detected by position ({@code Replaying.catchUpPosition});
 * a gap by groupSeqNo (spec F-6), repaired by resuming the active recording at the last dispatched frame.
 * De-duplication and a resume's anchor go by clusterSeqNo, which increases along a queue but jumps (spec P-3).
 *
 * <p>The replay-to-live seam is closed by the queue itself: the untethered queue is polled every duty cycle, so
 * frames beyond the current hole are retained and drained once contiguous. While {@link #isRecovering()} a
 * non-contiguous queue frame is expected rather than a new gap, and it may not set the baseline before the walk
 * has — a cold start would otherwise adopt a mid-stream baseline.
 *
 * <p>{@link #isCaughtUp()} is cleared on a live-queue gap or an eviction from the queue and re-established once
 * contiguous: consumers gate real decisions on it. Single-threaded: every method runs on the one duty-cycle thread.
 *
 * <p>Given a snapshot store ({@link #restoreFrom}), a cold start first restores the newest snapshot it holds
 *: it replays the recording from the snapshot's cut, and if the frame there is the round's
 * {@code SnapshotStarted} the file recorded, reads the file's records into the handler, dispatching nothing, then
 * resumes at the cut with it as the anchor. A file whose cut the recording does not hold, or whose records do not
 * match its trailer, gives way to the next older one, and the last to a walk.
 */
final class ReplayerRecovery {
    private static final long RESEND_INTERVAL_MS = 500;

    /**
     * How long an established replay may deliver nothing before it is re-requested. The archive reads local
     * disk, so a replay with anything left is never quiet this long; a spurious fire re-requests the replay.
     */
    private static final long REPLAY_STALL_TIMEOUT_MS = 5_000;

    /**
     * How long recovery may dispatch nothing before it is reported unconvergent: a re-request loop that keeps
     * finishing healthy replays yet dispatches nothing, which {@link #REPLAY_STALL_TIMEOUT_MS} cannot see.
     */
    private static final long RECOVERY_PROGRESS_TIMEOUT_MS = 30_000;

    /** {@code LeadershipChanged}, synthesized onto the sequenced stream; intercepted when it has a handler. */
    private static final int LEADERSHIP_CHANGED = SystemFrame.LEADERSHIP_CHANGED;

    /** Caps on frames retained ahead of a hole; past either, recovery resumes at the last dispatched frame. */
    static final int MAX_RETAINED_FRAMES = 65536;

    static final long MAX_RETAINED_BYTES = 16L * 1024 * 1024;

    /** Records one duty cycle restores at most, so a large snapshot does not stall the session. */
    static final int MAX_RESTORE_RECORDS_PER_CYCLE = 1024;

    private final ReplayerRecoveryActions actions;
    private final SequencedHandler onSequenced;
    private final LeadershipHandler onLeadershipChanged;
    private final CaughtUpHandler onCaughtUp;

    private final SequencedEvent event = new SequencedEvent();
    private final LeadershipChangedDecoder leadershipChanged = new LeadershipChangedDecoder();
    private final org.limitless.seqeron.sbe.replay.MessageHeaderDecoder controlHeader =
        new org.limitless.seqeron.sbe.replay.MessageHeaderDecoder();
    private final ReplayingDecoder replaying = new ReplayingDecoder();
    private final ReplayPendingDecoder replayPending = new ReplayPendingDecoder();
    private final UnsafeBuffer restoreRecord = new UnsafeBuffer(0, 0);


    /** When the current no-progress episode started; 0 = none timed. */
    private long noProgressSinceMs;
    private boolean recoveryStallReported;

    private boolean awaitingReplay;
    private long replaySessionId = -1;

    /** Position the bounded replay ends at; the replay is done once the image reaches it. */
    private long catchUpPosition;

    /** fromPosition of the current request, for an idempotent resend; {@link ReplayProtocol#FROM_START} for a walk. */
    private long requestFromPosition = ReplayProtocol.FROM_START;

    /** cutClusterSeqNo of the current request: the snapshot a restore is checking, else {@link ReplayProtocol#NO_CUT}. */
    private long requestCutClusterSeqNo = ReplayProtocol.NO_CUT;

    private long lastRequestMs;

    /** Advances per request, and a resend keeps it; replies not carrying it are stale — see {@link #onControl}. */
    private long requestId;

    /** The request whose {@code Replaying} was taken: each resend of it draws that answer again. */
    private long answeredRequestId = -1;

    private long lastReplayPosition = -1;
    private long lastReplayProgressMs;

    /** Why recovery cannot go on, or null. Latched: the receiver raises it from its duty cycle. */
    private String fault;
    private boolean queueStartMissing;

    private long lastClusterSeqNo;

    /** groupSeqNo of the last dispatched frame, 0 before the first: the queue's continuity. */
    private long lastGroupSeqNo;

    /** Where the last dispatched frame starts in the recording; {@link #requestResume}'s anchor. */
    private long lastFramePosition;

    /** clusterSeqNo a resume replay must open at, or 0 if not resuming. */
    private long resumeAnchorClusterSeqNo;

    /** Report a hole in replayed history once per episode, not per frame. */
    private boolean replayGapLogged;

    /** A replay skipped past the frame after the last one dispatched, and nothing has been dispatched since. */
    private boolean historyHole;

    private boolean caughtUp;

    /** The driver evicted this client from the queue and it has not rejoined: nothing live reaches it. */
    private boolean queueLost;

    private int currentLeaderMemberId = -1;

    // Live queue frames from beyond the current hole, retained in arrival order.
    private final Deque<RetainBlock> retained = new ArrayDeque<>();
    private final List<RetainBlock> retainPool = new ArrayList<>();
    private int retainReadOffset;
    private long retainTailClusterSeqNo;
    private int retainFrameCount;
    private long retainBytes;

    /**
     * Frames were dropped ahead of the hole because the FIFO was full, so this client's frontier is short:
     * it must resume rather than declare itself caught up. Cleared by {@link #endOverflowEpisode}.
     */
    private boolean retainOverflowed;

    private boolean retainOverflowLogged;

    private SnapshotRestoreHandler restoreHandler;

    /** Where the snapshot to restore is, or null for none. */
    private SnapshotStore store;

    /** Replaying from the chosen file's cut, to see that the recording holds it. */
    private boolean checkingCut;

    /** Reading the chosen file's records; nothing is dispatched until its last. */
    private boolean restoring;
    /** The file's records match its trailer, so the restore reads them again, into the handler. */
    private boolean recordsChecked;
    private SnapshotStore.Reader reader;
    private int restoreRecordIndex;

    /** The chosen snapshot's round. */
    private long snapshotRound;

    /** groupSeqNo of the frame at the chosen snapshot's cut, read off the replay that found it. */
    private long cutGroupSeqNo;

    /** Where that frame starts in this node's recording, which the file's {@code cutPosition} only hints at. */
    private long cutFramePosition;

    /** The header of the restore in progress, null before its record 0. */
    private SnapshotHeader restoredHeader;

    /** Why the restore cannot proceed, or null. Latched. */
    private String restoreFailure;

    /**
     * @param actions             performs the sends and the replay subscription this class decides on, and
     *                            supplies the clock and the id replies are addressed to
     * @param onSequenced         receives every in-order frame
     * @param onLeadershipChanged receives each leadership change, or null to have it reach onSequenced
     * @param onCaughtUp          fires on every transition to caught-up, or null
     * @throws NullPointerException if onSequenced is null
     */
    public ReplayerRecovery(final ReplayerRecoveryActions actions, final SequencedHandler onSequenced,
                            final LeadershipHandler onLeadershipChanged, final CaughtUpHandler onCaughtUp) {
        this.actions = actions;
        this.onSequenced = Objects.requireNonNull(onSequenced, "onSequenced");
        this.onLeadershipChanged = onLeadershipChanged;
        this.onCaughtUp = onCaughtUp;
    }

    /**
     * Restores the newest snapshot in {@code store} on {@link #start()}, before anything is dispatched. Call before
     * {@link #start()}.
     */
    public void restoreFrom(final SnapshotStore store, final SnapshotRestoreHandler handler) {
        this.store = Objects.requireNonNull(store, "store");
        restoreHandler = Objects.requireNonNull(handler, "handler");
    }

    /** Cold start: restore the newest local snapshot if restoring one, else walk the recording from its start. */
    public void start() {
        if (store != null) {
            chooseBelow(Long.MAX_VALUE);
        } else {
            requestReplay(ReplayProtocol.FROM_START);
        }
    }

    /** Releases the snapshot file a restore in progress holds open. Nothing may be called after. */
    public void close() {
        closeReader();
    }

    /**
     * Decodes one sequenced frame and applies the contiguity rules.
     * @param framePosition where this frame starts in the recording — the queue, a replay image and the
     *                      recording itself all count positions in the same space
     * @param receiveNs     when the frame arrived, so a consumer's delivery-latency stats measure the queue
     *                      rather than the drain of the retained FIFO
     * @param fromReplay    whether the frame arrived on a replay image rather than the live queue
     */
    public void onFrame(final DirectBuffer buffer, final int offset, final int length, final long framePosition,
                        final long receiveNs, final boolean fromReplay) {
        if (restoreFailure != null || fault != null || !event.wrap(buffer, offset, length)) {
            return;
        }
        final long clusterSeqNo = event.clusterSeqNo();
        final long groupSeqNo = event.groupSeqNo();

        // First frame off a resume replay: it must be the frame whose position requested. Positions follow from
        // the frames, and the recording changes only with the node's driver, so a mismatch is a fault.
        if (fromReplay && resumeAnchorClusterSeqNo != 0) {
            final long anchor = resumeAnchorClusterSeqNo;
            resumeAnchorClusterSeqNo = 0;
            if (checkingCut) {
                cutGroupSeqNo = groupSeqNo;
                cutFramePosition = framePosition;
                onCutReplayed(clusterSeqNo == anchor && event.clusterTimestampNs() == reader.cutTimestampNs());
                return;
            }
            if (clusterSeqNo != anchor) {
                fail("resume replay at position " + requestFromPosition + " opened at clusterSeqNo=" + clusterSeqNo
                     + ", expected " + anchor);
                return;
            }
        }
        if (lastGroupSeqNo != 0) {
            if (clusterSeqNo <= lastClusterSeqNo) {
                return;
            }
            if (groupSeqNo > lastGroupSeqNo + 1) {
                if (!fromReplay && !isRecovering()) {
                    Logger.log(Logger.CoreComponent.ReplayerStreamReceiver, Logger.Severity.Warn,
                               Logger.CoreEventCode.QueueGap, actions.memberId(),
                               "queue gap: expected groupSeqNo=%d got %d — resuming the recording at "
                                   + "clusterSeqNo=%d",
                               lastGroupSeqNo + 1, groupSeqNo, lastClusterSeqNo);
                    // No longer following live: consumers gate real decisions on isCaughtUp(), and it must
                    // not hold again until the stream goes contiguous.
                    caughtUp = false;
                    requestResume();
                }
                if (!fromReplay) {
                    retainFrame(clusterSeqNo, groupSeqNo, buffer, offset, length, framePosition, receiveNs);
                } else if (!replayGapLogged) {
                    replayGapLogged = true;
                    historyHole = true;
                    Logger.log(Logger.CoreComponent.ReplayerStreamReceiver, Logger.Severity.Warn,
                               Logger.CoreEventCode.QueueGap, actions.memberId(),
                               "gap in REPLAYED history: expected groupSeqNo=%d got %d — this node's recording "
                                   + "does not cover the hole; recovery cannot converge until it does",
                               lastGroupSeqNo + 1, groupSeqNo);
                }
                return;
            }
        } else if (groupSeqNo != 1) {
            if (!fromReplay && isRecovering()) {
                retainFrame(clusterSeqNo, groupSeqNo, buffer, offset, length, framePosition, receiveNs);
                return;
            }
            Logger.fault(Logger.CoreComponent.ReplayerStreamReceiver, Logger.CoreEventCode.FirstFrameNotOne,
                         actions.memberId(),
                         "FATAL: first frame observed has groupSeqNo=%d, expected 1 — this node's recording "
                             + "does not reach the start of the queue",
                         groupSeqNo);
            queueStartMissing = true;
            latchFault("first frame observed has groupSeqNo=" + groupSeqNo +
                       ", expected 1 — this node's recording does not reach the start of the queue");
            return;
        }
        dispatchFrame(buffer, offset, length, clusterSeqNo, framePosition, receiveNs, fromReplay);
        drainRetained();
    }

    /** Decodes one Replayer control message ({@code Replaying}/{@code ReplayPending}). */
    public void onControl(final DirectBuffer buffer, final int offset, final int length) {
        if (length < org.limitless.seqeron.sbe.replay.MessageHeaderDecoder.ENCODED_LENGTH) {
            return;
        }
        controlHeader.wrap(buffer, offset);
        final int bodyOffset = offset + controlHeader.encodedLength();
        final int blockLength = controlHeader.blockLength();
        final int version = controlHeader.version();
        final long clientId = actions.clientId();

        if (controlHeader.templateId() == ReplayingDecoder.TEMPLATE_ID) {
            replaying.wrap(buffer, bodyOffset, blockLength, version);
            if (replaying.clientId() != clientId) {
                return; // another replica's reply on the shared control stream
            }
            if (replaying.requestId() != requestId || requestId == answeredRequestId) {
                return; // a superseded request's, or a resend's repeat of the answer already taken
            }
            answeredRequestId = requestId;
            onReplaying(replaying.replaySessionId(), replaying.catchUpPosition());
        } else if (controlHeader.templateId() == ReplayPendingDecoder.TEMPLATE_ID) {
            replayPending.wrap(buffer, bodyOffset, blockLength, version);
            if (replayPending.clientId() == clientId && replayPending.requestId() == requestId) {
                lastRequestMs = actions.nowMs();
            }
        }
    }

    /**
     * Why recovery cannot go on, or null. Latched: the receiver raises it from its duty cycle, since a throw from
     * inside a fragment handler is swallowed.
     */
    public String fault() {
        return fault;
    }

    /** Whether {@link #fault()} is that this node's queue does not start at {@code groupSeqNo} 1: a cut, or a purge. */
    public boolean isQueueStartMissing() {
        return queueStartMissing;
    }

    /**
     * Whether the replayed history skipped the frame after the last one dispatched, and no replay since has held it.
     * Each replay is retried, so it may yet close.
     */
    public boolean hasHistoryHole() {
        return historyHole;
    }

    /**
     * The queue's image went away or came back. Its driver evicts an untethered subscriber that stops polling, and
     * rejoins it at the tip once rested, so until then the client is not following live whatever its replay reached.
     * Nothing is requested: the first live frame after the rejoin shows the hole. A queue that closes, as its node
     * stops, takes the image too.
     * @param available whether the queue subscription has an image
     */
    public void onQueueImage(final boolean available) {
        queueLost = !available;
        if (queueLost) {
            caughtUp = false;
            Logger.log(Logger.CoreComponent.ReplayerStreamReceiver, Logger.Severity.Warn, Logger.CoreEventCode.QueueGap,
                       actions.memberId(),
                       "evicted from the queue, or it closed, at clusterSeqNo=%d — not caught up until it is back",
                       lastClusterSeqNo);
        }
    }

    /**
     * Where the attached replay image has reached. Completion is by position, not by the image closing: a
     * bounded replay of an ACTIVE (still-recording) recording does NOT close its image at the bound.
     */
    public void onReplayPosition(final long position) {
        if (position >= catchUpPosition) {
            onReplayReachedBound();
            return;
        }
        if (position != lastReplayPosition) {
            lastReplayPosition = position;
            lastReplayProgressMs = actions.nowMs();
        }
    }

    /**
     * Decides what a closed replay image means. A replay that closes at its bound is complete; any close short
     * of it (superseded, faulted) is not, and treating it as complete would leave a silent hole.
     */
    public void onReplayImageClosed(final long finalPosition) {
        if (finalPosition >= catchUpPosition) {
            onReplayReachedBound();
            return;
        }
        Logger.log(Logger.CoreComponent.ReplayerStreamReceiver, Logger.Severity.Warn, Logger.CoreEventCode.QueueGap,
                   actions.memberId(),
                   "replay image closed at position %d, short of catchUpPosition %d — the replay was stopped "
                       + "under us; re-requesting it",
                   finalPosition, catchUpPosition);
        reRequestCurrent();
    }

    /**
     * Timer-driven work, once per duty cycle: the next records of a restore, the request resend, and the replay
     * stall watchdog.
     * @param requestPublicationPending the request publication has not connected yet — retried every cycle
     *                                  rather than eating a full resend interval for a race much shorter
     *                                  than that
     * @return the records the restore read, the duty cycle's work; timers are none
     */
    public int doTimers(final boolean requestPublicationPending) {
        final int records = restoring ? restoreRecords() : 0;
        final long nowMs = actions.nowMs();
        if (awaitingReplay && (requestPublicationPending || (nowMs - lastRequestMs) > RESEND_INTERVAL_MS)) {
            resendRequest();
        }
        if (replaySessionId >= 0 && (nowMs - lastReplayProgressMs) > REPLAY_STALL_TIMEOUT_MS) {
            onReplayStalled();
        }
        return records;
    }

    /**
     * Recovery has run without dispatching a frame for {@link #RECOVERY_PROGRESS_TIMEOUT_MS}. Evaluated
     * every duty cycle.
     * @return whether it reported
     */
    public boolean checkRecoveryProgress() {
        if (caughtUp) {
            return false;
        }
        final long nowMs = actions.nowMs();
        if (noProgressSinceMs == 0) {
            noProgressSinceMs = nowMs; // the first observation only anchors the clock
            return false;
        }
        if (recoveryStallReported || nowMs - noProgressSinceMs < RECOVERY_PROGRESS_TIMEOUT_MS) {
            return false;
        }
        recoveryStallReported = true;
        Logger.fault(Logger.CoreComponent.ReplayerStreamReceiver, Logger.CoreEventCode.RecoveryStalled,
                     actions.memberId(),
                     "recovery has dispatched nothing for >%dms: lastClusterSeqNo=%d fromPosition=%d awaitingReplay=%b "
                         + "replaySession=%d checkingCut=%b restoring=%b — holding; check this node's Replayer and its "
                         + "recording",
                     RECOVERY_PROGRESS_TIMEOUT_MS, lastClusterSeqNo, requestFromPosition, awaitingReplay,
                     replaySessionId, checkingCut, restoring);
        actions.recoveryStalled(true);
        return true;
    }

    /**
     * Whether this client is following the live tail; revoked on a queue gap or an eviction from the queue,
     * re-established at the seam.
     */
    public boolean isCaughtUp() {
        return caughtUp;
    }

    /**
     * Highest clusterSeqNo dispatched in order, 0 before the first. The frontier a consumer measures its own
     * recovery progress by.
     */
    public long lastClusterSeqNo() {
        return lastClusterSeqNo;
    }

    /**
     * memberId of the current leader per the last {@code LeadershipChanged} processed, or -1 until one is
     * seen. A replica emits iff its own node is this leader.
     */
    public int currentLeaderMemberId() {
        return currentLeaderMemberId;
    }

    /** A request is out and the Replayer has not answered it yet. */
    public boolean isAwaitingReplay() {
        return awaitingReplay;
    }

    /**
     * Mid-replay (cold-start walk or gap resume) or awaiting the Replayer's answer: a non-contiguous live-queue
     * frame is expected while this holds (the queue runs ahead of the replay), so {@link #onFrame} drops it
     * without treating it as a new gap.
     */
    public boolean isRecovering() {
        return replaySessionId >= 0 || awaitingReplay || restoring;
    }

    /** Reading a snapshot's records, before anything after its cut is dispatched. */
    public boolean isRestoring() {
        return restoring;
    }

    /** Why the snapshot cannot be restored, or null: this instance can no longer recover. Latched. */
    public String restoreFailure() {
        return restoreFailure;
    }

    /** The replay currently being ridden, or -1. The receiver attaches its image by this id. */
    public long replaySessionId() {
        return replaySessionId;
    }

    /** The position the current replay is bounded to; the replay is done once the image reaches it. */
    public long catchUpPosition() {
        return catchUpPosition;
    }

    /** The id the next reply must carry to be acted on — see the correlation check in {@link #onControl}. */
    public long requestId() {
        return requestId;
    }

    /** The fromPosition of the current request: a gap's resume position, or {@link ReplayProtocol#FROM_START}. */
    public long requestFromPosition() {
        return requestFromPosition;
    }

    /** Frames held ahead of the current hole. */
    public int retainedFrameCount() {
        return retainFrameCount;
    }

    /**
     * Sends a new {@code ReplayRequest} and marks us awaiting the reply. The Replayer supersedes any in-flight
     * replay for this clientId. {@code requestId} advances, so a superseded request's reply is told from this one's
     * on the shared control stream.
     */
    private void requestReplay(final long fromPosition) {
        requestReplay(fromPosition, ReplayProtocol.NO_CUT);
    }

    private void requestReplay(final long fromPosition, final long cutClusterSeqNo) {
        if (fromPosition == ReplayProtocol.FROM_START) {
            resumeAnchorClusterSeqNo = 0; // a walk supersedes any resume in flight
        }
        requestFromPosition = fromPosition;
        requestCutClusterSeqNo = cutClusterSeqNo;
        awaitingReplay = true;
        replaySessionId = -1;
        actions.closeReplay();
        lastRequestMs = actions.nowMs();
        ++requestId;
        actions.sendReplayRequest(requestId, fromPosition, cutClusterSeqNo);
    }

    /**
     * Sends the current request again, under its {@code requestId} (spec R-1): the Replayer answers a resend of the
     * request a running replay answers with that replay, so a slow answer costs no replay.
     */
    private void resendRequest() {
        lastRequestMs = actions.nowMs();
        actions.sendReplayRequest(requestId, requestFromPosition, requestCutClusterSeqNo);
    }

    /**
     * Steady-state gap recovery: resume the active recording at the last dispatched frame instead of walking
     * it, so a one-frame drop costs a one-frame replay. The resumed replay's first frame is checked against the
     * anchor.
     */
    private void requestResume() {
        requestReplay(lastFramePosition);
        resumeAnchorClusterSeqNo = lastClusterSeqNo;
    }

    /**
     * As {@link #requestResume}, but left to the resend timer to send. A recording that keeps its hole gives every
     * resume the same one, which would otherwise be retried as fast as a replay runs.
     */
    private void deferResume() {
        requestFromPosition = lastFramePosition;
        requestCutClusterSeqNo = ReplayProtocol.NO_CUT;
        resumeAnchorClusterSeqNo = lastClusterSeqNo;
        awaitingReplay = true;
        replaySessionId = -1;
        lastRequestMs = actions.nowMs();
        ++requestId;
    }

    /**
     * Opens the newest snapshot file below {@code belowRound} and replays the recording from its cut, or walks the
     * recording when there is none. A format this build does not read stops recovery.
     * @param belowRound {@link Long#MAX_VALUE} for the newest of all
     */
    private void chooseBelow(final long belowRound) {
        closeReader();
        for (long round = store.latestRound(belowRound); round >= 0; round = store.latestRound(round)) {
            reader = store.open(round);
            if (reader == null) {
                Logger.log(Logger.CoreComponent.ReplayerStreamReceiver, Logger.Severity.Warn,
                           Logger.CoreEventCode.SnapshotStoreFailed, actions.memberId(),
                           "round %d's snapshot file is cut short; trying an older snapshot", round);
                continue;
            }
            snapshotRound = round;
            if (!restoreHandler.supportsFormatVersion(reader.formatVersion() & 0xFFFF_FFFFL)) {
                failRestore("round " + round + " has formatVersion " + (reader.formatVersion() & 0xFFFF_FFFFL)
                            + ", which this build does not read");
                return;
            }
            requestCut();
            return;
        }
        requestReplay(ReplayProtocol.FROM_START);
    }

    /** Replays the recording from the chosen snapshot's cut; its first frame decides the restore. */
    private void requestCut() {
        checkingCut = true;
        requestReplay(reader.cutPosition(), reader.cutClusterSeqNo());
        resumeAnchorClusterSeqNo = reader.cutClusterSeqNo();
    }

    /**
     * The replay from the cut opened: on the round's {@code SnapshotStarted}, the file's records are read; on anything
     * else, or nothing, this recording is not the log the file was cut from, and an older file is tried.
     */
    private void onCutReplayed(final boolean matches) {
        checkingCut = false;
        replaySessionId = -1;
        actions.closeReplay();
        if (!matches) {
            Logger.log(Logger.CoreComponent.ReplayerStreamReceiver, Logger.Severity.Warn,
                       Logger.CoreEventCode.SnapshotStoreFailed, actions.memberId(),
                       "round %d's cut, clusterSeqNo=%d at position %d, is not in this node's recording; trying an "
                           + "older snapshot", snapshotRound, reader.cutClusterSeqNo(), reader.cutPosition());
            chooseBelow(snapshotRound);
            return;
        }
        restoring = true;
        recordsChecked = false;
        restoreRecordIndex = 0;
        restoredHeader = null;
        Logger.info(Logger.CoreComponent.ReplayerStreamReceiver, actions.memberId(),
                    "restoring round %d, cut at clusterSeqNo=%d position=%d", snapshotRound, reader.cutClusterSeqNo(),
                    reader.cutPosition());
    }

    /**
     * The next records of the restore, at most {@link #MAX_RESTORE_RECORDS_PER_CYCLE}, once {@link #checkRecords}
     * has matched them to the file's trailer; records that fail it now changed underneath the restore.
     * @return how many it passed on
     */
    private int restoreRecords() {
        noProgressSinceMs = 0;
        if (!recordsChecked) {
            return checkRecords();
        }
        for (int i = 0; i < MAX_RESTORE_RECORDS_PER_CYCLE; i++) {
            final int length = reader.next(restoreRecord);
            if (length == SnapshotStore.Reader.END) {
                completeRestore();
                return i;
            }
            if (length == SnapshotStore.Reader.DAMAGED) {
                failRestore("round " + snapshotRound + "'s snapshot file is damaged: its records do not match its "
                            + "trailer");
                return i;
            }
            if (restoreRecordIndex == 0) {
                restoredHeader = SnapshotHeader.decode(restoreRecord, 0, length);
                if (restoredHeader == null) {
                    failRestore("round " + snapshotRound + " has a header of version "
                                + SnapshotHeader.version(restoreRecord, 0, length)
                                + ", which this build does not read");
                    return i;
                }
                restoreHandler.onSnapshotHeader(restoredHeader);
            } else {
                restoreHandler.onSnapshotRecord(restoreRecord, length, restoreRecordIndex - 1,
                                                reader.formatVersion() & 0xFFFF_FFFFL);
            }
            restoreRecordIndex++;
        }
        return MAX_RESTORE_RECORDS_PER_CYCLE;
    }

    /**
     * Reads the next records of the chosen file without passing them on, at most {@link
     * #MAX_RESTORE_RECORDS_PER_CYCLE}, so a damaged file gives way to an older one before the handler has seen any.
     * @return how many it read
     */
    private int checkRecords() {
        int records = 0;
        int length = 0;
        while (records < MAX_RESTORE_RECORDS_PER_CYCLE && (length = reader.next(restoreRecord)) >= 0) {
            records++;
        }
        if (length >= 0) {
            return records;
        }
        closeReader();
        if (length == SnapshotStore.Reader.END && (reader = store.open(snapshotRound)) != null) {
            recordsChecked = true;
            return records;
        }
        restoring = false;
        Logger.log(Logger.CoreComponent.ReplayerStreamReceiver, Logger.Severity.Warn,
                   Logger.CoreEventCode.SnapshotStoreFailed, actions.memberId(),
                   "round %d's snapshot file is damaged: its records do not match its trailer, or it cannot be "
                       + "opened again; trying an older snapshot", snapshotRound);
        chooseBelow(snapshotRound);
        return records;
    }

    private void closeReader() {
        if (reader != null) {
            reader.close();
            reader = null;
        }
    }

    /**
     * The snapshot is restored: the state is that after the cut, and so is the leadership its header carries.
     * Resumes at the cut, which is dropped as already dispatched.
     */
    private void completeRestore() {
        restoring = false;
        lastClusterSeqNo = reader.cutClusterSeqNo();
        lastGroupSeqNo = cutGroupSeqNo;
        lastFramePosition = cutFramePosition;
        closeReader();
        currentLeaderMemberId = restoredHeader.leaderMemberId();
        Logger.info(Logger.CoreComponent.ReplayerStreamReceiver, actions.memberId(),
                    "restored round %d; resuming after clusterSeqNo=%d", snapshotRound, lastClusterSeqNo);
        if (onLeadershipChanged != null && restoredHeader.leadershipTermId() >= 0) {
            onLeadershipChanged.onLeadershipChanged(currentLeaderMemberId, restoredHeader.leadershipTermId(),
                                                    lastClusterSeqNo);
        }
        requestResume();
    }

    /** Stops recovering for good: what is left cannot be restored, and nothing else may be dispatched in its place. */
    private void failRestore(final String reason) {
        restoreFailure = reason;
        checkingCut = false;
        restoring = false;
        closeReader();
        awaitingReplay = false;
        replaySessionId = -1;
        actions.closeReplay();
        Logger.fault(Logger.CoreComponent.ReplayerStreamReceiver, Logger.CoreEventCode.SnapshotRestoreFailed,
                     actions.memberId(), "cannot restore a snapshot: %s", reason);
    }

    /**
     * Re-asks for whatever is in flight; a resume goes back through {@link #requestResume()} for a fresh anchor, and so
     * does a walk that has dispatched a frame.
     */
    private void reRequestCurrent() {
        if (checkingCut) {
            requestCut();
        } else if (requestFromPosition == ReplayProtocol.FROM_START && lastGroupSeqNo == 0) {
            requestReplay(ReplayProtocol.FROM_START); // same request verbatim, new requestId
        } else {
            requestResume();
        }
    }

    private void onReplaying(final long session, final long replayCatchUpPosition) {
        awaitingReplay = false;
        if (session == ReplayProtocol.NO_REPLAY_NEEDED) {
            if (checkingCut) {
                onCutReplayed(false); // the cut is not a frame of this recording
                return;
            }
            if (requestFromPosition != ReplayProtocol.FROM_START) {
                fail("the Replayer refused a resume at position " + requestFromPosition + " above clusterSeqNo="
                     + lastClusterSeqNo);
                return;
            }
            replaySessionId = -1; // the recording holds nothing yet — follow the live queue
            if (reachedTip()) {
                notifyCaughtUp();
            }
            return;
        }
        replaySessionId = session;
        catchUpPosition = replayCatchUpPosition;
        actions.openReplay(session);
        lastReplayPosition = -1;
        lastReplayProgressMs = actions.nowMs();
    }

    /** Stops recovering: the recording does not hold what the request expected of it. */
    private void fail(final String reason) {
        latchFault(reason);
        Logger.fault(Logger.CoreComponent.ReplayerStreamReceiver, Logger.CoreEventCode.QueueGap, actions.memberId(),
                     "FATAL: %s — this node's recording does not match the positions this client holds", reason);
    }

    /** Stops recovering, for the receiver to raise {@code reason} from its duty cycle. */
    private void latchFault(final String reason) {
        fault = reason;
        awaitingReplay = false;
        replaySessionId = -1;
        actions.closeReplay();
    }

    /** An attached (or expected) replay stopped delivering — see the watchdog in {@link #doTimers}. */
    private void onReplayStalled() {
        Logger.log(Logger.CoreComponent.ReplayerStreamReceiver, Logger.Severity.Warn, Logger.CoreEventCode.QueueGap,
                   actions.memberId(),
                   "replay session %d made no progress for %dms at position %d of catchUpPosition %d — "
                       + "re-requesting it",
                   replaySessionId, REPLAY_STALL_TIMEOUT_MS, lastReplayPosition, catchUpPosition);
        reRequestCurrent();
    }

    /** The replay reached its bound, or its image closed there. Closing the image frees the Replayer's slot. */
    private void onReplayReachedBound() {
        actions.closeReplay();
        replaySessionId = -1;
        if (replayGapLogged) {
            replayGapLogged = false; // the replay skipped a hole, so it did not reach the tip: resume from before it
            deferResume();
            return;
        }
        if (reachedTip()) {
            notifyCaughtUp();
        }
    }

    /** Everything past the contiguity check; also the path a drained retained frame takes. */
    private void dispatchFrame(final DirectBuffer buffer, final int offset, final int length,
                               final long clusterSeqNo, final long framePosition, final long receiveNs,
                               final boolean fromReplay) {
        noProgressSinceMs = 0;
        if (recoveryStallReported) {
            recoveryStallReported = false;
            actions.recoveryStalled(false);
        }
        event.wrap(buffer, offset, length);

        lastClusterSeqNo = clusterSeqNo;
        lastGroupSeqNo = event.groupSeqNo();
        replayGapLogged = false;
        historyHole = false;
        lastFramePosition = framePosition;
        if (!fromReplay && !caughtUp && !retainOverflowed) {
            notifyCaughtUp();
        }
        if (event.isSystem() && event.systemEventType() == LEADERSHIP_CHANGED) {
            leadershipChanged.wrap(buffer, event.payloadOffset(), LeadershipChangedDecoder.BLOCK_LENGTH,
                                   LeadershipChangedDecoder.SCHEMA_VERSION);
            currentLeaderMemberId = leadershipChanged.newLeaderMemberId();
            if (onLeadershipChanged != null) {
                onLeadershipChanged.onLeadershipChanged(currentLeaderMemberId, leadershipChanged.leadershipTermId(),
                                                        clusterSeqNo);
                return;
            }
        }
        event.set(receiveNs, framePosition);
        onSequenced.onSequenced(event);
    }

    /**
     * Keeps a live queue frame from beyond the current hole; one not kept is gone. Bounded and lossy past the
     * bound (overflow falls back to a resume). A plain FIFO: one image delivers clusterSeqNo in order, so
     * only an exact redelivery needs checking.
     */
    private void retainFrame(final long clusterSeqNo, final long groupSeqNo, final DirectBuffer buffer,
                             final int offset, final int length, final long framePosition, final long receiveNs) {
        final int recordSize = RetainBlock.RECORD_HEADER_LENGTH + length;
        if (retainFrameCount >= MAX_RETAINED_FRAMES || (retainBytes + length) > MAX_RETAINED_BYTES
            || recordSize > RetainBlock.SIZE) {
            retainOverflowed = true;
            if (!retainOverflowLogged) {
                retainOverflowLogged = true;
                Logger.log(Logger.CoreComponent.ReplayerStreamReceiver, Logger.Severity.Warn,
                           Logger.CoreEventCode.QueueGap, actions.memberId(),
                           "retained-frame buffer full at clusterSeqNo=%d (%d frames, %d bytes) — dropping "
                               + "ahead-of-hole frames; recovery resumes at the last dispatched frame",
                           clusterSeqNo, retainFrameCount, retainBytes);
            }
            return;
        }
        if (retainFrameCount > 0 && clusterSeqNo <= retainTailClusterSeqNo) {
            return; // already retained (the queue redelivered it) — keep the first copy
        }
        if (retained.isEmpty() || retained.peekLast().used + recordSize > RetainBlock.SIZE) {
            retained.addLast(acquireBlock());
        }
        final RetainBlock tail = retained.peekLast();
        tail.buffer.putLong(tail.used, groupSeqNo);
        tail.buffer.putLong(tail.used + Long.BYTES, clusterSeqNo);
        tail.buffer.putLong(tail.used + 2 * Long.BYTES, framePosition);
        tail.buffer.putLong(tail.used + 3 * Long.BYTES, receiveNs);
        tail.buffer.putInt(tail.used + 4 * Long.BYTES, length);
        tail.buffer.putBytes(tail.used + RetainBlock.RECORD_HEADER_LENGTH, buffer, offset, length);
        tail.used += recordSize;
        ++retainFrameCount;
        retainBytes += length;
        retainTailClusterSeqNo = clusterSeqNo;
    }

    /** Dispatches every retained frame now contiguous, dropping any the replay covered, and recycles blocks. */
    private void drainRetained() {
        // Exits when the FIFO runs dry, or on a hole below the oldest retained frame.
        RetainBlock front = frontRetained();
        while (front != null && front.buffer.getLong(retainReadOffset) <= lastGroupSeqNo + 1) {
            final long clusterSeqNo = front.buffer.getLong(retainReadOffset + Long.BYTES);
            final long position = front.buffer.getLong(retainReadOffset + 2 * Long.BYTES);
            final long receiveNs = front.buffer.getLong(retainReadOffset + 3 * Long.BYTES);
            final int length = front.buffer.getInt(retainReadOffset + 4 * Long.BYTES);
            final int payloadOffset = retainReadOffset + RetainBlock.RECORD_HEADER_LENGTH;
            retainReadOffset += RetainBlock.RECORD_HEADER_LENGTH + length;
            --retainFrameCount;
            retainBytes -= length;
            if (clusterSeqNo > lastClusterSeqNo) { // otherwise the replay already covered it
                dispatchFrame(front.buffer, payloadOffset, length, clusterSeqNo, position, receiveNs, false);
            }
            front = frontRetained();
        }
    }

    /** Block holding the oldest retained record, recycling any fully-read blocks first. Null when none. */
    private RetainBlock frontRetained() {
        RetainBlock front = retained.peekFirst();
        while (front != null && retainReadOffset >= front.used) {
            retained.pollFirst();
            releaseBlock(front);
            retainReadOffset = 0;
            front = retained.peekFirst();
        }
        return front;
    }

    /**
     * The replay side says we are at the tip. Whether we are is the retained FIFO's call: a retained frame
     * may sit behind a hole the replay never reached, or an overflow dropped frames. Either way this resumes
     * at the last dispatched frame now rather than waiting for a later queue frame to rediscover the hole.
     * @return true only once nothing is left waiting and no overflow is latched
     */
    private boolean reachedTip() {
        drainRetained();
        if (retained.isEmpty() && !retainOverflowed) {
            return true;
        }
        endOverflowEpisode();
        requestResume();
        return false;
    }

    /**
     * Ends an overflow episode where the covering resume is requested, not in {@link #drainRetained}, where
     * the dispatch that cleared it would declare us caught up over dropped frames.
     */
    private void endOverflowEpisode() {
        retainOverflowed = false;
        retainOverflowLogged = false;
    }

    private void notifyCaughtUp() {
        if (caughtUp || queueLost) {
            return; // idempotent — reached from the replay-tip, no-replay, and first-live-frame paths
        }
        caughtUp = true;
        if (onCaughtUp != null) {
            onCaughtUp.onCaughtUp();
        }
    }

    private RetainBlock acquireBlock() {
        if (retainPool.isEmpty()) {
            return new RetainBlock();
        }
        final RetainBlock block = retainPool.remove(retainPool.size() - 1);
        block.used = 0;
        return block;
    }

    private void releaseBlock(final RetainBlock block) {
        retainPool.add(block);
    }

    /** Fixed-size block of the retained FIFO; a record never spans two blocks, and the largest frame fits one. */
    private static final class RetainBlock {
        static final int SIZE = 16 * 1024;

        /** groupSeqNo, clusterSeqNo, position, receiveNs, length — the per-record framing within a block. */
        static final int RECORD_HEADER_LENGTH = 4 * Long.BYTES + Integer.BYTES;

        final UnsafeBuffer buffer = new UnsafeBuffer(new byte[SIZE]);
        int used;
    }
}
