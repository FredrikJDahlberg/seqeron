package org.limitless.seqeron.sequencer.client;

import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.limitless.seqeron.protocol.FrameLayer;
import org.limitless.seqeron.protocol.SystemFrame;
import org.limitless.seqeron.replayer.client.SequencedEvent;
import org.limitless.seqeron.sbe.frame.MessageHeaderDecoder;
import org.limitless.seqeron.sbe.frame.SessionClosedDecoder;
import org.limitless.seqeron.sbe.frame.UnsequencedHeaderDecoder;
import org.limitless.seqeron.sbe.frame.UnsequencedSystemDecoder;

/**
 * A producer's ingress frames that its own queue has not yet shown, which of them a leader change or a closed
 * session lost, and what becomes of those: their resend ahead of anything new, or their drop.
 *
 * <p><b>Why a count is enough.</b> A leader drops ingress stamped with any term but its own, and every
 * election discards the ingress the old leader had not read. So a frame stamped term T is either on the queue
 * before the first {@code LeadershipChanged} with a term above T, or lost, and the lost ones are the newest
 * frames stamped T. Once that boundary has passed, every frame still pending with a term below it is
 * {@link #missing()}. The same holds when the same member wins the new term.
 *
 * <p><b>A closed session is a boundary too.</b> The cluster appends nothing from a session once it begins to
 * close it, and its close is in the log after everything it did append, so a frame not on the queue before that
 * session's {@code SessionClosed} never will be: it is missing too. A session whose open never committed has no
 * close, but was lost to an election, which the term bounds. Until one of the two shows, a frame on a session
 * the sender no longer submits on is unsettled, and holds.
 *
 * <p><b>Resent in order, never twice.</b> A committed frame is never missing, so nothing is duplicated. An
 * {@code ApplicationStarted} still pending at a {@code LeadershipChanged}, or missing, is dropped instead: it names
 * the term it was sent in, which the next leader refuses (S-10), and the producer sends a new one. From a newer term's
 * first sign — the sender's
 * {@code NewLeader} or the queue's {@code LeadershipChanged}, whichever comes first — until every older frame is seen
 * or resent, {@link #isHolding()}: send nothing new, and give this to the sender with {@code setIngressHold}, so that
 * it holds from the {@code NewLeader} and nothing new lands ahead of the resend. It holds the same way while the oldest
 * frame is lost with its session, or unsettled. {@link #resendMissing} does the resend, never onto a session the queue
 * has shown closed. Given to an {@code IngressPublisher}, this is tracked and gated on without the producer handling a
 * frame.
 *
 * <p><b>Or dropped.</b> A producer that derives what it sends from the log, as a replica of an {@code Application} does,
 * calls {@link #dropMissing} instead: whoever leads next works out from the log what is still to be sent, so a resend
 * could only duplicate it. Only a missing frame is dropped. One sent in the new term may still arrive, and is waited for.
 *
 * <p><b>Own frames are matched by session, not {@code sourceId}</b>: a gateway pair shares its
 * {@code sourceId}, and cluster session ids are never reused. Each frame records the session it went out
 * on, so a replacement session still matches its earlier frames. An own frame must equal the oldest pending
 * copy; anything else latches {@link #isFaulted()}, because the order the count relies on no longer holds —
 * most often the sequencer rejected a frame (S-7), so check §9.2 before sending. Tracking into a full ring latches it
 * too: an untracked send breaks the count.
 *
 * <p>Limits: it lasts only as long as the process, so a promoted standby starts with nothing pending; it
 * needs the producer to follow its own queue, and to call {@link #resendMissing} or {@link #dropMissing} every duty
 * cycle, which is how it learns the sender's session; loss with neither a leader change nor a session close (an ingress image
 * that drops and rejoins within the session timeout) has no boundary and is not detected here: {@link #settled()}
 * lets the producer time it, and close its session to make one, as the façades do. The C# twin is
 * {@code Sequencer/Client/PendingSends.cs}; keep the two in step.
 */
public final class PendingSends implements IngressTracker {
    private static final int NO_TERM = -1;
    private static final long NO_SESSION = -1;

    private final int capacity;
    private int maxBodyLength;
    private int slotLength;
    private UnsafeBuffer frames;
    private final int[] lengths;
    private final long[] sessionIds;
    private final long[] termIds;
    /** Whether the frame's session closed on the queue before the frame appeared there. */
    private final boolean[] lost;
    private final MessageHeaderDecoder messageHeader = new MessageHeaderDecoder();
    private final UnsequencedHeaderDecoder frameHeader = new UnsequencedHeaderDecoder();
    private final SessionClosedDecoder sessionClosed = new SessionClosedDecoder();
    private final UnsafeBuffer resendView = new UnsafeBuffer(0, 0);
    private int head;
    private int size;
    private long closedTermId = NO_TERM;
    private long newLeaderTermId = NO_TERM;
    /** The session the sender submits on, as of the last track or resend. */
    private long liveSessionId = NO_SESSION;
    /** The last own session the queue showed closed. */
    private long closedSessionId = NO_SESSION;
    private boolean faulted;
    private long settled;

    /**
     * A tracker holding nothing, for one producer's own sends.
     *
     * @param capacity frames that may be pending at once; each holds one {@code MAX_INGRESS_LENGTH} copy
     */
    public PendingSends(final int capacity) {
        this(capacity, FrameLayer.MAX_PAYLOAD_LENGTH);
    }

    /**
     * The same for frames of at most {@code maxBodyLength}.
     *
     * @param capacity      frames that may be pending at once
     * @param maxBodyLength the longest payload or system event body a frame carries, which sizes each copy
     */
    public PendingSends(final int capacity, final int maxBodyLength) {
        this.capacity = capacity;
        setMaxBodyLength(maxBodyLength);
        lengths = new int[capacity];
        sessionIds = new long[capacity];
        termIds = new long[capacity];
        lost = new boolean[capacity];
    }

    /** Sizes the copies for frames of at most {@code maxBodyLength}; only while nothing is pending. */
    public void setMaxBodyLength(final int maxBodyLength) {
        if (size > 0) {
            throw new IllegalStateException(size + " frames are pending");
        }
        this.maxBodyLength = maxBodyLength;
        slotLength = BitUtil.align(FrameLayer.MIN_INGRESS_LENGTH + maxBodyLength, Long.BYTES);
        frames = new UnsafeBuffer(new byte[capacity * slotLength]);
    }

    @Override
    public int maxBodyLength() {
        return maxBodyLength;
    }

    /** Check before sending: a frame that cannot be tracked must not be sent. */
    @Override
    public boolean isFull() {
        return size == capacity;
    }

    /**
     * A frame the sender placed, read straight after its {@code send} returned true.
     * @param clusterSessionId the sender's {@code clusterSessionId()}
     * @param leadershipTermId the sender's {@code leadershipTermId()}
     */
    @Override
    public void track(final DirectBuffer frame, final int length, final long clusterSessionId,
                      final long leadershipTermId) {
        if (isFull()) {
            faulted = true;
            return;
        }
        final int slot = slot(size);
        frames.putBytes(slot * slotLength, frame, 0, length);
        lengths[slot] = length;
        sessionIds[slot] = clusterSessionId;
        termIds[slot] = leadershipTermId;
        lost[slot] = clusterSessionId == closedSessionId;
        liveSessionId = clusterSessionId;
        size++;
    }

    /**
     * From the stream client's leadership callback: closes the count on every earlier term, and drops every
     * {@code ApplicationStarted} still pending, which names an earlier term and so will never be on the queue.
     */
    public void onLeadershipChanged(final long leadershipTermId) {
        closedTermId = Math.max(closedTermId, leadershipTermId);
        for (int i = size - 1; i >= 0; i--) {
            if (isApplicationStarted(slot(i))) {
                removeAt(i);
            }
        }
    }

    /** From the sender, which calls it on every {@code NewLeader}. */
    @Override
    public void onNewLeader(final long leadershipTermId) {
        newLeaderTermId = Math.max(newLeaderTermId, leadershipTermId);
    }

    /** Send nothing new while this holds: an older term's or session's frames are still unsettled or unresent. */
    @Override
    public boolean isHolding() {
        return size > 0 && (termIds[head] < Math.max(newLeaderTermId, closedTermId) || lost[head] ||
                            sessionIds[head] != liveSessionId);
    }

    /**
     * Resends the missing frames oldest first, each going back to the end of the ring as pending under the
     * term and session it now carries. Stops at the first send that fails, so a later call picks up where this
     * left off. Call it every duty cycle: it is also where this learns which session the sender holds.
     * @return how many were resent
     */
    public int resendMissing(final IngressSender sender) {
        if (!followsBoundary(sender)) {
            return 0; // the leader would drop them again
        }
        int resent = 0;
        while (size > 0 && isMissing(head)) {
            if (isApplicationStarted(head)) {
                dropHead();
                continue;
            }
            resendView.wrap(frames, head * slotLength, lengths[head]);
            if (!sender.send(resendView, lengths[head])) {
                break;
            }
            moveHeadToTail(sender.clusterSessionId(), sender.leadershipTermId());
            resent++;
        }
        return resent;
    }

    /**
     * Forgets the missing frames, for a producer whose state says what is still to be sent. Call it every duty cycle in
     * place of {@link #resendMissing}; like it, it waits until the sender has the new term or session, so ingress holds
     * until then.
     * @return how many were dropped, an {@code ApplicationStarted} not counted
     */
    public int dropMissing(final IngressSender sender) {
        if (!followsBoundary(sender)) {
            return 0;
        }
        int dropped = 0;
        while (size > 0 && isMissing(head)) {
            dropped += isApplicationStarted(head) ? 0 : 1;
            dropHead();
        }
        return dropped;
    }

    /** Every frame off the queue, in order. Only this producer's own frames and sessions change anything. */
    public void onSequenced(final SequencedEvent event) {
        if (event.isSystem() && event.systemEventType() == SystemFrame.SESSION_CLOSED) {
            sessionClosed.wrap(event.buffer(), event.payloadOffset(), SessionClosedDecoder.BLOCK_LENGTH,
                               SessionClosedDecoder.SCHEMA_VERSION);
            onSessionClosed(sessionClosed.clusterSessionId());
            return;
        }
        final int index = missing();
        if (index == size) {
            return;
        }
        final int slot = slot(index);
        if (event.sourceSessionId() != sessionIds[slot]) {
            return;
        }
        if (!matches(slot, event)) {
            faulted = true;
            return;
        }
        remove(index);
    }

    /**
     * Forgets every pending frame, for a producer that knows none of them will be sequenced. Any that are still
     * arrive and match nothing.
     *
     * @return how many were dropped
     */
    public int discardUnconfirmed() {
        final int dropped = size;
        head = 0;
        size = 0;
        return dropped;
    }

    /** Pending frames a leader change or a closed session has lost, oldest first at the front. */
    public int missing() {
        int count = 0;
        while (count < size && isMissing(slot(count))) {
            count++;
        }
        return count;
    }

    /** Whether the queue has shown {@code clusterSessionId}, the sender's own, closed. */
    public boolean isClosed(final long clusterSessionId) {
        return clusterSessionId != NO_SESSION && clusterSessionId == closedSessionId;
    }

    /** Frames tracked and not yet seen on the queue, missing ones included. */
    public int size() {
        return size;
    }

    /**
     * How many frames have been seen on the queue, resent or dropped, ever: it moves whenever the pending frames make progress,
     * and stands still while the oldest waits.
     */
    public long settled() {
        return settled;
    }

    /** Latched: the count can no longer be trusted, so fence the producer. */
    public boolean isFaulted() {
        return faulted;
    }

    /** Whether the sender has the {@code NewLeader}, or the replacement session, that what is missing waits for. */
    private boolean followsBoundary(final IngressSender sender) {
        liveSessionId = sender.clusterSessionId();
        return sender.leadershipTermId() >= closedTermId && liveSessionId != closedSessionId;
    }

    private void dropHead() {
        head = slot(1);
        size--;
        settled++;
    }

    private int slot(final int index) {
        return (head + index) % capacity;
    }

    private boolean isMissing(final int slot) {
        return termIds[slot] < closedTermId || lost[slot];
    }

    /** Every pending frame on that session is lost; one tracked on it later is lost already. */
    private void onSessionClosed(final long clusterSessionId) {
        boolean own = clusterSessionId == liveSessionId;
        for (int i = 0; i < size; i++) {
            final int slot = slot(i);
            if (sessionIds[slot] == clusterSessionId) {
                lost[slot] = true;
                own = true;
            }
        }
        if (own) {
            closedSessionId = clusterSessionId;
        }
    }

    private boolean isApplicationStarted(final int slot) {
        final int base = slot * slotLength;
        return messageHeader.wrap(frames, base).templateId() == UnsequencedSystemDecoder.TEMPLATE_ID &&
            frameHeader.wrap(frames, base + MessageHeaderDecoder.ENCODED_LENGTH).payloadId() ==
            SystemFrame.APPLICATION_STARTED;
    }

    /** The two families' headers share their layout (F-3), so one decoder reads either one's id at offset 16. */
    private boolean matches(final int slot, final SequencedEvent event) {
        final int base = slot * slotLength;
        final boolean system = messageHeader.wrap(frames, base).templateId() == UnsequencedSystemDecoder.TEMPLATE_ID;
        final int id = frameHeader.wrap(frames, base + MessageHeaderDecoder.ENCODED_LENGTH).payloadId();
        final int bodyLength = lengths[slot] - FrameLayer.MIN_INGRESS_LENGTH;
        if (event.isSystem() != system || (system ? event.systemEventType() : event.payloadId()) != id ||
            event.payloadLength() != bodyLength) {
            return false;
        }
        final DirectBuffer body = event.buffer();
        final int bodyBase = base + FrameLayer.MIN_INGRESS_LENGTH;
        int i = 0;
        for (; i + Long.BYTES <= bodyLength; i += Long.BYTES) { // on every own frame, so eight bytes at a time
            if (frames.getLong(bodyBase + i) != body.getLong(event.payloadOffset() + i)) {
                return false;
            }
        }
        for (; i < bodyLength; i++) {
            if (frames.getByte(bodyBase + i) != body.getByte(event.payloadOffset() + i)) {
                return false;
            }
        }
        return true;
    }

    private void moveHeadToTail(final long clusterSessionId, final long leadershipTermId) {
        final int from = head;
        final int to = slot(size);
        if (to != from) {
            frames.putBytes(to * slotLength, frames, from * slotLength, lengths[from]);
            lengths[to] = lengths[from];
        }
        sessionIds[to] = clusterSessionId;
        termIds[to] = leadershipTermId;
        lost[to] = false;
        head = slot(1);
        settled++;
    }

    /** Drops the entry at {@code index}, keeping the order of the rest. */
    private void removeAt(final int index) {
        for (int i = index; i < size - 1; i++) {
            final int to = slot(i);
            final int from = slot(i + 1);
            frames.putBytes(to * slotLength, frames, from * slotLength, lengths[from]);
            lengths[to] = lengths[from];
            sessionIds[to] = sessionIds[from];
            termIds[to] = termIds[from];
            lost[to] = lost[from];
        }
        size--;
        settled++;
    }

    /** Drops the entry at {@code index}, moving the missing ones ahead of it up one slot to keep them in order. */
    private void remove(final int index) {
        for (int i = index; i > 0; i--) {
            final int to = slot(i);
            final int from = slot(i - 1);
            frames.putBytes(to * slotLength, frames, from * slotLength, lengths[from]);
            lengths[to] = lengths[from];
            sessionIds[to] = sessionIds[from];
            termIds[to] = termIds[from];
            lost[to] = lost[from];
        }
        head = slot(1);
        size--;
        settled++;
    }
}
