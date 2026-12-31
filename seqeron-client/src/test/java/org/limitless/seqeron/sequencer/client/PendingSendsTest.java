package org.limitless.seqeron.sequencer.client;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.limitless.seqeron.protocol.FrameLayer;
import org.limitless.seqeron.protocol.SystemFrame;
import org.limitless.seqeron.replayer.client.SequencedEvents;
import org.limitless.seqeron.sbe.frame.ApplicationStartedEncoder;
import org.limitless.seqeron.sequencer.client.IngressSender;

/**
 * Unit tests for counting a producer's own frames back off its queue. Frames are real ingress frames; each
 * payload is one int, so a test names a frame by its number. Case for case with {@code PendingSendsTest.cpp}.
 */
class PendingSendsTest {
    private static final int CAPACITY = 4;
    private static final long OWN = 4242;
    private static final long SIBLING = 4343;
    private static final int PAYLOAD_ID = 6;

    /** Takes resends as the cluster's new leader would, recording each frame's number, until told to refuse. */
    private static final class FakeSender implements IngressSender {
        private final List<Integer> sent = new ArrayList<>();
        private long session = OWN;
        private long term;
        private int acceptsLeft = Integer.MAX_VALUE;

        FakeSender(final long term) {
            this.term = term;
        }

        @Override
        public boolean send(final DirectBuffer frame, final int length) {
            if (acceptsLeft == 0) {
                return false;
            }
            acceptsLeft--;
            sent.add(frame.getInt(FrameLayer.MIN_INGRESS_LENGTH));
            return true;
        }

        @Override
        public long clusterSessionId() {
            return session;
        }

        @Override
        public long leadershipTermId() {
            return term;
        }
    }

    private final PendingSends pending = new PendingSends(CAPACITY);
    private final SystemFrame envelope = new SystemFrame();
    private final ExpandableArrayBuffer frame = new ExpandableArrayBuffer(FrameLayer.MAX_INGRESS_LENGTH);
    private final UnsafeBuffer body = new UnsafeBuffer(new byte[Integer.BYTES]);

    /** Tracks application frame {@code n} as placed on {@code session}, stamped {@code term}. */
    private void send(final long session, final long term, final int n) {
        body.putInt(0, n);
        pending.track(frame, envelope.wrapPayload(frame, 1, 2, session, PAYLOAD_ID, 1, body, Integer.BYTES), session,
                      term);
    }

    private void sendSystem(final long session, final long term, final int eventType, final int n) {
        body.putInt(0, n);
        pending.track(frame, envelope.wrap(frame, 1, 2, session, eventType, body, Integer.BYTES), session, term);
    }

    /** Application frame {@code n} arriving on the queue from {@code session}. */
    private void arrive(final long session, final int n) {
        arrive(session, false, PAYLOAD_ID, n);
    }

    private void arrive(final long session, final boolean system, final int id, final int n) {
        body.putInt(0, n);
        pending.onSequenced(SequencedEvents.of(session, system, id, body, 0, Integer.BYTES));
    }

    private void sessionClosed(final long session) {
        pending.onSequenced(SequencedEvents.sessionClosed(session));
    }

    @Test
    @DisplayName("every frame seen on its own queue leaves nothing pending")
    void everyFrameSeenLeavesNothingPending() {
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        assertEquals(2, pending.size());
        arrive(OWN, 1);
        arrive(OWN, 2);
        assertEquals(0, pending.size());
        assertEquals(0, pending.missing());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("copies sized to the longest body stay whole beside each other, and are resent as they were sent")
    void copiesAtTheLimitDoNotOverlap() {
        final int limit = 33; // the slot rounds up to 64 bytes
        final PendingSends sized = new PendingSends(3, limit);
        final IngressPublisher publisher = new IngressPublisher(sized);
        final List<byte[]> sent = new ArrayList<>();
        final long[] term = { 1 };
        final IngressSender recorder = new IngressSender() {
            @Override
            public boolean send(final DirectBuffer sentFrame, final int length) {
                final byte[] copy = new byte[length - FrameLayer.MIN_INGRESS_LENGTH];
                sentFrame.getBytes(FrameLayer.MIN_INGRESS_LENGTH, copy);
                sent.add(copy);
                return true;
            }

            @Override
            public long clusterSessionId() {
                return OWN;
            }

            @Override
            public long leadershipTermId() {
                return term[0];
            }
        };
        for (int n = 1; n <= 3; n++) {
            final byte[] bytes = new byte[limit];
            Arrays.fill(bytes, (byte)n);
            publisher.publishPayload(recorder, 1, 2, PAYLOAD_ID, 1, new UnsafeBuffer(bytes), limit);
        }

        term[0] = 2;
        sized.onLeadershipChanged(2);
        assertEquals(3, sized.resendMissing(recorder));
        for (int n = 0; n < 3; n++) {
            assertArrayEquals(sent.get(n), sent.get(3 + n), "frame " + (n + 1));
        }
    }

    @Test
    @DisplayName("the limit cannot change while a frame is pending")
    void limitIsFixedWhileAFrameIsPending() {
        send(OWN, 1, 1);
        assertThrows(IllegalStateException.class, () -> pending.setMaxBodyLength(64));
        arrive(OWN, 1);
        pending.setMaxBodyLength(64);
        assertEquals(64, pending.maxBodyLength());
    }

    @Test
    @DisplayName("a leader change after every frame came back loses nothing")
    void leaderChangeAfterEveryFrameLosesNothing() {
        send(OWN, 1, 1);
        arrive(OWN, 1);
        pending.onLeadershipChanged(2);
        assertEquals(0, pending.missing());
        assertEquals(0, pending.size());
    }

    @Test
    @DisplayName("frames not seen before a later term's LeadershipChanged are missing")
    void framesNotSeenBeforeALaterTermAreMissing() {
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        send(OWN, 1, 3);
        arrive(OWN, 1);
        assertEquals(0, pending.missing(), "still pending until a later term closes the count");
        pending.onLeadershipChanged(2);
        assertEquals(2, pending.missing());
        assertEquals(2, pending.size());
    }

    @Test
    @DisplayName("the LeadershipChanged that opens a frame's own term does not count it missing")
    void ownTermsLeadershipChangedDoesNotCountIt() {
        // A queue still replaying history reaches term 1's opening frame after frames stamped 1 went out.
        send(OWN, 1, 1);
        pending.onLeadershipChanged(1);
        assertEquals(0, pending.missing());
        arrive(OWN, 1);
        assertEquals(0, pending.size());
    }

    @Test
    @DisplayName("a frame stamped with a term the queue has already closed is missing at once")
    void staleTermFrameIsMissingAtOnce() {
        // The queue showed the new term before egress brought the NewLeader, so the leader dropped this frame.
        pending.onLeadershipChanged(2);
        send(OWN, 1, 1);
        assertEquals(1, pending.missing());
    }

    @Test
    @DisplayName("a replaced session's lost frames stay missing while the new session's come back")
    void replacedSessionsLostFramesStayMissing() {
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        pending.onLeadershipChanged(2);
        send(OWN + 1, 2, 3);
        send(OWN + 1, 2, 4);
        arrive(OWN + 1, 3);
        arrive(OWN + 1, 4);
        assertEquals(2, pending.missing());
        assertEquals(2, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("the sibling's frames under the same sourceId are ignored")
    void siblingFramesAreIgnored() {
        send(OWN, 1, 1);
        arrive(SIBLING, 1);
        arrive(SIBLING, 7);
        assertEquals(1, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("an own frame that differs from the oldest pending copy latches the fault")
    void ownFrameDifferingFromOldestCopyLatchesFault() {
        // The sequencer rejected frame 1 (S-7), so frame 2 is the next own frame on the queue.
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        arrive(OWN, 2);
        assertTrue(pending.isFaulted());
    }

    @Test
    @DisplayName("a body of any length matches its own copy, and one that differs in any single byte does not")
    void bodiesAreComparedInFull() {
        for (int length = 0; length <= 2 * Long.BYTES + 1; length++) {
            for (int differing = -1; differing < length; differing++) {
                final PendingSends sends = new PendingSends(CAPACITY);
                final UnsafeBuffer bytes = new UnsafeBuffer(new byte[length]);
                sends.track(frame, envelope.wrapPayload(frame, 1, 2, OWN, PAYLOAD_ID, 1, bytes, length), OWN, 1);
                if (differing >= 0) {
                    bytes.putByte(differing, (byte)1);
                }
                sends.onSequenced(SequencedEvents.of(OWN, false, PAYLOAD_ID, bytes, 0, length));
                assertEquals(differing >= 0, sends.isFaulted(), "length " + length + ", byte " + differing);
            }
        }
    }

    @Test
    @DisplayName("an own system frame comes back like an application one")
    void ownSystemFrameComesBack() {
        sendSystem(OWN, 1, SystemFrame.CONNECTION_CLOSED, 1);
        arrive(OWN, true, SystemFrame.CONNECTION_CLOSED, 1);
        assertEquals(0, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("an application frame never matches a system one with the same id")
    void applicationFrameNeverMatchesSystemOne() {
        sendSystem(OWN, 1, SystemFrame.CONNECTION_CLOSED, 1);
        arrive(OWN, false, SystemFrame.CONNECTION_CLOSED, 1);
        assertTrue(pending.isFaulted());
    }

    @Test
    @DisplayName("tracking into a full ring latches the fault")
    void trackingIntoAFullRingLatchesFault() {
        for (int n = 0; n < CAPACITY; n++) {
            send(OWN, 1, n);
        }
        assertTrue(pending.isFull());
        assertFalse(pending.isFaulted());
        send(OWN, 1, CAPACITY);
        assertTrue(pending.isFaulted());
        assertEquals(CAPACITY, pending.size());
    }

    @Test
    @DisplayName("a new leader holds new sends until the older frames are seen")
    void newLeaderHoldsUntilOlderFramesAreSeen() {
        send(OWN, 1, 1);
        pending.onNewLeader(2);
        assertTrue(pending.isHolding());
        arrive(OWN, 1);
        assertFalse(pending.isHolding());
    }

    @Test
    @DisplayName("a new term with nothing pending holds nothing")
    void newTermWithNothingPendingHoldsNothing() {
        pending.onNewLeader(2);
        pending.onLeadershipChanged(2);
        assertFalse(pending.isHolding());
    }

    @Test
    @DisplayName("the queue's LeadershipChanged holds before the NewLeader comes, and nothing is resent until it does")
    void queuesLeadershipChangedHoldsBeforeNewLeader() {
        final FakeSender sender = new FakeSender(1);
        send(OWN, 1, 1);
        pending.onLeadershipChanged(2);
        assertTrue(pending.isHolding());
        assertEquals(0, pending.resendMissing(sender));
        assertEquals(List.of(), sender.sent);
    }

    @Test
    @DisplayName("the missing frames are resent oldest first, and that releases the hold")
    void missingFramesAreResentOldestFirst() {
        final FakeSender sender = new FakeSender(2);
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        send(OWN, 1, 3);
        arrive(OWN, 1);
        pending.onNewLeader(2);
        pending.onLeadershipChanged(2);
        assertEquals(2, pending.resendMissing(sender));
        assertEquals(List.of(2, 3), sender.sent);
        assertEquals(0, pending.missing());
        assertFalse(pending.isHolding());
        arrive(OWN, 2);
        arrive(OWN, 3);
        assertEquals(0, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("a resend cut short keeps holding, and the rest follow in order")
    void resendCutShortKeepsHolding() {
        final FakeSender sender = new FakeSender(2);
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        send(OWN, 1, 3);
        pending.onNewLeader(2);
        pending.onLeadershipChanged(2);
        sender.acceptsLeft = 1;
        assertEquals(1, pending.resendMissing(sender));
        assertTrue(pending.isHolding());
        assertEquals(2, pending.missing());
        sender.acceptsLeft = Integer.MAX_VALUE;
        assertEquals(2, pending.resendMissing(sender));
        assertEquals(List.of(1, 2, 3), sender.sent);
        assertFalse(pending.isHolding());
        arrive(OWN, 1);
        arrive(OWN, 2);
        arrive(OWN, 3);
        assertEquals(0, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("a frame resent on a replaced session is matched on the new one")
    void resentFrameMatchesOnTheNewSession() {
        final FakeSender sender = new FakeSender(2);
        sender.session = OWN + 1;
        send(OWN, 1, 1);
        pending.onNewLeader(2);
        pending.onLeadershipChanged(2);
        pending.resendMissing(sender);
        arrive(OWN, 1);
        assertEquals(1, pending.size());
        arrive(OWN + 1, 1);
        assertEquals(0, pending.size());
    }

    @Test
    @DisplayName("a resent frame lost again is resent again")
    void resentFrameLostAgainIsResentAgain() {
        final FakeSender sender = new FakeSender(2);
        send(OWN, 1, 1);
        pending.onNewLeader(2);
        pending.onLeadershipChanged(2);
        pending.resendMissing(sender);
        pending.onNewLeader(3);
        pending.onLeadershipChanged(3);
        assertTrue(pending.isHolding());
        assertEquals(1, pending.missing());
        sender.term = 3;
        assertEquals(1, pending.resendMissing(sender));
        assertEquals(List.of(1, 1), sender.sent);
        arrive(OWN, 1);
        assertEquals(0, pending.size());
    }

    @Test
    @DisplayName("a full ring resends in place, in order")
    void fullRingResendsInPlace() {
        final FakeSender sender = new FakeSender(2);
        for (int n = 0; n < CAPACITY; n++) {
            send(OWN, 1, n);
        }
        pending.onNewLeader(2);
        pending.onLeadershipChanged(2);
        assertEquals(CAPACITY, pending.resendMissing(sender));
        assertEquals(List.of(0, 1, 2, 3), sender.sent);
        for (int n = 0; n < CAPACITY; n++) {
            arrive(OWN, n);
        }
        assertEquals(0, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("frames not seen before their session's SessionClosed are missing, and hold")
    void framesNotSeenBeforeTheirSessionClosedAreMissing() {
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        send(OWN, 1, 3);
        arrive(OWN, 1);
        sessionClosed(OWN);
        assertEquals(2, pending.missing());
        assertTrue(pending.isHolding());
        assertTrue(pending.isClosed(OWN));
    }

    @Test
    @DisplayName("another session's SessionClosed changes nothing")
    void anotherSessionsCloseChangesNothing() {
        send(OWN, 1, 1);
        sessionClosed(SIBLING);
        assertEquals(0, pending.missing());
        assertFalse(pending.isHolding());
        assertFalse(pending.isClosed(SIBLING));
    }

    @Test
    @DisplayName("frames on a replaced session hold until its SessionClosed, then the lost ones are resent")
    void replacedSessionsFramesHoldUntilItsClose() {
        final FakeSender sender = new FakeSender(1);
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        sender.session = OWN + 1;
        assertEquals(0, pending.resendMissing(sender), "nothing is known lost yet");
        assertTrue(pending.isHolding(), "but the old session's frames are unsettled");
        arrive(OWN, 1);
        assertTrue(pending.isHolding());
        sessionClosed(OWN);
        assertEquals(1, pending.missing());
        assertEquals(1, pending.resendMissing(sender));
        assertEquals(List.of(2), sender.sent);
        assertFalse(pending.isHolding());
        arrive(OWN + 1, 2);
        assertEquals(0, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("nothing is resent onto a session the queue has shown closed")
    void nothingIsResentOntoAClosedSession() {
        final FakeSender sender = new FakeSender(1);
        send(OWN, 1, 1);
        sessionClosed(OWN);
        assertEquals(0, pending.resendMissing(sender));
        assertTrue(sender.sent.isEmpty());
        sender.session = OWN + 1;
        assertFalse(pending.isClosed(OWN + 1));
        assertEquals(1, pending.resendMissing(sender));
        assertEquals(List.of(1), sender.sent);
    }

    @Test
    @DisplayName("a frame tracked on a session the queue has shown closed is missing at once")
    void frameOnAClosedSessionIsMissingAtOnce() {
        send(OWN, 1, 1);
        arrive(OWN, 1);
        sessionClosed(OWN);
        assertFalse(pending.isHolding());
        send(OWN, 1, 2);
        assertEquals(1, pending.missing());
        assertTrue(pending.isHolding());
    }

    @Test
    @DisplayName("a replaced session whose close never comes is settled by the term instead")
    void replacedSessionWithNoCloseIsSettledByTheTerm() {
        final FakeSender sender = new FakeSender(2);
        send(OWN, 1, 1);
        sender.session = OWN + 1;
        pending.resendMissing(sender);
        assertTrue(pending.isHolding());
        pending.onLeadershipChanged(2);
        assertEquals(1, pending.resendMissing(sender));
        assertFalse(pending.isHolding());
    }

    @Test
    @DisplayName("discarded frames are forgotten, and one that committed comes back matching nothing")
    void discardedSessionsFramesMatchNothing() {
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        pending.onNewLeader(2);
        assertTrue(pending.isHolding());
        assertEquals(2, pending.discardUnconfirmed());
        assertEquals(0, pending.size());
        assertFalse(pending.isHolding());
        arrive(OWN, 1);
        send(OWN + 1, 2, 3);
        arrive(OWN + 1, 3);
        assertEquals(0, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("settled moves with each frame seen and each one resent, and stands still while the oldest waits")
    void settledCountsFramesSeenAndResent() {
        final FakeSender sender = new FakeSender(2);
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        assertEquals(0, pending.settled());
        arrive(OWN, 1);
        assertEquals(1, pending.settled());
        arrive(SIBLING, 7);
        assertEquals(1, pending.settled(), "a sibling's frame settles nothing");
        pending.onLeadershipChanged(2);
        pending.onNewLeader(2);
        assertEquals(1, pending.resendMissing(sender));
        assertEquals(2, pending.settled());
        arrive(OWN, 2);
        assertEquals(3, pending.settled());
    }

    @Test
    @DisplayName("an ApplicationStarted pending at a LeadershipChanged is dropped, and the frames behind it are resent")
    void anApplicationStartedIsDroppedAtALeadershipChange() {
        final FakeSender sender = new FakeSender(2);
        trackApplicationStarted(OWN, 1);
        send(OWN, 1, 2);
        pending.onLeadershipChanged(2);
        assertEquals(1, pending.size(), "dropped at once");
        pending.onNewLeader(2);
        assertEquals(1, pending.resendMissing(sender), "only the frame behind it");
        assertEquals(1, pending.size());
        arrive(OWN, 2);
        assertEquals(0, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("an ApplicationStarted missing with its closed session is dropped, not resent")
    void anApplicationStartedMissingWithItsSessionIsDropped() {
        final FakeSender sender = new FakeSender(1);
        trackApplicationStarted(OWN, 1);
        sessionClosed(OWN);
        sender.session = OWN + 1;
        assertEquals(0, pending.resendMissing(sender));
        assertEquals(0, pending.size());
    }

    @Test
    @DisplayName("dropMissing forgets what a leader change lost, sends nothing, and keeps a frame of the new term")
    void droppedAtALeadershipChange() {
        final FakeSender sender = new FakeSender(2);
        send(OWN, 1, 1);
        send(OWN, 1, 2);
        send(OWN, 2, 3);
        pending.onLeadershipChanged(2);
        assertEquals(2, pending.dropMissing(sender));
        assertEquals(List.of(), sender.sent);
        assertEquals(2, pending.settled());
        assertEquals(1, pending.size(), "the frame of the new term may still arrive");
        assertFalse(pending.isHolding());
        arrive(OWN, 3);
        assertEquals(0, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("dropMissing leaves an unsettled frame pending: nothing is dropped before its boundary is on the queue")
    void notDroppedBeforeTheBoundary() {
        final FakeSender sender = new FakeSender(2);
        send(OWN, 1, 1);
        pending.onNewLeader(2);
        assertEquals(0, pending.dropMissing(sender));
        assertTrue(pending.isHolding());
        arrive(OWN, 1);
        assertEquals(0, pending.size());
        assertFalse(pending.isFaulted());
    }

    @Test
    @DisplayName("dropMissing waits for the sender to have the new term, holding ingress until then")
    void notDroppedBeforeTheNewLeader() {
        final FakeSender sender = new FakeSender(1);
        send(OWN, 1, 1);
        pending.onLeadershipChanged(2);
        assertEquals(0, pending.dropMissing(sender));
        assertTrue(pending.isHolding());
        sender.term = 2;
        assertEquals(1, pending.dropMissing(sender));
        assertFalse(pending.isHolding());
    }

    @Test
    @DisplayName("dropMissing forgets what a closed session lost once another replaces it, its ApplicationStarted uncounted")
    void droppedWithAClosedSession() {
        final FakeSender sender = new FakeSender(1);
        trackApplicationStarted(OWN, 1);
        send(OWN, 1, 1);
        sessionClosed(OWN);
        assertEquals(0, pending.dropMissing(sender), "the sender still holds the closed session");
        assertEquals(2, pending.size());
        sender.session = OWN + 1;
        assertEquals(1, pending.dropMissing(sender));
        assertEquals(0, pending.size());
        assertEquals(List.of(), sender.sent);
    }

    private void trackApplicationStarted(final long session, final long term) {
        final UnsafeBuffer started = new UnsafeBuffer(new byte[ApplicationStartedEncoder.BLOCK_LENGTH]);
        pending.track(frame,
                      envelope.wrap(frame, 1, 2, session, SystemFrame.APPLICATION_STARTED, started,
                                    ApplicationStartedEncoder.BLOCK_LENGTH),
                      session, term);
    }
}
