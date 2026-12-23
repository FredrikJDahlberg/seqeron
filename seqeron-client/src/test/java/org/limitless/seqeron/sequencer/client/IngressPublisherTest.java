package org.limitless.seqeron.sequencer.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.limitless.seqeron.protocol.FrameLayer;
import org.limitless.seqeron.protocol.Publish;
import org.limitless.seqeron.protocol.SystemFrame;
import org.limitless.seqeron.sbe.frame.MessageHeaderDecoder;
import org.limitless.seqeron.sbe.frame.UnsequencedDecoder;
import org.limitless.seqeron.sbe.frame.UnsequencedSystemDecoder;

/**
 * Unit tests for the encode-and-offer preamble every producer writes. No Aeron runtime: what the sender
 * does with a frame is a boolean, and the frames themselves are read back with the same decoder a
 * consumer uses — which is what makes the round trip here worth asserting at all.
 *
 * <p>The C++ twin's coverage of this sits in {@code ClusterStreamSenderTest}, which drives the session
 * handshake through fake transports. That machine is {@code AeronCluster}'s on this side, so what is left
 * to test is the part seqeron still owns: the frame, and the three-valued outcome.
 */
class IngressPublisherTest {
    private static final int SOURCE_ID = 10;
    private static final int CONNECTION_ID = 7;
    private static final long SESSION_ID = 4242;
    private static final int PAYLOAD_ID = 6;
    private static final int GROUP_MASK = 0b101;

    /** Records what it was handed, and answers whatever the test told it to. */
    private static final class FakeSender implements IngressSender {
        private final ExpandableArrayBuffer sent = new ExpandableArrayBuffer();
        private boolean accept = true;
        private int length;
        private int calls;

        @Override
        public boolean send(final DirectBuffer frame, final int length) {
            calls++;
            this.length = length;
            sent.putBytes(0, frame, 0, length);
            return accept;
        }

        @Override
        public long clusterSessionId() {
            return SESSION_ID;
        }

        @Override
        public long leadershipTermId() {
            return 1;
        }
    }

    /** Answers whatever the test told it to, and records each frame it is asked to track. */
    private static final class FakeTracker implements IngressTracker {
        private final List<long[]> tracked = new ArrayList<>(); // {length, clusterSessionId, leadershipTermId}
        private boolean holding;
        private boolean full;

        @Override
        public void onNewLeader(final long leadershipTermId) {
        }

        @Override
        public boolean isHolding() {
            return holding;
        }

        @Override
        public int maxBodyLength() {
            return FrameLayer.MAX_PAYLOAD_LENGTH;
        }

        @Override
        public boolean isFull() {
            return full;
        }

        @Override
        public void track(final DirectBuffer frame, final int length, final long clusterSessionId,
                          final long leadershipTermId) {
            tracked.add(new long[] { length, clusterSessionId, leadershipTermId });
        }
    }

    private final FakeSender sender = new FakeSender();
    private final FakeTracker tracker = new FakeTracker();
    private final IngressPublisher tracked = new IngressPublisher(tracker);
    private final IngressPublisher publisher = new IngressPublisher();
    private final MessageHeaderDecoder messageHeader = new MessageHeaderDecoder();
    private final UnsequencedDecoder unsequenced = new UnsequencedDecoder();
    private final UnsequencedSystemDecoder unsequencedSystem = new UnsequencedSystemDecoder();

    private static MutableDirectBuffer payload(final int length) {
        final MutableDirectBuffer buffer = new UnsafeBuffer(new byte[Math.max(length, 1)]);
        for (int i = 0; i < length; i++) {
            buffer.putByte(i, (byte)('a' + i % 26));
        }
        return buffer;
    }

    @Test
    @DisplayName("a payload at an offset is carried from there, and nothing before it")
    void payloadIsReadFromItsOffset() {
        final MutableDirectBuffer buffer = payload(24);
        assertEquals(Publish.PUBLISHED,
                     publisher.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK, buffer, 8, 16));

        messageHeader.wrap(sender.sent, 0);
        unsequenced.wrap(sender.sent, MessageHeaderDecoder.ENCODED_LENGTH, messageHeader.blockLength(),
                         messageHeader.version());
        final byte[] carried = new byte[16];
        assertEquals(16, unsequenced.payloadLength());
        unsequenced.getPayload(carried, 0, carried.length);
        for (int i = 0; i < carried.length; i++) {
            assertEquals(buffer.getByte(8 + i), carried[i], "payload byte " + i);
        }
    }

    @Test
    @DisplayName("a payload above the tracker's limit is refused with nothing offered, and one at it is published")
    void payloadAboveTheTrackersLimitIsRefused() {
        final PendingSends pending = new PendingSends(4, 100);
        final IngressPublisher limited = new IngressPublisher(pending);

        assertEquals(Publish.REFUSED, limited.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK,
                                                             payload(101), 101));
        assertEquals(0, sender.calls);
        assertEquals(Publish.PUBLISHED, limited.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK,
                                                               payload(100), 100));
        assertEquals(1, pending.size());
    }

    @Test
    @DisplayName("the least limit takes every event a façade publishes itself")
    void leastLimitTakesTheFacadesOwnEvents() {
        final IngressPublisher limited = new IngressPublisher(new PendingSends(8, SystemFrame.MAX_FACADE_BODY_LENGTH));

        for (final int event : new int[] { SystemFrame.SNAPSHOT_END, SystemFrame.APPLICATION_STARTED,
                                           SystemFrame.GATEWAY_STARTED, SystemFrame.CONNECTION_CLOSED }) {
            final int length = SystemFrame.ingressBlockLength(event);
            assertEquals(Publish.PUBLISHED, limited.publishSystem(sender, SOURCE_ID, CONNECTION_ID, event,
                                                                  payload(length), length), "event " + event);
        }
        assertEquals(Publish.PUBLISHED, limited.publishSystem(sender, SOURCE_ID, CONNECTION_ID,
                                                              SystemFrame.CONNECTION_OPENED, payload(2), 2));
    }

    @Test
    @DisplayName("an application payload is wrapped with the caller's identity and the sender's session")
    void payloadCarriesTheHeaderTheCallerAsked() {
        final MutableDirectBuffer body = payload(16);
        assertEquals(Publish.PUBLISHED,
                     publisher.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK, body, 16));
        assertEquals(1, sender.calls);

        messageHeader.wrap(sender.sent, 0);
        assertEquals(UnsequencedDecoder.TEMPLATE_ID, messageHeader.templateId());
        unsequenced.wrap(sender.sent, MessageHeaderDecoder.ENCODED_LENGTH, messageHeader.blockLength(),
                         messageHeader.version());
        assertEquals(SOURCE_ID, unsequenced.header().sourceId());
        assertEquals(CONNECTION_ID, unsequenced.header().connectionId());
        assertEquals(SESSION_ID, unsequenced.header().sessionId(), "the sender's session, not the caller's");
        assertEquals(PAYLOAD_ID, unsequenced.header().payloadId());
        assertEquals(GROUP_MASK, unsequenced.header().groupMask());

        final byte[] carried = new byte[16];
        assertEquals(16, unsequenced.payloadLength());
        unsequenced.getPayload(carried, 0, carried.length);
        for (int i = 0; i < carried.length; i++) {
            assertEquals(body.getByte(i), carried[i], "payload byte " + i);
        }
    }

    @Test
    @DisplayName("a payload above MAX_PAYLOAD_LENGTH is refused locally — nothing is encoded, nothing offered")
    void oversizeBodyIsRefusedWithoutTouchingTheSender() {
        final int tooLong = FrameLayer.MAX_PAYLOAD_LENGTH + 1;
        assertEquals(Publish.REFUSED,
                     publisher.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK,
                                              payload(tooLong), tooLong));
        assertEquals(0, sender.calls, "a Refused publish must not reach the transport");
    }

    @Test
    @DisplayName("a payload at exactly MAX_PAYLOAD_LENGTH is admitted")
    void maximumBodyIsAdmitted() {
        final int atLimit = FrameLayer.MAX_PAYLOAD_LENGTH;
        assertEquals(Publish.PUBLISHED,
                     publisher.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK,
                                              payload(atLimit), atLimit));
    }

    @Test
    @DisplayName("a transport that will not take the frame is Declined, which a caller may retry")
    void declinedIsTheTransportsAnswer() {
        sender.accept = false;
        assertEquals(Publish.DECLINED,
                     publisher.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK, payload(8), 8));
        assertEquals(1, sender.calls);
    }

    @Test
    @DisplayName("a system event is wrapped in the system family, named by systemEventType")
    void systemEventUsesTheSystemFamily() {
        final MutableDirectBuffer body = payload(12);
        assertEquals(Publish.PUBLISHED,
                     publisher.publishSystem(sender, SOURCE_ID, CONNECTION_ID, SystemFrame.GATEWAY_STARTED, body, 12));

        messageHeader.wrap(sender.sent, 0);
        assertEquals(UnsequencedSystemDecoder.TEMPLATE_ID, messageHeader.templateId());
        unsequencedSystem.wrap(sender.sent, MessageHeaderDecoder.ENCODED_LENGTH, messageHeader.blockLength(),
                               messageHeader.version());
        // The uint16 at offset 16 is a systemEventType on this family and a payloadId on the other, which
        // is why a consumer splits by family before it reads it.
        assertEquals(SystemFrame.GATEWAY_STARTED, unsequencedSystem.header().systemEventType());
        assertEquals(0, unsequencedSystem.header().groupMask(), "a system frame reaches every queue");
        assertEquals(12, unsequencedSystem.bodyLength());
    }

    @Test
    @DisplayName("one publisher, many frames: the buffer it owns is reused and never grows a frame's tail")
    void bufferIsReusedAcrossPublishes() {
        assertEquals(
            Publish.PUBLISHED,
            publisher.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK, payload(64), 64));
        final int longFrame = sender.length;
        assertEquals(Publish.PUBLISHED,
                     publisher.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK, payload(8), 8));
        assertTrue(sender.length < longFrame, "the second frame is shorter than the first");
    }

    @Test
    @DisplayName("a tracked publish records the frame it placed under the sender's session and term")
    void trackedPublishRecordsThePlacedFrame() {
        assertEquals(Publish.PUBLISHED,
                     tracked.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK, payload(8), 8));
        assertEquals(1, tracker.tracked.size());
        assertEquals(sender.length, tracker.tracked.get(0)[0]);
        assertEquals(SESSION_ID, tracker.tracked.get(0)[1]);
        assertEquals(1, tracker.tracked.get(0)[2]);
    }

    @Test
    @DisplayName("while the tracker holds or is full, nothing is sent and the publish is Declined")
    void holdingOrFullTrackerDeclinesWithoutSending() {
        tracker.holding = true;
        assertEquals(Publish.DECLINED,
                     tracked.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK, payload(8), 8));
        tracker.holding = false;
        tracker.full = true;
        assertEquals(
            Publish.DECLINED,
            tracked.publishSystem(sender, SOURCE_ID, CONNECTION_ID, SystemFrame.GATEWAY_STARTED, payload(8), 8));
        assertEquals(0, sender.calls);
        assertEquals(0, tracker.tracked.size());
    }

    @Test
    @DisplayName("a frame the transport declines is not tracked")
    void transportDeclineIsNotTracked() {
        sender.accept = false;
        assertEquals(Publish.DECLINED,
                     tracked.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK, payload(8), 8));
        assertEquals(0, tracker.tracked.size());
    }

    @Test
    @DisplayName("an oversize payload is Refused even while the tracker holds")
    void refusalComesBeforeTheHold() {
        tracker.holding = true;
        final int tooLong = FrameLayer.MAX_PAYLOAD_LENGTH + 1;
        assertEquals(Publish.REFUSED,
                     tracked.publishPayload(sender, SOURCE_ID, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK, payload(tooLong),
                                            tooLong));
    }

    @Test
    @DisplayName("a frame the sequencer would reject (§9.2 conditions 6-9) is Refused locally, nothing offered")
    void framesTheSequencerWouldRejectAreRefused() {
        assertEquals(Publish.REFUSED,
                     publisher.publishPayload(sender, -1, CONNECTION_ID, PAYLOAD_ID, GROUP_MASK, payload(8), 8));
        assertEquals(Publish.REFUSED,
                     publisher.publishPayload(sender, SOURCE_ID, CONNECTION_ID, 0, GROUP_MASK, payload(8), 8));
        assertEquals(Publish.REFUSED,
                     publisher.publishPayload(sender, SOURCE_ID, CONNECTION_ID, 1, GROUP_MASK, payload(8), 8));
        assertEquals(
            Publish.REFUSED,
            publisher.publishSystem(sender, SOURCE_ID, CONNECTION_ID, SystemFrame.LEADERSHIP_CHANGED, payload(8), 8));
        assertEquals(
            Publish.REFUSED,
            publisher.publishSystem(sender, SOURCE_ID, CONNECTION_ID, SystemFrame.GATEWAY_STARTED, payload(4), 4));
        assertEquals(0, sender.calls);
    }
}
