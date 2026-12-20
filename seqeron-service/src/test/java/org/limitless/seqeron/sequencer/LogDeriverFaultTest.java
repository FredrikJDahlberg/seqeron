package org.limitless.seqeron.sequencer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.cluster.codecs.SessionMessageHeaderEncoder;
import io.aeron.cluster.codecs.TimerEventEncoder;
import java.util.List;
import java.util.stream.Stream;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.MutableDirectBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** A {@link LogDeriver} whose {@link Sequencer} throws partway through an entry hands its sink nothing of it. */
class LogDeriverFaultTest {
    private static final long SESSION = 7;

    private final MutableDirectBuffer entry = new ExpandableArrayBuffer(1024);
    private final FrameRecorder sink = new FrameRecorder();
    private final LogDeriver deriver = new LogDeriver(0, sink);

    @AfterEach
    void clearFault() {
        Sequencer.injectFault(null);
    }

    static Stream<Throwable> errors() {
        return Stream.of(new IllegalStateException("injected"), new InternalError("injected"));
    }

    @ParameterizedTest
    @MethodSource("errors")
    @DisplayName("an entry that throws after its frame reached one of two queues hands the sink nothing of it")
    void anEntryThatThrowsPublishesNothing(final Throwable error) {
        deriver.restore(new LogDeriver.State(List.of(), new long[] { SESSION }), false);
        final int length =
            SequencerTest.encodeIngressGroupsRegistered(entry, AeronCluster.SESSION_HEADER_LENGTH, "a", "b");
        new SessionMessageHeaderEncoder()
            .wrapAndApplyHeader(entry, 0, new MessageHeaderEncoder())
            .clusterSessionId(SESSION)
            .timestamp(SequencerTest.TIMESTAMP);
        deriver.onLogEntry(entry, 0, AeronCluster.SESSION_HEADER_LENGTH + length);
        final int activated = sink.count();
        heartbeat();
        assertEquals(activated + 2, sink.count(), "a heartbeat reaches both queues");

        final int before = sink.count();
        Sequencer.injectFault(new Sequencer.Fault(deriver.clusterSeqNo() + 1, error));
        assertSame(error, assertThrows(Throwable.class, this::heartbeat));
        assertEquals(before, sink.count(), "nothing of the entry that threw");
    }

    private void heartbeat() {
        final int length = MessageHeaderEncoder.ENCODED_LENGTH +
            new TimerEventEncoder()
                .wrapAndApplyHeader(entry, 0, new MessageHeaderEncoder())
                .correlationId(SequencerService.HEARTBEAT_TIMER_CORRELATION_ID)
                .timestamp(SequencerTest.TIMESTAMP + 1_000_000_000L * sink.count())
                .encodedLength();
        deriver.onLogEntry(entry, 0, length);
    }
}
