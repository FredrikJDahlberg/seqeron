package org.limitless.seqeron.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.limitless.seqeron.helpers.SplitMix64;
import org.limitless.seqeron.protocol.FrameLayer;
import org.limitless.seqeron.protocol.Publish;
import org.limitless.seqeron.protocol.SystemFrame;
import org.limitless.seqeron.replayer.client.SequencedEvents;
import org.limitless.seqeron.sbe.frame.ApplicationStartedDecoder;
import org.limitless.seqeron.sbe.frame.ApplicationStartedEncoder;
import org.limitless.seqeron.sbe.frame.MessageHeaderDecoder;
import org.limitless.seqeron.sbe.frame.UnsequencedHeaderDecoder;
import org.limitless.seqeron.sbe.frame.UnsequencedSystemDecoder;
import org.limitless.seqeron.sequencer.client.IngressPublisher;
import org.limitless.seqeron.sequencer.client.IngressSender;
import org.limitless.seqeron.sequencer.client.PendingSends;

/**
 * The leader's replica of an application answering requests, and publishing a notice of its own after every {@value
 * #NOTICE_EVERY}th, across elections the same member wins again (doc/records/plans/open-issues-plan.md, 2.3). It is
 * wired as {@code Application} and {@code Session} wire it: the queue first, then the drop of what is lost, then, with the gate shut and nothing pending, an {@code ApplicationStarted}
 * (S-10), then the gate, which opens once that start is on the queue, then a dispatch of the outstanding work while the
 * gate is open, each frame through an {@link IngressPublisher} tracked by {@link PendingSends}. A notice answers no
 * request: the application derives it from the log, and submits the next one its log lacks. Nothing is ever resent
 * (A-10); what an election loses comes back from that state.
 *
 * <p>The model cluster keeps what its leader has appended across an election, since the same member wins, and
 * discards the ingress it had not read. A frame sent before the replica hears of the new term is placed and dropped,
 * or refused until the {@code NewLeader}. The model sequencer refuses an {@code ApplicationStarted} that names a term
 * other than the log's.
 *
 * <p>The second property also has the replica lose its place on the queue and recover it, which shuts the gate with no
 * election behind it: it stays bound throughout, so the gate must wait for what is in flight before it reopens.
 *
 * <p>Checked once the faults stop and everything has drained: every request has exactly one reply in the log, and the
 * log holds every notice once, in order.
 */
class ExactlyOnceReplyPropertyTest {
    private static final int STEPS = 5_000;
    private static final int QUIESCE_ROUNDS = 100;
    private static final int MEMBER = 0;
    private static final long SESSION = 1;
    private static final int SOURCE_ID = 2;
    private static final int PAYLOAD_ID = 6;
    private static final int NOTICE_PAYLOAD_ID = 7;
    private static final int NOTICE_EVERY = 5;

    private enum Kind { REQUEST, REPLY, NOTICE, LEADER, START }

    /** A request's key, a reply's request, a notice's number, a term, or the one an {@code ApplicationStarted} names. */
    private record Entry(Kind kind, long value) { }

    private final PendingSends pending = new PendingSends(64);
    private final IngressPublisher publisher = new IngressPublisher(pending);
    private final LeaderGate gate = new LeaderGate(MEMBER);
    private final ApplicationBinding binding = new ApplicationBinding(MEMBER, false);
    private final OutstandingWork<long[]> work = new OutstandingWork<>(() -> new long[1]);
    private final ModelSender sender = new ModelSender();
    private final UnsafeBuffer replyBody = new UnsafeBuffer(new byte[Long.BYTES]);
    private final UnsafeBuffer startBody = new UnsafeBuffer(new byte[ApplicationStartedEncoder.BLOCK_LENGTH]);
    private final UnsafeBuffer queueBody = new UnsafeBuffer(new byte[ApplicationStartedEncoder.BLOCK_LENGTH]);
    private final ApplicationStartedEncoder startEncoder = new ApplicationStartedEncoder();
    private final ApplicationStartedDecoder startDecoder = new ApplicationStartedDecoder();
    private final MessageHeaderDecoder header = new MessageHeaderDecoder();
    private final UnsequencedHeaderDecoder frameHeader = new UnsequencedHeaderDecoder();
    /** Sent and not yet read by the leader: an election discards it. */
    private final ArrayDeque<Entry> ingress = new ArrayDeque<>();
    /** In the leader's log and not yet committed: the same member winning again keeps it. */
    private final ArrayDeque<Entry> appended = new ArrayDeque<>();
    private final List<Entry> log = new ArrayList<>();
    private SplitMix64 rng;
    private long clusterTerm;
    private long senderTerm;
    /** The term of the latest {@code LeadershipChanged} committed, which the sequencer checks a start against. */
    private long logTerm = -1;
    private boolean oldTermTakesIngress;
    private int applied;
    /** The receiver went live once it reached the tip, and stays live until it loses its place. */
    private boolean caughtUp;
    /** The receiver found a gap: it dispatches nothing and is not caught up until the next duty cycle. */
    private boolean gap;
    private int gapsWhileReplying;
    /** The term of the latest {@code LeadershipChanged} the replica applied. */
    private long queueTerm = -1;
    private long nextRequest = 1;
    private int lost;
    private int dropped;
    private long requestsApplied;
    private long noticesApplied;
    /** The last notice submitted while the gate was open; back to what the log holds when it closes. */
    private long noticesSent;

    /** The cluster as the replica's sender sees it. */
    private final class ModelSender implements IngressSender {
        @Override
        public boolean send(final DirectBuffer frame, final int length) {
            if (senderTerm != clusterTerm) {
                lost += oldTermTakesIngress ? 1 : 0;
                return oldTermTakesIngress; // placed and dropped by the new term's leader, or refused until NewLeader
            }
            if (header.wrap(frame, 0).templateId() == UnsequencedSystemDecoder.TEMPLATE_ID) {
                startDecoder.wrap(frame, FrameLayer.MIN_INGRESS_LENGTH, ApplicationStartedDecoder.BLOCK_LENGTH,
                                  MessageHeaderDecoder.SCHEMA_VERSION);
                ingress.add(new Entry(Kind.START, startDecoder.leadershipTermId()));
            } else {
                ingress.add(new Entry(frameHeader.wrap(frame, MessageHeaderDecoder.ENCODED_LENGTH).payloadId() == PAYLOAD_ID
                                          ? Kind.REPLY : Kind.NOTICE,
                                      frame.getLong(FrameLayer.MIN_INGRESS_LENGTH)));
            }
            return true;
        }

        @Override
        public long clusterSessionId() {
            return SESSION;
        }

        @Override
        public long leadershipTermId() {
            return senderTerm;
        }
    }

    @ParameterizedTest(name = "seed {0}")
    @ValueSource(longs = { 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233, 377, 610, 987, 1597 })
    void repliesToEveryRequestOnceAcrossReElections(final long seed) {
        run(seed, 0);
    }

    @ParameterizedTest(name = "seed {0}")
    @ValueSource(longs = { 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233, 377, 610, 987, 1597 })
    void repliesToEveryRequestOnceAcrossReElectionsAndQueueGaps(final long seed) {
        run(seed, 6);
        assertTrue(gapsWhileReplying > 0, "the run opened no gap with a reply in flight");
    }

    /** @param gapPercent how many of a hundred steps lose the replica's place on the queue, once it follows live */
    private void run(final long seed, final int gapPercent) {
        rng = new SplitMix64(seed);
        appended.add(new Entry(Kind.LEADER, clusterTerm));
        for (int step = 0; step < STEPS; step++) {
            final int action = rng.roll(100);
            if (action < 15) {
                appended.add(new Entry(Kind.REQUEST, nextRequest++));
            } else if (action < 35) {
                read(rng.roll(3));
            } else if (action < 55) {
                commit(rng.roll(3));
            } else if (action < 85) {
                dutyCycle(rng.roll(4));
            } else if (action < 88) {
                elect();
            } else if (action < 88 + gapPercent) {
                loseQueue();
            } else {
                newLeader();
            }
        }
        for (int round = 0; round < QUIESCE_ROUNDS && !isQuiet(); round++) {
            newLeader();
            read(Integer.MAX_VALUE);
            commit(Integer.MAX_VALUE);
            dutyCycle(Integer.MAX_VALUE);
        }

        assertTrue(isQuiet(), "did not drain once the faults stopped");
        assertFalse(pending.isFaulted());
        assertTrue(lost > 0, "the run lost nothing");
        assertTrue(dropped > 0, "the run dropped nothing");
        final Map<Long, Integer> replies = new HashMap<>();
        for (final Entry entry : log) {
            if (entry.kind() == Kind.REPLY) {
                replies.merge(entry.value(), 1, Integer::sum);
            }
        }
        final List<Long> twice =
            replies.entrySet().stream().filter(e -> e.getValue() > 1).map(Map.Entry::getKey).sorted().toList();
        assertEquals(List.of(), twice, "requests replied to more than once");
        assertEquals(nextRequest - 1, replies.size(), "every request has a reply");
        assertEquals(LongStream.rangeClosed(1, (nextRequest - 1) / NOTICE_EVERY).boxed().toList(),
                     log.stream().filter(e -> e.kind() == Kind.NOTICE).map(Entry::value).toList(),
                     "every notice once, in order");
    }

    /** {@code Application.doWork} over {@code Session.doWork}, then the application's dispatch. */
    private void dutyCycle(final int entries) {
        if (!gap) {
            for (int k = entries; k > 0 && applied < log.size(); k--) {
                apply(log.get(applied++));
            }
            caughtUp |= applied == log.size();
        }
        gap = false;
        dropped += pending.dropMissing(sender);
        if (!gate.isOpen() && pending.size() == 0 && binding.shouldStart(caughtUp, SESSION, queueTerm)) {
            startEncoder.wrap(startBody, 0).applicationSourceId(SOURCE_ID).memberId(MEMBER).leadershipTermId(queueTerm);
            if (publisher.publishSystem(sender, SOURCE_ID, -1, SystemFrame.APPLICATION_STARTED, startBody,
                                        ApplicationStartedEncoder.BLOCK_LENGTH) == Publish.PUBLISHED) {
                binding.onStartSent(SESSION);
            }
        }
        if (gate.update(binding.mayOpen(caughtUp, gate.isOpen(), pending.size() > 0, SESSION, queueTerm), MEMBER) ==
            LeaderGate.Transition.CLOSED) {
            work.onNotLeader();
            noticesSent = 0;
        }
        if (gate.isOpen()) {
            work.dispatchUndispatched(this::reply);
            publishNotices();
        }
    }

    /** What the log lacks, past what is already on its way there. */
    private void publishNotices() {
        noticesSent = Math.max(noticesSent, noticesApplied);
        while (noticesSent < requestsApplied / NOTICE_EVERY) {
            replyBody.putLong(0, noticesSent + 1);
            if (publisher.publishPayload(sender, SOURCE_ID, -1, NOTICE_PAYLOAD_ID, 1, replyBody, Long.BYTES) !=
                Publish.PUBLISHED) {
                return;
            }
            noticesSent++;
        }
    }

    private boolean reply(final long key, final long[] request) {
        replyBody.putLong(0, request[0]);
        return publisher.publishPayload(sender, SOURCE_ID, -1, PAYLOAD_ID, 1, replyBody, Long.BYTES) ==
            Publish.PUBLISHED;
    }

    private void apply(final Entry entry) {
        switch (entry.kind()) {
        case REQUEST -> {
            work.onRequest(entry.value())[0] = entry.value();
            requestsApplied++;
        }
        case NOTICE -> {
            queueBody.putLong(0, entry.value());
            pending.onSequenced(SequencedEvents.of(SESSION, false, NOTICE_PAYLOAD_ID, queueBody, 0, Long.BYTES));
            noticesApplied++;
        }
        case REPLY -> {
            queueBody.putLong(0, entry.value());
            pending.onSequenced(SequencedEvents.of(SESSION, false, PAYLOAD_ID, queueBody, 0, Long.BYTES));
            work.onReply(entry.value());
        }
        case LEADER -> {
            queueTerm = entry.value();
            pending.onLeadershipChanged(entry.value());
            gate.onLeadershipChanged();
            binding.onLeadershipChanged(entry.value(), MEMBER);
        }
        case START -> {
            startEncoder.wrap(queueBody, 0)
                .applicationSourceId(SOURCE_ID)
                .memberId(MEMBER)
                .leadershipTermId(entry.value());
            pending.onSequenced(SequencedEvents.of(SESSION, true, SystemFrame.APPLICATION_STARTED, queueBody, 0,
                                                   ApplicationStartedEncoder.BLOCK_LENGTH));
            binding.onApplicationStarted(SESSION, entry.value(), SESSION);
        }
        }
    }

    private void read(final int count) {
        for (int k = count; k > 0 && !ingress.isEmpty(); k--) {
            appended.add(ingress.poll());
        }
    }

    /** Commits what the leader appended; the sequencer refuses a start that names another term than the log's. */
    private void commit(final int count) {
        for (int k = count; k > 0 && !appended.isEmpty(); k--) {
            final Entry entry = appended.poll();
            if (entry.kind() == Kind.LEADER) {
                logTerm = entry.value();
            } else if (entry.kind() == Kind.START && entry.value() != logTerm) {
                continue;
            }
            log.add(entry);
        }
    }

    /** The same member wins: what it appended stays ahead of the new term, and its unread ingress is gone. */
    private void elect() {
        lost += ingress.size();
        ingress.clear();
        clusterTerm += 1 + rng.roll(2);
        appended.add(new Entry(Kind.LEADER, clusterTerm));
        oldTermTakesIngress = rng.roll(2) == 0;
    }

    /** A queue gap: {@code ReplayerRecovery} revokes {@code isCaughtUp()} until its replay reaches the tip again. */
    private void loseQueue() {
        if (caughtUp) {
            gapsWhileReplying += gate.isOpen() && pending.size() > 0 ? 1 : 0;
            caughtUp = false;
            gap = true;
        }
    }

    private void newLeader() {
        if (senderTerm != clusterTerm) {
            senderTerm = clusterTerm;
            pending.onNewLeader(senderTerm);
        }
    }

    private boolean isQuiet() {
        return ingress.isEmpty() && appended.isEmpty() && applied == log.size() && pending.size() == 0 &&
            work.size() == 0 && noticesApplied == requestsApplied / NOTICE_EVERY;
    }
}
