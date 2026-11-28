package org.limitless.seqeron.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.limitless.seqeron.helpers.SplitMix64;
import org.limitless.seqeron.protocol.FrameLayer;
import org.limitless.seqeron.protocol.Publish;
import org.limitless.seqeron.replayer.client.SequencedEvents;
import org.limitless.seqeron.sequencer.client.IngressPublisher;
import org.limitless.seqeron.sequencer.client.IngressSender;
import org.limitless.seqeron.sequencer.client.PendingSends;

/**
 * The leader's replica of an application answering requests across elections the same member wins again
 * (doc/records/plans/open-issues-plan.md, 2.3, case 1). It is wired as {@code Application} and {@code Session} wire
 * it: the queue first, then the resend, then the gate, then a dispatch of the outstanding work while the gate is
 * open, each reply through an {@link IngressPublisher} tracked by {@link PendingSends}.
 *
 * <p>The model cluster keeps what its leader has appended across an election, since the same member wins, and
 * discards the ingress it had not read. A reply sent before the replica hears of the new term is placed and dropped,
 * or refused until the {@code NewLeader}.
 *
 * <p>Checked once the faults stop and everything has drained: every request has exactly one reply in the log.
 * Fails today, since a lost reply is both resent and dispatched again; runs only with {@code -PknownDuplicates}.
 */
@EnabledIfSystemProperty(named = "seqeron.knownDuplicates", matches = "true")
class ExactlyOnceReplyPropertyTest {
    private static final int STEPS = 5_000;
    private static final int QUIESCE_ROUNDS = 100;
    private static final int MEMBER = 0;
    private static final long SESSION = 1;
    private static final int SOURCE_ID = 2;
    private static final int PAYLOAD_ID = 6;

    private enum Kind { REQUEST, REPLY, LEADER }

    private record Entry(Kind kind, long value) { }

    private final PendingSends pending = new PendingSends(64);
    private final IngressPublisher publisher = new IngressPublisher(pending);
    private final LeaderGate gate = new LeaderGate(MEMBER);
    private final OutstandingWork<long[]> work = new OutstandingWork<>(() -> new long[1]);
    private final ModelSender sender = new ModelSender();
    private final UnsafeBuffer replyBody = new UnsafeBuffer(new byte[Long.BYTES]);
    private final UnsafeBuffer queueBody = new UnsafeBuffer(new byte[Long.BYTES]);
    /** Sent and not yet read by the leader: an election discards it. */
    private final ArrayDeque<Long> ingress = new ArrayDeque<>();
    /** In the leader's log and not yet committed: the same member winning again keeps it. */
    private final ArrayDeque<Entry> appended = new ArrayDeque<>();
    private final List<Entry> log = new ArrayList<>();
    private SplitMix64 rng;
    private long clusterTerm;
    private long senderTerm;
    private boolean oldTermTakesIngress;
    private int applied;
    /** The receiver went live once it reached the tip, and stays live: the queue never gaps here. */
    private boolean caughtUp;
    private long nextRequest = 1;
    private int lost;

    /** The cluster as the replica's sender sees it. */
    private final class ModelSender implements IngressSender {
        @Override
        public boolean send(final DirectBuffer frame, final int length) {
            if (senderTerm != clusterTerm) {
                lost += oldTermTakesIngress ? 1 : 0;
                return oldTermTakesIngress; // placed and dropped by the new term's leader, or refused until NewLeader
            }
            ingress.add(frame.getLong(FrameLayer.MIN_INGRESS_LENGTH));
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
        assertTrue(lost > 0, "the run lost no reply");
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
    }

    /** {@code Application.doWork} over {@code Session.doWork}, then the application's dispatch. */
    private void dutyCycle(final int entries) {
        for (int k = entries; k > 0 && applied < log.size(); k--) {
            apply(log.get(applied++));
        }
        pending.resendMissing(sender);
        caughtUp |= applied == log.size();
        if (gate.update(caughtUp, MEMBER) == LeaderGate.Transition.CLOSED) {
            work.onNotLeader();
        }
        if (gate.isOpen()) {
            work.dispatchUndispatched(this::reply);
        }
    }

    private boolean reply(final long key, final long[] request) {
        replyBody.putLong(0, request[0]);
        return publisher.publishPayload(sender, SOURCE_ID, -1, PAYLOAD_ID, 1, replyBody, Long.BYTES) ==
            Publish.PUBLISHED;
    }

    private void apply(final Entry entry) {
        switch (entry.kind()) {
        case REQUEST -> work.onRequest(entry.value())[0] = entry.value();
        case REPLY -> {
            queueBody.putLong(0, entry.value());
            pending.onSequenced(SequencedEvents.of(SESSION, false, PAYLOAD_ID, queueBody, 0, Long.BYTES));
            work.onReply(entry.value());
        }
        case LEADER -> {
            pending.onLeadershipChanged(entry.value());
            gate.onLeadershipChanged();
        }
        }
    }

    private void read(final int count) {
        for (int k = count; k > 0 && !ingress.isEmpty(); k--) {
            appended.add(new Entry(Kind.REPLY, ingress.poll()));
        }
    }

    private void commit(final int count) {
        for (int k = count; k > 0 && !appended.isEmpty(); k--) {
            log.add(appended.poll());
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

    private void newLeader() {
        if (senderTerm != clusterTerm) {
            senderTerm = clusterTerm;
            pending.onNewLeader(senderTerm);
        }
    }

    private boolean isQuiet() {
        return ingress.isEmpty() && appended.isEmpty() && applied == log.size() && pending.size() == 0 &&
            work.size() == 0;
    }
}
