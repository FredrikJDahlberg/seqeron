package org.limitless.seqeron.app;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for the recovery-deadline verdict a gateway applies while not caught up. No Aeron runtime:
 * {@code isCaughtUp()}/{@code onCaughtUp()} and the dispatched clusterSeqNo are exactly the three signals a
 * gateway feeds in off {@code ReplayerStreamReceiver}. Case for case with {@code RecoveryStallFenceTest.cpp}.
 */
class RecoveryStallFenceTest {
    private static final long DEADLINE_MS = TimeUnit.SECONDS.toMillis(60);
    /** Arbitrary non-zero clock origin — 0 is the policy's "no recovery episode timed" sentinel. */
    private static final long T0 = TimeUnit.HOURS.toMillis(3);
    /** A frontier that never advances: the non-converging case every deadline test below drives. */
    private static final long STUCK = 4242;

    private static long seconds(final long s) {
        return T0 + TimeUnit.SECONDS.toMillis(s);
    }

    private final RecoveryStallFence policy = new RecoveryStallFence(DEADLINE_MS);

    @Test
    @DisplayName("a cold start is never fenced, however long it takes")
    void coldStartNeverTrips() {
        for (long s = 0; s < 3600; s += 30) {
            assertFalse(policy.onNotCaughtUp(seconds(s), STUCK, false),
                        "second " + s + ": an instance that has never caught up must not be fenced");
        }
    }

    @Test
    @DisplayName("recovery that converges within the deadline never trips, and re-arms cleanly")
    void convergentRecoveryNeverTrips() {
        policy.onCaughtUp();

        assertFalse(policy.onNotCaughtUp(seconds(0), STUCK, false)); // anchors the recovery clock
        assertFalse(policy.onNotCaughtUp(seconds(10), STUCK, false));
        assertFalse(policy.onNotCaughtUp(seconds(30), STUCK, false));
        policy.onCaughtUp(); // a normal re-walk converges well inside the deadline

        assertFalse(policy.onNotCaughtUp(seconds(31), STUCK, false), "a fresh episode, not the old clock carried forward");
        assertFalse(policy.onNotCaughtUp(seconds(50), STUCK, false));
    }

    @Test
    @DisplayName("unconvergent recovery on an instance that has served trips at the deadline")
    void unconvergentRecoveryTrips() {
        policy.onCaughtUp(); // this instance has been live before — the deadline is armed

        assertFalse(policy.onNotCaughtUp(seconds(0), STUCK, false)); // anchors the recovery clock
        assertFalse(policy.onNotCaughtUp(seconds(30), STUCK, false));
        assertFalse(policy.onNotCaughtUp(seconds(59), STUCK, false));
        assertTrue(policy.onNotCaughtUp(seconds(60), STUCK, false), "recovery dispatched nothing for the whole deadline");
        assertTrue(policy.onNotCaughtUp(seconds(61), STUCK, false), "stays tripped on every later observation");
    }

    @Test
    @DisplayName("re-converging after a trip resets the clock for the next episode")
    void reconvergingAfterATripResetsTheClock() {
        policy.onCaughtUp();
        policy.onNotCaughtUp(seconds(0), STUCK, false);
        assertTrue(policy.onNotCaughtUp(seconds(60), STUCK, false));

        policy.onCaughtUp(); // recovers before the process is actually fenced (a slow but real re-walk)

        assertFalse(policy.onNotCaughtUp(seconds(61), STUCK, false), "anchors a fresh episode rather than inheriting");
        assertFalse(policy.onNotCaughtUp(seconds(90), STUCK, false));
        assertTrue(policy.onNotCaughtUp(seconds(121), STUCK, false));
    }

    @Test
    @DisplayName("recovery that keeps dispatching is never fenced, however long it runs")
    void dispatchingRecoveryIsNeverFenced() {
        // The defect this measure exists for: a re-walk of the whole chain is recovery WORKING, and an
        // elapsed-time deadline fenced it regardless of the history it was delivering.
        policy.onCaughtUp();

        for (long s = 0; s < 3600; ++s) {
            assertFalse(policy.onNotCaughtUp(seconds(s), 1000 + s, false),
                        "second " + s + ": a recovery advancing its clusterSeqNo is converging");
        }
    }

    @Test
    @DisplayName("progress part way through an episode restarts the deadline")
    void progressRestartsTheDeadline() {
        policy.onCaughtUp();

        assertFalse(policy.onNotCaughtUp(seconds(0), 1000, false));
        assertFalse(policy.onNotCaughtUp(seconds(59), 1000, false));
        assertFalse(policy.onNotCaughtUp(seconds(59), 1001, false), "one frame dispatched — the deadline restarts here");
        assertFalse(policy.onNotCaughtUp(seconds(118), 1001, false));
        assertTrue(policy.onNotCaughtUp(seconds(119), 1001, false), "60s with the frontier frozen at the new value");
    }

    @Test
    @DisplayName("a hole in the replayed history arms the fence before the first catch-up")
    void aHoleArmsAColdStart() {
        assertFalse(policy.onNotCaughtUp(seconds(500), STUCK, false), "a cold start waits without a bound");
        assertFalse(policy.onNotCaughtUp(seconds(501), STUCK, true), "timed from the hole, not from the start");
        assertFalse(policy.onNotCaughtUp(seconds(560), STUCK, true));
        assertTrue(policy.onNotCaughtUp(seconds(561), STUCK, true));
    }

    @Test
    @DisplayName("a hole that closes before the first catch-up disarms the fence")
    void aClosedHoleDisarmsAColdStart() {
        assertFalse(policy.onNotCaughtUp(seconds(0), STUCK, true));
        assertFalse(policy.onNotCaughtUp(seconds(59), STUCK + 1, false), "a frame past the hole was dispatched");
        assertFalse(policy.onNotCaughtUp(seconds(600), STUCK + 1, false), "a cold start again");
        assertFalse(policy.onNotCaughtUp(seconds(601), STUCK + 1, true), "a later hole is timed afresh");
        assertFalse(policy.onNotCaughtUp(seconds(660), STUCK + 1, true));
        assertTrue(policy.onNotCaughtUp(seconds(661), STUCK + 1, true));
    }
}
