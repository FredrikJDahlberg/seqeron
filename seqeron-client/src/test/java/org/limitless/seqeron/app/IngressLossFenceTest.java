package org.limitless.seqeron.app;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** When {@link IngressLossFence} takes pending frames as lost, and what re-anchors it. */
class IngressLossFenceTest {
    private static final long DEADLINE_MS = 10_000;
    private static final long SESSION = 7;

    private final IngressLossFence fence = new IngressLossFence(DEADLINE_MS);

    @Test
    @DisplayName("pending frames that stand still on a live queue for the deadline are lost")
    void framesStandingStillForTheDeadlineAreLost() {
        assertFalse(fence.isLost(0, true, 1, 5, SESSION));
        assertFalse(fence.isLost(DEADLINE_MS - 1, true, 1, 5, SESSION));
        assertTrue(fence.isLost(DEADLINE_MS, true, 1, 5, SESSION));
    }

    @Test
    @DisplayName("a frame settling re-anchors the deadline")
    void aFrameSettlingReAnchors() {
        fence.isLost(0, true, 2, 5, SESSION);
        assertFalse(fence.isLost(DEADLINE_MS - 1, true, 1, 6, SESSION));
        assertFalse(fence.isLost(DEADLINE_MS, true, 1, 6, SESSION));
        assertTrue(fence.isLost(2 * DEADLINE_MS - 1, true, 1, 6, SESSION));
    }

    @Test
    @DisplayName("nothing pending, or a queue not followed live, is never timed")
    void nothingPendingOrNotLiveIsNeverTimed() {
        fence.isLost(0, true, 1, 5, SESSION);
        assertFalse(fence.isLost(DEADLINE_MS, false, 1, 5, SESSION), "behind the queue");
        assertFalse(fence.isLost(2 * DEADLINE_MS - 1, true, 1, 5, SESSION), "timed again from catching up");
        assertFalse(fence.isLost(3 * DEADLINE_MS, true, 0, 5, SESSION), "nothing pending");
    }

    @Test
    @DisplayName("a replacement session is not held to the old one's deadline")
    void aReplacementSessionReAnchors() {
        fence.isLost(0, true, 1, 5, SESSION);
        assertFalse(fence.isLost(DEADLINE_MS, true, 1, 5, SESSION + 1));
        assertTrue(fence.isLost(2 * DEADLINE_MS, true, 1, 5, SESSION + 1));
    }
}
