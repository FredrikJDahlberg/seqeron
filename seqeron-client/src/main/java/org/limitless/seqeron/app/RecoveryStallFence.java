package org.limitless.seqeron.app;

/**
 * A gateway's recovery-stall fence: recovery dispatching nothing for a deadline, once this instance has been
 * caught up at least once. It covers the state a queue-silence watchdog cannot, because that watchdog is gated
 * on {@code isCaughtUp()}: a recovery that never converges would otherwise keep an active gateway serving
 * behind a view of the log frozen at a hole it cannot close.
 *
 * <p><b>Progress, not elapsed recovery.</b> A converging re-walk always advances the {@code clusterSeqNo}
 * it has dispatched and a non-converging one never does, so timing elapsed recovery would fence the very
 * path a recovery takes. Before the first catch-up it is armed only by a hole in the replayed history: a cold start
 * may otherwise wait or replay for a time with no useful bound, but none of that closes a hole.
 *
 * <p>A fence, where {@code ReplayerRecovery.checkRecoveryProgress} is the alarm on the same predicate; set this
 * deadline longer. The C++ twin is {@code app/RecoveryStallFence.hpp}; keep the two in step.
 */
final class RecoveryStallFence {
    private final long deadlineMs;

    private boolean everCaughtUp;

    /** When the current no-progress episode started being timed; 0 = no episode currently timed. */
    private long recoveryStartMs;

    /** The dispatched frontier at the last observation; only meaningful while an episode is timed. */
    private long lastClusterSeqNo;

    /**
     * A fence with no episode timed yet.
     *
     * @param deadlineMs how long recovery may dispatch nothing, once caught up before, before it is declared
     *                   unconvergent; generous against a normal re-walk's seconds
     */
    public RecoveryStallFence(final long deadlineMs) {
        this.deadlineMs = deadlineMs;
    }

    /** Caught up: latches {@code everCaughtUp} and clears the clock, so the next re-walk is timed afresh. */
    public void onCaughtUp() {
        everCaughtUp = true;
        recoveryStartMs = 0;
    }

    /**
     * Evaluates one not-caught-up observation. The first of an episode, and every one that finds the frontier
     * advanced, only re-anchors the clock — the deadline is always measured from the last sign of progress.
     * @param nowMs         monotonic clock reading
     * @param clusterSeqNo  the highest clusterSeqNo dispatched so far
     * @param historyHole   whether the replayed history has a hole after that frame
     * @return true once recovery has dispatched nothing for at least the deadline, on an instance that has
     *         been caught up before or stands before a hole; always false for any other cold start
     */
    public boolean onNotCaughtUp(final long nowMs, final long clusterSeqNo, final boolean historyHole) {
        if (!everCaughtUp && !historyHole) {
            recoveryStartMs = 0;
            return false;
        }
        if (recoveryStartMs == 0 || clusterSeqNo != lastClusterSeqNo) {
            lastClusterSeqNo = clusterSeqNo;
            recoveryStartMs = nowMs;
            return false;
        }
        return (nowMs - recoveryStartMs) >= deadlineMs;
    }

    /** The fence's detail for a hole that outlasted the deadline. */
    static String holeDetail(final long clusterSeqNo, final long deadlineMs) {
        return "the replayed history has a hole after clusterSeqNo=" + clusterSeqNo + " that no replay closed for >" +
            deadlineMs + "ms";
    }
}
