package org.limitless.seqeron.app;

import org.limitless.seqeron.sequencer.client.PendingSends;

/**
 * A producer's lost-ingress fence: frames pending and none of them settling for a deadline, while the producer follows
 * its queue live on one session. A lost frame followed by a later own frame already faults {@link PendingSends}; this
 * covers a loss with nothing behind it, and neither a leadership change nor a closed session to bound it. Closing the
 * session then makes the boundary: the cluster appends nothing from a session once it closes it, so its
 * {@code SessionClosed} settles what was lost.
 *
 * <p><b>Re-anchored by anything that is not that wait</b>: a frame settling, a new session, nothing pending, or
 * falling behind the queue, whose frames then arrive late rather than not at all.
 *
 * <p>Single-threaded, like every block here. The C# twin is {@code App/IngressLossFence.cs}; keep the two in step.
 */
final class IngressLossFence {
    private final long deadlineMs;

    private long anchorMs;
    private long settled = -1;
    private long sessionId;

    /**
     * @param deadlineMs how long pending frames may stand still on a live queue before they are taken as lost
     */
    IngressLossFence(final long deadlineMs) {
        this.deadlineMs = deadlineMs;
    }

    /**
     * @param nowMs     monotonic clock reading
     * @param live      whether the receiver is caught up with the queue
     * @param pending   frames tracked and not yet seen, {@link PendingSends#size()}
     * @param settled   {@link PendingSends#settled()}
     * @param sessionId the cluster session the sender holds
     * @return whether the pending frames have stood still for the deadline
     */
    boolean isLost(final long nowMs, final boolean live, final int pending, final long settled, final long sessionId) {
        if (!live || pending == 0 || settled != this.settled || sessionId != this.sessionId) {
            this.settled = settled;
            this.sessionId = sessionId;
            anchorMs = nowMs;
            return false;
        }
        return nowMs - anchorMs >= deadlineMs;
    }
}
