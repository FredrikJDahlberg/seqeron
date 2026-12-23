package org.limitless.seqeron.sequencer.client;

import org.agrona.DirectBuffer;

/**
 * What {@link IngressPublisher} tells, and asks, about each frame it places, so a producer confirms its
 * ingress on the queue without handling a frame itself; and what the sender tells, and asks, about a leader
 * change. A frame sent after an election would land in the new term ahead of older frames that election lost, so
 * nothing new is sent while the hold is on, which the sender's {@code NewLeader} starts. {@link PendingSends} is the
 * implementation; the C++ twin is {@code sequencer/client/IngressTracker.hpp}.
 */
public interface IngressTracker {
    /** The longest payload or system event body a tracked frame may carry; a longer one is refused. */
    int maxBodyLength();

    /** Whether another frame can be tracked; one that cannot must not be sent. */
    boolean isFull();

    /** A frame just placed, with the sender's {@code clusterSessionId()} and {@code leadershipTermId()}. */
    void track(DirectBuffer frame, int length, long clusterSessionId, long leadershipTermId);

    /** Egress named a new leader, for this term. */
    void onNewLeader(long leadershipTermId);

    /** Whether frames from an earlier term may still have to be settled ahead of any new one. */
    boolean isHolding();
}
