package org.limitless.seqeron.app;

/**
 * Why a producer may no longer act. Each is terminal and latched: the façade releases its cluster session
 * so a standby can take over, rather than carrying on behind a view of the log it cannot trust.
 */
public enum ClusterError {
    /**
     * The cluster closed this session, or a new leader never arrived, on a gateway instance that had announced its
     * activation on it; or no new session replaced it in time on any other. This instance can never be promoted
     * again.
     */
    CLUSTER_SESSION_LOST,
    /** An own frame came back differing from the oldest pending one, so what reached the log cannot be counted. */
    INGRESS_CONFIRM_FAULTED,
    /**
     * Recovery has dispatched nothing for the deadline, on an instance that had caught up before; only a designated
     * gateway instance or the leader's replica fences, any other logs it.
     */
    RECOVERY_STALLED,
    /**
     * No {@code ClusterHeartbeat} for the deadline: this process has stopped seeing its node's queue. Fences as
     * {@link #RECOVERY_STALLED} does.
     */
    QUEUE_STALLED,
    /**
     * This instance's snapshot of a round differs from its source's sequenced one: its state is not the log's (A-7).
     */
    SNAPSHOT_DIVERGED,
    /**
     * This instance has a snapshot it cannot restore: a format or header version this build does not read, or a file
     * whose records fail the {@code SnapshotEnd} the log holds for them.
     */
    SNAPSHOT_UNRESTORABLE,
    /** A group this instance addresses is not in the log's group table (A-9). */
    GROUP_UNKNOWN,
    /**
     * A hosted client broke the host protocol, for instance by opening a connection under an id the façade did not
     * allocate.
     */
    CLIENT_PROTOCOL,
    /**
     * A {@link Consumer}'s queue is under a {@code <snapshots>} policy, which only a client that writes and restores
     * snapshots can follow: an {@link Application} with a {@link SnapshotListener}.
     */
    SNAPSHOTTED_QUEUE,
    /**
     * This node's history does not hold what this instance needs: its queue starts after {@code groupSeqNo} 1 and no
     * snapshot this instance has reaches it, the Replayer refused to resume where this instance stands, or the replayed
     * history has a hole that did not close within the recovery-stall timeout. A restart repeats the first until a
     * peer's snapshot file is copied in.
     */
    HISTORY_MISSING
}
