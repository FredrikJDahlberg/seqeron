#pragma once

#include <cstdint>

namespace org::limitless::seqeron::app {

// Why a producer may no longer act. Each is terminal and latched: the façade releases its cluster session
// so a standby can take over, rather than carrying on behind a view of the log it cannot trust. The Java
// twin is app/ClusterError.java; keep the two in step.
enum class ClusterError : std::uint8_t
{
    // The cluster closed this session, or a new leader never arrived, on a gateway instance that had announced its
    // activation on it; or no new session replaced it in time on any other. This instance can never be promoted
    // again.
    ClusterSessionLost,
    // An own frame came back differing from the oldest pending one, so what reached the log cannot be counted.
    IngressConfirmFaulted,
    // Recovery has dispatched nothing for the deadline, on an instance that had caught up before; only a designated
    // gateway instance or the leader's replica fences, any other logs it.
    RecoveryStalled,
    // No ClusterHeartbeat for the deadline: this process has stopped seeing its node's queue. Fences as RecoveryStalled
    // does.
    QueueStalled,
    // This instance's snapshot of a round differs from its source's sequenced one: its state is not the log's (A-7).
    SnapshotDiverged,
    // This instance's source has a snapshot it cannot restore: a format or header version this build does not
    // read, or records that fail the check the Replayer indexed them by.
    SnapshotUnrestorable,
    // A group this instance addresses is not in the log's group table (A-9).
    GroupUnknown,
    // A hosted client broke the host protocol, for instance by opening a connection under an id the façade did not
    // allocate.
    ClientProtocol,
    // A Consumer's queue is under a <snapshots> policy, which only a client that writes and restores snapshots can
    // follow: an Application with a snapshot listener.
    SnapshottedQueue,
    // This node's history does not hold what this instance needs: its queue starts after groupSeqNo 1 and no snapshot
    // this instance has reaches it, the Replayer refused to resume where this instance stands, or the replayed history
    // has a hole that did not close within the recovery-stall timeout. A restart repeats the first until a peer's
    // snapshot file is copied in.
    HistoryMissing,
};

/**
 * The error's name, for a log line.
 *
 * @param error the error to name
 * @return its name in upper snake case, e.g. "QUEUE_STALLED"
 */
inline const char* clusterErrorName(const ClusterError error)
{
    switch (error)
    {
        case ClusterError::ClusterSessionLost:
            return "CLUSTER_SESSION_LOST";
        case ClusterError::IngressConfirmFaulted:
            return "INGRESS_CONFIRM_FAULTED";
        case ClusterError::RecoveryStalled:
            return "RECOVERY_STALLED";
        case ClusterError::QueueStalled:
            return "QUEUE_STALLED";
        case ClusterError::SnapshotDiverged:
            return "SNAPSHOT_DIVERGED";
        case ClusterError::SnapshotUnrestorable:
            return "SNAPSHOT_UNRESTORABLE";
        case ClusterError::GroupUnknown:
            return "GROUP_UNKNOWN";
        case ClusterError::ClientProtocol:
            return "CLIENT_PROTOCOL";
        case ClusterError::SnapshottedQueue:
            return "SNAPSHOTTED_QUEUE";
        case ClusterError::HistoryMissing:
            return "HISTORY_MISSING";
    }
    return "UNKNOWN";
}

} // namespace org::limitless::seqeron::app
