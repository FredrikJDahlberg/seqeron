namespace Org.Limitless.Seqeron.App;

/// <summary>
/// A gateway's recovery-stall fence: recovery dispatching nothing for a deadline, once this instance has been
/// caught up at least once. It covers the state a queue-silence watchdog cannot, because that watchdog is gated on
/// <c>IsCaughtUp</c>: a recovery that never converges would otherwise keep an active gateway serving behind a view
/// of the log frozen at a hole it cannot close.
/// <para><b>Progress, not elapsed recovery.</b> A converging re-walk always advances the <c>clusterSeqNo</c> it has
/// dispatched and a non-converging one never does, so timing elapsed recovery would fence the very path a recovery
/// takes. Before the first catch-up it is armed only by a hole in the replayed history: a cold start may otherwise
/// wait or replay for a time with no useful bound, but none of that closes a hole.</para>
/// <para>A fence, where <c>ReplayerRecovery.CheckRecoveryProgress</c> is the alarm on the same predicate; set this
/// deadline longer. <c>RecoveryStallFence.java</c> and <c>app/detail/RecoveryStallFence.hpp</c> are its twins;
/// keep the three in step.</para>
/// </summary>
internal sealed class RecoveryStallFence
{
    private readonly long _deadlineMs;

    private bool _everCaughtUp;

    // When the current no-progress episode started being timed; 0 = no episode currently timed.
    private long _recoveryStartMs;

    // The dispatched frontier at the last observation; only meaningful while an episode is timed.
    private long _lastClusterSeqNo;

    /// <summary>A fence with no episode timed yet.</summary>
    /// <param name="deadlineMs">how long recovery may dispatch nothing, once caught up before, before it is
    /// declared unconvergent; generous against a normal re-walk's seconds</param>
    public RecoveryStallFence(long deadlineMs)
    {
        _deadlineMs = deadlineMs;
    }

    /// <summary>Caught up: latches <c>everCaughtUp</c> and clears the clock, so the next re-walk is timed
    /// afresh.</summary>
    public void OnCaughtUp()
    {
        _everCaughtUp = true;
        _recoveryStartMs = 0;
    }

    /// <summary>Evaluates one not-caught-up observation. The first of an episode, and every one that finds the
    /// frontier advanced, only re-anchors the clock — the deadline is always measured from the last sign of
    /// progress.</summary>
    /// <param name="nowMs">monotonic clock reading</param>
    /// <param name="clusterSeqNo">the highest clusterSeqNo dispatched so far</param>
    /// <param name="historyHole">whether the replayed history has a hole after that frame</param>
    /// <returns>true once recovery has dispatched nothing for at least the deadline, on an instance that has been
    /// caught up before or stands before a hole; always false for any other cold start</returns>
    public bool OnNotCaughtUp(long nowMs, long clusterSeqNo, bool historyHole)
    {
        if (!_everCaughtUp && !historyHole)
        {
            _recoveryStartMs = 0;
            return false;
        }
        if (_recoveryStartMs == 0 || clusterSeqNo != _lastClusterSeqNo)
        {
            _lastClusterSeqNo = clusterSeqNo;
            _recoveryStartMs = nowMs;
            return false;
        }
        return (nowMs - _recoveryStartMs) >= _deadlineMs;
    }

    /// <summary>The fence's detail for a hole that outlasted the deadline.</summary>
    internal static string HoleDetail(long clusterSeqNo, long deadlineMs) =>
        "the replayed history has a hole after clusterSeqNo=" + clusterSeqNo + " that no replay closed for >" +
        deadlineMs + "ms";
}
