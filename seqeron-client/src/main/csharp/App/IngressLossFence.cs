using Org.Limitless.Seqeron.Sequencer.Client;

namespace Org.Limitless.Seqeron.App;

/// <summary>
/// A producer's lost-ingress fence: frames pending and none of them settling for a deadline, while the producer follows
/// its queue live on one session. A lost frame followed by a later own frame already faults
/// <see cref="PendingSends"/>; this covers a loss with nothing behind it, and neither a leadership change nor a closed
/// session to bound it. Closing the session then makes the boundary: the cluster appends nothing from a session once it
/// closes it, so its <c>SessionClosed</c> settles what was lost.
/// <para><b>Re-anchored by anything that is not that wait</b>: a frame settling, a new session, nothing pending, or
/// falling behind the queue, whose frames then arrive late rather than not at all.</para>
/// <para>Single-threaded, like every block here. <c>IngressLossFence.java</c> is its twin; keep the two in
/// step.</para>
/// </summary>
internal sealed class IngressLossFence
{
    private readonly long _deadlineMs;

    private long _anchorMs;
    private long _settled = -1;
    private long _sessionId;

    /// <summary>A fence anchored at its first reading.</summary>
    /// <param name="deadlineMs">how long pending frames may stand still on a live queue before they are taken as
    /// lost</param>
    public IngressLossFence(long deadlineMs)
    {
        _deadlineMs = deadlineMs;
    }

    /// <summary>Whether the pending frames have stood still for the deadline.</summary>
    /// <param name="nowMs">monotonic clock reading</param>
    /// <param name="live">whether the receiver is caught up with the queue</param>
    /// <param name="pending">frames tracked and not yet seen, <see cref="PendingSends.Count"/></param>
    /// <param name="settled"><see cref="PendingSends.Settled"/></param>
    /// <param name="sessionId">the cluster session the sender holds</param>
    /// <returns>true once they have</returns>
    public bool IsLost(long nowMs, bool live, int pending, long settled, long sessionId)
    {
        if (!live || pending == 0 || settled != _settled || sessionId != _sessionId)
        {
            _settled = settled;
            _sessionId = sessionId;
            _anchorMs = nowMs;
            return false;
        }
        return nowMs - _anchorMs >= _deadlineMs;
    }
}
