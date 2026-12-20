namespace Org.Limitless.Seqeron.App;

/// <summary>What an application does that <see cref="Application"/> cannot do for it. Only
/// <see cref="OnLeadershipChanged"/>, <see cref="OnSequenced"/> and <see cref="OnFenced"/> must be implemented; the
/// rest do nothing by default.</summary>
public interface IApplicationListener
{
    /// <summary>The log's group table, once, before the gate first opens: what
    /// <see cref="Application.Publish(ushort, int, Adaptive.Agrona.IDirectBuffer, int, int)"/> takes its masks
    /// from.</summary>
    void OnGroupsResolved(GroupDirectory directory)
    {
    }

    /// <summary>
    /// The leader gate crossed an edge: true when this replica may do leader-only work — caught up, and its own node
    /// leads, or off the cluster caught up alone — false when it may not. <b>Every leadership change closes an open
    /// gate</b>, so false is where <see cref="OutstandingWork{TWork}.OnNotLeader"/> belongs: anything this
    /// node submitted and has not seen on its queue may have gone with the election, is not resent, and is for the next
    /// opening to submit again. That opening waits until this replica's <c>ApplicationStarted</c> is on the queue,
    /// behind everything the application's earlier sessions had sequenced, so what did land has been through
    /// <see cref="OnSequenced"/> by then and is never submitted twice. False also comes before <see cref="OnFenced"/>
    /// when this replica fences with its gate open.
    /// </summary>
    void OnLeadershipChanged(bool leading);

    /// <summary>One application payload off this node's queue, in <c>clusterSeqNo</c> order.</summary>
    void OnSequenced(Payload payload);

    /// <summary>Every transition to caught-up, the first included.</summary>
    void OnCaughtUp(long clusterSeqNo)
    {
    }

    /// <summary>
    /// The cluster clock's tick (spec §7), once a second. It is the one time source that keeps advancing while every
    /// producer is silent, which is exactly when a watchdog must still fire, and it is identical on every node — so a
    /// timer driven by it decides the same thing everywhere.
    /// </summary>
    void OnClusterHeartbeat(long clusterTimeNs, long receiveTimeNs)
    {
    }

    /// <summary>Once, latched: this replica may no longer act. Exiting is the usual way — its restart
    /// re-walks.</summary>
    void OnFenced(ClusterError fence, string detail);
}
