namespace Org.Limitless.Seqeron.App;

/// <summary>
/// Whether an application replica's session is bound to its application (spec S-10), when to ask for that, and when
/// another session has taken the application from it. The replica's gate opens only once its own
/// <c>ApplicationStarted</c> is on its queue for the session and term it acts in: by then it has seen everything the
/// application's earlier sessions will ever have sequenced, so nothing they sent is dispatched again.
/// <para><b>Taken over</b>: another session's <c>ApplicationStarted</c> after this replica sent its own. What it has
/// pending will be refused, so it is dropped, and the replica asks again only once a later term makes its member
/// leader; off the cluster, where the last binding wins, never. History replayed before the replica first asked is no
/// takeover: it is its predecessors'.</para>
/// <para>Single-threaded. <c>ApplicationBinding.java</c> is its twin; keep the two in step.</para>
/// </summary>
internal sealed class ApplicationBinding
{
    private const long None = -1;

    private readonly int _memberId;
    private readonly bool _offCluster;

    private long _sentSession = None;
    private long _boundSession = None;
    private long _boundTerm = None;
    private bool _takenOver;
    private long _takenOverTerm = None;

    /// <summary>A binding not yet asked for.</summary>
    /// <param name="memberId">the member the replica runs on</param>
    /// <param name="offCluster">whether it runs on no member</param>
    public ApplicationBinding(int memberId, bool offCluster)
    {
        _memberId = memberId;
        _offCluster = offCluster;
    }

    /// <summary>Whether another session has taken the application, and this replica may not ask again yet.</summary>
    public bool IsTakenOver => _takenOver;

    /// <summary>Whether to send an <c>ApplicationStarted</c> now.</summary>
    /// <param name="mayAct">whether the replica may act: caught up, holding a session, and its member leads or it is
    /// off the cluster, with its gate shut and nothing pending, so no earlier one is still in flight</param>
    /// <param name="session">the cluster session it holds</param>
    /// <param name="term">the term of its queue's latest <c>LeadershipChanged</c></param>
    public bool ShouldStart(bool mayAct, long session, long term)
    {
        return mayAct && !_takenOver && !IsBound(session, term);
    }

    /// <summary>An <c>ApplicationStarted</c> was placed on <paramref name="session"/>.</summary>
    /// <param name="session">the session it went out on</param>
    public void OnStartSent(long session)
    {
        _sentSession = session;
    }

    /// <summary>Whether the replica's own <c>ApplicationStarted</c> for the session and term is on its
    /// queue.</summary>
    /// <param name="session">the cluster session it holds</param>
    /// <param name="term">the term it acts in</param>
    public bool IsBound(long session, long term)
    {
        return _boundSession == session && _boundTerm == term;
    }

    /// <summary>Whether the gate may be open. A shut one opens only once the replica is bound and nothing it sent is
    /// still unseen: a replica that lost its place on the queue is bound all along, and a reply in flight would be sent
    /// again.</summary>
    /// <param name="live">whether the replica is caught up and holds a session</param>
    /// <param name="isOpen">whether the gate is open now</param>
    /// <param name="hasPending">whether a frame of its own has not been on its queue yet</param>
    /// <param name="session">the cluster session it holds</param>
    /// <param name="term">the term of its queue's latest <c>LeadershipChanged</c></param>
    public bool MayOpen(bool live, bool isOpen, bool hasPending, long session, long term)
    {
        return live && !_takenOver && (isOpen || (!hasPending && IsBound(session, term)));
    }

    /// <summary>An <c>ApplicationStarted</c> for this replica's application off its queue.</summary>
    /// <param name="session">the session it bound</param>
    /// <param name="term">the term it names</param>
    /// <param name="currentSession">the session the replica holds</param>
    /// <returns>whether another session took the application from this replica: drop what it has pending</returns>
    public bool OnApplicationStarted(long session, long term, long currentSession)
    {
        if (session == currentSession)
        {
            _boundSession = session;
            _boundTerm = term;
            return false;
        }
        if (_sentSession == None || session == _sentSession)
        {
            return false;
        }
        _takenOver = true;
        _takenOverTerm = term;
        _boundSession = None;
        return true;
    }

    /// <summary>A <c>LeadershipChanged</c>: a later term this replica's member leads lets it ask again.</summary>
    /// <param name="term">the term it opens</param>
    /// <param name="leaderMemberId">the member that leads in it</param>
    public void OnLeadershipChanged(long term, int leaderMemberId)
    {
        if (_takenOver && !_offCluster && leaderMemberId == _memberId && term > _takenOverTerm)
        {
            _takenOver = false;
        }
    }
}
