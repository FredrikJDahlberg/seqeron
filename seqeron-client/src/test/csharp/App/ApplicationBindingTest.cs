using Xunit;

namespace Org.Limitless.Seqeron.App;

/// <summary>
/// When <see cref="ApplicationBinding"/> asks for a binding, when it holds one, and when another session has taken it.
/// Case for case with <c>ApplicationBindingTest.java</c>.
/// </summary>
public class ApplicationBindingTest
{
    private const int Member = 1;
    private const long Session = 7;
    private const long Other = 8;
    private const long Term = 3;

    private readonly ApplicationBinding _binding = new ApplicationBinding(Member, false);

    [Fact(DisplayName = "a replica that may act asks until its own start comes back, and is then bound")]
    public void AsksUntilBoundByItsOwnStart()
    {
        Assert.False(_binding.ShouldStart(false, Session, Term));
        Assert.True(_binding.ShouldStart(true, Session, Term));
        _binding.OnStartSent(Session);
        Assert.True(_binding.ShouldStart(true, Session, Term));
        Assert.False(_binding.IsBound(Session, Term));
        Assert.False(_binding.OnApplicationStarted(Session, Term, Session));
        Assert.True(_binding.IsBound(Session, Term));
        Assert.False(_binding.ShouldStart(true, Session, Term));
    }

    [Fact(DisplayName = "a new term or a new session asks again")]
    public void ANewTermOrSessionAsksAgain()
    {
        _binding.OnStartSent(Session);
        _binding.OnApplicationStarted(Session, Term, Session);
        Assert.False(_binding.IsBound(Session, Term + 1));
        Assert.True(_binding.ShouldStart(true, Session, Term + 1));
        Assert.True(_binding.ShouldStart(true, Other, Term));
    }

    [Fact(DisplayName =
              "a shut gate opens only for a live replica that is bound with nothing pending; an open one stays open")]
    public void AShutGateWaitsForWhatIsPending()
    {
        _binding.OnStartSent(Session);
        Assert.False(_binding.MayOpen(true, false, false, Session, Term));
        _binding.OnApplicationStarted(Session, Term, Session);
        Assert.True(_binding.MayOpen(true, false, false, Session, Term));
        Assert.False(_binding.MayOpen(true, false, true, Session, Term));
        Assert.True(_binding.MayOpen(true, true, true, Session, Term));
        Assert.False(_binding.MayOpen(false, true, false, Session, Term));
        _binding.OnApplicationStarted(Other, Term + 1, Session);
        Assert.False(_binding.MayOpen(true, true, false, Session, Term));
    }

    [Fact(DisplayName = "history replayed before the replica first asked is its predecessors', not a takeover")]
    public void HistoryIsNoTakeover()
    {
        Assert.False(_binding.OnApplicationStarted(Other, Term, Session));
        Assert.False(_binding.IsTakenOver);
        Assert.True(_binding.ShouldStart(true, Session, Term));
    }

    [Fact(DisplayName =
              "another session's start after this replica's own takes the application, until a later term it leads")]
    public void AnotherSessionTakesItUntilALaterTermItLeads()
    {
        _binding.OnStartSent(Session);
        _binding.OnApplicationStarted(Session, Term, Session);
        Assert.True(_binding.OnApplicationStarted(Other, Term + 1, Session));
        Assert.True(_binding.IsTakenOver);
        Assert.False(_binding.IsBound(Session, Term));
        Assert.False(_binding.ShouldStart(true, Session, Term + 1));

        _binding.OnLeadershipChanged(Term + 1, Member);
        Assert.True(_binding.IsTakenOver);
        _binding.OnLeadershipChanged(Term + 2, Member + 1);
        Assert.True(_binding.IsTakenOver);
        _binding.OnLeadershipChanged(Term + 3, Member);
        Assert.False(_binding.IsTakenOver);
        Assert.True(_binding.ShouldStart(true, Session, Term + 3));
    }

    [Fact(DisplayName = "the replica's own start on the session it replaced is no takeover")]
    public void ItsOwnEarlierSessionIsNoTakeover()
    {
        _binding.OnStartSent(Session);
        Assert.False(_binding.OnApplicationStarted(Session, Term, Other));
        Assert.False(_binding.IsTakenOver);
        Assert.False(_binding.IsBound(Other, Term));
    }

    [Fact(DisplayName = "off the cluster, a takeover lasts whatever leads")]
    public void OffTheClusterATakeoverLasts()
    {
        var offCluster = new ApplicationBinding(Member, true);
        offCluster.OnStartSent(Session);
        Assert.True(offCluster.OnApplicationStarted(Other, Term, Session));
        offCluster.OnLeadershipChanged(Term + 1, Member);
        Assert.True(offCluster.IsTakenOver);
    }
}
