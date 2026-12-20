using Xunit;

namespace Org.Limitless.Seqeron.App;

/// <summary>
/// When <see cref="IngressLossFence"/> takes pending frames as lost, and what re-anchors it. Case for case with
/// <c>IngressLossFenceTest.java</c>.
/// </summary>
public class IngressLossFenceTest
{
    private const long DeadlineMs = 10_000;
    private const long Session = 7;

    private readonly IngressLossFence _fence = new IngressLossFence(DeadlineMs);

    [Fact(DisplayName = "pending frames that stand still on a live queue for the deadline are lost")]
    public void FramesStandingStillForTheDeadlineAreLost()
    {
        Assert.False(_fence.IsLost(0, true, 1, 5, Session));
        Assert.False(_fence.IsLost(DeadlineMs - 1, true, 1, 5, Session));
        Assert.True(_fence.IsLost(DeadlineMs, true, 1, 5, Session));
    }

    [Fact(DisplayName = "a frame settling re-anchors the deadline")]
    public void AFrameSettlingReAnchors()
    {
        _fence.IsLost(0, true, 2, 5, Session);
        Assert.False(_fence.IsLost(DeadlineMs - 1, true, 1, 6, Session));
        Assert.False(_fence.IsLost(DeadlineMs, true, 1, 6, Session));
        Assert.True(_fence.IsLost(2 * DeadlineMs - 1, true, 1, 6, Session));
    }

    [Fact(DisplayName = "nothing pending, or a queue not followed live, is never timed")]
    public void NothingPendingOrNotLiveIsNeverTimed()
    {
        _fence.IsLost(0, true, 1, 5, Session);
        Assert.False(_fence.IsLost(DeadlineMs, false, 1, 5, Session));
        Assert.False(_fence.IsLost(2 * DeadlineMs - 1, true, 1, 5, Session));
        Assert.False(_fence.IsLost(3 * DeadlineMs, true, 0, 5, Session));
    }

    [Fact(DisplayName = "a replacement session is not held to the old one's deadline")]
    public void AReplacementSessionReAnchors()
    {
        _fence.IsLost(0, true, 1, 5, Session);
        Assert.False(_fence.IsLost(DeadlineMs, true, 1, 5, Session + 1));
        Assert.True(_fence.IsLost(2 * DeadlineMs, true, 1, 5, Session + 1));
    }
}
