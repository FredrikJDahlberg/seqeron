using System;
using System.Collections.Generic;
using Adaptive.Agrona;
using Adaptive.Agrona.Concurrent;
using Org.Limitless.Seqeron.Protocol;
using Org.Limitless.Seqeron.Replayer.Client;
using Xunit;
using Frame = Org.Limitless.Seqeron.Sbe.Frame;

namespace Org.Limitless.Seqeron.Sequencer.Client;

/// <summary>
/// Unit tests for counting a producer's own frames back off its queue. Frames are real ingress frames; each payload is
/// one int, so a test names a frame by its number. Case for case with <c>PendingSendsTest.java</c> and
/// <c>PendingSendsTest.cpp</c>.
/// </summary>
public class PendingSendsTest
{
    private const int Capacity = 4;
    private const long Own = 4242;
    private const long Sibling = 4343;
    private const int PayloadId = 6;

    // Takes resends as the cluster's new leader would, recording each frame's number, until told to refuse.
    private sealed class FakeSender : IIngressSender
    {
        public readonly List<int> Sent = new List<int>();
        public long Session = Own;
        public long Term;
        public int AcceptsLeft = int.MaxValue;

        public FakeSender(long term)
        {
            Term = term;
        }

        public bool Send(IDirectBuffer frame, int length)
        {
            if (AcceptsLeft == 0)
            {
                return false;
            }
            AcceptsLeft--;
            Sent.Add(frame.GetInt(FrameLayer.MinIngressLength));
            return true;
        }

        public long ClusterSessionId => Session;

        public long LeadershipTermId => Term;
    }

    private readonly PendingSends _pending = new PendingSends(Capacity);
    private readonly SystemFrame _envelope = new SystemFrame();
    private readonly UnsafeBuffer _frame = new UnsafeBuffer(new byte[FrameLayer.MaxIngressLength]);
    private readonly byte[] _bodyBytes = new byte[sizeof(int)];
    private readonly UnsafeBuffer _body;

    public PendingSendsTest()
    {
        _body = new UnsafeBuffer(_bodyBytes);
    }

    [Fact(DisplayName = "every frame seen on its own queue leaves nothing pending")]
    public void EveryFrameSeenLeavesNothingPending()
    {
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        Assert.Equal(2, _pending.Count);
        Arrive(Own, 1);
        Arrive(Own, 2);
        Assert.Equal(0, _pending.Count);
        Assert.Equal(0, _pending.Missing());
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName = "copies sized to the longest body stay whole beside each other, and are resent as they were sent")]
    public void CopiesAtTheLimitDoNotOverlap()
    {
        const int limit = 33; // the slot rounds up to 64 bytes
        var sized = new PendingSends(3, limit);
        var publisher = new IngressPublisher(sized);
        var recorder = new Recorder();
        for (int n = 1; n <= 3; n++)
        {
            var bytes = new byte[limit];
            Array.Fill(bytes, (byte)n);
            publisher.PublishPayload(recorder, 1, 2, PayloadId, 1, new UnsafeBuffer(bytes), limit);
        }

        recorder.LeadershipTermId = 2;
        sized.OnLeadershipChanged(2);
        Assert.Equal(3, sized.ResendMissing(recorder));
        for (int n = 0; n < 3; n++)
        {
            Assert.Equal(recorder.Bodies[n], recorder.Bodies[3 + n]);
        }
    }

    private sealed class Recorder : IIngressSender
    {
        public readonly List<byte[]> Bodies = new List<byte[]>();

        public bool Send(IDirectBuffer frame, int length)
        {
            var copy = new byte[length - FrameLayer.MinIngressLength];
            frame.GetBytes(FrameLayer.MinIngressLength, copy, 0, copy.Length);
            Bodies.Add(copy);
            return true;
        }

        public long ClusterSessionId => Own;

        public long LeadershipTermId { get; set; } = 1;
    }

    [Fact(DisplayName = "the limit cannot change while a frame is pending")]
    public void LimitIsFixedWhileAFrameIsPending()
    {
        Send(Own, 1, 1);
        Assert.Throws<InvalidOperationException>(() => _pending.SetMaxBodyLength(64));
        Arrive(Own, 1);
        _pending.SetMaxBodyLength(64);
        Assert.Equal(64, _pending.MaxBodyLength);
    }

    [Fact(DisplayName = "a leader change after every frame came back loses nothing")]
    public void LeaderChangeAfterEveryFrameLosesNothing()
    {
        Send(Own, 1, 1);
        Arrive(Own, 1);
        _pending.OnLeadershipChanged(2);
        Assert.Equal(0, _pending.Missing());
        Assert.Equal(0, _pending.Count);
    }

    [Fact(DisplayName = "frames not seen before a later term's LeadershipChanged are missing")]
    public void FramesNotSeenBeforeALaterTermAreMissing()
    {
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        Send(Own, 1, 3);
        Arrive(Own, 1);
        Assert.Equal(0, _pending.Missing()); // still pending until a later term closes the count
        _pending.OnLeadershipChanged(2);
        Assert.Equal(2, _pending.Missing());
        Assert.Equal(2, _pending.Count);
    }

    [Fact(DisplayName = "the LeadershipChanged that opens a frame's own term does not count it missing")]
    public void OwnTermsLeadershipChangedDoesNotCountIt()
    {
        // A queue still replaying history reaches term 1's opening frame after frames stamped 1 went out.
        Send(Own, 1, 1);
        _pending.OnLeadershipChanged(1);
        Assert.Equal(0, _pending.Missing());
        Arrive(Own, 1);
        Assert.Equal(0, _pending.Count);
    }

    [Fact(DisplayName = "a frame stamped with a term the queue has already closed is missing at once")]
    public void StaleTermFrameIsMissingAtOnce()
    {
        // The queue showed the new term before egress brought the NewLeader, so the leader dropped this frame.
        _pending.OnLeadershipChanged(2);
        Send(Own, 1, 1);
        Assert.Equal(1, _pending.Missing());
    }

    [Fact(DisplayName = "a replaced session's lost frames stay missing while the new session's come back")]
    public void ReplacedSessionsLostFramesStayMissing()
    {
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        _pending.OnLeadershipChanged(2);
        Send(Own + 1, 2, 3);
        Send(Own + 1, 2, 4);
        Arrive(Own + 1, 3);
        Arrive(Own + 1, 4);
        Assert.Equal(2, _pending.Missing());
        Assert.Equal(2, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName = "the sibling's frames under the same sourceId are ignored")]
    public void SiblingFramesAreIgnored()
    {
        Send(Own, 1, 1);
        Arrive(Sibling, 1);
        Arrive(Sibling, 7);
        Assert.Equal(1, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName = "an own frame that differs from the oldest pending copy latches the fault")]
    public void OwnFrameDifferingFromOldestCopyLatchesFault()
    {
        // The sequencer rejected frame 1 (S-7), so frame 2 is the next own frame on the queue.
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        Arrive(Own, 2);
        Assert.True(_pending.IsFaulted);
    }

    [Fact(DisplayName = "an own system frame comes back like an application one")]
    public void OwnSystemFrameComesBack()
    {
        SendSystem(Own, 1, SystemFrame.ConnectionClosed, 1);
        Arrive(Own, true, SystemFrame.ConnectionClosed, 1);
        Assert.Equal(0, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName = "an application frame never matches a system one with the same id")]
    public void ApplicationFrameNeverMatchesSystemOne()
    {
        SendSystem(Own, 1, SystemFrame.ConnectionClosed, 1);
        Arrive(Own, false, SystemFrame.ConnectionClosed, 1);
        Assert.True(_pending.IsFaulted);
    }

    [Fact(DisplayName = "tracking into a full ring latches the fault")]
    public void TrackingIntoAFullRingLatchesFault()
    {
        for (int n = 0; n < Capacity; n++)
        {
            Send(Own, 1, n);
        }
        Assert.True(_pending.IsFull);
        Assert.False(_pending.IsFaulted);
        Send(Own, 1, Capacity);
        Assert.True(_pending.IsFaulted);
        Assert.Equal(Capacity, _pending.Count);
    }

    [Fact(DisplayName = "a new leader holds new sends until the older frames are seen")]
    public void NewLeaderHoldsUntilOlderFramesAreSeen()
    {
        Send(Own, 1, 1);
        _pending.OnNewLeader(2);
        Assert.True(_pending.IsHolding);
        Arrive(Own, 1);
        Assert.False(_pending.IsHolding);
    }

    [Fact(DisplayName = "a new term with nothing pending holds nothing")]
    public void NewTermWithNothingPendingHoldsNothing()
    {
        _pending.OnNewLeader(2);
        _pending.OnLeadershipChanged(2);
        Assert.False(_pending.IsHolding);
    }

    [Fact(DisplayName =
              "the queue's LeadershipChanged holds before the NewLeader comes, and nothing is resent until it does")]
    public void QueuesLeadershipChangedHoldsBeforeNewLeader()
    {
        var sender = new FakeSender(1);
        Send(Own, 1, 1);
        _pending.OnLeadershipChanged(2);
        Assert.True(_pending.IsHolding);
        Assert.Equal(0, _pending.ResendMissing(sender));
        Assert.Empty(sender.Sent);
    }

    [Fact(DisplayName = "the missing frames are resent oldest first, and that releases the hold")]
    public void MissingFramesAreResentOldestFirst()
    {
        var sender = new FakeSender(2);
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        Send(Own, 1, 3);
        Arrive(Own, 1);
        _pending.OnNewLeader(2);
        _pending.OnLeadershipChanged(2);
        Assert.Equal(2, _pending.ResendMissing(sender));
        Assert.Equal(new List<int> { 2, 3 }, sender.Sent);
        Assert.Equal(0, _pending.Missing());
        Assert.False(_pending.IsHolding);
        Arrive(Own, 2);
        Arrive(Own, 3);
        Assert.Equal(0, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName = "a resend cut short keeps holding, and the rest follow in order")]
    public void ResendCutShortKeepsHolding()
    {
        var sender = new FakeSender(2);
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        Send(Own, 1, 3);
        _pending.OnNewLeader(2);
        _pending.OnLeadershipChanged(2);
        sender.AcceptsLeft = 1;
        Assert.Equal(1, _pending.ResendMissing(sender));
        Assert.True(_pending.IsHolding);
        Assert.Equal(2, _pending.Missing());
        sender.AcceptsLeft = int.MaxValue;
        Assert.Equal(2, _pending.ResendMissing(sender));
        Assert.Equal(new List<int> { 1, 2, 3 }, sender.Sent);
        Assert.False(_pending.IsHolding);
        Arrive(Own, 1);
        Arrive(Own, 2);
        Arrive(Own, 3);
        Assert.Equal(0, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName = "a frame resent on a replaced session is matched on the new one")]
    public void ResentFrameMatchesOnTheNewSession()
    {
        var sender = new FakeSender(2) { Session = Own + 1 };
        Send(Own, 1, 1);
        _pending.OnNewLeader(2);
        _pending.OnLeadershipChanged(2);
        _pending.ResendMissing(sender);
        Arrive(Own, 1);
        Assert.Equal(1, _pending.Count);
        Arrive(Own + 1, 1);
        Assert.Equal(0, _pending.Count);
    }

    [Fact(DisplayName = "a resent frame lost again is resent again")]
    public void ResentFrameLostAgainIsResentAgain()
    {
        var sender = new FakeSender(2);
        Send(Own, 1, 1);
        _pending.OnNewLeader(2);
        _pending.OnLeadershipChanged(2);
        _pending.ResendMissing(sender);
        _pending.OnNewLeader(3);
        _pending.OnLeadershipChanged(3);
        Assert.True(_pending.IsHolding);
        Assert.Equal(1, _pending.Missing());
        sender.Term = 3;
        Assert.Equal(1, _pending.ResendMissing(sender));
        Assert.Equal(new List<int> { 1, 1 }, sender.Sent);
        Arrive(Own, 1);
        Assert.Equal(0, _pending.Count);
    }

    [Fact(DisplayName = "a full ring resends in place, in order")]
    public void FullRingResendsInPlace()
    {
        var sender = new FakeSender(2);
        for (int n = 0; n < Capacity; n++)
        {
            Send(Own, 1, n);
        }
        _pending.OnNewLeader(2);
        _pending.OnLeadershipChanged(2);
        Assert.Equal(Capacity, _pending.ResendMissing(sender));
        Assert.Equal(new List<int> { 0, 1, 2, 3 }, sender.Sent);
        for (int n = 0; n < Capacity; n++)
        {
            Arrive(Own, n);
        }
        Assert.Equal(0, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName = "frames not seen before their session's SessionClosed are missing, and hold")]
    public void FramesNotSeenBeforeTheirSessionClosedAreMissing()
    {
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        Send(Own, 1, 3);
        Arrive(Own, 1);
        SessionClosed(Own);
        Assert.Equal(2, _pending.Missing());
        Assert.True(_pending.IsHolding);
        Assert.True(_pending.IsClosed(Own));
    }

    [Fact(DisplayName = "another session's SessionClosed changes nothing")]
    public void AnotherSessionsCloseChangesNothing()
    {
        Send(Own, 1, 1);
        SessionClosed(Sibling);
        Assert.Equal(0, _pending.Missing());
        Assert.False(_pending.IsHolding);
        Assert.False(_pending.IsClosed(Sibling));
    }

    [Fact(DisplayName = "frames on a replaced session hold until its SessionClosed, then the lost ones are resent")]
    public void ReplacedSessionsFramesHoldUntilItsClose()
    {
        var sender = new FakeSender(1);
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        sender.Session = Own + 1;
        Assert.Equal(0, _pending.ResendMissing(sender));
        Assert.True(_pending.IsHolding, "the old session's frames are unsettled");
        Arrive(Own, 1);
        Assert.True(_pending.IsHolding);
        SessionClosed(Own);
        Assert.Equal(1, _pending.Missing());
        Assert.Equal(1, _pending.ResendMissing(sender));
        Assert.Equal(new List<int> { 2 }, sender.Sent);
        Assert.False(_pending.IsHolding);
        Arrive(Own + 1, 2);
        Assert.Equal(0, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName = "nothing is resent onto a session the queue has shown closed")]
    public void NothingIsResentOntoAClosedSession()
    {
        var sender = new FakeSender(1);
        Send(Own, 1, 1);
        SessionClosed(Own);
        Assert.Equal(0, _pending.ResendMissing(sender));
        Assert.Empty(sender.Sent);
        sender.Session = Own + 1;
        Assert.False(_pending.IsClosed(Own + 1));
        Assert.Equal(1, _pending.ResendMissing(sender));
        Assert.Equal(new List<int> { 1 }, sender.Sent);
    }

    [Fact(DisplayName = "a frame tracked on a session the queue has shown closed is missing at once")]
    public void FrameOnAClosedSessionIsMissingAtOnce()
    {
        Send(Own, 1, 1);
        Arrive(Own, 1);
        SessionClosed(Own);
        Assert.False(_pending.IsHolding);
        Send(Own, 1, 2);
        Assert.Equal(1, _pending.Missing());
        Assert.True(_pending.IsHolding);
    }

    [Fact(DisplayName = "a replaced session whose close never comes is settled by the term instead")]
    public void ReplacedSessionWithNoCloseIsSettledByTheTerm()
    {
        var sender = new FakeSender(2) { Session = Own + 1 };
        Send(Own, 1, 1);
        _pending.ResendMissing(sender);
        Assert.True(_pending.IsHolding);
        _pending.OnLeadershipChanged(2);
        Assert.Equal(1, _pending.ResendMissing(sender));
        Assert.False(_pending.IsHolding);
    }

    [Fact(DisplayName = "discarded frames are forgotten, and one that committed comes back matching nothing")]
    public void DiscardedSessionsFramesMatchNothing()
    {
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        _pending.OnNewLeader(2);
        Assert.True(_pending.IsHolding);
        Assert.Equal(2, _pending.DiscardUnconfirmed());
        Assert.Equal(0, _pending.Count);
        Assert.False(_pending.IsHolding);
        Arrive(Own, 1);
        Send(Own + 1, 2, 3);
        Arrive(Own + 1, 3);
        Assert.Equal(0, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName =
              "settled moves with each frame seen and each one resent, and stands still while the oldest waits")]
    public void SettledCountsFramesSeenAndResent()
    {
        var sender = new FakeSender(2);
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        Assert.Equal(0, _pending.Settled);
        Arrive(Own, 1);
        Assert.Equal(1, _pending.Settled);
        Arrive(Sibling, 7);
        Assert.Equal(1, _pending.Settled);
        _pending.OnLeadershipChanged(2);
        _pending.OnNewLeader(2);
        Assert.Equal(1, _pending.ResendMissing(sender));
        Assert.Equal(2, _pending.Settled);
        Arrive(Own, 2);
        Assert.Equal(3, _pending.Settled);
    }

    [Fact(DisplayName =
              "an ApplicationStarted pending at a LeadershipChanged is dropped, and the frames behind it are resent")]
    public void AnApplicationStartedIsDroppedAtALeadershipChange()
    {
        var sender = new FakeSender(2);
        TrackApplicationStarted(Own, 1);
        Send(Own, 1, 2);
        _pending.OnLeadershipChanged(2);
        Assert.Equal(1, _pending.Count);
        _pending.OnNewLeader(2);
        Assert.Equal(1, _pending.ResendMissing(sender));
        Assert.Equal(1, _pending.Count);
        Arrive(Own, 2);
        Assert.Equal(0, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName = "an ApplicationStarted missing with its closed session is dropped, not resent")]
    public void AnApplicationStartedMissingWithItsSessionIsDropped()
    {
        var sender = new FakeSender(1) { Session = Own + 1 };
        TrackApplicationStarted(Own, 1);
        SessionClosed(Own);
        Assert.Equal(0, _pending.ResendMissing(sender));
        Assert.Equal(0, _pending.Count);
    }

    [Fact(DisplayName =
              "DropMissing forgets what a leader change lost, sends nothing, and keeps a frame of the new term")]
    public void DroppedAtALeadershipChange()
    {
        var sender = new FakeSender(2);
        Send(Own, 1, 1);
        Send(Own, 1, 2);
        Send(Own, 2, 3);
        _pending.OnLeadershipChanged(2);
        Assert.Equal(2, _pending.DropMissing(sender));
        Assert.Empty(sender.Sent);
        Assert.Equal(2, _pending.Settled);
        Assert.Equal(1, _pending.Count); // the frame of the new term may still arrive
        Assert.False(_pending.IsHolding);
        Arrive(Own, 3);
        Assert.Equal(0, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName =
              "DropMissing leaves an unsettled frame pending: nothing is dropped before its boundary is on the queue")]
    public void NotDroppedBeforeTheBoundary()
    {
        var sender = new FakeSender(2);
        Send(Own, 1, 1);
        _pending.OnNewLeader(2);
        Assert.Equal(0, _pending.DropMissing(sender));
        Assert.True(_pending.IsHolding);
        Arrive(Own, 1);
        Assert.Equal(0, _pending.Count);
        Assert.False(_pending.IsFaulted);
    }

    [Fact(DisplayName = "DropMissing waits for the sender to have the new term, holding ingress until then")]
    public void NotDroppedBeforeTheNewLeader()
    {
        var sender = new FakeSender(1);
        Send(Own, 1, 1);
        _pending.OnLeadershipChanged(2);
        Assert.Equal(0, _pending.DropMissing(sender));
        Assert.True(_pending.IsHolding);
        sender.Term = 2;
        Assert.Equal(1, _pending.DropMissing(sender));
        Assert.False(_pending.IsHolding);
    }

    [Fact(DisplayName = "DropMissing forgets what a closed session lost once another replaces it, its "
                        + "ApplicationStarted uncounted")]
    public void DroppedWithAClosedSession()
    {
        var sender = new FakeSender(1);
        TrackApplicationStarted(Own, 1);
        Send(Own, 1, 1);
        SessionClosed(Own);
        Assert.Equal(0, _pending.DropMissing(sender)); // the sender still holds the closed session
        Assert.Equal(2, _pending.Count);
        sender.Session = Own + 1;
        Assert.Equal(1, _pending.DropMissing(sender));
        Assert.Equal(0, _pending.Count);
        Assert.Empty(sender.Sent);
    }

    private void TrackApplicationStarted(long session, long term)
    {
        var started = new UnsafeBuffer(new byte[Frame.ApplicationStarted.BlockLength]);
        _pending.Track(_frame,
                       _envelope.Wrap(_frame, 1, 2, session, SystemFrame.ApplicationStarted, started,
                                      Frame.ApplicationStarted.BlockLength),
                       session, term);
    }

    // Tracks application frame n as placed on session, stamped term.
    private void Send(long session, long term, int n)
    {
        _body.PutInt(0, n);
        _pending.Track(_frame, _envelope.WrapPayload(_frame, 1, 2, session, PayloadId, 1, _body, sizeof(int)), session,
                       term);
    }

    private void SendSystem(long session, long term, int eventType, int n)
    {
        _body.PutInt(0, n);
        _pending.Track(_frame, _envelope.Wrap(_frame, 1, 2, session, eventType, _body, sizeof(int)), session, term);
    }

    // Application frame n arriving on the queue from session.
    private void Arrive(long session, int n)
    {
        Arrive(session, false, PayloadId, n);
    }

    private void Arrive(long session, bool system, int id, int n)
    {
        _body.PutInt(0, n);
        _pending.OnSequenced(SequencedEvents.Of(session, system, id, _bodyBytes));
    }

    private void SessionClosed(long session)
    {
        _pending.OnSequenced(SequencedEvents.SessionClosed(session));
    }
}
