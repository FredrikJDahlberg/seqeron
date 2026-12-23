using System;
using Adaptive.Agrona;
using Adaptive.Agrona.Concurrent;
using Org.Limitless.Seqeron.Protocol;
using Org.Limitless.Seqeron.Replayer.Client;
using Org.Limitless.Seqeron.Util;
using Frame = Org.Limitless.Seqeron.Sbe.Frame;
using SbeBuffer = Org.SbeTool.Sbe.Dll.DirectBuffer;

namespace Org.Limitless.Seqeron.Sequencer.Client;

/// <summary>
/// A producer's ingress frames that its own queue has not yet shown, which of them a leader change or a closed session
/// lost, and what becomes of those: their resend ahead of anything new, or their drop.
/// <para><b>Why a count is enough.</b> A leader drops ingress stamped with any term but its own, and every election
/// discards the ingress the old leader had not read. So a frame stamped term T is either on the queue before the first
/// <c>LeadershipChanged</c> with a term above T, or lost, and the lost ones are the newest frames stamped T. Once
/// that boundary has passed, every frame still pending with a term below it is <see cref="Missing"/>. The same holds
/// when the same member wins the new term.</para>
/// <para><b>A closed session is a boundary too.</b> The cluster appends nothing from a session once it begins to close
/// it, and its close is in the log after everything it did append, so a frame not on the queue before that session's
/// <c>SessionClosed</c> never will be: it is missing too. A session whose open never committed has no close, but was
/// lost to an election, which the term bounds. Until one of the two shows, a frame on a session the sender no longer
/// submits on is unsettled, and holds.</para>
/// <para><b>Resent in order, never twice.</b> A committed frame is never missing, so nothing is duplicated. An
/// <c>ApplicationStarted</c> still pending at a <c>LeadershipChanged</c>, or missing, is dropped instead: it names the
/// term it was sent in, which the next leader refuses (S-10), and the producer sends a new one. From a newer term's
/// first sign — the sender's <c>NewLeader</c> or the queue's <c>LeadershipChanged</c>, whichever comes first — until
/// every older frame is seen or resent, <see cref="IsHolding"/>: send nothing new, and give this to the sender with
/// <c>SetIngressHold</c>, so that it holds from the <c>NewLeader</c> and nothing new lands ahead of the resend. It
/// holds the same way while the oldest frame is lost with its session, or unsettled. <see cref="ResendMissing"/> does
/// the resend, never onto a session the queue has shown closed. Given to an <see cref="IngressPublisher"/>, this is
/// tracked and gated on without the producer handling a frame.</para>
/// <para><b>Or dropped.</b> A producer that derives what it sends from the log, as a replica of an <c>Application</c>
/// does, calls <see cref="DropMissing"/> instead: whoever leads next works out from the log what is still to be sent, so
/// a resend could only duplicate it. Only a missing frame is dropped. One sent in the new term may still arrive, and is
/// waited for.</para>
/// <para><b>Own frames are matched by session, not
/// <c>sourceId</c></b>: a gateway pair shares its <c>sourceId</c>, and cluster session ids are never reused. Each frame
/// records the session it went out on, so a replacement session still matches its earlier frames. An own frame must
/// equal the oldest pending copy; anything else latches <see cref="IsFaulted"/>, because the order the count relies on
/// no longer holds — most often the sequencer rejected a frame (S-7), so check §9.2 before sending. Tracking into a
/// full ring latches it too: an untracked send breaks the count.</para> <para>Limits: it lasts only as long as the
/// process, so a promoted standby starts with nothing pending; it needs the producer to follow its own queue, and to
/// call <see cref="ResendMissing"/> or <see cref="DropMissing"/> every duty cycle, which is how it learns the sender's
/// session; loss with neither a leader change nor a session close (an ingress image that drops and rejoins within the session timeout) has no
/// boundary and is not detected here: <see cref="Settled"/> lets the producer time it, and close its session to make
/// one, as the façades do. <c>PendingSends.java</c> is its twin; keep the two in step.</para>
/// </summary>
public sealed class PendingSends : IIngressTracker
{
    private const int NoTerm = -1;
    private const long NoSession = -1;

    private readonly int _capacity;
    private int _slotLength;
    private UnsafeBuffer _frames;
    private readonly int[] _lengths;
    private readonly long[] _sessionIds;
    private readonly long[] _termIds;
    // Whether the frame's session closed on the queue before the frame appeared there.
    private readonly bool[] _lost;
    private readonly SbeBuffer _view = new SbeBuffer();
    private readonly Frame.MessageHeader _messageHeader = new Frame.MessageHeader();
    private readonly Frame.UnsequencedHeader _frameHeader = new Frame.UnsequencedHeader();
    private readonly Frame.SessionClosed _sessionClosed = new Frame.SessionClosed();
    private readonly UnsafeBuffer _resendView = new UnsafeBuffer();
    private int _head;
    private int _size;
    private long _closedTermId = NoTerm;
    private long _newLeaderTermId = NoTerm;
    // The session the sender submits on, as of the last track or resend.
    private long _liveSessionId = NoSession;
    // The last own session the queue showed closed.
    private long _closedSessionId = NoSession;
    private bool _faulted;
    private long _settled;

    /// <summary>A tracker holding nothing, for one producer's own sends.</summary>
    /// <param name="capacity">frames that may be pending at once; each holds one
    /// <see cref="FrameLayer.MaxIngressLength"/> copy</param>
    public PendingSends(int capacity) : this(capacity, FrameLayer.MaxPayloadLength)
    {
    }

    /// <summary>The same for frames of at most <paramref name="maxBodyLength"/>.</summary>
    /// <param name="capacity">frames that may be pending at once</param>
    /// <param name="maxBodyLength">the longest payload or system event body a frame carries, which sizes each
    /// copy</param>
    public PendingSends(int capacity, int maxBodyLength)
    {
        _capacity = capacity;
        SetMaxBodyLength(maxBodyLength);
        _lengths = new int[capacity];
        _sessionIds = new long[capacity];
        _termIds = new long[capacity];
        _lost = new bool[capacity];
    }

    /// <summary>Sizes the copies for frames of at most <paramref name="maxBodyLength"/>; only while nothing is
    /// pending.</summary>
    /// <param name="maxBodyLength">the longest payload or system event body a frame carries</param>
    public void SetMaxBodyLength(int maxBodyLength)
    {
        if (_size > 0)
        {
            throw new InvalidOperationException($"{_size} frames are pending");
        }
        MaxBodyLength = maxBodyLength;
        _slotLength = BitUtil.Align(FrameLayer.MinIngressLength + maxBodyLength, sizeof(long));
        _frames = new UnsafeBuffer(GC.AllocateArray<byte>(_capacity * _slotLength, true));
    }

    /// <summary>The longest payload or system event body a tracked frame may carry; a longer one is refused.</summary>
    public int MaxBodyLength { get; private set; }

    /// <summary>Check before sending: a frame that cannot be tracked must not be sent.</summary>
    public bool IsFull => _size == _capacity;

    /// <summary>A frame the sender placed, read straight after its <c>Send</c> returned true.</summary>
    /// <param name="frame">the frame, from offset 0</param>
    /// <param name="length">its length in bytes</param>
    /// <param name="clusterSessionId">the sender's <c>ClusterSessionId</c></param>
    /// <param name="leadershipTermId">the sender's <c>LeadershipTermId</c></param>
    public void Track(IDirectBuffer frame, int length, long clusterSessionId, long leadershipTermId)
    {
        if (IsFull)
        {
            _faulted = true;
            return;
        }
        int slot = Slot(_size);
        _frames.PutBytes(slot * _slotLength, frame, 0, length);
        _lengths[slot] = length;
        _sessionIds[slot] = clusterSessionId;
        _termIds[slot] = leadershipTermId;
        _lost[slot] = clusterSessionId == _closedSessionId;
        _liveSessionId = clusterSessionId;
        _size++;
    }

    /// <summary>From the stream client's leadership callback: closes the count on every earlier term, and drops every
    /// <c>ApplicationStarted</c> still pending, which names an earlier term and so will never be on the
    /// queue.</summary> <param name="leadershipTermId">the term the queue's <c>LeadershipChanged</c> names</param>
    public void OnLeadershipChanged(long leadershipTermId)
    {
        _closedTermId = Math.Max(_closedTermId, leadershipTermId);
        for (int i = _size - 1; i >= 0; i--)
        {
            if (IsApplicationStarted(Slot(i)))
            {
                RemoveAt(i);
            }
        }
    }

    /// <summary>From the sender, which calls it on every <c>NewLeader</c>.</summary>
    /// <param name="leadershipTermId">the new leader's term</param>
    public void OnNewLeader(long leadershipTermId)
    {
        _newLeaderTermId = Math.Max(_newLeaderTermId, leadershipTermId);
    }

    /// <summary>Send nothing new while this holds: an older term's or session's frames are still unsettled or
    /// unresent.</summary>
    public bool IsHolding => _size > 0 && (_termIds[_head] < Math.Max(_newLeaderTermId, _closedTermId) ||
                                           _lost[_head] || _sessionIds[_head] != _liveSessionId);

    /// <summary>Resends the missing frames oldest first, each going back to the end of the ring as pending under the
    /// term and session it now carries. Stops at the first send that fails, so a later call picks up where this left
    /// off. Call it every duty cycle: it is also where this learns which session the sender holds.</summary>
    /// <param name="sender">the session to resend on</param>
    /// <returns>how many were resent</returns>
    public int ResendMissing(IIngressSender sender)
    {
        if (!FollowsBoundary(sender))
        {
            return 0; // the leader would drop them again
        }
        int resent = 0;
        while (_size > 0 && IsMissing(_head))
        {
            if (IsApplicationStarted(_head))
            {
                DropHead();
                continue;
            }
            _resendView.Wrap(_frames, _head * _slotLength, _lengths[_head]);
            if (!sender.Send(_resendView, _lengths[_head]))
            {
                break;
            }
            MoveHeadToTail(sender.ClusterSessionId, sender.LeadershipTermId);
            resent++;
        }
        return resent;
    }

    /// <summary>Forgets the missing frames, for a producer whose state says what is still to be sent. Call it every duty
    /// cycle in place of <see cref="ResendMissing"/>; like it, it waits until the sender has the new term or session, so
    /// ingress holds until then.</summary>
    /// <param name="sender">the session the frames went out on, or the one that replaced it</param>
    /// <returns>how many were dropped, an <c>ApplicationStarted</c> not counted</returns>
    public int DropMissing(IIngressSender sender)
    {
        if (!FollowsBoundary(sender))
        {
            return 0;
        }
        int dropped = 0;
        while (_size > 0 && IsMissing(_head))
        {
            dropped += IsApplicationStarted(_head) ? 0 : 1;
            DropHead();
        }
        return dropped;
    }

    /// <summary>Every frame off the queue, in order. Only this producer's own frames and sessions change
    /// anything.</summary>
    /// <param name="sequencedEvent">the frame</param>
    public void OnSequenced(SequencedEvent sequencedEvent)
    {
        if (sequencedEvent.IsSystem && sequencedEvent.SystemEventType == SystemFrame.SessionClosed)
        {
            SbeBuffers.Wrap(_view, sequencedEvent.Buffer, sequencedEvent.PayloadOffset, sequencedEvent.PayloadLength);
            _sessionClosed.WrapForDecode(_view, 0, Frame.SessionClosed.BlockLength, Frame.SessionClosed.SchemaVersion);
            OnSessionClosed(_sessionClosed.ClusterSessionId);
            return;
        }
        int index = Missing();
        if (index == _size)
        {
            return;
        }
        int slot = Slot(index);
        if (sequencedEvent.SourceSessionId != _sessionIds[slot])
        {
            return;
        }
        if (!Matches(slot, sequencedEvent))
        {
            _faulted = true;
            return;
        }
        Remove(index);
    }

    /// <summary>Forgets every pending frame, for a producer that knows none of them will be sequenced. Any that are
    /// still arrive and match nothing.</summary> <returns>how many were dropped</returns>
    public int DiscardUnconfirmed()
    {
        int dropped = _size;
        _head = 0;
        _size = 0;
        return dropped;
    }

    /// <summary>Pending frames a leader change or a closed session has lost, oldest first at the front.</summary>
    public int Missing()
    {
        int count = 0;
        while (count < _size && IsMissing(Slot(count)))
        {
            count++;
        }
        return count;
    }

    /// <summary>Whether the queue has shown <paramref name="clusterSessionId"/>, the sender's own, closed.</summary>
    /// <param name="clusterSessionId">the sender's <c>ClusterSessionId</c></param>
    public bool IsClosed(long clusterSessionId)
    {
        return clusterSessionId != NoSession && clusterSessionId == _closedSessionId;
    }

    /// <summary>Frames tracked and not yet seen on the queue, missing ones included.</summary>
    public int Count => _size;

    /// <summary>
    /// How many frames have been seen on the queue, resent or dropped, ever: it moves whenever the pending frames make
    /// progress, and stands still while the oldest waits.
    /// </summary>
    public long Settled => _settled;

    /// <summary>Latched: the count can no longer be trusted, so fence the producer.</summary>
    public bool IsFaulted => _faulted;

    // Whether the sender has the NewLeader, or the replacement session, that what is missing waits for.
    private bool FollowsBoundary(IIngressSender sender)
    {
        _liveSessionId = sender.ClusterSessionId;
        return sender.LeadershipTermId >= _closedTermId && _liveSessionId != _closedSessionId;
    }

    private void DropHead()
    {
        _head = Slot(1);
        _size--;
        _settled++;
    }

    private int Slot(int index)
    {
        return (_head + index) % _capacity;
    }

    private bool IsMissing(int slot)
    {
        return _termIds[slot] < _closedTermId || _lost[slot];
    }

    // Every pending frame on that session is lost; one tracked on it later is lost already.
    private void OnSessionClosed(long clusterSessionId)
    {
        bool own = clusterSessionId == _liveSessionId;
        for (int i = 0; i < _size; i++)
        {
            int slot = Slot(i);
            if (_sessionIds[slot] == clusterSessionId)
            {
                _lost[slot] = true;
                own = true;
            }
        }
        if (own)
        {
            _closedSessionId = clusterSessionId;
        }
    }

    private bool IsApplicationStarted(int slot)
    {
        SbeBuffers.Wrap(_view, _frames, slot * _slotLength, _lengths[slot]);
        _messageHeader.Wrap(_view, 0, Frame.MessageHeader.SbeSchemaVersion);
        if (_messageHeader.TemplateId != Frame.UnsequencedSystem.TemplateId)
        {
            return false;
        }
        _frameHeader.Wrap(_view, Frame.MessageHeader.Size, Frame.MessageHeader.SbeSchemaVersion);
        return _frameHeader.PayloadId == SystemFrame.ApplicationStarted;
    }

    // The two families' headers share their layout (F-3), so one decoder reads either one's id at offset 16.
    private bool Matches(int slot, SequencedEvent sequencedEvent)
    {
        int frameBase = slot * _slotLength;
        SbeBuffers.Wrap(_view, _frames, frameBase, _lengths[slot]);
        _messageHeader.Wrap(_view, 0, Frame.MessageHeader.SbeSchemaVersion);
        bool system = _messageHeader.TemplateId == Frame.UnsequencedSystem.TemplateId;
        _frameHeader.Wrap(_view, Frame.MessageHeader.Size, Frame.MessageHeader.SbeSchemaVersion);
        int id = _frameHeader.PayloadId;
        int bodyLength = _lengths[slot] - FrameLayer.MinIngressLength;
        if (sequencedEvent.IsSystem != system ||
            (system ? sequencedEvent.SystemEventType : sequencedEvent.PayloadId) != id ||
            sequencedEvent.PayloadLength != bodyLength)
        {
            return false;
        }
        return SbeBuffers.Bytes(_frames, frameBase + FrameLayer.MinIngressLength, bodyLength)
            .SequenceEqual(SbeBuffers.Bytes(sequencedEvent.Buffer, sequencedEvent.PayloadOffset, bodyLength));
    }

    private void MoveHeadToTail(long clusterSessionId, long leadershipTermId)
    {
        int from = _head;
        int to = Slot(_size);
        if (to != from)
        {
            _frames.PutBytes(to * _slotLength, _frames, from * _slotLength, _lengths[from]);
            _lengths[to] = _lengths[from];
        }
        _sessionIds[to] = clusterSessionId;
        _termIds[to] = leadershipTermId;
        _lost[to] = false;
        _head = Slot(1);
        _settled++;
    }

    // Drops the entry at index, keeping the order of the rest.
    private void RemoveAt(int index)
    {
        for (int i = index; i < _size - 1; i++)
        {
            int to = Slot(i);
            int from = Slot(i + 1);
            _frames.PutBytes(to * _slotLength, _frames, from * _slotLength, _lengths[from]);
            _lengths[to] = _lengths[from];
            _sessionIds[to] = _sessionIds[from];
            _termIds[to] = _termIds[from];
            _lost[to] = _lost[from];
        }
        _size--;
        _settled++;
    }

    // Drops the entry at index, moving the missing ones ahead of it up one slot to keep them in order.
    private void Remove(int index)
    {
        for (int i = index; i > 0; i--)
        {
            int to = Slot(i);
            int from = Slot(i - 1);
            _frames.PutBytes(to * _slotLength, _frames, from * _slotLength, _lengths[from]);
            _lengths[to] = _lengths[from];
            _sessionIds[to] = _sessionIds[from];
            _termIds[to] = _termIds[from];
            _lost[to] = _lost[from];
        }
        _head = Slot(1);
        _size--;
        _settled++;
    }
}
