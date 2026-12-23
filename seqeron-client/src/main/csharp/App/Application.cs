using System;
using Adaptive.Aeron;
using Adaptive.Agrona;
using Adaptive.Agrona.Concurrent;
using Org.Limitless.Seqeron.Protocol;
using Org.Limitless.Seqeron.Replayer.Client;
using Org.Limitless.Seqeron.Util;
using Frame = Org.Limitless.Seqeron.Sbe.Frame;
using SbeBuffer = Org.SbeTool.Sbe.Dll.DirectBuffer;

namespace Org.Limitless.Seqeron.App;

/// <summary>
/// One replica of a co-located application — the kind of producer nothing elects. One runs per node, the topology's
/// <c>&lt;applications&gt;</c> section names it, and <c>LeadershipChanged</c> already picks the replica that
/// submits: this one publishes only while its own node leads. What that takes is behind it — the cluster session
/// over the node's own <c>aeron:ipc</c>, the queue it follows, the leader gate, confirmed ingress, and the fences
/// that say it may no longer act.
/// <para><b>Off the cluster</b> (<see cref="ApplicationOptions.OffCluster"/>), on a gateway host, it is the one
/// instance rather than one of three: its gate opens once caught up, whoever leads, and it submits over UDP, never
/// over a member's <c>aeron:ipc</c>. Nothing stops a second instance publishing too; an application that needs a
/// standby off the cluster is a <see cref="Gateway"/>.</para>
/// <para><b>What is left to the consumer is its own work</b>: the payloads it reads, the state it keeps, the
/// payloads it submits. Every replica reads the same ordered stream and so holds the same state, which is what makes
/// <see cref="OutstandingWork{TWork}"/> — fed that same stream — the way work survives the gate closing under
/// it.</para>
/// <para><b>What an election loses is dropped, never resent</b>, whatever <c>Publish</c> returned for it, and so is what
/// a lost cluster session had not placed on the log. So derive every payload from the log, unsolicited ones included:
/// hold each in <see cref="OutstandingWork{TWork}"/> under the <c>clusterSeqNo</c> of what calls for it, or compute on
/// every opening of the gate what the log still lacks. Whichever replica leads next then submits what is missing, once. A
/// payload that exists only in this process belongs on a <see cref="Gateway"/>, which does resend.</para>
/// <para><b>Snapshots</b>: given an <see cref="ISnapshotListener"/> and a topology row with
/// <c>snapshot="true"</c>, every replica serializes its state at each round's cut into its own directory, and the
/// one whose gate is open then submits the round's <c>SnapshotEnd</c>. A replica whose snapshot differs from the one
/// sequenced is fenced with <see cref="ClusterError.SnapshotDiverged"/>. On start, a replica given a listener
/// restores the newest snapshot of its own that the log confirms and resumes after its cut, or replays from
/// <c>clusterSeqNo</c> 1 without one; one it cannot restore is fenced with
/// <see cref="ClusterError.SnapshotUnrestorable"/>.</para>
/// <para>Single-threaded: every member belongs to the caller's one duty-cycle thread, which calls
/// <see cref="DoWork"/> each iteration. <c>Application.java</c> and <c>app/Application.hpp</c> are its twins; keep
/// the three in step.</para>
/// </summary>
public sealed class Application : IDisposable
{
    /// <summary>How long ingress is tried on this member's own <c>aeron:ipc</c>: short, as a follower never
    /// answers.</summary>
    public const long DefaultIpcConnectTimeoutMs = 500;

    // A payload of this application's own belongs to no connection.
    private const int NoConnection = -1;

    private readonly Session _session;
    private readonly LeaderGate _gate;
    private readonly ApplicationBinding _binding;
    private readonly UnsafeBuffer _startedBody = new UnsafeBuffer(new byte[Frame.ApplicationStarted.BlockLength]);
    private readonly SbeBuffer _startedView = new SbeBuffer();
    private readonly Frame.ApplicationStarted _startedEncoder = new Frame.ApplicationStarted();
    private readonly IApplicationListener _listener;
    private readonly SnapshotTaker _snapshots;
    private readonly SnapshotFrames _snapshotFrames;
    private readonly SnapshotSignals _snapshotSignals;
    private readonly int _sourceId;
    private readonly int _memberId;
    private readonly int _clientId;
    private readonly bool _offCluster;
    private readonly long _ipcConnectTimeoutMs;
    private readonly string _egressChannel;
    private readonly string _ingressEndpoints;
    private readonly byte[] _staging = GC.AllocateArray<byte>(FrameLayer.MaxPayloadLength, true);
    private readonly UnsafeBuffer _stagingBuffer;
    private Counter _snapshotRoundCounter;

    /// <summary>A replica configured by <paramref name="options"/>; nothing is connected until
    /// <see cref="Start"/>.</summary>
    /// <exception cref="ArgumentException">if a required option is missing</exception>
    public Application(ApplicationOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.SourceId == ReplayProtocol.NoSourceId)
        {
            throw new ArgumentException("SourceId -1 is the cluster's", nameof(options));
        }
        Require(options.EgressChannel, nameof(options.EgressChannel));
        Require(options.IngressEndpoints, nameof(options.IngressEndpoints));
        Require(options.Listener, nameof(options.Listener));
        if (options.OffCluster && options.IpcConnectTimeoutMs != null)
        {
            throw new ArgumentException("IpcConnectTimeoutMs has no meaning with OffCluster", nameof(options));
        }
        if (options.Snapshots != null && options.Snapshots.Directory == null)
        {
            throw new ArgumentException("Snapshots.Directory is required", nameof(options));
        }
        _listener = options.Listener;
        _sourceId = options.SourceId;
        _memberId = options.MemberId;
        _clientId = options.ClientId;
        _offCluster = options.OffCluster;
        _ipcConnectTimeoutMs = options.IpcConnectTimeoutMs ?? DefaultIpcConnectTimeoutMs;
        _egressChannel = options.EgressChannel;
        _ingressEndpoints = options.IngressEndpoints;
        _stagingBuffer = new UnsafeBuffer(_staging);
        _gate = new LeaderGate(options.MemberId, options.OffCluster);
        _binding = new ApplicationBinding(options.MemberId, options.OffCluster);
        SbeBuffers.Wrap(_startedView, _startedBody, 0, _startedBody.Capacity);
        SnapshotStore store = options.Snapshots == null ? null : new SnapshotStore(options.Snapshots.Directory);
        _snapshots = new SnapshotTaker(options.Snapshots?.Listener, store, KeepAlive);
        _session = new Session(options.ClientId, options.Tuning.PendingCapacity, options.Tuning.QueueStallTimeoutMs,
                               options.Tuning.RecoveryStallTimeoutMs, options.SourceId, null, options.AddressedGroups,
                               options.IdleStrategy, new SessionDispatch(this));
        _snapshotFrames = new SnapshotFrames(_session, () => _sourceId);
        _snapshotSignals = new SnapshotSignals(this);
        if (store != null)
        {
            _session.RestoreFrom(store, _snapshots);
        }
    }

    /// <summary>Opens the cluster session on this node and starts following its queue; the gate stays shut until
    /// caught up.</summary>
    public void Start(Aeron aeron)
    {
        if (_offCluster)
        {
            _session.Start(aeron, _memberId, _egressChannel, _ingressEndpoints);
        }
        else
        {
            _session.StartColocated(aeron, _memberId, _ipcConnectTimeoutMs, _egressChannel, _ingressEndpoints);
        }
        if (_snapshots.IsListening)
        {
            _snapshotRoundCounter = SeqeronCounters.AddAppCounter(
                aeron, SeqeronCounters.AppSnapshotRoundTypeId,
                $"seqeron.app.snapshotRound source={_sourceId} member={_memberId} client={_clientId}", _memberId,
                _clientId);
        }
    }

    /// <summary>One duty-cycle iteration: the cluster session and the queue, then the gate over what they
    /// left. Nothing once fenced.</summary>
    /// <returns>units of work done, for the caller's idle strategy</returns>
    public int DoWork()
    {
        int work = _session.DoWork();
        _snapshotRoundCounter?.Set(_snapshots.ConfirmedRound);
        if (_session.IsFenced)
        {
            return work;
        }
        // Shut while a lost session is replaced: a reply sent meanwhile may not land, so the next opening redispatches.
        // It opens only once this replica's ApplicationStarted is on the queue (S-10), and nothing it sent is unseen.
        long clusterSession = _session.ClusterSessionId;
        long term = _session.LeadershipTermId;
        bool live = _session.IsCaughtUp && _session.HasSession;
        if (!_gate.IsOpen && !_session.HasPending &&
            _binding.ShouldStart(live && (_offCluster || _session.CurrentLeaderMemberId == _memberId), clusterSession,
                                 term))
        {
            work += SendStarted(clusterSession, term);
        }
        LeaderGate.Transition transition =
            _gate.Update(_binding.MayOpen(live, _gate.IsOpen, _session.HasPending, clusterSession, term),
                         _session.CurrentLeaderMemberId);
        if (transition != LeaderGate.Transition.None)
        {
            if (transition == LeaderGate.Transition.Opened)
            {
                _snapshots.OnGateOpened();
            }
            _listener.OnLeadershipChanged(transition == LeaderGate.Transition.Opened);
            work++;
        }
        work += _snapshots.Signal(_snapshotSignals);
        if (_gate.IsOpen)
        {
            work += _snapshots.Submit(_snapshotFrames);
        }
        return work;
    }

    /// <summary>Whether leader-only work may reach ingress right now: the gate is open, and ingress is not
    /// held.</summary>
    public bool CanPublish => _gate.IsOpen && !_session.IsHolding;

    /// <summary>Whether this replica may do leader-only work at all; <see cref="CanPublish"/> is what a publish
    /// needs.</summary>
    public bool IsLeading => _gate.IsOpen;

    /// <summary>Submits one payload of this application's own to its own group, stamped with its <c>sourceId</c>
    /// and belonging to no connection.</summary>
    /// <param name="payloadId">which protocol the payload speaks</param>
    /// <param name="payload">the buffer holding the payload's bytes, its own <c>MessageHeader</c> included</param>
    /// <param name="offset">where they start in <paramref name="payload"/></param>
    /// <param name="length">how many there are</param>
    /// <returns><c>Published</c>, on its way to the log: an election can still lose it, which closes the gate and
    /// leaves it to the state to submit again; <c>Declined</c>, nothing placed, to retry from the duty cycle, while the gate is shut,
    /// ingress is held until an election's losses are known, confirmed ingress is full, or the session is lost or being
    /// replaced, or cluster ingress is back-pressured or electing a leader; <c>Refused</c>, permanently. Never
    /// blocks.</returns>
    public Publish Publish(int payloadId, IDirectBuffer payload, int offset, int length)
    {
        return Submit(_sourceId, NoConnection, 0, payloadId, payload, offset, length);
    }

    /// <summary>The same from a span, copied once into a buffer this replica owns.</summary>
    public Publish Publish(int payloadId, ReadOnlySpan<byte> payload)
    {
        return Submit(_sourceId, NoConnection, 0, payloadId, Stage(payload), 0, payload.Length);
    }

    /// <summary>The same to the groups <paramref name="groupMask"/> names as well as its own.</summary>
    /// <param name="groupMask">bits from the <see cref="GroupDirectory"/>; one the table lacks is
    /// <c>Refused</c></param>
    /// <param name="payloadId">which protocol the payload speaks</param>
    /// <param name="payload">the buffer holding the payload's bytes, its own <c>MessageHeader</c> included</param>
    /// <param name="offset">where they start in <paramref name="payload"/></param>
    /// <param name="length">how many there are</param>
    public Publish Publish(ushort groupMask, int payloadId, IDirectBuffer payload, int offset, int length)
    {
        return Submit(_sourceId, NoConnection, groupMask, payloadId, payload, offset, length);
    }

    /// <summary>The same from a span, copied once into a buffer this replica owns.</summary>
    public Publish Publish(ushort groupMask, int payloadId, ReadOnlySpan<byte> payload)
    {
        return Submit(_sourceId, NoConnection, groupMask, payloadId, Stage(payload), 0, payload.Length);
    }

    /// <summary>
    /// The same on behalf of the producer that asked for it: a reply carries the <b>requester's</b> <c>sourceId</c>,
    /// <c>connectionId</c> and <c>groupMask</c>, which is how the gateway that took the request routes the answer
    /// back out of it, and how every group that saw the request sees the answer. Keep the <see cref="ReplyAddress"/>
    /// (<see cref="Payload.ReplyAddress"/>) rather than the request itself — a <see cref="Payload"/> is valid only
    /// during its callback, and a reply is usually dispatched later.
    /// </summary>
    public Publish Reply(ReplyAddress request, int payloadId, IDirectBuffer payload, int offset, int length)
    {
        return Submit(request.SourceId, request.ConnectionId, request.GroupMask, payloadId, payload, offset, length);
    }

    /// <summary>The same from a span, copied once into a buffer this replica owns.</summary>
    public Publish Reply(ReplyAddress request, int payloadId, ReadOnlySpan<byte> payload)
    {
        return Submit(request.SourceId, request.ConnectionId, request.GroupMask, payloadId, Stage(payload), 0,
                      payload.Length);
    }

    /// <summary>This replica's own <c>sourceId</c>, the one its topology row gives it.</summary>
    public int SourceId => _sourceId;

    /// <summary>The longest payload a publish takes: the topology row's <c>maxPayload</c>, or what seqeron's own events
    /// need if that is more. 0 until the Replayer has answered; a longer payload is <c>Refused</c>.</summary>
    public int MaxPayloadLength => _session.MaxPayloadLength;

    public bool IsCaughtUp => _session.IsCaughtUp;

    public long LastClusterSeqNo => _session.LastClusterSeqNo;

    /// <summary>Closes the cluster session and the queue. The Aeron client is the caller's and is left open.</summary>
    public void Dispose()
    {
        _session.Dispose();
        _snapshotRoundCounter?.Dispose();
        _snapshotRoundCounter = null;
    }

    internal static void Require(object value, string name)
    {
        if (value == null)
        {
            throw new ArgumentException(name + " is required", name);
        }
    }

    // A payload too long to stage is left out: ingress refuses it on its length before reading a byte.
    private UnsafeBuffer Stage(ReadOnlySpan<byte> payload)
    {
        if (payload.Length <= _staging.Length)
        {
            payload.CopyTo(_staging);
        }
        return _stagingBuffer;
    }

    /// <summary>
    /// Tells the cluster this instance is alive. <see cref="DoWork"/> already does it once a cycle, and a snapshot
    /// round once per record; call this as well from inside an <see cref="IApplicationListener"/> callback that
    /// spins, since <c>DoWork</c> cannot run again until that callback returns, and the cluster drops a session that
    /// goes quiet for <c>sequencer.sessionTimeoutMs</c>. Self-throttling, so a call per spin costs nothing.
    /// </summary>
    public void KeepAlive()
    {
        _session.KeepAlive();
    }

    // Submits this replica's ApplicationStarted, which binds its session to the application once sequenced.
    private int SendStarted(long clusterSession, long term)
    {
        _startedEncoder.WrapForEncode(_startedView, 0);
        _startedEncoder.ApplicationSourceId = _sourceId;
        _startedEncoder.MemberId = _offCluster ? -1 : _memberId;
        _startedEncoder.LeadershipTermId = term;
        if (_session.PublishSystem(_sourceId, NoConnection, SystemFrame.ApplicationStarted, _startedBody,
                                   Frame.ApplicationStarted.BlockLength) != Protocol.Publish.Published)
        {
            return 0;
        }
        _binding.OnStartSent(clusterSession);
        return 1;
    }

    // A shut gate declines rather than submits: only the leading replica's copy of the work is the one sent.
    private Publish Submit(int frameSourceId, int connectionId, ushort groupMask, int payloadId, IDirectBuffer payload,
                           int offset, int length)
    {
        if (!_gate.IsOpen)
        {
            return Protocol.Publish.Declined;
        }
        return _session.PublishPayload(frameSourceId, connectionId, groupMask, payloadId, payload, offset, length);
    }

    // What comes off the queue, and the one frame the gate is driven by.
    // How this replica tells its node's Replayer where a round stands.
    private sealed class SnapshotSignals : SnapshotTaker.ISignals
    {
        private readonly Application _app;

        public SnapshotSignals(Application app)
        {
            _app = app;
        }

        public bool Joined(long round)
        {
            return _app._session.SendSnapshotJoined(_app._sourceId, round);
        }

        public bool Confirmed(long round)
        {
            return _app._session.SendSnapshotConfirmed(_app._sourceId, round);
        }
    }

    private sealed class SessionDispatch : Session.IDispatch
    {
        private readonly Application _app;
        private readonly SbeBuffer _view = new SbeBuffer();
        private readonly Frame.ApplicationRegistered _row = new Frame.ApplicationRegistered();
        private readonly Frame.ApplicationStarted _applicationStarted = new Frame.ApplicationStarted();
        private readonly Frame.SnapshotStarted _started = new Frame.SnapshotStarted();
        private readonly Frame.SnapshotEnd _end = new Frame.SnapshotEnd();

        public SessionDispatch(Application app)
        {
            _app = app;
        }

        // Of seqeron's own vocabulary, this replica reads its topology row and the snapshot rounds; the leadership
        // the gate turns on arrives below rather than here. A submitted payload carries no MessageHeader, so each
        // decode takes this build's constants (spec §7, V-3).
        public void OnSystem(SequencedEvent sequencedEvent)
        {
            switch (sequencedEvent.SystemEventType)
            {
                case SystemFrame.ApplicationRegistered:
                    Wrap(sequencedEvent);
                    _row.WrapForDecode(_view, 0, Frame.ApplicationRegistered.BlockLength,
                                       Frame.MessageHeader.SbeSchemaVersion);
                    if (_row.ApplicationSourceId == _app._sourceId)
                    {
                        _app._snapshots.SetParticipating(_row.Snapshot == 1);
                    }
                    break;
                case SystemFrame.ApplicationStarted:
                    Wrap(sequencedEvent);
                    _applicationStarted.WrapForDecode(_view, 0, Frame.ApplicationStarted.BlockLength,
                                                      Frame.MessageHeader.SbeSchemaVersion);
                    if (_applicationStarted.ApplicationSourceId == _app._sourceId &&
                        _app._binding.OnApplicationStarted(sequencedEvent.SourceSessionId,
                                                           _applicationStarted.LeadershipTermId,
                                                           _app._session.ClusterSessionId))
                    {
                        _app._session.DiscardUnconfirmed("cluster session " + sequencedEvent.SourceSessionId +
                                                         " took application " + _app._sourceId + " at clusterSeqNo " +
                                                         sequencedEvent.ClusterSeqNo);
                    }
                    break;
                case SystemFrame.SnapshotStarted:
                    Wrap(sequencedEvent);
                    _started.WrapForDecode(_view, 0, Frame.SnapshotStarted.BlockLength,
                                           Frame.SnapshotStarted.SchemaVersion);
                    _app._snapshots.OnSnapshotStarted(_started.Round, sequencedEvent.ClusterSeqNo,
                                                      sequencedEvent.Position, sequencedEvent.ClusterTimestampNs,
                                                      new SnapshotHeader(_app._session.LeadershipTermId,
                                                                         _app._session.CurrentLeaderMemberId,
                                                                         _app._session.GroupTable, null),
                                                      _app._gate.IsOpen);
                    break;
                case SystemFrame.SnapshotEnd:
                    if (sequencedEvent.SourceId != _app._sourceId)
                    {
                        return;
                    }
                    Wrap(sequencedEvent);
                    _end.WrapForDecode(_view, 0, Frame.SnapshotEnd.BlockLength, Frame.MessageHeader.SbeSchemaVersion);
                    if (!_app._snapshots.OnSnapshotEnd(_end.Round, _end.RecordCount, _end.Length, _end.Crc32c))
                    {
                        _app._session.Fence(ClusterError.SnapshotDiverged,
                                            "round " + _end.Round + "'s sequenced snapshot at clusterSeqNo " +
                                                sequencedEvent.ClusterSeqNo + " differs from this replica's");
                    }
                    break;
                default:
                    // Nothing else says anything to a producer nothing elects.
                    break;
            }
        }

        public void OnSnapshotRound(long round)
        {
            _app._snapshots.OnSnapshotRound(round);
        }

        // A term won by another member ends this replica's part in the round it is publishing.
        public void OnLeadershipChanged()
        {
            _app._gate.OnLeadershipChanged();
            _app._binding.OnLeadershipChanged(_app._session.LeadershipTermId, _app._session.CurrentLeaderMemberId);
            if (!_app._offCluster && _app._session.CurrentLeaderMemberId != _app._memberId)
            {
                _app._snapshots.StopPublishing();
            }
        }

        public void OnPayload(Payload payload)
        {
            _app._listener.OnSequenced(payload);
        }

        public void OnGroupsResolved(GroupDirectory directory)
        {
            _app._listener.OnGroupsResolved(directory);
        }

        public void OnCaughtUp(long clusterSeqNo)
        {
            _app._listener.OnCaughtUp(clusterSeqNo);
        }

        public void OnClusterHeartbeat(long clusterTimeNs, long receiveTimeNs)
        {
            _app._listener.OnClusterHeartbeat(clusterTimeNs, receiveTimeNs);
        }

        /// <summary>An open gate closes first, so the listener has given up leader-only work by the time it hears
        /// why.</summary>
        public void OnFenced(ClusterError fence, string detail)
        {
            if (_app._gate.OnFenced())
            {
                _app._listener.OnLeadershipChanged(false);
            }
            _app._listener.OnFenced(fence, detail);
        }

        // Nothing elects a replica, and its work stays outstanding on the log until replied to.
        public bool MayReconnect()
        {
            return true;
        }

        // The leader's replica, caught up or not: no other holds the leader-only work.
        public bool IsActing()
        {
            return _app._offCluster || _app._session.CurrentLeaderMemberId == _app._memberId;
        }

        // Every replica holds the same state, so whichever leads next sends what is missing; a resend could double it.
        public bool ResendsLost => false;

        private void Wrap(SequencedEvent sequencedEvent)
        {
            SbeBuffers.Wrap(_view, sequencedEvent.Buffer, sequencedEvent.PayloadOffset, sequencedEvent.PayloadLength);
        }
    }
}
