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
/// One instance of an elected active/standby producer pair. Everything this tier defines about being a gateway is
/// behind it: the list row that names the instance, the designation that makes it serve, the <c>GatewayStarted</c>
/// that binds its session, the connection id space it resumes from its predecessor, the connection lifecycle frames,
/// confirmed ingress across a failover, and the fences that stand it down.
/// <para><b>What is left to the consumer is its edge</b> — a socket, a dialler, a codec. It opens that edge in
/// <see cref="IGatewayListener.OnActivated"/>, closes it in <see cref="IGatewayListener.OnStandby"/>, and otherwise
/// exchanges payloads: nothing of the frame layer or of seqeron's system vocabulary appears in its code.</para>
/// <para><b>Snapshots</b>: given an <see cref="ISnapshotListener"/> and topology rows with
/// <c>snapshot="true"</c>, every instance serializes its state at each round's cut into its own directory, under a
/// header carrying the pair's election state, and the active one then submits the round's <c>SnapshotEnd</c>. An
/// instance whose snapshot differs from the one sequenced is fenced with <see cref="ClusterError.SnapshotDiverged"/>.
/// On start, an instance given a listener restores the newest snapshot of its own that the log confirms and resumes
/// after its cut, or replays from <c>clusterSeqNo</c> 1 without one; one it cannot restore is fenced with
/// <see cref="ClusterError.SnapshotUnrestorable"/>.</para>
/// <para>Single-threaded: every member belongs to the caller's one duty-cycle thread, which calls
/// <see cref="DoWork"/> each iteration. <c>Gateway.java</c> and <c>app/Gateway.hpp</c> are its twins; keep the three
/// in step.</para>
/// </summary>
public sealed class Gateway : IDisposable
{
    /// <summary>A frame that belongs to the gateway rather than to one of its connections, and what
    /// <see cref="OpenConnection()"/> answers when there is none to give.</summary>
    public const int NoConnection = -1;

    /// <summary>What <see cref="SourceId"/> and <see cref="GatewayId"/> read until a <c>GatewayRegistered</c> row
    /// names this instance. Nothing may be published under an unresolved identity, so a consumer that stamps its own
    /// records with <see cref="SourceId"/> checks for this first.</summary>
    public const int Unresolved = GatewayLifecycle.Unresolved;

    private static readonly byte[] NoConnectionData = Array.Empty<byte>();

    private readonly Session _session;
    private readonly GatewayLifecycle _lifecycle;
    private readonly GatewayConnections _connections;
    private readonly ConnectionPlacer _connectionPlacer;
    private readonly IGatewayListener _listener;
    private readonly SnapshotTaker _snapshots;
    private readonly SnapshotFrames _snapshotFrames;
    private readonly int _memberId;
    private readonly int _clientId;
    private readonly string _egressChannel;
    private readonly string _ingressEndpoints;

    // Room for the longest connectionData SBE can carry, so a frame too long for ingress is refused rather than
    // overrun here.
    private readonly UnsafeBuffer _body = new UnsafeBuffer(
        GC.AllocateArray<byte>(ushort.MaxValue + Frame.ConnectionOpened.ConnectionDataHeaderSize, true));
    private readonly SbeBuffer _bodyView = new SbeBuffer();
    private readonly Frame.GatewayStarted _gatewayStarted = new Frame.GatewayStarted();
    private readonly Frame.ConnectionOpened _connectionOpened = new Frame.ConnectionOpened();
    private readonly Frame.ConnectionClosed _connectionClosed = new Frame.ConnectionClosed();
    private readonly byte[] _staging = GC.AllocateArray<byte>(FrameLayer.MaxPayloadLength, true);
    private readonly UnsafeBuffer _stagingBuffer;

    private Counter _connectionsCounter;
    private Counter _snapshotRoundCounter;
    private readonly int _sourceId;
    private readonly SnapshotSignals _snapshotSignals;

    // The highest connectionId this logical gateway's history holds; the resume point for §7's row.
    private int _highestConnectionId = NoConnection;

    /// <summary>An instance configured by <paramref name="options"/>; nothing is connected until
    /// <see cref="Start"/>.</summary>
    /// <exception cref="ArgumentException">if a required option is missing</exception>
    public Gateway(GatewayOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        Application.Require(options.GatewayName, nameof(options.GatewayName));
        Application.Require(options.EgressChannel, nameof(options.EgressChannel));
        Application.Require(options.IngressEndpoints, nameof(options.IngressEndpoints));
        Application.Require(options.Listener, nameof(options.Listener));
        if (options.Snapshots != null && options.SourceId == Unresolved)
        {
            throw new ArgumentException("SourceId is required with Snapshots", nameof(options));
        }
        if (options.Snapshots != null && options.Snapshots.Directory == null)
        {
            throw new ArgumentException("Snapshots.Directory is required", nameof(options));
        }
        _listener = options.Listener;
        _sourceId = options.SourceId;
        _memberId = options.MemberId;
        _clientId = options.ClientId;
        _egressChannel = options.EgressChannel;
        _ingressEndpoints = options.IngressEndpoints;
        _stagingBuffer = new UnsafeBuffer(_staging);
        SbeBuffers.Wrap(_bodyView, _body, 0, _body.Capacity);
        _lifecycle = new GatewayLifecycle(options.GatewayName, new LifecycleActions(this));
        _connections = new GatewayConnections(_lifecycle);
        _connectionPlacer = new ConnectionPlacer(this);
        SnapshotStore store = options.Snapshots == null ? null : new SnapshotStore(options.Snapshots.Directory);
        _snapshots = new SnapshotTaker(options.Snapshots?.Listener, store, KeepAlive);
        _session = new Session(options.ClientId, options.Tuning.PendingCapacity, options.Tuning.QueueStallTimeoutMs,
                               options.Tuning.RecoveryStallTimeoutMs, ReplayProtocol.NoSourceId, options.GatewayName,
                               options.AddressedGroups, options.IdleStrategy, new SessionDispatch(this));
        _snapshotFrames = new SnapshotFrames(_session, () => _lifecycle.GatewaySourceId);
        _snapshotSignals = new SnapshotSignals(this);
        if (store != null)
        {
            _session.RestoreFrom(store, new Restore(this));
        }
    }

    /// <summary>Opens the cluster session and starts following this node's queue; the gate stays shut until
    /// designated.</summary>
    public void Start(Aeron aeron)
    {
        _session.Start(aeron, _memberId, _egressChannel, _ingressEndpoints);
        _connectionsCounter = SeqeronCounters.AddAppCounter(
            aeron, SeqeronCounters.GatewayConnectionsTypeId,
            $"seqeron.gateway.connections member={_memberId} client={_clientId}", _memberId, _clientId);
        if (_snapshots.IsListening)
        {
            _snapshotRoundCounter = SeqeronCounters.AddAppCounter(
                aeron, SeqeronCounters.AppSnapshotRoundTypeId,
                $"seqeron.app.snapshotRound source={_sourceId} member={_memberId} client={_clientId}", _memberId,
                _clientId);
        }
    }

    /// <summary>One duty-cycle iteration: the cluster session and the queue, then whatever the connection lifecycle,
    /// the election and a snapshot round still owe. Nothing once fenced, so a designation dispatched in the cycle that
    /// fenced opens no gate.</summary>
    /// <returns>units of work done, for the caller's idle strategy</returns>
    public int DoWork()
    {
        int work = _session.DoWork();
        _connectionsCounter?.Set(_connections.Count);
        _snapshotRoundCounter?.Set(_snapshots.ConfirmedRound);
        if (_session.IsFenced)
        {
            return work;
        }
        work += _connections.Drain(_connectionPlacer);
        work += _session.IsCaughtUp ? _lifecycle.Advance() : 0;
        work += _snapshots.Signal(_snapshotSignals);
        work += _snapshots.Submit(_snapshotFrames);
        return work;
    }

    /// <summary>
    /// The edge closed without being asked to — a dial that failed, a counterparty that hung up. The designation
    /// stands, so <see cref="DoWork"/> opens it again through <see cref="IGatewayListener.OnActivated"/>, and without
    /// a second <c>GatewayStarted</c>: this instance is still the one the cluster designated.
    /// <para>An acceptor whose listen socket stays bound never calls this. An initiator does: its edge is one dial,
    /// and a dial that fails or a session that drops is the gate closing under it.</para>
    /// <para>Every connection the log has seen opened is closed on it, and one it has not is never announced, so there
    /// is no <see cref="CloseConnection"/> left to call for them.</para>
    /// </summary>
    public void GateClosed()
    {
        _lifecycle.OnGateClosed();
        _connections.OnEdgeClosed();
    }

    /// <summary>
    /// Tells the cluster this instance is alive. <see cref="DoWork"/> already does it once a cycle; call this as well
    /// from inside an <see cref="IGatewayListener"/> callback that spins — writing to an edge that is back-pressured,
    /// say — since <c>DoWork</c> cannot run again until that callback returns, and the cluster drops a session that
    /// goes quiet for <c>sequencer.sessionTimeoutMs</c>. Self-throttling, so a call per spin costs nothing.
    /// </summary>
    public void KeepAlive()
    {
        _session.KeepAlive();
    }

    /// <summary>Whether a connection may be taken right now: this instance is serving, and ingress is not held
    /// behind a failover's resend. Check it before accepting or dialling — a connection taken while ingress is held
    /// could not have its <c>ConnectionOpened</c> placed.</summary>
    public bool CanAccept => CanPublish;

    /// <summary>Whether a publish may reach ingress right now: this instance is serving, and ingress is not
    /// held.</summary>
    public bool CanPublish => _lifecycle.IsServing && !_session.IsHolding;

    /// <summary>Takes one connection into the cluster's view of this gateway: allocates its id from the resume point
    /// and adds its <c>ConnectionOpened</c> to the backlog that <see cref="DoWork"/> places and retries.</summary>
    /// <param name="connectionData">opaque bytes the frame carries</param>
    /// <param name="offset">where they start in <paramref name="connectionData"/></param>
    /// <param name="length">how many there are</param>
    /// <returns>the connection's id, or <see cref="NoConnection"/> if this instance is not serving</returns>
    /// <exception cref="ArgumentException">the data and its 2-byte length are above
    /// <see cref="MaxPayloadLength"/></exception>
    public int OpenConnection(IDirectBuffer connectionData, int offset, int length)
    {
        CheckConnectionData(length);
        var data = new byte[length];
        connectionData.GetBytes(offset, data, 0, length);
        return _connections.Open(data);
    }

    /// <summary>The same from a span.</summary>
    public int OpenConnection(ReadOnlySpan<byte> connectionData)
    {
        CheckConnectionData(connectionData.Length);
        return _connections.Open(connectionData.ToArray());
    }

    private void CheckConnectionData(int length)
    {
        if (_lifecycle.IsServing && sizeof(ushort) + length > _session.MaxPayloadLength)
        {
            throw new ArgumentException(
                $"connection data of {length} bytes does not fit maxPayload {_session.MaxPayloadLength}");
        }
    }

    /// <summary>The same for a connection whose only identity is its id.</summary>
    public int OpenConnection()
    {
        return _connections.Open(NoConnectionData);
    }

    /// <summary>The same for a connection that has gone. One the cluster never heard of is dropped rather than
    /// announced.</summary>
    public void CloseConnection(int connectionId)
    {
        _connections.Close(connectionId);
    }

    /// <summary>Submits one application payload on a connection to this gateway's own group, stamped with its
    /// <c>sourceId</c>.</summary>
    /// <param name="connectionId">the connection it belongs to</param>
    /// <param name="payloadId">which protocol the payload speaks</param>
    /// <param name="payload">the buffer holding the payload's bytes, its own <c>MessageHeader</c> included</param>
    /// <param name="offset">where they start in <paramref name="payload"/></param>
    /// <param name="length">how many there are</param>
    /// <returns><c>Published</c>; <c>Declined</c>, nothing placed, to retry from the duty cycle, while this instance
    /// is not serving, the connection's <c>ConnectionOpened</c> has not landed, ingress is held behind a failover's
    /// resend, confirmed ingress is full, the session is lost or being replaced, or cluster ingress is back-pressured
    /// or electing a leader; <c>Refused</c>, permanently. Never blocks.</returns>
    public Publish Publish(int connectionId, int payloadId, IDirectBuffer payload, int offset, int length)
    {
        return Publish(connectionId, 0, payloadId, payload, offset, length);
    }

    /// <summary>The same from a span, copied once into a buffer this instance owns.</summary>
    public Publish Publish(int connectionId, int payloadId, ReadOnlySpan<byte> payload)
    {
        return Publish(connectionId, 0, payloadId, payload);
    }

    /// <summary>The same to the groups <paramref name="groupMask"/> names as well as its own.</summary>
    /// <param name="connectionId">the connection it belongs to</param>
    /// <param name="groupMask">bits from the <see cref="GroupDirectory"/>; one the table lacks is
    /// <c>Refused</c></param>
    /// <param name="payloadId">which protocol the payload speaks</param>
    /// <param name="payload">the buffer holding the payload's bytes, its own <c>MessageHeader</c> included</param>
    /// <param name="offset">where they start in <paramref name="payload"/></param>
    /// <param name="length">how many there are</param>
    public Publish Publish(int connectionId, ushort groupMask, int payloadId, IDirectBuffer payload, int offset,
                           int length)
    {
        // Not serving declines: S-6 would sequence a standby's payload, as its session is bound to nothing.
        if (!_connections.MayPublish(connectionId))
        {
            return Protocol.Publish.Declined;
        }
        return _session.PublishPayload(_lifecycle.GatewaySourceId, connectionId, groupMask, payloadId, payload, offset,
                                       length);
    }

    /// <summary>The same from a span, copied once into a buffer this instance owns.</summary>
    public Publish Publish(int connectionId, ushort groupMask, int payloadId, ReadOnlySpan<byte> payload)
    {
        // A payload too long to stage is left out: ingress refuses it on its length before reading a byte.
        if (payload.Length <= _staging.Length)
        {
            payload.CopyTo(_staging);
        }
        return Publish(connectionId, groupMask, payloadId, _stagingBuffer, 0, payload.Length);
    }

    /// <summary>Whether the last <c>GatewayActive</c> for this pair named this instance.</summary>
    public bool IsActivated => _lifecycle.IsActivated;

    /// <summary>Whether the edge is open — <see cref="IGatewayListener.OnActivated"/> has returned true and nothing
    /// has stood it down.</summary>
    public bool IsServing => _lifecycle.IsServing;

    /// <summary>This logical gateway's <c>sourceId</c>, shared with its standby; <see cref="Unresolved"/> until a
    /// <c>GatewayRegistered</c> row names it.</summary>
    public int SourceId => _lifecycle.GatewaySourceId;

    /// <summary>This instance's list row, or <see cref="Unresolved"/> until a row names it.</summary>
    public int GatewayId => _lifecycle.GatewayId;

    /// <summary>The longest payload a publish takes: the topology row's <c>maxPayload</c>, or what seqeron's own events
    /// need if that is more. 0 until the Replayer has answered; a longer payload is <c>Refused</c>.</summary>
    public int MaxPayloadLength => _session.MaxPayloadLength;

    public bool IsCaughtUp => _session.IsCaughtUp;

    public long LastClusterSeqNo => _session.LastClusterSeqNo;

    /// <summary>Closes the cluster session and the queue. The Aeron client is the caller's and is left open.</summary>
    public void Dispose()
    {
        _session.Dispose();
        _connectionsCounter?.Dispose();
        _connectionsCounter = null;
        _snapshotRoundCounter?.Dispose();
        _snapshotRoundCounter = null;
    }

    private int Encode(int systemEventType, byte[] connectionData)
    {
        if (systemEventType == SystemFrame.ConnectionOpened)
        {
            _connectionOpened.WrapForEncode(_bodyView, 0);
            _connectionOpened.SetConnectionData(connectionData);
            return _connectionOpened.Size;
        }
        _connectionClosed.WrapForEncode(_bodyView, 0);
        return _connectionClosed.Size;
    }

    // The resume point, read off every frame this logical gateway's history holds, whichever instance issued it.
    private void ObserveConnectionId(int sourceId, int connectionId)
    {
        if (_lifecycle.GatewaySourceId != GatewayLifecycle.Unresolved && sourceId == _lifecycle.GatewaySourceId &&
            connectionId > _highestConnectionId)
        {
            _highestConnectionId = connectionId;
        }
    }

    // A refused frame is this class's own bug, never a condition to wait out.
    private static bool Published(Publish result)
    {
        if (result == Protocol.Publish.Refused)
        {
            throw new InvalidOperationException(
                "a frame the sequencer would reject");
        }
        return result == Protocol.Publish.Published;
    }

    // What this instance derives from the frames before a cut, for the round it starts (§6).
    private SnapshotHeader CurrentSnapshotHeader()
    {
        return new SnapshotHeader(_session.LeadershipTermId, _session.CurrentLeaderMemberId, _session.GroupTable,
                                  new SnapshotHeader.GatewayState(_lifecycle.GatewaySourceId,
                                                                  _lifecycle.ActiveGatewayId, _highestConnectionId,
                                                                  _lifecycle.PairRows()));
    }

    // Places a connection lifecycle frame on the session.
    private sealed class ConnectionPlacer : GatewayConnections.IPlacer
    {
        private readonly Gateway _gateway;

        public ConnectionPlacer(Gateway gateway)
        {
            _gateway = gateway;
        }

        public bool Place(int connectionId, int systemEventType, byte[] connectionData)
        {
            Gateway g = _gateway;
            return Published(g._session.PublishSystem(g._lifecycle.GatewaySourceId, connectionId, systemEventType,
                                                      g._body, g.Encode(systemEventType, connectionData)));
        }
    }

    // The election's side effects.
    private sealed class LifecycleActions : GatewayLifecycle.IActions
    {
        private readonly Gateway _gateway;

        public LifecycleActions(Gateway gateway)
        {
            _gateway = gateway;
        }

        public bool PublishGatewayStarted(int gatewayId)
        {
            Gateway g = _gateway;
            g._connections.ResumeAt(g._highestConnectionId + 1);
            g._gatewayStarted.WrapForEncode(g._bodyView, 0);
            g._gatewayStarted.GatewayId = gatewayId;
            g._gatewayStarted.FirstConnectionId = g._connections.NextConnectionId;
            return Published(g._session.PublishSystem(g._lifecycle.GatewaySourceId, NoConnection,
                                                      SystemFrame.GatewayStarted, g._body, g._gatewayStarted.Size));
        }

        public bool OpenGate()
        {
            return _gateway._listener.OnActivated(_gateway._connections.NextConnectionId);
        }

        public void CloseGate()
        {
            _gateway._connections.OnStandby();
            _gateway._listener.OnStandby();
        }
    }

    // What a restore hands over in place of the frames before the cut: the header's election state and connection id
    // resume point, then the application's records.
    private sealed class Restore : ISnapshotRestoreHandler
    {
        private readonly Gateway _gateway;

        public Restore(Gateway gateway)
        {
            _gateway = gateway;
        }

        public bool SupportsFormatVersion(long formatVersion)
        {
            return _gateway._snapshots.SupportsFormatVersion(formatVersion);
        }

        public void OnSnapshotHeader(SnapshotHeader header)
        {
            if (header.Gateway != null)
            {
                _gateway._lifecycle.OnSnapshotHeader(header.Gateway);
                _gateway._highestConnectionId = header.Gateway.HighestConnectionId;
            }
            _gateway._snapshots.OnSnapshotHeader(header);
        }

        public void OnSnapshotRecord(IDirectBuffer record, int length, int recordIndex, long formatVersion)
        {
            _gateway._snapshots.OnSnapshotRecord(record, length, recordIndex, formatVersion);
        }
    }

    // What comes off the queue, split into what the election reads and what the consumer does.
    // How this instance tells its node's Replayer where a round stands.
    private sealed class SnapshotSignals : SnapshotTaker.ISignals
    {
        private readonly Gateway _gateway;

        public SnapshotSignals(Gateway gateway)
        {
            _gateway = gateway;
        }

        public bool Joined(long round)
        {
            return _gateway._session.SendSnapshotJoined(_gateway._sourceId, round);
        }

        public bool Confirmed(long round)
        {
            return _gateway._session.SendSnapshotConfirmed(_gateway._sourceId, round);
        }
    }

    private sealed class SessionDispatch : Session.IDispatch
    {
        private readonly Gateway _gateway;
        private readonly SbeBuffer _view = new SbeBuffer();
        private readonly Frame.GatewayRegistered _gatewayRow = new Frame.GatewayRegistered();
        private readonly Frame.GatewayActive _gatewayActive = new Frame.GatewayActive();
        private readonly Frame.GatewayStarted _gatewayStartedRow = new Frame.GatewayStarted();
        private readonly Frame.ConnectionOpened _connectionOpenedIn = new Frame.ConnectionOpened();
        private readonly Frame.SnapshotStarted _snapshotStarted = new Frame.SnapshotStarted();
        private readonly Frame.SnapshotEnd _snapshotEnd = new Frame.SnapshotEnd();

        public SessionDispatch(Gateway gateway)
        {
            _gateway = gateway;
        }

        // A submitted system payload carries no MessageHeader, so each decode takes this build's own block length and
        // version.
        public void OnSystem(SequencedEvent sequencedEvent)
        {
            Gateway g = _gateway;
            g.ObserveConnectionId(sequencedEvent.SourceId, sequencedEvent.ConnectionId);
            switch (sequencedEvent.SystemEventType)
            {
                case SystemFrame.GatewayRegistered:
                    Wrap(sequencedEvent);
                    _gatewayRow.WrapForDecode(_view, 0, Frame.GatewayRegistered.BlockLength,
                                              Frame.MessageHeader.SbeSchemaVersion);
                    g._lifecycle.OnGatewayRegistered(_gatewayRow.GatewayId, _gatewayRow.GatewaySourceId,
                                                     _gatewayRow.GetGatewayName(), _gatewayRow.PreferenceRank);
                    if (_gatewayRow.GatewayId == g._lifecycle.GatewayId)
                    {
                        g._snapshots.SetParticipating(_gatewayRow.Snapshot == 1);
                    }
                    break;
                case SystemFrame.ConnectionOpened:
                    if (sequencedEvent.SourceId == g._lifecycle.GatewaySourceId)
                    {
                        DispatchConnectionOpened(sequencedEvent);
                    }
                    break;
                case SystemFrame.ConnectionClosed:
                    if (sequencedEvent.SourceId == g._lifecycle.GatewaySourceId)
                    {
                        g._listener.OnConnectionClosed(sequencedEvent.ConnectionId);
                    }
                    break;
                case SystemFrame.GatewayActive:
                    Wrap(sequencedEvent);
                    _gatewayActive.WrapForDecode(_view, 0, Frame.GatewayActive.BlockLength,
                                                 Frame.GatewayActive.SchemaVersion);
                    g._lifecycle.OnGatewayActive(_gatewayActive.GatewayId);
                    if (!g._lifecycle.IsActivated)
                    {
                        g._snapshots.StopPublishing();
                        // S-6 refuses whatever this instance's session sends from here on, resends included.
                        g._session.DiscardUnconfirmed("gateway instance " + _gatewayActive.GatewayId +
                                                      " is designated");
                    }
                    break;
                case SystemFrame.GatewayStarted:
                    if (sequencedEvent.SourceSessionId == g._session.ClusterSessionId)
                    {
                        Wrap(sequencedEvent);
                        _gatewayStartedRow.WrapForDecode(_view, 0, Frame.GatewayStarted.BlockLength,
                                                         Frame.GatewayStarted.SchemaVersion);
                        if (_gatewayStartedRow.GatewayId == g._lifecycle.GatewayId)
                        {
                            g._lifecycle.OnGatewayStarted();
                        }
                    }
                    break;
                case SystemFrame.SnapshotStarted:
                    Wrap(sequencedEvent);
                    _snapshotStarted.WrapForDecode(_view, 0, Frame.SnapshotStarted.BlockLength,
                                                   Frame.SnapshotStarted.SchemaVersion);
                    g._snapshots.OnSnapshotStarted(_snapshotStarted.Round, sequencedEvent.ClusterSeqNo,
                                                   sequencedEvent.Position, sequencedEvent.ClusterTimestampNs,
                                                   g.CurrentSnapshotHeader(), g._lifecycle.IsAnnounced);
                    break;
                case SystemFrame.SnapshotEnd:
                    if (sequencedEvent.SourceId != g._lifecycle.GatewaySourceId)
                    {
                        break;
                    }
                    Wrap(sequencedEvent);
                    _snapshotEnd.WrapForDecode(_view, 0, Frame.SnapshotEnd.BlockLength,
                                               Frame.MessageHeader.SbeSchemaVersion);
                    if (!g._snapshots.OnSnapshotEnd(_snapshotEnd.Round, _snapshotEnd.RecordCount, _snapshotEnd.Length,
                                                    _snapshotEnd.Crc32c))
                    {
                        g._session.Fence(ClusterError.SnapshotDiverged,
                                         "round " + _snapshotEnd.Round + "'s sequenced snapshot at clusterSeqNo " +
                                             sequencedEvent.ClusterSeqNo + " differs from this instance's");
                    }
                    break;
                default:
                    break;
            }
        }

        public void OnLeadershipChanged()
        {
            // A gateway is elected by the cluster rather than gated on its node leading: nothing to do.
        }

        public void OnSnapshotRound(long round)
        {
            _gateway._snapshots.OnSnapshotRound(round);
        }

        public void OnPayload(Payload payload)
        {
            _gateway.ObserveConnectionId(payload.SourceId, payload.ConnectionId);
            _gateway._listener.OnSequenced(payload);
        }

        public void OnGroupsResolved(GroupDirectory directory)
        {
            _gateway._listener.OnGroupsResolved(directory);
        }

        public void OnCaughtUp(long clusterSeqNo)
        {
            _gateway._lifecycle.OnCaughtUp();
            _gateway._listener.OnCaughtUp(clusterSeqNo);
        }

        public void OnClusterHeartbeat(long clusterTimeNs, long receiveTimeNs)
        {
            _gateway._listener.OnClusterHeartbeat(clusterTimeNs, receiveTimeNs);
        }

        /// <summary>A serving edge closes first, so the listener has stood down by the time it hears why.</summary>
        public void OnFenced(ClusterError fence, string detail)
        {
            _gateway._lifecycle.OnFenced();
            _gateway._listener.OnFenced(fence, detail);
        }

        // Not once this activation's GatewayStarted went out: closing the session it bound promotes the sibling, and
        // no frame on the queue says whether that promotion is still to come, so a replacement could act on a stale
        // view. One designated after its session was lost bound nothing, and announces on the new one.
        public bool MayReconnect()
        {
            return !_gateway._lifecycle.IsAnnounced;
        }

        // What a gateway sends comes from its connections, not from the log: only it can send that again.
        public bool ResendsLost => true;

        // The designated instance: a standby serves no one.
        public bool IsActing()
        {
            return _gateway._lifecycle.IsActivated;
        }

        // A ConnectionOpened's opaque tail, or nothing. §7.1 lets connectionData be absent, and a producer that takes
        // the option encodes no var-data header at all — so a payload too short to hold one is that case, not a short
        // read.
        private void DispatchConnectionOpened(SequencedEvent sequencedEvent)
        {
            if (sequencedEvent.PayloadLength < Frame.ConnectionOpened.ConnectionDataHeaderSize)
            {
                _gateway._listener.OnConnectionOpened(sequencedEvent.ConnectionId, sequencedEvent.Buffer,
                                                      sequencedEvent.PayloadOffset, 0);
                return;
            }
            Wrap(sequencedEvent);
            _connectionOpenedIn.WrapForDecode(_view, 0, Frame.ConnectionOpened.BlockLength,
                                              Frame.MessageHeader.SbeSchemaVersion);
            int length = _connectionOpenedIn.ConnectionDataLength();
            _gateway._listener.OnConnectionOpened(sequencedEvent.ConnectionId, sequencedEvent.Buffer,
                                                  sequencedEvent.PayloadOffset + _connectionOpenedIn.Limit +
                                                      Frame.ConnectionOpened.ConnectionDataHeaderSize,
                                                  length);
        }

        private void Wrap(SequencedEvent sequencedEvent)
        {
            SbeBuffers.Wrap(_view, sequencedEvent.Buffer, sequencedEvent.PayloadOffset, sequencedEvent.PayloadLength);
        }
    }
}
