package org.limitless.seqeron.app;

import io.aeron.Aeron;
import io.aeron.Counter;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.limitless.seqeron.protocol.PortLayout;
import org.limitless.seqeron.protocol.Publish;
import org.limitless.seqeron.protocol.ReplayProtocol;
import org.limitless.seqeron.protocol.SeqeronCounters;
import org.limitless.seqeron.protocol.SnapshotHeader;
import org.limitless.seqeron.protocol.SystemFrame;
import org.limitless.seqeron.replayer.client.SequencedEvent;
import org.limitless.seqeron.replayer.client.SnapshotRestoreHandler;
import org.limitless.seqeron.replayer.client.SnapshotStore;
import org.limitless.seqeron.sbe.frame.ConnectionClosedEncoder;
import org.limitless.seqeron.sbe.frame.ConnectionOpenedDecoder;
import org.limitless.seqeron.sbe.frame.ConnectionOpenedEncoder;
import org.limitless.seqeron.sbe.frame.GatewayActiveDecoder;
import org.limitless.seqeron.sbe.frame.GatewayRegisteredDecoder;
import org.limitless.seqeron.sbe.frame.GatewayStartedDecoder;
import org.limitless.seqeron.sbe.frame.GatewayStartedEncoder;
import org.limitless.seqeron.sbe.frame.MessageHeaderDecoder;
import org.limitless.seqeron.sbe.frame.SnapshotEndDecoder;
import org.limitless.seqeron.sbe.frame.SnapshotStartedDecoder;

/**
 * One instance of an elected active/standby producer pair. Everything this tier defines about being a
 * gateway is behind it: the list row that names the instance, the designation that makes it serve, the
 * {@code GatewayStarted} that binds its session, the connection id space it resumes from its predecessor,
 * the connection lifecycle frames, confirmed ingress across a failover, and the fences that stand it down.
 *
 * <p><b>What is left to the consumer is its edge</b> — a socket, a dialler, a codec. It opens that edge in
 * {@link Listener#onActivated}, closes it in {@link Listener#onStandby}, and otherwise exchanges payloads:
 * nothing of the frame layer or of seqeron's system vocabulary appears in its code.
 *
 * <p><b>Snapshots</b>: given a {@link SnapshotListener} and topology rows with {@code
 * snapshot="true"}, every instance serializes its state at each round's cut into its own directory, under a header
 * carrying the pair's election state, and the active one then submits the round's {@code SnapshotEnd}. An instance
 * whose snapshot differs from the one sequenced is fenced with {@link ClusterError#SNAPSHOT_DIVERGED}. On start, an
 * instance given a listener restores the newest snapshot of its own that the log confirms and resumes after its
 * cut, or replays from {@code clusterSeqNo} 1 without one; one it cannot restore is fenced with {@link
 * ClusterError#SNAPSHOT_UNRESTORABLE}.
 *
 * <p>Single-threaded: every method belongs to the caller's one duty-cycle thread, which calls
 * {@link #doWork()} each iteration. The C++ twin is {@code app/Gateway.hpp}; keep the two in step.
 */
public final class Gateway implements AutoCloseable {
    /**
     * A frame that belongs to the gateway rather than to one of its connections, and what
     * {@link #openConnection} answers when there is none to give.
     */
    public static final int NO_CONNECTION = -1;

    /**
     * What {@link #sourceId()} and {@link #gatewayId()} read until a {@code GatewayRegistered} row names this
     * instance. Nothing may be published under an unresolved identity, so a consumer that stamps its own
     * records with {@link #sourceId()} checks for this first.
     */
    public static final int UNRESOLVED = GatewayLifecycle.UNRESOLVED;

    private static final byte[] NO_CONNECTION_DATA = new byte[0];

    /** What a gateway does that this class cannot do for it. */
    public interface Listener {
        /**
         * The log's group table, once, before the first {@link #onActivated}: what {@link #publish(int, GroupMask,
         * int, DirectBuffer, int, int)} takes its masks from.
         */
        default void onGroupsResolved(final GroupDirectory directory) {
        }

        /**
         * This instance has been designated, has announced itself and may now serve: open the edge.
         *
         * @param firstConnectionId the id {@link #openConnection} will allocate first, resumed past whatever
         *                          a predecessor issued — a gateway that numbers its own sessions starts here
         * @return whether the edge opened; false is retried on the next {@link #doWork()}
         */
        boolean onActivated(int firstConnectionId);

        /**
         * Stand down: close the edge and drop every connection it let in. Publishes nothing. On a sibling's
         * designation, and before {@link #onFenced} when this instance fences while serving.
         */
        void onStandby();

        /** One application payload off this node's queue, in {@code clusterSeqNo} order. */
        void onSequenced(Payload payload);

        /**
         * This logical gateway took a connection, whichever instance issued it. A consumer that keeps
         * per-connection state rebuilds it from these while it replays. The buffer is valid only during
         * the call.
         */
        default void onConnectionOpened(final int connectionId, final DirectBuffer connectionData, final int offset,
                                        final int length) {
        }

        /**
         * That connection has gone. A client that drops its socket without logging out produces no payload
         * at all, so this is the only notice of it.
         */
        default void onConnectionClosed(final int connectionId) {
        }

        /** Every transition to caught-up, the first included. */
        default void onCaughtUp(final long clusterSeqNo) {
        }

        /**
         * The cluster clock's tick (spec §7), once a second. It is the one time source that keeps advancing
         * while every producer is silent, which is exactly when a watchdog must still fire, and it is
         * identical on every node — so a timer driven by it decides the same thing everywhere.
         */
        default void onClusterHeartbeat(final long clusterTimeNs, final long receiveTimeNs) {
        }

        /** Once, latched: the cluster session is already released, so a standby takes over. Exiting is usual. */
        void onFenced(ClusterError fence, String detail);
    }

    private final Session session;
    private final GatewayLifecycle lifecycle;
    private final GatewayConnections connections;
    private final GatewayConnections.Placer lifecyclePlacer = this::placeLifecycle;
    private final Listener listener;
    private final SnapshotTaker snapshots;
    private final SnapshotFrames snapshotFrames;
    private final SnapshotTaker.Signals snapshotSignals = new SnapshotTaker.Signals() {
        @Override
        public boolean joined(final long round) {
            return session.sendSnapshotJoined(sourceId, round);
        }

        @Override
        public boolean confirmed(final long round) {
            return session.sendSnapshotConfirmed(sourceId, round);
        }
    };
    private final int sourceId;
    private final int memberId;
    private final int clientId;
    private final String egressChannel;
    private final String ingressEndpoints;

    private final ExpandableArrayBuffer body = new ExpandableArrayBuffer(256);
    private final GatewayStartedEncoder gatewayStarted = new GatewayStartedEncoder();
    private final GatewayStartedDecoder gatewayStartedRow = new GatewayStartedDecoder();
    private final ConnectionOpenedEncoder connectionOpened = new ConnectionOpenedEncoder();
    private final ConnectionClosedEncoder connectionClosed = new ConnectionClosedEncoder();
    private final ConnectionOpenedDecoder connectionOpenedIn = new ConnectionOpenedDecoder();
    private final GatewayRegisteredDecoder gatewayRow = new GatewayRegisteredDecoder();
    private final GatewayActiveDecoder gatewayActive = new GatewayActiveDecoder();
    private final SnapshotStartedDecoder snapshotStarted = new SnapshotStartedDecoder();
    private final SnapshotEndDecoder snapshotEnd = new SnapshotEndDecoder();

    private Counter connectionsCounter;
    private Counter snapshotRoundCounter;

    /** The highest {@code connectionId} this logical gateway's history holds; the resume point for §7's row. */
    private int highestConnectionId = NO_CONNECTION;

    private Gateway(final Builder builder) {
        this.listener = builder.listener;
        this.sourceId = builder.sourceId;
        this.memberId = builder.memberId;
        this.clientId = builder.clientId;
        this.egressChannel = builder.egressChannel;
        this.ingressEndpoints = builder.ingressEndpoints;
        this.lifecycle = new GatewayLifecycle(builder.gatewayName, new LifecycleActions());
        this.connections = new GatewayConnections(lifecycle);
        final SnapshotStore store =
            builder.snapshotListener == null ? null : new SnapshotStore(builder.snapshotDirectory);
        this.snapshots = new SnapshotTaker(builder.snapshotListener, store, this::keepAlive);
        this.session = new Session(builder.clientId, builder.tuning.pendingCapacity(),
                                   builder.tuning.queueStallTimeoutMs(),
                                   builder.tuning.recoveryStallTimeoutMs(), ReplayProtocol.NO_SOURCE_ID, builder.gatewayName,
                                   builder.addressedGroups, builder.idleStrategy, new SessionDispatch());
        this.snapshotFrames = new SnapshotFrames(session, lifecycle::gatewaySourceId);
        if (store != null) {
            session.restoreFrom(store, new Restore());
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Opens the cluster session and starts following this node's queue; the gate stays shut until designated. */
    public void start(final Aeron aeron) {
        session.start(aeron, memberId, egressChannel, ingressEndpoints);
        connectionsCounter = SeqeronCounters.addAppCounter(
            aeron, SeqeronCounters.GATEWAY_CONNECTIONS_TYPE_ID,
            "seqeron.gateway.connections member=" + memberId + " client=" + clientId, memberId, clientId);
        if (snapshots.isListening()) {
            snapshotRoundCounter = SeqeronCounters.addAppCounter(
                aeron, SeqeronCounters.APP_SNAPSHOT_ROUND_TYPE_ID,
                "seqeron.app.snapshotRound source=" + sourceId + " member=" + memberId + " client=" + clientId,
                memberId, clientId);
        }
    }

    /**
     * One duty-cycle iteration: the cluster session and the queue, then whatever the connection lifecycle, the
     * election and a snapshot round still owe. Nothing once fenced, so a designation dispatched in the cycle that
     * fenced opens no gate.
     * @return units of work done, for the caller's idle strategy
     */
    public int doWork() {
        int work = session.doWork();
        if (connectionsCounter != null) {
            connectionsCounter.set(connections.count());
        }
        if (snapshotRoundCounter != null) {
            snapshotRoundCounter.set(snapshots.confirmedRound());
        }
        if (session.isFenced()) {
            return work;
        }
        work += connections.drain(lifecyclePlacer);
        work += session.isCaughtUp() ? lifecycle.advance() : 0;
        work += snapshots.signal(snapshotSignals);
        work += snapshots.submit(snapshotFrames);
        return work;
    }

    /**
     * The edge closed without being asked to — a dial that failed, a counterparty that hung up. The
     * designation stands, so {@link #doWork()} opens it again through {@link Listener#onActivated}, and
     * without a second {@code GatewayStarted}: this instance is still the one the cluster designated.
     *
     * <p>An acceptor whose listen socket stays bound never calls this. An initiator does: its edge is one
     * dial, and a dial that fails or a session that drops is the gate closing under it.
     *
     * <p>Every connection the log has seen opened is closed on it, and one it has not is never announced, so there is
     * no {@link #closeConnection} left to call for them.
     */
    public void gateClosed() {
        lifecycle.onGateClosed();
        connections.onEdgeClosed();
    }

    /**
     * Tells the cluster this instance is alive. {@link #doWork()} already does it once a cycle; call this as
     * well from inside a {@link Listener} callback that spins — writing to an edge that is back-pressured,
     * say — since {@code doWork()} cannot run again until that callback returns, and the cluster drops a
     * session that goes quiet for {@code sequencer.sessionTimeoutMs}. Self-throttling, so a call per spin
     * costs nothing.
     */
    public void keepAlive() {
        session.keepAlive();
    }

    /**
     * Whether a connection may be taken right now: this instance is serving, and ingress is not held behind a
     * failover's resend. Check it before accepting or dialling — a connection taken while ingress is held
     * could not have its {@code ConnectionOpened} placed.
     */
    public boolean canAccept() {
        return canPublish();
    }

    /** Whether a publish may reach ingress right now: this instance is serving, and ingress is not held. */
    public boolean canPublish() {
        return lifecycle.isServing() && !session.isHolding();
    }

    /**
     * Takes one connection into the cluster's view of this gateway: allocates its id from the resume point
     * and adds its {@code ConnectionOpened} to the backlog that {@link #doWork()} places and retries.
     *
     * @param connectionData opaque bytes the frame carries, which {@link Listener#onConnectionOpened} hands back
     * @param offset         where they start in {@code connectionData}
     * @param length         how many there are
     * @return the connection's id, or {@link #NO_CONNECTION} if this instance is not serving
     * @throws IllegalArgumentException if the data and its 2-byte length are above {@link #maxPayloadLength()}
     */
    public int openConnection(final DirectBuffer connectionData, final int offset, final int length) {
        if (lifecycle.isServing() &&
            ConnectionOpenedEncoder.connectionDataHeaderLength() + length > session.maxPayloadLength()) {
            throw new IllegalArgumentException("connection data of " + length + " bytes does not fit maxPayload " +
                                               session.maxPayloadLength());
        }
        final byte[] data = new byte[length];
        connectionData.getBytes(offset, data, 0, length);
        return connections.open(data);
    }

    /** The same for a connection whose only identity is its id. */
    public int openConnection() {
        return connections.open(NO_CONNECTION_DATA);
    }

    /** The same for a connection that has gone. One the cluster never heard of is dropped rather than announced. */
    public void closeConnection(final int connectionId) {
        connections.close(connectionId);
    }

    /**
     * Submits one application payload on a connection to this gateway's own group, stamped with its {@code
     * sourceId}.
     *
     * @param connectionId the connection it belongs to, or {@link #NO_CONNECTION} for the gateway itself
     * @param payloadId    which protocol the payload speaks
     * @param payload      the buffer holding the payload's bytes, its own {@code MessageHeader} included
     * @param offset       where they start in {@code payload}
     * @param length       how many there are
     * @return {@code PUBLISHED}; {@code DECLINED}, nothing placed, to retry from the duty cycle, while this instance
     *     is not serving, the connection's {@code ConnectionOpened} has not landed, ingress is held behind a
     *     failover's resend, confirmed ingress is full, the session is lost or being replaced, or cluster ingress is
     *     back-pressured or electing a leader; {@code REFUSED}, permanently. Never blocks.
     */
    public Publish publish(final int connectionId, final int payloadId, final DirectBuffer payload, final int offset,
                           final int length) {
        return publish(connectionId, GroupMask.NONE, payloadId, payload, offset, length);
    }

    /**
     * The same to the groups {@code groups} names as well as its own.
     *
     * @param groups from the {@link GroupDirectory}; one naming a group the table lacks is {@code REFUSED}
     */
    public Publish publish(final int connectionId, final GroupMask groups, final int payloadId,
                           final DirectBuffer payload, final int offset, final int length) {
        // Not serving declines: S-6 would sequence a standby's payload, as its session is bound to nothing.
        if (!connections.mayPublish(connectionId)) {
            return Publish.DECLINED;
        }
        return session.publishPayload(lifecycle.gatewaySourceId(), connectionId, groups.bits(), payloadId, payload,
                                      offset, length);
    }

    /** Whether the last {@code GatewayActive} for this pair named this instance. */
    public boolean isActivated() {
        return lifecycle.isActivated();
    }

    /** Whether the edge is open — {@link Listener#onActivated} has returned true and nothing has stood it down. */
    public boolean isServing() {
        return lifecycle.isServing();
    }

    /**
     * This logical gateway's {@code sourceId}, shared with its standby; {@link #UNRESOLVED} until a
     * {@code GatewayRegistered} row names it.
     */
    public int sourceId() {
        return lifecycle.gatewaySourceId();
    }

    /** This instance's list row, or {@link #UNRESOLVED} until a row names it. */
    public int gatewayId() {
        return lifecycle.gatewayId();
    }

    /**
     * The longest payload a publish takes: the topology row's {@code maxPayload}, or what seqeron's own events need if
     * that is more. 0 until the Replayer has answered; a longer payload is {@code REFUSED}.
     */
    public int maxPayloadLength() {
        return session.maxPayloadLength();
    }

    public boolean isCaughtUp() {
        return session.isCaughtUp();
    }

    public long lastClusterSeqNo() {
        return session.lastClusterSeqNo();
    }

    /** Closes the cluster session and the queue. The Aeron client is the caller's and is left open. */
    @Override
    public void close() {
        session.close();
        if (connectionsCounter != null) {
            connectionsCounter.close();
        }
        if (snapshotRoundCounter != null) {
            snapshotRoundCounter.close();
        }
    }

    private boolean placeLifecycle(final int connectionId, final int systemEventType, final byte[] connectionData) {
        return published(session.publishSystem(lifecycle.gatewaySourceId(), connectionId, systemEventType, body,
                                               encode(systemEventType, connectionData)));
    }

    private int encode(final int systemEventType, final byte[] connectionData) {
        if (systemEventType == SystemFrame.CONNECTION_OPENED) {
            connectionOpened.wrap(body, 0);
            connectionOpened.putConnectionData(connectionData, 0, connectionData.length);
            return connectionOpened.encodedLength();
        }
        connectionClosed.wrap(body, 0);
        return connectionClosed.encodedLength();
    }

    /**
     * A {@code ConnectionOpened}'s opaque tail, or nothing. §7.1 lets {@code connectionData} be absent, and a
     * producer that takes the option encodes no var-data header at all — so a payload too short to hold one is
     * that case, not a short read.
     */
    private void dispatchConnectionOpened(final SequencedEvent event) {
        if (event.payloadLength() < ConnectionOpenedDecoder.connectionDataHeaderLength()) {
            listener.onConnectionOpened(event.connectionId(), event.buffer(), event.payloadOffset(), 0);
            return;
        }
        connectionOpenedIn.wrap(event.buffer(), event.payloadOffset(), ConnectionOpenedDecoder.BLOCK_LENGTH,
                                MessageHeaderDecoder.SCHEMA_VERSION);
        final int length = connectionOpenedIn.connectionDataLength();
        listener.onConnectionOpened(event.connectionId(), event.buffer(),
                                    connectionOpenedIn.limit() + ConnectionOpenedDecoder.connectionDataHeaderLength(),
                                    length);
    }

    /** The resume point, read off every frame this logical gateway's history holds, whichever instance issued it. */
    private void observeConnectionId(final int sourceId, final int connectionId) {
        if (lifecycle.gatewaySourceId() != GatewayLifecycle.UNRESOLVED && sourceId == lifecycle.gatewaySourceId()
            && connectionId > highestConnectionId) {
            highestConnectionId = connectionId;
        }
    }

    /** A refused frame is this class's own bug, never a condition to wait out. */
    private static boolean published(final Publish result) {
        if (result == Publish.REFUSED) {
            throw new IllegalStateException("a frame the sequencer would reject");
        }
        return result == Publish.PUBLISHED;
    }

    /** What this instance derives from the frames before a cut, for the round it starts (§6). */
    private SnapshotHeader snapshotHeader() {
        return new SnapshotHeader(session.leadershipTermId(), session.currentLeaderMemberId(), session.groupTable(),
                                  new SnapshotHeader.GatewayState(lifecycle.gatewaySourceId(),
                                                                  lifecycle.activeGatewayId(), highestConnectionId,
                                                                  lifecycle.pairRows()));
    }

    /** The election's side effects. */
    private final class LifecycleActions implements GatewayLifecycle.Actions {
        @Override
        public boolean publishGatewayStarted(final int gatewayId) {
            connections.resumeAt(highestConnectionId + 1);
            gatewayStarted.wrap(body, 0);
            gatewayStarted.gatewayId(gatewayId).firstConnectionId(connections.nextConnectionId());
            return published(session.publishSystem(lifecycle.gatewaySourceId(), NO_CONNECTION,
                                                   SystemFrame.GATEWAY_STARTED, body,
                                                   gatewayStarted.encodedLength()));
        }

        @Override
        public boolean openGate() {
            return listener.onActivated(connections.nextConnectionId());
        }

        @Override
        public void closeGate() {
            connections.onStandby();
            listener.onStandby();
        }
    }

    /**
     * What a restore hands over in place of the frames before the cut: the header's election state and connection id
     * resume point, then the application's records.
     */
    private final class Restore implements SnapshotRestoreHandler {
        @Override
        public boolean supportsFormatVersion(final long formatVersion) {
            return snapshots.supportsFormatVersion(formatVersion);
        }

        @Override
        public void onSnapshotHeader(final SnapshotHeader header) {
            if (header.gateway() != null) {
                lifecycle.onSnapshotHeader(header.gateway());
                highestConnectionId = header.gateway().highestConnectionId();
            }
            snapshots.onSnapshotHeader(header);
        }

        @Override
        public void onSnapshotRecord(final DirectBuffer record, final int length, final int recordIndex,
                                     final long formatVersion) {
            snapshots.onSnapshotRecord(record, length, recordIndex, formatVersion);
        }
    }

    /** What comes off the queue, split into what the election reads and what the consumer does. */
    private final class SessionDispatch implements Session.Dispatch {
        /**
         * A submitted system payload carries no MessageHeader, so each decode takes this build's own block length and
         * version.
         */
        @Override
        public void onSystem(final SequencedEvent event) {
            observeConnectionId(event.sourceId(), event.connectionId());
            switch (event.systemEventType()) {
            case SystemFrame.GATEWAY_REGISTERED:
                gatewayRow.wrap(event.buffer(), event.payloadOffset(), GatewayRegisteredDecoder.BLOCK_LENGTH,
                                MessageHeaderDecoder.SCHEMA_VERSION);
                lifecycle.onGatewayRegistered(gatewayRow.gatewayId(), gatewayRow.gatewaySourceId(),
                                              gatewayRow.gatewayName(), gatewayRow.preferenceRank());
                if (gatewayRow.gatewayId() == lifecycle.gatewayId()) {
                    snapshots.participating(gatewayRow.snapshot() == 1);
                }
                break;
            case SystemFrame.CONNECTION_OPENED:
                if (event.sourceId() == lifecycle.gatewaySourceId()) {
                    dispatchConnectionOpened(event);
                }
                break;
            case SystemFrame.CONNECTION_CLOSED:
                if (event.sourceId() == lifecycle.gatewaySourceId()) {
                    listener.onConnectionClosed(event.connectionId());
                }
                break;
            case SystemFrame.GATEWAY_ACTIVE:
                gatewayActive.wrap(event.buffer(), event.payloadOffset(), GatewayActiveDecoder.BLOCK_LENGTH,
                                   GatewayActiveDecoder.SCHEMA_VERSION);
                lifecycle.onGatewayActive(gatewayActive.gatewayId());
                if (!lifecycle.isActivated()) {
                    snapshots.stopPublishing();
                    // S-6 refuses whatever this instance's session sends from here on, resends included.
                    session.discardUnconfirmed("gateway instance " + gatewayActive.gatewayId() + " is designated");
                }
                break;
            case SystemFrame.GATEWAY_STARTED:
                if (event.sourceSessionId() == session.clusterSessionId()) {
                    gatewayStartedRow.wrap(event.buffer(), event.payloadOffset(), GatewayStartedDecoder.BLOCK_LENGTH,
                                           MessageHeaderDecoder.SCHEMA_VERSION);
                    if (gatewayStartedRow.gatewayId() == lifecycle.gatewayId()) {
                        lifecycle.onGatewayStarted();
                    }
                }
                break;
            case SystemFrame.SNAPSHOT_STARTED:
                snapshotStarted.wrap(event.buffer(), event.payloadOffset(), SnapshotStartedDecoder.BLOCK_LENGTH,
                                     SnapshotStartedDecoder.SCHEMA_VERSION);
                snapshots.onSnapshotStarted(snapshotStarted.round(), event.clusterSeqNo(), event.position(),
                                            event.clusterTimestampNs(), snapshotHeader(), lifecycle.isAnnounced());
                break;
            case SystemFrame.SNAPSHOT_END:
                if (event.sourceId() != lifecycle.gatewaySourceId()) {
                    break;
                }
                snapshotEnd.wrap(event.buffer(), event.payloadOffset(), SnapshotEndDecoder.BLOCK_LENGTH,
                                 MessageHeaderDecoder.SCHEMA_VERSION);
                if (!snapshots.onSnapshotEnd(snapshotEnd.round(), snapshotEnd.recordCount(), snapshotEnd.length(),
                                             snapshotEnd.crc32c())) {
                    session.fence(ClusterError.SNAPSHOT_DIVERGED, "round " + snapshotEnd.round() + "'s sequenced "
                        + "snapshot at clusterSeqNo " + event.clusterSeqNo() + " differs from this instance's");
                }
                break;
            default:
                break;
            }
        }

        @Override
        public void onSnapshotRound(final long round) {
            snapshots.onSnapshotRound(round);
        }

        @Override
        public void onLeadershipChanged() {
            // A gateway is elected by the cluster rather than gated on its node leading: nothing to do.
        }

        @Override
        public void onPayload(final Payload payload) {
            observeConnectionId(payload.sourceId(), payload.connectionId());
            listener.onSequenced(payload);
        }

        @Override
        public void onGroupsResolved(final GroupDirectory directory) {
            listener.onGroupsResolved(directory);
        }

        @Override
        public void onCaughtUp(final long clusterSeqNo) {
            lifecycle.onCaughtUp();
            listener.onCaughtUp(clusterSeqNo);
        }

        @Override
        public void onClusterHeartbeat(final long clusterTimeNs, final long receiveTimeNs) {
            listener.onClusterHeartbeat(clusterTimeNs, receiveTimeNs);
        }

        /** A serving edge closes first, so the listener has stood down by the time it hears why. */
        @Override
        public void onFenced(final ClusterError fence, final String detail) {
            lifecycle.onFenced();
            listener.onFenced(fence, detail);
        }

        /**
         * Not once this activation's {@code GatewayStarted} went out: closing the session it bound promotes the
         * sibling, and no frame on the queue says whether that promotion is still to come, so a replacement could
         * act on a stale view. One designated after its session was lost bound nothing, and announces on the new one.
         */
        @Override
        public boolean mayReconnect() {
            return !lifecycle.isAnnounced();
        }

        /** What a gateway sends comes from its connections, not from the log: only it can send that again. */
        @Override
        public boolean resendsLost() {
            return true;
        }

        /** The designated instance: a standby serves no one. */
        @Override
        public boolean isActing() {
            return lifecycle.isActivated();
        }
    }

    /** Everything one instance needs to join its pair. */
    public static final class Builder {
        private String gatewayName;
        private List<String> addressedGroups = List.of();
        private int sourceId = UNRESOLVED;
        private SnapshotListener snapshotListener;
        private Path snapshotDirectory;
        private Integer clientId;
        private Integer memberId;
        private String egressChannel = Session.DEFAULT_EGRESS_CHANNEL;
        private String ingressEndpoints = PortLayout.ingressEndpoints();
        private Listener listener;
        private Tuning tuning = Tuning.DEFAULT;
        private IdleStrategy idleStrategy;

        /** The {@code GatewayRegistered} row name this instance joins on. */
        public Builder gatewayName(final String gatewayName) {
            this.gatewayName = gatewayName;
            return this;
        }

        /**
         * The names of the groups this gateway publishes to besides its own; one the log's group table lacks fences
         * it with {@link ClusterError#GROUP_UNKNOWN}.
         */
        public Builder addressedGroups(final String... addressedGroups) {
            this.addressedGroups = List.of(addressedGroups);
            return this;
        }

        /**
         * The logical gateway's {@code sourceId}, the one its rows declare. Required with a {@link
         * #snapshots}, whose snapshot counter it labels.
         */
        public Builder sourceId(final int sourceId) {
            this.sourceId = sourceId;
            return this;
        }

        /**
         * Takes this instance into snapshot rounds; without it it takes part in none, whatever its rows say, and
         * recovers from {@code clusterSeqNo} 1. Requires a {@link #sourceId}.
         *
         * @param snapshotListener  serializes this instance's state for a round and restores it on start
         * @param snapshotDirectory where this instance keeps its snapshots, one file per round. Its own: no other
         *                          instance, its pair's included, may write it. A restart restores from what it
         *                          holds, so it must outlive the process.
         */
        public Builder snapshots(final SnapshotListener snapshotListener, final Path snapshotDirectory) {
            this.snapshotListener = Objects.requireNonNull(snapshotListener, "snapshotListener");
            this.snapshotDirectory = Objects.requireNonNull(snapshotDirectory, "snapshotDirectory");
            return this;
        }

        /**
         * This instance's client id, its counters' label — required, and unique among the clients on its node: two
         * sharing one share their counters' series.
         */
        public Builder clientId(final int clientId) {
            this.clientId = clientId;
            return this;
        }

        /**
         * The node whose queue this instance follows — required: a cluster member's id, or a gateway host's node id.
         */
        public Builder memberId(final int memberId) {
            this.memberId = memberId;
            return this;
        }

        /**
         * This client's own egress endpoint; two media drivers on one host cannot both bind a port. An ephemeral
         * port on localhost, {@code aeron:udp?endpoint=localhost:0}, by default.
         */
        public Builder egressChannel(final String egressChannel) {
            this.egressChannel = egressChannel;
            return this;
        }

        /** The members to reach, {@code PortLayout.ingressEndpoints()} by default. */
        public Builder ingressEndpoints(final String ingressEndpoints) {
            this.ingressEndpoints = ingressEndpoints;
            return this;
        }

        public Builder listener(final Listener listener) {
            this.listener = listener;
            return this;
        }

        /** The stall and capacity policy, {@link Tuning#DEFAULT} by default. */
        public Builder tuning(final Tuning tuning) {
            this.tuning = Objects.requireNonNull(tuning, "tuning");
            return this;
        }

        /**
         * What the cluster connect in {@code start} waits on between attempts; Aeron's own connect wait by default.
         * One that also does the caller's periodic work, such as writing a heartbeat, keeps it going while
         * {@code start} blocks.
         */
        public Builder idleStrategy(final IdleStrategy idleStrategy) {
            this.idleStrategy = Objects.requireNonNull(idleStrategy, "idleStrategy");
            return this;
        }

        public Gateway build() {
            Objects.requireNonNull(gatewayName, "gatewayName");
            Objects.requireNonNull(clientId, "clientId");
            Objects.requireNonNull(memberId, "memberId");
            Objects.requireNonNull(egressChannel, "egressChannel");
            Objects.requireNonNull(ingressEndpoints, "ingressEndpoints");
            Objects.requireNonNull(listener, "listener");
            if (snapshotListener != null && sourceId == UNRESOLVED) {
                throw new IllegalStateException("sourceId is required with snapshots");
            }
            return new Gateway(this);
        }
    }
}
