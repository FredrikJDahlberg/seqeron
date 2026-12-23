package org.limitless.seqeron.app;

import io.aeron.Aeron;
import io.aeron.Counter;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.limitless.seqeron.protocol.PortLayout;
import org.limitless.seqeron.protocol.Publish;
import org.limitless.seqeron.protocol.ReplayProtocol;
import org.limitless.seqeron.protocol.SeqeronCounters;
import org.limitless.seqeron.protocol.SnapshotHeader;
import org.limitless.seqeron.protocol.SystemFrame;
import org.limitless.seqeron.replayer.client.SequencedEvent;
import org.limitless.seqeron.replayer.client.SnapshotStore;
import org.limitless.seqeron.sbe.frame.ApplicationRegisteredDecoder;
import org.limitless.seqeron.sbe.frame.ApplicationStartedDecoder;
import org.limitless.seqeron.sbe.frame.ApplicationStartedEncoder;
import org.limitless.seqeron.sbe.frame.MessageHeaderDecoder;
import org.limitless.seqeron.sbe.frame.SnapshotEndDecoder;
import org.limitless.seqeron.sbe.frame.SnapshotStartedDecoder;

/**
 * One replica of a co-located application — the kind of producer nothing elects. One runs per node, the
 * topology's {@code <applications>} section names it, and {@code LeadershipChanged} already picks the
 * replica that submits: this one publishes only while its own node leads. What that takes is behind it —
 * the cluster session over the node's own {@code aeron:ipc}, the queue it follows, the leader gate,
 * confirmed ingress, and the fences that say it may no longer act.
 *
 * <p><b>Off the cluster</b> ({@link Builder#offCluster}), on a gateway host, it is the one instance rather
 * than one of three: its gate opens once caught up, whoever leads, and it submits over UDP, never over a member's
 * {@code aeron:ipc}. Nothing stops a second instance publishing too; an application that needs a standby off the
 * cluster is a {@link Gateway}.
 *
 * <p><b>What is left to the consumer is its own work</b>: the payloads it reads, the state it keeps, the
 * payloads it submits. Every replica reads the same ordered stream and so holds the same state, which is
 * what makes {@link OutstandingWork} — fed that same stream — the way work survives the gate closing
 * under it.
 *
 * <p><b>What an election loses is dropped, never resent</b>, whatever {@link #publish} returned for it, and so is what a
 * lost cluster session had not placed on the log. So derive every payload from the log, unsolicited ones included: hold
 * each in {@link OutstandingWork} under the {@code clusterSeqNo} of what calls for it, or compute on every opening of the
 * gate what the log still lacks. Whichever replica leads next then submits what is missing, once. A payload that exists
 * only in this process belongs on a {@link Gateway}, which does resend.
 *
 * <p><b>Snapshots</b>: given a {@link SnapshotListener} and a topology row with {@code
 * snapshot="true"}, every replica serializes its state at each round's cut into its own directory, and the one
 * whose gate is open then submits the round's {@code SnapshotEnd}. A replica whose snapshot differs from the one
 * sequenced is fenced with {@link ClusterError#SNAPSHOT_DIVERGED}. On start, a replica given a listener restores
 * the newest snapshot of its own that the log confirms and resumes after its cut, or replays from {@code
 * clusterSeqNo} 1 without one; one it cannot restore is fenced with {@link ClusterError#SNAPSHOT_UNRESTORABLE}.
 *
 * <p>Single-threaded: every method belongs to the caller's one duty-cycle thread, which calls
 * {@link #doWork()} each iteration. The C++ twin is {@code app/Application.hpp}; keep the two in
 * step.
 */
public final class Application implements AutoCloseable {
    /** How long ingress is tried on this member's own {@code aeron:ipc}: short, as a follower never answers. */
    public static final long DEFAULT_IPC_CONNECT_TIMEOUT_MS = 500;

    /** A payload of this application's own belongs to no connection. */
    private static final int NO_CONNECTION = -1;

    /** What an application does that this class cannot do for it. */
    public interface Listener {
        /**
         * The log's group table, once, before the gate first opens: what {@link #publish(GroupMask, int, DirectBuffer,
         * int, int)} takes its masks from.
         */
        default void onGroupsResolved(final GroupDirectory directory) {
        }

        /**
         * The leader gate crossed an edge: true when this replica may do leader-only work — caught up, and
         * its own node leads, or off the cluster caught up alone — false when it may not. <b>Every
         * leadership change closes an open gate</b>, so false is where {@link OutstandingWork#onNotLeader()}
         * belongs: anything this node submitted and has not seen on its queue may have gone with the election, is
         * not resent, and is for the next opening to submit again. That opening waits until this replica's {@code
         * ApplicationStarted} is on the queue, behind everything the application's earlier sessions had sequenced, so
         * what did land has been through {@link #onSequenced} by then and is never submitted twice. False also comes
         * before {@link #onFenced} when this replica fences with its gate open.
         */
        void onLeadershipChanged(boolean leading);

        /** One application payload off this node's queue, in {@code clusterSeqNo} order. */
        void onSequenced(Payload payload);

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

        /** Once, latched: this replica may no longer act. Exiting is the usual way — its restart re-walks. */
        void onFenced(ClusterError fence, String detail);
    }

    private final Session session;
    private final LeaderGate gate;
    private final ApplicationBinding binding;
    private final ApplicationStartedEncoder startedEncoder = new ApplicationStartedEncoder();
    private final UnsafeBuffer startedBody = new UnsafeBuffer(new byte[ApplicationStartedEncoder.BLOCK_LENGTH]);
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
    private final boolean offCluster;
    private final long ipcConnectTimeoutMs;
    private final String egressChannel;
    private final String ingressEndpoints;
    private Counter snapshotRoundCounter;

    private Application(final Builder builder) {
        this.listener = builder.listener;
        this.sourceId = builder.sourceId;
        this.memberId = builder.memberId;
        this.clientId = builder.clientId;
        this.offCluster = builder.offCluster;
        this.ipcConnectTimeoutMs = builder.ipcConnectTimeoutMs == null ? DEFAULT_IPC_CONNECT_TIMEOUT_MS
                                                                       : builder.ipcConnectTimeoutMs;
        this.egressChannel = builder.egressChannel;
        this.ingressEndpoints = builder.ingressEndpoints;
        this.gate = new LeaderGate(builder.memberId, builder.offCluster);
        this.binding = new ApplicationBinding(builder.memberId, builder.offCluster);
        final SnapshotStore store =
            builder.snapshotListener == null ? null : new SnapshotStore(builder.snapshotDirectory);
        this.snapshots = new SnapshotTaker(builder.snapshotListener, store, this::keepAlive);
        this.session = new Session(builder.clientId, builder.tuning.pendingCapacity(),
                                   builder.tuning.queueStallTimeoutMs(),
                                   builder.tuning.recoveryStallTimeoutMs(), builder.sourceId, null, builder.addressedGroups,
                                   builder.idleStrategy, new SessionDispatch());
        this.snapshotFrames = new SnapshotFrames(session, () -> sourceId);
        if (store != null) {
            session.restoreFrom(store, snapshots);
        }
    }

    /** Opens the cluster session on this node and starts following its queue; the gate stays shut until caught up. */
    public void start(final Aeron aeron) {
        if (offCluster) {
            session.start(aeron, memberId, egressChannel, ingressEndpoints);
        } else {
            session.startColocated(aeron, memberId, ipcConnectTimeoutMs, egressChannel, ingressEndpoints);
        }
        if (snapshots.isListening()) {
            snapshotRoundCounter = SeqeronCounters.addAppCounter(
                aeron, SeqeronCounters.APP_SNAPSHOT_ROUND_TYPE_ID,
                "seqeron.app.snapshotRound source=" + sourceId + " member=" + memberId + " client=" + clientId,
                memberId, clientId);
        }
    }

    /**
     * One duty-cycle iteration: the cluster session and the queue, then the gate over what they left. Nothing once
     * fenced.
     * @return units of work done, for the caller's idle strategy
     */
    public int doWork() {
        int work = session.doWork();
        if (snapshotRoundCounter != null) {
            snapshotRoundCounter.set(snapshots.confirmedRound());
        }
        if (session.isFenced()) {
            return work;
        }
        // Shut while a lost session is replaced: a reply sent meanwhile may not land, so the next opening redispatches.
        // It opens only once this replica's ApplicationStarted is on the queue (S-10), and nothing it sent is unseen.
        final long clusterSession = session.clusterSessionId();
        final long term = session.leadershipTermId();
        final boolean live = session.isCaughtUp() && session.hasSession();
        if (!gate.isOpen() && !session.hasPending() &&
            binding.shouldStart(live && (offCluster || session.currentLeaderMemberId() == memberId), clusterSession,
                                term)) {
            work += sendStarted(clusterSession, term);
        }
        final LeaderGate.Transition transition =
            gate.update(binding.mayOpen(live, gate.isOpen(), session.hasPending(), clusterSession, term),
                        session.currentLeaderMemberId());
        if (transition != LeaderGate.Transition.NONE) {
            if (transition == LeaderGate.Transition.OPENED) {
                snapshots.onGateOpened();
            }
            listener.onLeadershipChanged(transition == LeaderGate.Transition.OPENED);
            work++;
        }
        work += snapshots.signal(snapshotSignals);
        if (gate.isOpen()) {
            work += snapshots.submit(snapshotFrames);
        }
        return work;
    }

    /** Whether leader-only work may reach ingress right now: the gate is open, and ingress is not held. */
    public boolean canPublish() {
        return gate.isOpen() && !session.isHolding();
    }

    /** Whether this replica may do leader-only work at all; {@link #canPublish()} is what a publish needs. */
    public boolean isLeading() {
        return gate.isOpen();
    }

    /**
     * Submits one payload of this application's own to its own group, stamped with its {@code sourceId} and
     * belonging to no connection.
     *
     * @param payloadId which protocol the payload speaks
     * @param payload   the buffer holding the payload's bytes, its own {@code MessageHeader} included
     * @param offset    where they start in {@code payload}
     * @param length    how many there are
     * @return {@code PUBLISHED}, on its way to the log: an election can still lose it, which closes the gate and
     *     leaves it to the state to submit again; {@code DECLINED}, nothing placed, to retry from the duty cycle, while the gate is
     *     shut, ingress is held until an election's losses are known, confirmed ingress is full, or the session is lost
     *     or being replaced, or cluster ingress is back-pressured or electing a leader; {@code REFUSED}, permanently.
     *     Never blocks.
     */
    public Publish publish(final int payloadId, final DirectBuffer payload, final int offset, final int length) {
        return submit(sourceId, NO_CONNECTION, 0, payloadId, payload, offset, length);
    }

    /**
     * The same to the groups {@code groups} names as well as its own.
     *
     * @param groups from the {@link GroupDirectory}; one naming a group the table lacks is {@code REFUSED}
     */
    public Publish publish(final GroupMask groups, final int payloadId, final DirectBuffer payload, final int offset,
                           final int length) {
        return submit(sourceId, NO_CONNECTION, groups.bits(), payloadId, payload, offset, length);
    }

    /**
     * The same on behalf of the producer that asked for it: a reply carries the <b>requester's</b>
     * {@code sourceId}, {@code connectionId} and {@code groupMask}, which is how the gateway that took the request
     * routes the answer back out of it, and how every group that saw the request sees the answer. Keep a {@link
     * ReplyAddress} ({@link ReplyAddress#set(Payload)}) rather than the request itself — a {@link Payload} is valid
     * only during its callback, and a reply is usually dispatched later.
     */
    public Publish reply(final ReplyAddress request, final int payloadId, final DirectBuffer payload, final int offset,
                         final int length) {
        return submit(request.sourceId(), request.connectionId(), request.groupMask(), payloadId, payload, offset,
                      length);
    }

    /** This replica's own {@code sourceId}, the one its topology row gives it. */
    public int sourceId() {
        return sourceId;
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
        if (snapshotRoundCounter != null) {
            snapshotRoundCounter.close();
        }
    }

    /**
     * Tells the cluster this instance is alive. {@link #doWork()} already does it once a cycle, and a snapshot
     * round once per record; call this as well from inside a {@link Listener} callback that spins — waiting for
     * a record to be serialized, say — since {@code doWork()} cannot run again until that callback returns, and
     * the cluster drops a session that goes quiet for {@code sequencer.sessionTimeoutMs}. Self-throttling, so a
     * call per spin costs nothing.
     */
    public void keepAlive() {
        session.keepAlive();
    }

    /** Submits this replica's {@code ApplicationStarted}, which binds its session to the application once sequenced. */
    private int sendStarted(final long clusterSession, final long term) {
        startedEncoder.wrap(startedBody, 0)
            .applicationSourceId(sourceId)
            .memberId(offCluster ? -1 : memberId)
            .leadershipTermId(term);
        if (session.publishSystem(sourceId, NO_CONNECTION, SystemFrame.APPLICATION_STARTED, startedBody,
                                  ApplicationStartedEncoder.BLOCK_LENGTH) != Publish.PUBLISHED) {
            return 0;
        }
        binding.onStartSent(clusterSession);
        return 1;
    }

    /** A shut gate declines rather than submits: only the leading replica's copy of the work is the one sent. */
    private Publish submit(final int frameSourceId, final int connectionId, final int groupMask, final int payloadId,
                           final DirectBuffer payload, final int offset, final int length) {
        if (!gate.isOpen()) {
            return Publish.DECLINED;
        }
        return session.publishPayload(frameSourceId, connectionId, groupMask, payloadId, payload, offset, length);
    }

    /** What comes off the queue, and the one frame the gate is driven by. */
    private final class SessionDispatch implements Session.Dispatch {
        private final ApplicationRegisteredDecoder row = new ApplicationRegisteredDecoder();
        private final ApplicationStartedDecoder applicationStarted = new ApplicationStartedDecoder();
        private final SnapshotStartedDecoder started = new SnapshotStartedDecoder();
        private final SnapshotEndDecoder end = new SnapshotEndDecoder();

        /**
         * Of seqeron's own vocabulary, this replica reads its topology row and the snapshot rounds; the
         * leadership the gate turns on arrives below rather than here. A submitted payload carries no
         * MessageHeader, so each decode takes this build's constants (spec §7, V-3).
         */
        @Override
        public void onSystem(final SequencedEvent event) {
            switch (event.systemEventType()) {
            case SystemFrame.APPLICATION_REGISTERED -> {
                row.wrap(event.buffer(), event.payloadOffset(), ApplicationRegisteredDecoder.BLOCK_LENGTH,
                         MessageHeaderDecoder.SCHEMA_VERSION);
                if (row.applicationSourceId() == sourceId) {
                    snapshots.participating(row.snapshot() == 1);
                }
            }
            case SystemFrame.APPLICATION_STARTED -> {
                applicationStarted.wrap(event.buffer(), event.payloadOffset(), ApplicationStartedDecoder.BLOCK_LENGTH,
                                        MessageHeaderDecoder.SCHEMA_VERSION);
                if (applicationStarted.applicationSourceId() == sourceId &&
                    binding.onApplicationStarted(event.sourceSessionId(), applicationStarted.leadershipTermId(),
                                                 session.clusterSessionId())) {
                    session.discardUnconfirmed("cluster session " + event.sourceSessionId() + " took application " +
                                               sourceId + " at clusterSeqNo " + event.clusterSeqNo());
                }
            }
            case SystemFrame.SNAPSHOT_STARTED -> {
                started.wrap(event.buffer(), event.payloadOffset(), SnapshotStartedDecoder.BLOCK_LENGTH,
                             SnapshotStartedDecoder.SCHEMA_VERSION);
                snapshots.onSnapshotStarted(
                    started.round(), event.clusterSeqNo(), event.position(), event.clusterTimestampNs(),
                    new SnapshotHeader(session.leadershipTermId(), session.currentLeaderMemberId(),
                                       session.groupTable(), null),
                    gate.isOpen());
            }
            case SystemFrame.SNAPSHOT_END -> {
                if (event.sourceId() != sourceId) {
                    return;
                }
                end.wrap(event.buffer(), event.payloadOffset(), SnapshotEndDecoder.BLOCK_LENGTH,
                         MessageHeaderDecoder.SCHEMA_VERSION);
                if (!snapshots.onSnapshotEnd(end.round(), end.recordCount(), end.length(), end.crc32c())) {
                    session.fence(ClusterError.SNAPSHOT_DIVERGED, "round " + end.round() + "'s sequenced "
                        + "snapshot at clusterSeqNo " + event.clusterSeqNo() + " differs from this replica's");
                }
            }
            default -> {
                // Nothing else says anything to a producer nothing elects.
            }
            }
        }

        @Override
        public void onSnapshotRound(final long round) {
            snapshots.onSnapshotRound(round);
        }

        /** A term won by another member ends this replica's part in the round it is publishing. */
        @Override
        public void onLeadershipChanged() {
            gate.onLeadershipChanged();
            binding.onLeadershipChanged(session.leadershipTermId(), session.currentLeaderMemberId());
            if (!offCluster && session.currentLeaderMemberId() != memberId) {
                snapshots.stopPublishing();
            }
        }

        @Override
        public void onPayload(final Payload payload) {
            listener.onSequenced(payload);
        }

        @Override
        public void onGroupsResolved(final GroupDirectory directory) {
            listener.onGroupsResolved(directory);
        }

        @Override
        public void onCaughtUp(final long clusterSeqNo) {
            listener.onCaughtUp(clusterSeqNo);
        }

        @Override
        public void onClusterHeartbeat(final long clusterTimeNs, final long receiveTimeNs) {
            listener.onClusterHeartbeat(clusterTimeNs, receiveTimeNs);
        }

        /** An open gate closes first, so the listener has given up leader-only work by the time it hears why. */
        @Override
        public void onFenced(final ClusterError fence, final String detail) {
            if (gate.onFenced()) {
                listener.onLeadershipChanged(false);
            }
            listener.onFenced(fence, detail);
        }

        /** Nothing elects a replica, and its work stays outstanding on the log until replied to. */
        @Override
        public boolean mayReconnect() {
            return true;
        }

        /** The leader's replica, caught up or not: no other holds the leader-only work. */
        @Override
        public boolean isActing() {
            return offCluster || session.currentLeaderMemberId() == memberId;
        }

        /** Every replica holds the same state, so whichever leads next sends what is missing; a resend could double it. */
        @Override
        public boolean resendsLost() {
            return false;
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Everything one replica needs to join its deployment. */
    public static final class Builder {
        private Integer sourceId;
        private List<String> addressedGroups = List.of();
        private Integer clientId;
        private Integer memberId;
        private boolean offCluster;
        private Long ipcConnectTimeoutMs;
        private String egressChannel = Session.DEFAULT_EGRESS_CHANNEL;
        private String ingressEndpoints = PortLayout.ingressEndpoints();
        private Listener listener;
        private SnapshotListener snapshotListener;
        private Path snapshotDirectory;
        private Tuning tuning = Tuning.DEFAULT;
        private IdleStrategy idleStrategy;

        /**
         * This application's {@code sourceId}, the one its {@code <applications>} row declares — required,
         * because spec §5 is one id space, and never −1, which ingress refuses.
         */
        public Builder sourceId(final int sourceId) {
            this.sourceId = sourceId;
            return this;
        }

        /**
         * The names of the groups this application publishes to besides its own; one the log's group table lacks
         * fences it with {@link ClusterError#GROUP_UNKNOWN}.
         */
        public Builder addressedGroups(final String... addressedGroups) {
            this.addressedGroups = List.of(addressedGroups);
            return this;
        }

        /**
         * This replica's client id, its counters' label — required, and unique among the clients on its node: two
         * sharing one share their counters' series.
         */
        public Builder clientId(final int clientId) {
            this.clientId = clientId;
            return this;
        }

        /**
         * The node this replica runs on — required: whose queue it follows, and whose leadership opens its gate; with
         * {@link #offCluster}, the gateway host's node id.
         */
        public Builder memberId(final int memberId) {
            this.memberId = memberId;
            return this;
        }

        /**
         * This client's own egress endpoint; two media drivers on one host cannot both bind a port. An ephemeral port
         * on localhost, {@code aeron:udp?endpoint=localhost:0}, by default.
         */
        public Builder egressChannel(final String egressChannel) {
            this.egressChannel = egressChannel;
            return this;
        }

        /** The members to reach when this node is not leading, {@code PortLayout.ingressEndpoints()} by default. */
        public Builder ingressEndpoints(final String ingressEndpoints) {
            this.ingressEndpoints = ingressEndpoints;
            return this;
        }

        public Builder listener(final Listener listener) {
            this.listener = listener;
            return this;
        }

        /**
         * Takes this replica into snapshot rounds; without it it takes part in none, whatever its topology row
         * says, and recovers from {@code clusterSeqNo} 1.
         *
         * @param snapshotListener  serializes this application's state for a round and restores it on start
         * @param snapshotDirectory where this replica keeps its snapshots, one file per round. Its own: no other
         *                          instance may write it. A restart restores from what it holds, so it must outlive
         *                          the process.
         */
        public Builder snapshots(final SnapshotListener snapshotListener, final Path snapshotDirectory) {
            this.snapshotListener = Objects.requireNonNull(snapshotListener, "snapshotListener");
            this.snapshotDirectory = Objects.requireNonNull(snapshotDirectory, "snapshotDirectory");
            return this;
        }

        /** The stall and capacity policy, {@link Tuning#DEFAULT} by default. */
        public Builder tuning(final Tuning tuning) {
            this.tuning = Objects.requireNonNull(tuning, "tuning");
            return this;
        }

        /**
         * What the cluster connect in {@code start} waits on between attempts; Aeron's own connect wait by default. One
         * that also does the caller's periodic work, such as writing a heartbeat, keeps it going while {@code start}
         * blocks.
         */
        public Builder idleStrategy(final IdleStrategy idleStrategy) {
            this.idleStrategy = Objects.requireNonNull(idleStrategy, "idleStrategy");
            return this;
        }

        /**
         * Whether this node is a gateway host, running no member, rather than a member: the gate then opens
         * whoever leads, and ingress is UDP alone. Run one instance, as nothing elects between two. Not with an
         * {@link #ipcConnectTimeoutMs}, which has no IPC ingress to time.
         */
        public Builder offCluster(final boolean offCluster) {
            this.offCluster = offCluster;
            return this;
        }

        /**
         * How long to wait for IPC ingress to the local member while it leads before using UDP, {@value
         * Application#DEFAULT_IPC_CONNECT_TIMEOUT_MS} ms by default. Not with {@link #offCluster}.
         */
        public Builder ipcConnectTimeoutMs(final long ipcConnectTimeoutMs) {
            this.ipcConnectTimeoutMs = ipcConnectTimeoutMs;
            return this;
        }

        public Application build() {
            Objects.requireNonNull(sourceId, "sourceId");
            if (sourceId == ReplayProtocol.NO_SOURCE_ID) {
                throw new IllegalStateException("sourceId -1 is the cluster's");
            }
            Objects.requireNonNull(clientId, "clientId");
            Objects.requireNonNull(memberId, "memberId");
            Objects.requireNonNull(egressChannel, "egressChannel");
            Objects.requireNonNull(ingressEndpoints, "ingressEndpoints");
            Objects.requireNonNull(listener, "listener");
            if (offCluster && ipcConnectTimeoutMs != null) {
                throw new IllegalStateException("ipcConnectTimeoutMs has no meaning with offCluster");
            }
            return new Application(this);
        }
    }
}
