package org.limitless.seqeron.replayer.server;

import io.aeron.Aeron;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.driver.MediaDriver;
import io.aeron.exceptions.DriverTimeoutException;
import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.agrona.CloseHelper;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.NoOpLock;
import org.agrona.concurrent.ShutdownSignalBarrier;
import org.limitless.seqeron.protocol.FrameLayer;
import org.limitless.seqeron.protocol.PortLayout;
import org.limitless.seqeron.proxy.Hosts;
import org.limitless.seqeron.sequencer.DerivationStart;
import org.limitless.seqeron.sequencer.NodeDriver;
import org.limitless.seqeron.util.IdleStrategies;
import org.limitless.seqeron.util.Logger;

/**
 * Runs one {@link ReplayerService}, in one of two places.
 *
 * <p><b>On a cluster member</b> it runs inside {@code SequencerServer}, which starts it with {@link #launch}: it
 * attaches to the member's embedded media driver to reach that member's archive over {@code aeron:ipc}, and
 * serves replays derived from the member's Raft log there ({@link DerivingReplayer}) regardless of leadership. Its
 * topology rows come from the member's sequencer, which hands each over once as it publishes it; they are not handed
 * over again, so this lives exactly as long as that sequencer.
 *
 * <p><b>On a gateway host</b>, one that runs no member, {@link #main} runs it on its own media driver and
 * archive, and an {@link AeronLogRelay} derives the queues of the groups it relays from a member's log, over UDP, onto
 * local ones, which the local archive records, moving to the next member when that one is lost. Clients on the host use
 * the local queues and this Replayer exactly as they would on a member; they submit over UDP ingress.
 *
 * <p>System properties of {@link #main}:
 * <pre>
 *   replayer.archiveEndpoints  — the members' archive control endpoints, host:port, comma-separated,
 *                                tried in order; default each member's in SEQERON_HOSTS, and one of the
 *                                two is required
 *   replayer.groups            — the groupIds whose queues this host relays, comma-separated; required
 *   replayer.memberId          — this host's node id, one no member uses, which names its directories and labels
 *                                its counters; default 0
 *   replayer.aeronDir          — the Aeron directory; default PortLayout.aeronDir(memberId)
 *   replayer.idleStrategy      — duty-cycle idle strategy: {@code backoff} (default), {@code yielding}, or
 *                                {@code busyspin}; busy-spin pays only on an isolated core
 *   replayer.snapshotJoinMs    — how long after a cut an application or gateway has to join its round; default 10s
 *   replayer.queueStallTimeoutMs — how long a relayed queue's local recording may make no progress under
 *                                back-pressure before the host terminates; default 5000, at least 1000
 *   replayer.host              — this host's name as the members reach it; default localhost
 *   replayer.baseDir           — data directory root; default {tmpdir}/seqeron-seq
 *   proxy.hosts                — hosted façades this process runs beside the Replayer, as ClientProxy's
 *                                proxy.hosts, with proxy.memberId, proxy.aeronDir and proxy.egressHost defaulting
 *                                to this host's and proxy.offCluster to true; a host that throws stops this
 *                                process as a fatal duty cycle does
 *   aeron.threading.mode       — the driver's threading mode; default DEDICATED
 *   aeron.ipc.term.buffer.length — the driver's IPC term length; default 16m
 *   aeron.timer.interval, aeron.untethered.window.limit.timeout, aeron.untethered.linger.timeout — default
 *                                10ms, 100ms, 100ms
 * </pre>
 *
 * <p>Launch example (gateway host 3, members on m0/m1/m2):
 * <pre>
 *   SEQERON_HOSTS=m0,m1,m2 \
 *   java -Dreplayer.memberId=3 -Dreplayer.host=gw0 -Dreplayer.groups=1 \
 *        --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
 *        --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED \
 *        -cp seqeron-uber.jar \
 *        org.limitless.seqeron.replayer.server.ReplayerServer
 * </pre>
 */
public final class ReplayerServer {
    private static final String PROP_MEMBER_ID = "replayer.memberId";
    private static final String PROP_AERON_DIR = "replayer.aeronDir";
    private static final String PROP_IDLE_STRATEGY = "replayer.idleStrategy";
    private static final String PROP_ARCHIVE_ENDPOINTS = "replayer.archiveEndpoints";
    private static final String PROP_HOST = "replayer.host";
    private static final String PROP_BASE_DIR = "replayer.baseDir";
    private static final String PROP_GROUPS = "replayer.groups";
    private static final String PROP_SNAPSHOT_JOIN_MS = "replayer.snapshotJoinMs";
    private static final String PROP_QUEUE_STALL_TIMEOUT_MS = "replayer.queueStallTimeoutMs";

    /** Above a member's, since a host's purge cannot be undone. */
    static final long DEFAULT_SNAPSHOT_JOIN_MS = 10_000;

    /**
     * How long shutdown waits for the duty cycle's current iteration, which blocks only on a cut search's
     * replay, until it stops delivering; within Agrona's 10s shutdown-hook budget.
     */
    private static final long SHUTDOWN_JOIN_TIMEOUT_MS = 5_000;

    private final int memberId;
    private final ArchivingMediaDriver driver;
    private final Aeron aeron;
    private final AeronArchive archive;
    /** A gateway host's relay; null on a member. */
    private final AeronLogRelay logRelay;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread replayerThread;
    private final Thread relayThread;
    /** A member's queues; null on a gateway host. */
    private final QueueAgent queues;
    private final Thread queueThread;

    /**
     * A gateway host's settings, which {@link #fromProperties()} reads from the system properties above.
     *
     * @param nodeId           this host's node id, one no member uses, which names its directories and labels its
     *                         counters
     * @param aeronDir         the host's Aeron directory
     * @param baseDir          the root of the host's archive directory
     * @param archiveEndpoints the members' archive control endpoints, {@code host:port}, tried in order
     * @param host             this host's name as the members reach it
     * @param groups           the groupIds whose queues the host relays, ascending
     * @param idleStrategies   the idle strategy of every agent, the relay's and the Replayer's included
     */
    public record GatewayHostConfig(int nodeId, String aeronDir, String baseDir, List<String> archiveEndpoints,
                                    String host, List<Integer> groups, Supplier<IdleStrategy> idleStrategies) {
        /**
         * Reads the settings from the system properties, with their documented defaults.
         *
         * @return the settings
         * @throws IllegalArgumentException if neither {@code replayer.archiveEndpoints} nor {@code SEQERON_HOSTS}
         *                                  names a member archive, or {@code replayer.groups} names no valid group
         */
        public static GatewayHostConfig fromProperties() {
            final int nodeId = Integer.getInteger(PROP_MEMBER_ID, 0);
            final String archiveEndpoints =
                System.getProperty(PROP_ARCHIVE_ENDPOINTS, ReplayerServer.archiveEndpoints(PortLayout.HOSTS));
            if (archiveEndpoints == null) {
                throw new IllegalArgumentException(
                    PROP_ARCHIVE_ENDPOINTS + " or " + PortLayout.ENV_HOSTS +
                    " is required: on a cluster member the Replayer runs inside SequencerServer");
            }
            return new GatewayHostConfig(
                nodeId, System.getProperty(PROP_AERON_DIR, PortLayout.aeronDir(nodeId)),
                System.getProperty(PROP_BASE_DIR, System.getProperty("java.io.tmpdir") + "/seqeron-seq"),
                parseEndpoints(archiveEndpoints), System.getProperty(PROP_HOST, PortLayout.DEFAULT_HOST),
                parseGroups(System.getProperty(PROP_GROUPS, "")), IdleStrategies.fromProperty(PROP_IDLE_STRATEGY));
        }
    }

    /** Gateway host only: on a cluster member the Replayer runs inside {@code SequencerServer}. */
    public static void main(final String[] args) {
        final GatewayHostConfig config = GatewayHostConfig.fromProperties();
        final Hosts hosts = System.getProperty("proxy.hosts") == null ? null : Hosts.configure(hostProperties(config));
        final AtomicBoolean dutyCycleFatal = new AtomicBoolean();
        final ShutdownSignalBarrier barrier = new ShutdownSignalBarrier();
        final Runnable fatal = () -> {
            dutyCycleFatal.set(true);
            barrier.signalAll();
        };
        final ReplayerServer server = launchGatewayHost(config, fatal);
        if (hosts != null) {
            hosts.start(fatal);
        }

        barrier.await();
        // The hosts first, so their clients see them go rather than the driver under them.
        if (hosts != null) {
            hosts.close();
        }
        final boolean stopped = server.stop();
        if (stopped) {
            Logger.info(Logger.CoreComponent.ReplayerServer, config.nodeId(), "Shutdown complete");
        }
        barrier.close();

        if (dutyCycleFatal.get()) {
            System.exit(NodeDriver.EXIT_FATAL);
        }
        if (!stopped) {
            System.exit(NodeDriver.EXIT_SHUTDOWN_TIMEOUT);
        }
    }

    /**
     * The hosted façades' {@code proxy.*} properties on this gateway host: its node id, Aeron directory and name unless
     * set, and an {@code Application} off the cluster.
     */
    static Properties hostProperties(final GatewayHostConfig config) {
        final Properties properties = new Properties();
        properties.putAll(System.getProperties());
        properties.putIfAbsent("proxy.memberId", Integer.toString(config.nodeId()));
        properties.putIfAbsent("proxy.aeronDir", config.aeronDir());
        properties.putIfAbsent("proxy.egressHost", config.host());
        properties.putIfAbsent("proxy.offCluster", "true");
        return properties;
    }

    /**
     * Starts a gateway host in this process: its own media driver and archive, the relays that copy a member's
     * queue of each relayed group onto the host's, and the Replayer; {@link #main} is this over
     * {@link GatewayHostConfig#fromProperties()}.
     *
     * @param config       the host's settings
     * @param fatalHandler run once if a duty cycle dies; the host should then stop
     * @return the running host, which the caller stops with {@link #stop()}, the driver and archive included
     */
    public static ReplayerServer launchGatewayHost(final GatewayHostConfig config, final Runnable fatalHandler) {
        return launchGatewayHost(config, fatalHandler, null);
    }

    /**
     * As {@link #launchGatewayHost(GatewayHostConfig, Runnable)}, with the relays reporting the snapshot markers they
     * publish to {@code cutReports}, which the host's Replayer consumes; a test passes one to see them.
     *
     * @param cutReports where the relays report each marker, or {@code null} for the host's own
     */
    public static ReplayerServer launchGatewayHost(final GatewayHostConfig config, final Runnable fatalHandler,
                                                   final Queue<RelayedCut> cutReports) {
        return launchGatewayHost(config, fatalHandler, cutReports, UnaryOperator.identity());
    }

    /**
     * As above, serving through {@code wrapper}'s decoration of the host's {@link AeronReplayer}. Test harnesses
     * only: a Replayer that fails or stalls on cue.
     *
     * @param wrapper decorates the host's Replayer
     */
    public static ReplayerServer launchGatewayHost(final GatewayHostConfig config, final Runnable fatalHandler,
                                                   final Queue<RelayedCut> cutReports,
                                                   final UnaryOperator<Replayer> wrapper) {
        final long stallTimeoutMs = NodeDriver.queueStallTimeoutMs(PROP_QUEUE_STALL_TIMEOUT_MS);
        final ArchivingMediaDriver driver = launchDriver(config);
        try {
            final Queue<RelayedCut> reports = cutReports == null ? new ConcurrentLinkedQueue<>() : cutReports;
            return new ReplayerServer(
                config.nodeId(), driver, config.aeronDir(), config.archiveEndpoints(), config.host(), config.groups(),
                new ConcurrentLinkedQueue<>(), reports, config.idleStrategies(), fatalHandler,
                CutIntake.ofHost(reports, Long.getLong(PROP_SNAPSHOT_JOIN_MS, DEFAULT_SNAPSHOT_JOIN_MS)),
                stallTimeoutMs, wrapper, () -> null, null);
        } catch (final RuntimeException ex) {
            CloseHelper.quietClose(driver);
            throw ex;
        }
    }

    /**
     * Starts the Replayer of a cluster member, attached to that member's media driver.
     *
     * @param memberId       the member's id, which names its replay counters.
     * @param aeronDir       the member's Aeron directory.
     * @param idleStrategies the idle strategy of the duty-cycle thread.
     * @param topologyRows   the topology rows the member's sequencer hands over (see {@link QueueResolver}).
     * @param fatalHandler   run once if the duty cycle dies; the process should then exit.
     * @return the running Replayer, which the caller stops with {@link #stop()}.
     */
    public static ReplayerServer launch(final int memberId, final String aeronDir,
                                        final Supplier<IdleStrategy> idleStrategies, final Queue<byte[]> topologyRows,
                                        final Runnable fatalHandler) {
        return launch(memberId, aeronDir, idleStrategies, topologyRows, fatalHandler, null);
    }

    /**
     * As above, tracking the cluster snapshots the member takes.
     *
     * @param cutIntake the cuts the member hands over, its {@code restart-safe.log} and the join window; null to
     *                  track none
     */
    public static ReplayerServer launch(final int memberId, final String aeronDir,
                                        final Supplier<IdleStrategy> idleStrategies, final Queue<byte[]> topologyRows,
                                        final Runnable fatalHandler, final CutIntake cutIntake) {
        return launch(memberId, aeronDir, idleStrategies, topologyRows, fatalHandler, cutIntake,
                      UnaryOperator.identity(), () -> null, null, NodeDriver.DEFAULT_QUEUE_STALL_TIMEOUT_MS);
    }

    /**
     * As above, serving through {@code wrapper}'s decoration of the node's {@link AeronReplayer}. Test harnesses
     * only: a Replayer that fails or stalls on cue.
     *
     * @param wrapper         decorates the node's Replayer
     * @param derivationStart where the member's service started, or null until it has: what its replays derive
     *                        from
     * @param archiveDir      the member's archive directory, where that reads the log's segment files
     * @param queueStallTimeoutMs how long one of the member's queues may stay back-pressured before it is skipped
     */
    public static ReplayerServer launch(final int memberId, final String aeronDir,
                                        final Supplier<IdleStrategy> idleStrategies, final Queue<byte[]> topologyRows,
                                        final Runnable fatalHandler, final CutIntake cutIntake,
                                        final UnaryOperator<Replayer> wrapper,
                                        final Supplier<DerivationStart> derivationStart, final File archiveDir,
                                        final long queueStallTimeoutMs) {
        return new ReplayerServer(memberId, null, aeronDir, null, PortLayout.DEFAULT_HOST, List.of(), topologyRows,
                                  null, idleStrategies, fatalHandler, cutIntake, queueStallTimeoutMs, wrapper,
                                  derivationStart, archiveDir);
    }

    private ReplayerServer(final int memberId, final ArchivingMediaDriver driver, final String aeronDir,
                           final List<String> archiveEndpoints, final String host, final List<Integer> groups,
                           final Queue<byte[]> topologyRows, final Queue<RelayedCut> cutReports,
                           final Supplier<IdleStrategy> idleStrategies, final Runnable fatalHandler,
                           final CutIntake cutIntake, final long queueStallTimeoutMs,
                           final UnaryOperator<Replayer> wrapper, final Supplier<DerivationStart> derivationStart,
                           final File archiveDir) {
        this.memberId = memberId;
        this.driver = driver;
        final Aeron.Context aeronCtx = new Aeron.Context().aeronDirectoryName(aeronDir);
        if (archiveEndpoints == null) {
            // Aeron's default handler exits the process on the spot when the driver is gone, amid the member's shutdown.
            aeronCtx.errorHandler(t -> {
                Logger.error(Logger.CoreComponent.ReplayerServer, Logger.CoreEventCode.ReplayDutyCycleFailure, memberId,
                             "%s", t);
                if (t instanceof DriverTimeoutException) {
                    fatalHandler.run();
                }
            });
        }
        aeron = Aeron.connect(aeronCtx);
        archive = AeronArchive.connect(new AeronArchive.Context()
            .aeron(aeron)
            .ownsAeronClient(false)
            .controlRequestChannel(PortLayout.ARCHIVE_CONTROL_CHANNEL)
            .controlRequestStreamId(PortLayout.ARCHIVE_CONTROL_STREAM_ID)
            .controlResponseChannel(PortLayout.ARCHIVE_CONTROL_CHANNEL)
            .controlResponseStreamId(NodeDriver.REPLAYER_ARCHIVE_RESPONSE_STREAM_ID)
            .lock(NoOpLock.INSTANCE));

        final IdleStrategy idleStrategy = idleStrategies.get();
        int relayedGroups = QueueResolver.EVERY_GROUP;
        if (archiveEndpoints != null) {
            relayedGroups = 0;
            for (final int groupId : groups) {
                relayedGroups |= 1 << (groupId - 1);
            }
        }
        if (archiveEndpoints == null) {
            logRelay = null;
            relayThread = null;
        } else {
            logRelay = new AeronLogRelay(aeron, archive, archiveEndpoints, host, memberId, groups, topologyRows,
                                         cutReports, idleStrategies.get(), fatalHandler, queueStallTimeoutMs);
            final IdleStrategy relayIdleStrategy = idleStrategies.get();
            relayThread = new Thread(() -> logRelay.run(running, relayIdleStrategy), "relay-" + memberId);
        }
        if (archiveEndpoints == null) {
            queues = new QueueAgent(aeron, archiveDir, memberId, derivationStart,
                                    TimeUnit.MILLISECONDS.toNanos(queueStallTimeoutMs), fatalHandler);
            final IdleStrategy queueIdleStrategy = idleStrategies.get();
            queueThread = new Thread(() -> queues.run(running, queueIdleStrategy), "queues-" + memberId);
        } else {
            queues = null;
            queueThread = null;
        }
        // The derivation needs the log from its first checkpoint, and the queues from where they read, which only each
        // knows, so the trim asks them.
        final DerivingReplayer[] deriving = { null };
        final LogTrimmer trimmer = cutIntake == null || cutIntake.log() == null
            ? null
            : new LogTrimmer(aeron, archive, memberId, cutIntake.log(), () -> logFloor(deriving[0], queues));
        final Replayer recorded = new AeronReplayer(aeron, archive, memberId, trimmer);
        if (archiveEndpoints == null) {
            deriving[0] = new DerivingReplayer(recorded, aeron, archive, archiveDir, memberId, derivationStart);
        }
        final Replayer served = deriving[0] == null ? recorded : deriving[0];
        final ReplayerService replayer = new ReplayerService(wrapper.apply(served), memberId, idleStrategy,
                                                             topologyRows, relayedGroups, fatalHandler, cutIntake);
        replayerThread = new Thread(() -> replayer.run(running), "replayer-" + memberId);
        if (relayThread != null) {
            relayThread.start();
        }
        if (queueThread != null) {
            queueThread.start();
        }
        replayerThread.start();

        Logger.info(Logger.CoreComponent.ReplayerServer, memberId, "Running | aeronDir=%s | idle=%s%s", aeronDir,
                    idleStrategy.getClass().getSimpleName(),
                    archiveEndpoints == null ? ""
                                             : " | gateway host, groups " + groups + " from member archives " +
                            String.join(",", archiveEndpoints));
    }

    /**
     * Stops the duty cycle, then closes the archive session and Aeron client, and on a gateway host its driver and
     * archive. A duty-cycle thread still running after {@link #SHUTDOWN_JOIN_TIMEOUT_MS} leaves them all open rather
     * than closing them under it.
     *
     * @return whether the duty cycle stopped and everything was closed.
     */
    public boolean stop() {
        running.set(false);
        final boolean stopped = join(replayerThread) & (relayThread == null || join(relayThread)) &
            (queueThread == null || join(queueThread));
        if (stopped) {
            CloseHelper.quietClose(logRelay);
            CloseHelper.quietClose(queues);
            archive.close();
            aeron.close();
            CloseHelper.quietClose(driver);
        } else {
            Logger.error(Logger.CoreComponent.ReplayerServer, Logger.CoreEventCode.ShutdownTimeout, memberId,
                         "duty-cycle thread still running %dms after being told to stop — exiting without "
                             + "closing the archive/Aeron client rather than closing them under it",
                         SHUTDOWN_JOIN_TIMEOUT_MS);
        }
        return stopped;
    }

    /**
     * The lowest log position the derivation and the queues need, {@link LogTrimmer#HOLD} while either has not started,
     * or {@link Long#MAX_VALUE} on a gateway host, which has neither.
     */
    private static long logFloor(final DerivingReplayer deriving, final QueueAgent queues) {
        if (deriving == null) {
            return Long.MAX_VALUE;
        }
        final long derivation = deriving.firstCheckpointLogPosition();
        final long queued = queues.logPosition();
        return derivation == LogTrimmer.HOLD || queued == LogTrimmer.HOLD ? LogTrimmer.HOLD
                                                                         : Math.min(derivation, queued);
    }

    /**
     * A gateway host's own media driver and archive. The archive takes local clients only: this host's
     * Replayer and relay, over {@code aeron:ipc}.
     */
    private static ArchivingMediaDriver launchDriver(final GatewayHostConfig config) {
        final int nodeId = config.nodeId();
        final String aeronDir = config.aeronDir();
        final String baseDir = config.baseDir();
        final String host = config.host();
        final Supplier<IdleStrategy> idleStrategies = config.idleStrategies();
        final MediaDriver.Context driverCtx = NodeDriver.context(aeronDir, idleStrategies);
        NodeDriver.warnUnlessTmpfs(Logger.CoreComponent.ReplayerServer, nodeId, aeronDir);
        final Archive.Context archiveCtx = new Archive.Context()
                                               .aeronDirectoryName(aeronDir)
                                               .archiveDir(new File(baseDir + "/archive-" + nodeId))
                                               .controlChannelEnabled(false)
                                               .localControlChannel(PortLayout.ARCHIVE_CONTROL_CHANNEL)
                                               .localControlStreamId(PortLayout.ARCHIVE_CONTROL_STREAM_ID)
                                               .replicationChannel("aeron:udp?endpoint=" + host + ":0")
                                               .archiveClientContext(new AeronArchive.Context().controlResponseChannel(
                                                   "aeron:udp?endpoint=" + host + ":0"))
                                               .recordingEventsEnabled(false)
                                               .deleteArchiveOnStart(false)
                                               .idleStrategySupplier(idleStrategies);
        NodeDriver.recordChecksums(archiveCtx, Logger.CoreComponent.ReplayerServer, nodeId);
        return ArchivingMediaDriver.launch(driverCtx, archiveCtx);
    }

    /** Each member's archive control endpoint, {@code host:port,…} in member-id order, or {@code null} for none. */
    static String archiveEndpoints(final List<String> hosts) {
        if (hosts.isEmpty()) {
            return null;
        }
        final StringBuilder endpoints = new StringBuilder();
        for (int id = 0; id < hosts.size(); id++) {
            if (id > 0) {
                endpoints.append(',');
            }
            endpoints.append(hosts.get(id)).append(':').append(PortLayout.archivePort(id));
        }
        return endpoints.toString();
    }

    /** {@code g,g,…}: distinct groupIds 1–16, returned ascending. */
    static List<Integer> parseGroups(final String csv) {
        final List<Integer> groups = new ArrayList<>();
        for (final String field : csv.split(",")) {
            if (field.isBlank()) {
                continue;
            }
            final int groupId;
            try {
                groupId = Integer.parseInt(field.trim());
            } catch (final NumberFormatException ex) {
                throw new IllegalArgumentException(PROP_GROUPS + " names '" + field.trim() + "', not a groupId");
            }
            if (groupId < 1 || groupId > FrameLayer.MAX_GROUPS || groups.contains(groupId)) {
                throw new IllegalArgumentException(PROP_GROUPS + " names group " + groupId + " twice or outside 1-" +
                                                   FrameLayer.MAX_GROUPS);
            }
            groups.add(groupId);
        }
        if (groups.isEmpty()) {
            throw new IllegalArgumentException(PROP_GROUPS + " is required on a gateway host: no group is special");
        }
        groups.sort(null);
        return List.copyOf(groups);
    }

    /** {@code host:port,host:port,…}, blanks ignored. */
    private static List<String> parseEndpoints(final String csv) {
        final List<String> endpoints =
            Arrays.stream(csv.split(",")).map(String::trim).filter(endpoint -> !endpoint.isEmpty()).toList();
        if (endpoints.isEmpty()) {
            throw new IllegalArgumentException(PROP_ARCHIVE_ENDPOINTS + " names no member archive: '" + csv + "'");
        }
        return endpoints;
    }

    /** Whether the thread stopped within {@link #SHUTDOWN_JOIN_TIMEOUT_MS}. */
    private static boolean join(final Thread thread) {
        try {
            thread.join(SHUTDOWN_JOIN_TIMEOUT_MS);
        } catch (final InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
        return !thread.isAlive();
    }
}
