package org.limitless.seqeron.tools;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.limitless.seqeron.protocol.SeqeronCounters;

/**
 * The hosted-façade prototype through restore, the snapshot cut and SIGKILL. One
 * {@code TestApplication} replica of source 16 is a host and a client; the other two members run the direct one. The
 * client writes {@code TestApplication}'s records byte for byte, so each side compares the other's rounds with the
 * sequenced {@code SnapshotEnd} and fences on a difference (spec A-7): a run with no FENCED line is the hosted state
 * agreeing with the direct state, round after round.
 */
class HostedSnapshotTest {
    private static final String TEST_APPLICATION = "org.limitless.seqeron.tools.TestApplication";
    private static final String HOST = "org.limitless.seqeron.proxy.ClientProxy";
    /** HOSTED_CLIENT=cpp in the Gradle run: the clients are hosted_probe (HOSTED_PROBE), the C++ stub. */
    private static final boolean CPP = "cpp".equals(System.getProperty("seqeron.hostedClient"));
    private static final String CLIENT = "org.limitless.seqeron.tools.HostedTestApplicationClient";
    private static final int SOURCE_ID = 16;
    private static final int CLIENT_TIMEOUT_MS = 2000;
    private static final int SLOW_CUT_MS = 8000;
    private static final int MAX_ELECTIONS = 8;
    private static final int LEADER_PAUSE_MS = 4500;
    private static final Duration CATCHUP = Duration.ofSeconds(40);
    private static final int TIMEOUT_SECS = 40;
    private static final Pattern RESTORING = Pattern.compile("restoring round (\\d+)");

    @TempDir
    Path baseDir;

    private ClusterProcesses cluster;
    private final List<ClusterProcesses.Child> instances = new ArrayList<>();
    private final List<String> failures = new ArrayList<>();
    private int hostedMember;
    private ClusterProcesses.Child host;
    private ClusterProcesses.Child client;
    private int hostRuns;
    private int clientRuns;
    private int hostClientId;

    @BeforeEach
    void startCluster(final TestInfo test) {
        cluster = new ClusterProcesses(baseDir, Path.of(System.getProperty("seqeron.systemTestLogs"),
                                                        test.getTestClass().orElseThrow().getSimpleName()));
        cluster.startAll();
    }

    @AfterEach
    void stopCluster() {
        instances.forEach(ClusterProcesses.Child::stop);
        cluster.close();
    }

    @Test
    @Timeout(value = 600, unit = TimeUnit.SECONDS)
    void hostedReplicaRestoresCutsAndSurvivesKills() throws Exception {
        final int direct = bootstrap(false);

        // 1. Steady state: attach, cut, rounds.
        startHost();
        startClient();
        check("the hosted pair is caught up", client.lastLine("Caught up") != null);
        check("the hosted replica's rounds complete (the façade compared them with the direct publisher's)",
              waitRounds(hostedMember, hostClientId, 2));
        check("a direct replica's rounds complete", waitRounds(direct, 11, 2));
        check("no instance fenced", noFence());

        // 2. The client is killed, and its successor attaches before the host has noticed.
        final int restoresBefore = host.lines("restoring round").size();
        final int lostBefore = host.lines("CLIENT_LOST").size();
        final long killedNs = System.nanoTime();
        client.kill();
        startClientNoWait();
        check("the host refused the second Attach while the first attachment was live",
              poll(() -> !host.lines("refused Attach from another client").isEmpty()));
        check("the host declared the client lost", poll(() -> host.lines("CLIENT_LOST").size() > lostBefore));
        final long lostAfterMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - killedNs);
        check("it did so within clientTimeoutMs + 3 s (" + lostAfterMs + " ms after the kill)",
              lostAfterMs < CLIENT_TIMEOUT_MS + 3000);
        client.awaitLine("Caught up", CATCHUP);
        check("the host restored a snapshot", host.lines("restoring round").size() > restoresBefore);
        check("the new client was handed records and holds markers", restoredMarkers(client) > 0);
        check("rounds complete after the restore", waitRounds(hostedMember, hostClientId, 2));
        check("no instance fenced", noFence());

        // 3. The host is killed.
        host.kill();
        check("the client exits 70 within its host timeout", client.awaitDead(Duration.ofSeconds(8))
                                                                 && client.exitValue() == 70);
        check("it said the host was lost", !client.lines("HOST_LOST").isEmpty());
        startHost();
        startClient();
        check("the restarted pair restored a snapshot", !host.lines("restoring round").isEmpty());
        check("the client holds markers", restoredMarkers(client) > 0);
        check("rounds complete after the restart", waitRounds(hostedMember, hostClientId, 2));
        check("no instance fenced", noFence());

        // 4. The client is killed in the middle of a cut.
        client.kill();
        check("the host dropped the old client", poll(() -> !host.lines("CLIENT_LOST").isEmpty()));
        startClientNoWait("client.stallCutNo=2");
        client.awaitLine("IN CUT", Duration.ofSeconds(60));
        final long confirmed = round(hostedMember, hostClientId);
        final int lostBeforeCut = host.lines("CLIENT_LOST").size();
        final long cutAt = System.nanoTime();
        client.kill();
        check("the host abandoned the round and did not hang", poll(() -> !host.lines("ABANDON round").isEmpty()));
        check("it declared the client lost", poll(() -> host.lines("CLIENT_LOST").size() > lostBeforeCut));
        check("the direct replicas keep completing rounds", waitRounds(direct, 11, 2));
        check("no instance fenced", noFence());
        startClientNoWait("client.ghost=true");
        client.awaitLine("Caught up", CATCHUP);
        final Matcher restored = RESTORING.matcher(host.lastLine("restoring round") == null ? ""
                                                                                            : host.lastLine("restoring round"));
        check("the restore was from round " + confirmed + ", the last confirmed, not the abandoned one",
              restored.find() && Long.parseLong(restored.group(1)) == confirmed);
        check("rounds resume", waitRounds(hostedMember, hostClientId, 2));
        System.out.printf("cut-to-kill %d ms%n", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cutAt));

        // 5. A command from a publication that is not the attachment's is never read (H-15).
        if (!CPP) {
            check("the client sent a command from a second publication", !client.lines("sent one command").isEmpty());
            check("the host never read it: no ghost marker was sequenced", client.lines("GHOST MARKER SEQUENCED").isEmpty());
        }
        check("no instance fenced", noFence());

        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    /** Loads the topology and starts the direct replicas; the hosted pair goes on a follower or on the leader. */
    private int bootstrap(final boolean onLeader) {
        return bootstrap(onLeader, "topology-test-hosted.xml");
    }

    private int bootstrap(final boolean onLeader, final String topology) {
        cluster.loadTopology(Path.of(System.getProperty("seqeron.snapshotTopology")).resolveSibling(topology));
        final int leader = cluster.awaitLeader();
        hostedMember = onLeader ? leader : (leader + 1) % ClusterProcesses.MEMBERS;
        for (int m = 0; m < ClusterProcesses.MEMBERS; m++) {
            if (m != hostedMember) {
                startDirect(m);
            }
        }
        System.out.printf("leader %d, hosted pair on member %d%n", leader, hostedMember);
        return (hostedMember + 1) % ClusterProcesses.MEMBERS;
    }

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    void aCutLongerThanTheSessionTimeoutKeepsTheSession() {
        bootstrap(false, "topology-test-hosted-slow.xml");
        startHost();
        startClientNoWait("client.slowCutMs=" + SLOW_CUT_MS);
        check("a round is confirmed though each cut outlasts the 5 s session timeout",
              poll(() -> round(hostedMember, hostClientId) > 0, 2 * TIMEOUT_SECS));
        check("the host did not declare the client lost", host.lines("CLIENT_LOST").isEmpty());
        check("the host did not abandon a round", host.lines("ABANDON round").isEmpty());
        check("no instance fenced", noFence());
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    /**
     * The C++ stub alone for its source, on the leader, cuts six records of which each after the first takes 500 ms
     * and none calls keepAlive(): the cut outlasts the host's 2 s client timeout, and the stub's heartbeat after each
     * record keeps the client attached and the round confirmed.
     */
    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    void aCutOfManySlowRecordsKeepsTheClient() {
        assumeTrue(CPP, "the record options are hosted_probe's");
        cluster.loadTopology(Path.of(System.getProperty("seqeron.snapshotTopology"))
                                 .resolveSibling("topology-test-hosted-slow.xml"));
        hostedMember = cluster.awaitLeader();
        startHost();
        startClientNoWait("client.records=6", "client.recordMs=500");
        check("a round is confirmed", poll(() -> round(hostedMember, hostClientId) > 0, 2 * TIMEOUT_SECS));
        check("the host did not declare the client lost", host.lines("CLIENT_LOST").isEmpty());
        check("the host did not abandon a round", host.lines("ABANDON round").isEmpty());
        check("no instance fenced", noFence());
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    /**
     * SIGTERM to the host while the client is mid-cut and still heartbeating: the cut loop must end on the stop, the
     * host must abandon the round and exit within its shutdown join, and the JVM must not crash.
     */
    @Test
    @Timeout(value = 200, unit = TimeUnit.SECONDS)
    void aHostStoppedMidCutAbandonsTheRoundAndExitsCleanly() {
        bootstrap(false, "topology-test-hosted-slow.xml");
        startHost();
        startClientNoWait("client.slowCutMs=60000");
        client.awaitLine("IN SLOW CUT", Duration.ofSeconds(2 * TIMEOUT_SECS));
        sleep(500);
        check("the client is still attached", client.isAlive() && host.lines("CLIENT_LOST").isEmpty());
        check("SIGTERM ends the host within the shutdown join", host.terminate(Duration.ofSeconds(10)));
        check("the host abandoned the round on the stop", !host.lines("ABANDON round: client lost or host stopping").isEmpty());
        check("the JVM did not crash", host.lines("SIGSEGV").isEmpty() && host.lines("fatal error").isEmpty());
        check("the host exited on the signal, not a crash",
              !host.isAlive() && (host.exitValue() == 0 || host.exitValue() == 143));
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    /**
     * The hosted pair is a follower. The leader is paused until the other two members elect, and again, until the
     * hosted member wins (no member is killed or restarted); then its own member is paused to depose it. At each
     * change the gate epoch must rise, a command under the previous epoch must be dropped by the host and never
     * sequenced, and everything the client offered must be sequenced exactly once or counted as dropped. The frames a
     * deposed leader's façade holds unconfirmed when the next leader's replica binds the application (S-10, A-10) are
     * counted too: it discards them, since the new leader's replica answers for the application from there, and a
     * marker, unlike a reply, is not redispatched.
     */
    @Test
    @Timeout(value = 400, unit = TimeUnit.SECONDS)
    void aHostedReplicaGainsAndLosesLeadershipUnderGateEpochs() {
        assumeFalse(CPP, "the stub's own checks send no stale epoch");
        final int other = bootstrap(false);
        startHost();
        startClientNoWait("client.staleEpoch=true");
        check("the hosted pair is caught up", poll(() -> client.lastLine("Caught up") != null));
        check("as a follower it follows and publishes nothing",
              poll(() -> stateMarkers(client) >= 10) && lastNumber(client, "state: ", PUBLISHED) == 0);
        check("its rounds complete", waitRounds(hostedMember, hostClientId, 1));
        final long followerEpoch = lastNumber(host, "gate epoch", GATE_EPOCH);

        // 1. Leadership moves to the hosted member.
        int attempts = 0;
        while (cluster.awaitLeader() != hostedMember && attempts++ < MAX_ELECTIONS) {
            pauseLeaderUntilDeposed();
        }
        check("the hosted member was elected (after " + attempts + " pause(s) of the leader)",
              cluster.awaitLeader() == hostedMember);
        check("the gate opened", poll(() -> clientLeads(true)));
        check("the client applied the host's gate epoch",
              poll(() -> lastNumber(host, "gate epoch", GATE_EPOCH) > followerEpoch && epochsAgree()));
        final long leadingEpoch = lastNumber(host, "gate epoch", GATE_EPOCH);
        check("the host's gate epoch rose (" + followerEpoch + " to " + leadingEpoch + ")", leadingEpoch > followerEpoch);
        check("the host dropped the marker sent under the previous epoch (H-3), and said nothing back",
              poll(() -> lastNumber(host, "queue:", EPOCH_DROPS) >= 1));
        check("the client's markers were sequenced", poll(() -> lastNumber(client, "state: ", PUBLISHED) >= 20));
        check("the stale marker was never sequenced", client.lines("STALE MARKER SEQUENCED").isEmpty());
        check("the hosted replica's rounds complete as leader", waitRounds(hostedMember, hostClientId, 2));
        check("a direct replica's rounds complete", waitRounds(other, 11, 2));
        check("no instance fenced", noFence());

        // 2. Leadership leaves it, the pair alive throughout.
        final long markersBefore = stateMarkers(client);
        int pauses = 0;
        do {
            pauseLeaderUntilDeposed();
        } while (cluster.awaitLeader() == hostedMember && ++pauses < MAX_ELECTIONS);
        check("another member leads (after " + (pauses + 1) + " pause(s) of the hosted member)",
              cluster.awaitLeader() != hostedMember);
        check("the gate closed", poll(() -> clientLeads(false)));
        check("the client applied the host's gate epoch",
              poll(() -> lastNumber(host, "gate epoch", GATE_EPOCH) > leadingEpoch && epochsAgree()));
        final long followingEpoch = lastNumber(host, "gate epoch", GATE_EPOCH);
        check("the host's gate epoch rose again (" + leadingEpoch + " to " + followingEpoch + ")",
              followingEpoch > leadingEpoch);
        sleep(2500);
        final long published = lastNumber(client, "state: ", PUBLISHED);
        sleep(4500);
        check("the client publishes nothing as a follower", lastNumber(client, "state: ", PUBLISHED) == published);
        check("it follows the new leader's markers", poll(() -> stateMarkers(client) >= markersBefore + 20));
        check("the stale marker was still never sequenced", client.lines("STALE MARKER SEQUENCED").isEmpty());
        check("every marker the client offered was sequenced exactly once, dropped by the host, or discarded by its " +
              "façade at S-10: published - epoch drops (the stale one apart) - discarded = sequenced", poll(() -> {
                  return lastNumber(client, "state: ", PUBLISHED) - (lastNumber(host, "queue:", EPOCH_DROPS) - 1)
                         - discardedUnconfirmed(host) == lastNumber(client, "state: ", OWN);
              }));
        System.out.println(client.lastLine("state: "));
        check("none was sequenced out of order or twice", client.lines("OWN MARKER OUT OF ORDER").isEmpty());
        check("the hosted replica's rounds complete as a follower", waitRounds(hostedMember, hostClientId, 2));
        check("no instance fenced", noFence());
        check("the host and client are still attached", host.isAlive() && client.isAlive());
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    void aCorruptedRecordIsFencedByTheHost() {
        bootstrap(false);
        startHost();
        startClientNoWait("client.corruptRecord=true");
        check("the host fenced the hosted replica with SNAPSHOT_DIVERGED",
              poll(() -> host.lines("FENCED: SNAPSHOT_DIVERGED").size() == 1));
        check("the client heard it and exited 70", client.awaitDead(Duration.ofSeconds(10))
                                                       && client.exitValue() == 70);
        check("the client logged FENCED", !client.lines("FENCED").isEmpty());
        check("the client did not call the fenced host lost", client.lines("HOST_LOST AFTER FENCE").isEmpty());
        check("the host exited 70", host.awaitDead(Duration.ofSeconds(10)) && host.exitValue() == 70);
        check("no direct replica fenced", instances.stream().filter(c -> c != host && c != client)
                                              .allMatch(c -> c.lines("FENCED").isEmpty()));
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    /**
     * A client that abandons every cut, by SnapshotEnd(-1) (H-6) or, the C++ stub, by a listener returning -1: the host
     * abandons the round too, rather than take the records it holds, none, for the client's state.
     */
    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    void aCutTheClientAbandonsIsAbandonedByTheHost() {
        final int direct = bootstrap(false);
        startHost();
        startClientNoWait("client.abandonCuts=true");
        check("a direct replica's rounds complete", waitRounds(direct, 11, 2));
        check("the host abandoned the rounds the client abandoned",
              poll(() -> host.lines("ABANDON round: the client abandoned").size() >= 2));
        check("the hosted replica confirmed no round", round(hostedMember, hostClientId) == 0);
        check("no instance fenced", noFence());
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    /**
     * A client with no snapshot listener reads no format, so the host's façade takes part in no round, as a direct one
     * given none: it is cut nothing, and the member's cuts become restart-safe, which one that joined and abandoned
     * every round would keep them from. Rounds every 15 s, so one outlasts the Replayer's 10 s join window.
     */
    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    void aClientWithNoSnapshotListenerTakesPartInNoRound() {
        final int direct = bootstrap(false, "topology-test-hosted-slow.xml");
        startHost();
        startClientNoWait("client.noSnapshots=true");
        check("the hosted pair is caught up", poll(() -> client.lastLine("Caught up") != null));
        check("a direct replica's member has a restart-safe cut", poll(() -> safeCuts(direct) >= 1, 2 * TIMEOUT_SECS));
        check("the hosted member has one too", poll(() -> safeCuts(hostedMember) >= 1));
        check("the host cut no round for the client",
              host.lines("ABANDON").isEmpty() && client.lines("CUT WITHOUT A LISTENER").isEmpty());
        check("no instance fenced", noFence());
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    /** The {@code safe} lines of a member's {@code restart-safe.log}. */
    private long safeCuts(final int m) {
        try (Stream<String> lines = Files.lines(baseDir.resolve("cluster-" + m).resolve("restart-safe.log"))) {
            return lines.filter(line -> line.startsWith("safe ")).count();
        } catch (final IOException ex) {
            return 0;
        }
    }

    /**
     * The client is replaced by a build that reads format 2 alone while the confirmed round is format 1: the host
     * answers supportsFormatVersion from the client's Attach (H-7), so it fences rather than hand over the records.
     */
    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    void aRestoreInAFormatTheClientDoesNotReadIsFenced() {
        bootstrap(false);
        startHost();
        startClient();
        check("a round is confirmed in format 1", waitRounds(hostedMember, hostClientId, 1));
        client.kill();
        check("the host dropped the client", poll(() -> !host.lines("CLIENT_LOST").isEmpty()));
        startClientNoWait("client.formatVersion=2");
        check("the host fenced the hosted replica with SNAPSHOT_UNRESTORABLE",
              poll(() -> host.lines("FENCED: SNAPSHOT_UNRESTORABLE").size() == 1));
        check("the client exited 70", client.awaitDead(Duration.ofSeconds(10)) && client.exitValue() == 70);
        check("the client was handed no record", client.lines("restored record").isEmpty());
        check("the host exited 70", host.awaitDead(Duration.ofSeconds(10)) && host.exitValue() == 70);
        check("no direct replica fenced", instances.stream().filter(c -> c != host && c != client)
                                              .allMatch(c -> c.lines("FENCED").isEmpty()));
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    /**
     * The client is replaced by a build that writes format 2 and still reads format 1: it is handed the format-1 round,
     * told which format it is, and its rounds go on agreeing with the direct replicas, since an end carries no format.
     */
    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    void aRestoreInAnOlderFormatTheClientStillReadsSucceeds() {
        bootstrap(false);
        startHost();
        startClient();
        check("a round is confirmed in format 1", waitRounds(hostedMember, hostClientId, 1));
        client.kill();
        check("the host dropped the client", poll(() -> !host.lines("CLIENT_LOST").isEmpty()));
        startClientNoWait("client.formatVersion=2", "client.supportedFormats=1,2");
        client.awaitLine("Caught up", CATCHUP);
        check("the client was handed the format-1 round", !client.lines("restored record 0 (format 1)").isEmpty());
        check("rounds complete after the restore", waitRounds(hostedMember, hostClientId, 2));
        check("no instance fenced", noFence());
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    void aHostedLeaderPublishesAndItsRoundsAgreeWithTheDirectReplicas() {
        final int direct = bootstrap(true);
        startHost();
        startClientNoWait();
        check("the gate opened", poll(() -> client.lastLine("now leading") != null));
        check("the client's markers were sequenced", poll(() -> stateMarkers(client) >= 30));
        check("a direct replica's rounds complete (it compared the hosted replica's published ends)",
              waitRounds(direct, 11, 3));
        check("the hosted replica's rounds complete", waitRounds(hostedMember, hostClientId, 2));
        check("no instance fenced", noFence());
        System.out.println(host.lastLine("queue:"));
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    /**
     * A hosted publisher floods markers on the leader, and the leader is killed in the middle of it, the pair with it.
     * The pair restarts on the member elected next and floods more. Open-issues plan 2.3's done-when, for a hosted
     * producer: a frame is on the queue once or, if its producer died holding it unsent, not at all, and the restarted
     * producer loses none. The new host's façade sends an {@code ApplicationStarted} before it acts (A-10), so nothing
     * the dead one placed is sent again, and its confirmed ingress (A-4, A-5) carries the second run's markers.
     */
    @Test
    @Timeout(value = 400, unit = TimeUnit.SECONDS)
    void aHostedPublisherKeepsEachMarkerOnceAcrossAHostAndLeaderKill() throws Exception {
        assumeFalse(CPP, "the marker base is the Java client's");
        cluster.loadTopology(Path.of(System.getProperty("seqeron.snapshotTopology")).resolveSibling("topology-test-hosted.xml"));
        hostedMember = cluster.awaitLeader();

        // 1. The pair on the leader floods, and the leader is killed in the middle of it.
        final int firstLeader = hostedMember;
        startHost();
        // A marker a millisecond, with a limit it will not reach: the kill finds frames in flight, and the log stays
        // small enough that the restarted host, on another member, replays it whole.
        startClientNoWait("probe.intervalMs=1", "client.maxMarkers=100000");
        check("the client is publishing", poll(() -> lastNumber(client, "state: ", PUBLISHED) >= 300));
        cluster.kill(firstLeader);
        check("the client is gone with its member", client.awaitDead(Duration.ofSeconds(30)));
        check("so is the host", host.awaitDead(Duration.ofSeconds(30)));

        // 2. The pair restarts on the next leader and floods more.
        hostedMember = cluster.awaitLeader();
        check("another member leads", hostedMember != firstLeader);
        startHost();
        startClientNoWait("client.flood=true", "client.markerBase=" + SECOND_RUN_BASE,
                          "client.maxMarkers=" + RUN_MARKERS);
        check("every marker of the second run was offered",
              poll(() -> lastNumber(client, "state: ", PUBLISHED) == RUN_MARKERS, 120));
        check("every marker of the second run was sequenced",
              poll(() -> lastNumber(client, "state: ", NEW) >= RUN_MARKERS, 120));
        sleep(3000);
        check("and none more than once (" + client.lastLine("state: ") + ")",
              lastNumber(client, "state: ", NEW) == RUN_MARKERS);
        check("none was sequenced out of order or twice", client.lines("OWN MARKER OUT OF ORDER").isEmpty());
        check("no instance fenced", noFence());
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);

        // 3. The log, from the member the second run was on, which has not stopped: each marker of either run appears
        // at most once, and each of the second run's exactly once.
        final ClusterProcesses.Child shutdown = cluster.clusterctl("shutdown", cluster.awaitLeader(), "shutdown");
        shutdown.awaitExit(Duration.ofSeconds(60));
        for (int m = 0; m < ClusterProcesses.MEMBERS; m++) {
            cluster.memberLog(m).awaitDead(Duration.ofSeconds(30));
        }
        final ClusterProcesses.Child printer = cluster.logPrinter("printer", baseDir.resolve("archive-" + hostedMember)
                                                                                  .toString(), "--queue", "1",
                                                                  "--oneline");
        printer.awaitExit(Duration.ofSeconds(120));
        final java.util.Map<Long, Integer> seen = new java.util.HashMap<>();
        for (final String line : Files.readAllLines(printer.log())) {
            if (!line.contains("ProbeMarker")) {
                continue;
            }
            final Matcher matcher = SEQ_NO.matcher(line);
            if (matcher.find()) {
                final long seqNo = Long.parseLong(matcher.group(1));
                if ((seqNo & OWN_TAG) != 0) {
                    seen.merge(seqNo & (OWN_TAG - 1), 1, Integer::sum);
                }
            }
        }
        check("the log holds markers of this client (" + seen.size() + ")", seen.size() >= RUN_MARKERS);
        final List<Long> twice = seen.entrySet().stream().filter(entry -> entry.getValue() > 1).map(java.util.Map.Entry::getKey)
                                     .limit(5).toList();
        check("no marker is on the queue twice (first few: " + twice + ")", twice.isEmpty());
        final long firstRun = seen.keySet().stream().filter(n -> n < SECOND_RUN_BASE).count();
        final long firstRunLast = seen.keySet().stream().filter(n -> n < SECOND_RUN_BASE).mapToLong(n -> n).max().orElse(0);
        check("the first run, killed with frames in flight, left " + firstRun + " markers, and no hole before its last ("
              + firstRunLast + "): only its newest can be lost", firstRun == firstRunLast && firstRun > 0);
        long missing = 0;
        for (long n = SECOND_RUN_BASE + 1; n <= SECOND_RUN_BASE + RUN_MARKERS; n++) {
            missing += seen.containsKey(n) ? 0 : 1;
        }
        check("the second run's markers are all on the queue (" + missing + " missing)", missing == 0);
        assertTrue(failures.isEmpty(), failures.size() + " check(s) failed: " + failures);
    }

    private static final long RUN_MARKERS = 3000;
    private static final long SECOND_RUN_BASE = 1_000_000;
    private static final long OWN_TAG = 1L << 40;
    private static final Pattern SEQ_NO = Pattern.compile("seqNo\\D+(\\d+)");
    private static final Pattern NEW = Pattern.compile("new (\\d+)");
    private static final Pattern PUBLISHED = Pattern.compile("published (\\d+)");
    private static final Pattern EPOCH_DROPS = Pattern.compile("epochDrops (\\d+)");
    private static final Pattern OWN = Pattern.compile("own (\\d+)");
    private static final Pattern GATE_EPOCH = Pattern.compile("gate epoch (\\d+)");

    /** Whether the client's last leadership transition was to {@code leading}, not merely one it logged earlier. */
    private boolean clientLeads(final boolean leading) {
        final String line = client.lastLine("leading — ");
        return line != null && line.contains(leading ? "now leading" : "not leading");
    }

    /** The client's last applied gate epoch is the host's current one. */
    private boolean epochsAgree() {
        return lastNumber(client, "canPublish", GATE_EPOCH) == lastNumber(host, "gate epoch", GATE_EPOCH);
    }

    /** SIGSTOPs the leader for longer than the heartbeat timeout, so the others elect, then waits for one leader. */
    private void pauseLeaderUntilDeposed() {
        final ClusterProcesses.Child leader = cluster.memberLog(cluster.awaitLeader());
        try {
            leader.pause();
            sleep(LEADER_PAUSE_MS);
        } finally {
            leader.resume();
        }
        cluster.awaitLeader();
    }

    private static final Pattern DISCARDED = Pattern.compile("(\\d+) unconfirmed frames are not resent");

    /** The frames the host's façade discarded because another session took its application (S-10), all together. */
    private static long discardedUnconfirmed(final ClusterProcesses.Child child) {
        long total = 0;
        for (final String line : child.lines("unconfirmed frames are not resent")) {
            final Matcher matcher = DISCARDED.matcher(line);
            total += matcher.find() ? Long.parseLong(matcher.group(1)) : 0;
        }
        return total;
    }

    private static long lastNumber(final ClusterProcesses.Child child, final String contains, final Pattern pattern) {
        final String line = child.lastLine(contains);
        if (line == null) {
            return 0;
        }
        final Matcher matcher = pattern.matcher(line);
        return matcher.find() ? Long.parseLong(matcher.group(1)) : 0;
    }

    private static void sleep(final long ms) {
        try {
            Thread.sleep(ms);
        } catch (final InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private static long stateMarkers(final ClusterProcesses.Child child) {
        final String line = child.lastLine("state: ");
        if (line == null) {
            return 0;
        }
        final Matcher matcher = Pattern.compile("state: (\\d+) marker").matcher(line);
        return matcher.find() ? Long.parseLong(matcher.group(1)) : 0;
    }

    private void startDirect(final int m) {
        final ClusterProcesses.Child app = cluster.harness("app-" + m, m, TEST_APPLICATION, null,
                                                           "probe.sourceId=" + SOURCE_ID,
                                                           "probe.snapshotDir=" + baseDir.resolve("snap")
                                                               .resolve("app-" + m));
        instances.add(app);
        app.awaitLine("Caught up", CATCHUP);
    }

    private void startHost() {
        hostRuns++;
        hostClientId = 30 + hostRuns;
        host = cluster.proxy("host-" + hostRuns, hostedMember, "proxy.sourceId=" + SOURCE_ID,
                               "proxy.clientId=" + hostClientId, "proxy.clientTimeoutMs=" + CLIENT_TIMEOUT_MS,
                               "proxy.snapshotDir=" + baseDir.resolve("snap").resolve("host"));
        instances.add(host);
        host.awaitLine("host ready", Duration.ofSeconds(30));
    }

    private void startClient() {
        startClientNoWait();
        client.awaitLine("Caught up", CATCHUP);
    }

    private void startClientNoWait(final String... properties) {
        if (CPP) {
            startCppClient(properties);
            return;
        }
        final List<String> all = new ArrayList<>(List.of("probe.sourceId=" + SOURCE_ID));
        all.addAll(List.of(properties));
        client = cluster.harness("client-" + ++clientRuns, hostedMember, CLIENT, null, all.toArray(new String[0]));
        instances.add(client);
    }

    /** The same client as the C++ stub's probe, for the properties it has an option for. */
    private void startCppClient(final String... properties) {
        final List<String> command = new ArrayList<>(List.of(System.getProperty("seqeron.hostedProbe"), "--aeron-dir",
                                                             cluster.aeronDir(hostedMember), "--source-id",
                                                             "" + SOURCE_ID));
        for (final String property : properties) {
            final String[] keyValue = property.split("=", 2);
            switch (keyValue[0]) {
            case "client.stallCutNo" -> command.addAll(List.of("--stall-cut-no", keyValue[1]));
            case "client.slowCutMs" -> command.addAll(List.of("--slow-cut-ms", keyValue[1]));
            case "client.corruptRecord" -> command.addAll(List.of("--corrupt-record", "1"));
            case "client.abandonCuts" -> command.addAll(List.of("--abandon-cuts", "1"));
            case "client.noSnapshots" -> command.addAll(List.of("--no-snapshots", "1"));
            case "client.formatVersion" -> command.addAll(List.of("--format-version", keyValue[1]));
            case "client.supportedFormats" -> command.addAll(List.of("--supported-formats", keyValue[1]));
            case "client.records" -> command.addAll(List.of("--records", keyValue[1]));
            case "client.recordMs" -> command.addAll(List.of("--record-ms", keyValue[1]));
            default -> {
                // client.ghost and client.staleEpoch publish from outside the stub's checks, which it has no option for.
            }
            }
        }
        client = cluster.nativeProcess("client-" + ++clientRuns, command.toArray(new String[0]));
        instances.add(client);
    }

    private static long restoredMarkers(final ClusterProcesses.Child child) {
        final String line = child.lastLine("restored record 0");
        if (line == null) {
            return 0;
        }
        final Matcher matcher = Pattern.compile("(\\d+) marker\\(s\\)").matcher(line);
        return matcher.find() ? Long.parseLong(matcher.group(1)) : 0;
    }

    private void check(final String what, final boolean ok) {
        System.out.println((ok ? "  ok   " : "  FAIL ") + what);
        if (!ok) {
            failures.add(what);
        }
    }

    private long round(final int m, final int clientId) {
        final long value = cluster.counter(m, SeqeronCounters.APP_SNAPSHOT_ROUND_TYPE_ID,
                                           "snapshotRound source=" + SOURCE_ID + " member=" + m + " client=" + clientId);
        return value == ClusterProcesses.NO_VALUE ? 0 : value;
    }

    /** Waits until that instance has confirmed {@code n} rounds past where it is now, or past its first. */
    private boolean waitRounds(final int m, final int clientId, final int n) {
        final long[] base = {0};
        if (!poll(() -> (base[0] = round(m, clientId)) > 0)) {
            return false;
        }
        return poll(() -> round(m, clientId) >= base[0] + n);
    }

    private boolean noFence() {
        return instances.stream().allMatch(child -> child.lines("FENCED").isEmpty());
    }

    private static boolean poll(final BooleanSupplier condition) {
        return poll(condition, TIMEOUT_SECS);
    }

    private static boolean poll(final BooleanSupplier condition, final int timeoutSecs) {
        final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSecs);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > end) {
                return false;
            }
            try {
                Thread.sleep(250);
            } catch (final InterruptedException ex) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return true;
    }
}
