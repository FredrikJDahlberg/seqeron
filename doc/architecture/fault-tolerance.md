# Fault tolerance and recovery

How seqeron survives the loss of a member, a leader failover, a failing local archive, a lost frame and the
failure of a gateway, and how each part returns to a correct state. It covers the cluster members, the
Replayer and the client tier; an application built on seqeron documents its own recovery.
[`overview.md`](overview.md) summarizes the failure model, and "spec §n" refers to
[`seqeron-protocol-spec.md`](seqeron-protocol-spec.md).

The model is crash faults, not Byzantine ones. A process may stop, restart, stall or lose its network; it
does not lie. The cluster checks that frames are well formed, not who sent them.

## 0. Recovery is full-log replay

Every recovery path in this document reduces to one operation: replay the sequenced log from `clusterSeqNo`
1. A client whose source takes part in application snapshots starts that replay later, at the cut of its
newest snapshot the log confirms (§3.4); the snapshot is a file of its own, and the log holds its digest.

The cluster takes snapshots only while a `<snapshots>` policy is loaded; without one `SequencerService.onTakeSnapshot`
throws. Aeron takes that as a failed snapshot, records none and sequences on, so a snapshot requested through Aeron's
own `ClusterTool` or control toggle costs each member an error-log entry and nothing else. `clusterctl shutdown` stops the cluster with Aeron's `ABORT`, which takes no snapshot, rather than
`SHUTDOWN`, which does. Without a policy every member keeps the whole log (§1.1), so any member can serve history
to its clients without a peer, and the cost is that recovery time and archive size grow with the history the archive holds,
which suits a deployment that resets it between runs. The 1 Hz heartbeat alone adds about 86,400 frames a day.

With a policy, a member restarts from the newest cluster snapshot that its `restart-safe.log` names, and its queues
start at that snapshot's cut rather than at `groupSeqNo` 1. What lies below the cut is in the
applications' own snapshot files, so a consumer that cannot restore from one (a bare `ReplayerStreamReceiver` has no
way to write it) cannot follow a restarted member. A cut is named only when every co-located application that joined
its round has confirmed its file, so a member that dies between a cut and that mark restarts from the snapshot before
and replays more log, never less. Recovery then replays at most the bytes since the snapshot before the newest safe
one, about twice the policy's `bytes`.

All state downstream of the log — `clusterSeqNo`, the gateway list, which instance is active, the open
connections — is a function of the log. None of it has separate persistence or a separate recovery
procedure: a failed component restarts and replays.

## 1. Cluster nodes

### 1.1 Every node holds a complete copy

`SequencerService` runs on every member, leader and follower alike, and republishes every sequenced frame on
the member's queue of each group the frame reaches (`aeron:ipc`, stream 2000 + `groupId`). Nothing records the
queue: the member's Aeron Archive records the Raft log, and its Replayer derives each queue's history from that
recording with a sequencer of its own (§3.1). Every member applies the same committed log in the same order, so
each queue carries the same frames in the same order on every member (spec **F-2**), and a derivation of it the
same again. There is no cross-member replication of queues and no leader-only archive.

The queue publications are created once, when the first topology load activates the groups (spec §7.4), and
survive leadership changes, since `aeron:ipc` has no port to conflict on. A member's queue is therefore one
continuous run across every leader tenure it has seen.

So any member can serve its history, or a gap, to its own clients, and losing a member loses no history. Without
a `<snapshots>` policy that history starts at `groupSeqNo` 1; with one it starts at the member's newest safe cut (§0).

### 1.2 Leader failover

Aeron Cluster runs the election. On every new term, each member's sequencer synthesizes a
`LeadershipChanged` frame carrying the new `leadershipTermId` — one per term, including a term the same
member wins again. The frame is sequenced like any other, so every queue holds a complete history of
leadership, and a client can tell the current leader from the log alone.

**Producer sessions survive a failover**:

- The Java and C# senders handle a `NewLeaderEvent` through `AeronCluster`, with one difference: a co-located
  sender whose leader moves away reconnects over UDP on a new session.

**A failover can lose ingress without any error.** A send returns once the frame is in the producer's own
ingress publication, and the cluster confirms nothing on egress. Frames the old leader had not committed are
lost, and so is everything offered before the producer learns the leader is gone. How much that is depends on
how the leader went:

- **A leader that dies ends no stream**, so the producer learns of it only from the new leader's `NewLeader`,
  after the election: 3 to 5 s at the default timeouts. Until then its offers succeed. A UDP publication takes
  frames up to its term window, half its term length (8 MB at Aeron's default 16 MB), ahead of what it has sent,
  and on `NewLeader` `AeronCluster` closes it and discards what it holds: everything offered in those seconds,
  up to the window, is lost.
- **A leader stopped gracefully may end its egress streams before its driver goes.** A producer that sees its
  egress end refuses offers (`CLOSED`) until `NewLeader`, and loses only what was in flight. Whether the streams
  end first is a race.

At 100 µs pacing a producer loses about 100 frames on the second path, and on the first the whole rest of the
tests' 20,000-frame stream, 10,000 to 15,000. `FailoverProcessTest` `SIGKILL`s the
leader and takes the first every time; a leader stopped with `SIGTERM` leaves each path to about half the runs.
The session survives either way, so neither side sees a fault.
§5 describes how a producer detects those frames and what sends them again.

### 1.3 A queue held back is skipped; a node that cannot publish its queue terminates itself

A dropped frame would leave a member's queue behind the positions its log gives, which a client joins the live queue
by and a replay derives, so the member's queue agent (`QueueAgent`) never drops one in place: a frame a queue does
not take is kept, and no log entry is read while one is. The agent publishes from the committed log on a thread of
its own, so a held queue holds the agent and never the service, which goes on sequencing. seqeron's one tethered
subscriber on a queue is the agent's own, which reads past each frame as it is offered, so the publication is always
connected; seqeron's client subscriptions are untethered. A client that stops polling holds the window only until
its driver drops it, within about 0.2 s ([`ops.md`](../operations/ops.md), "Untethered subscribers"), well inside the stall
timeout below. A tethered subscriber, which any process on the host can open, holds it for as long as its client is
alive.

The wait is bounded. The agent's subscriber has read up to the publication's position, so it never holds a frame
back, and `QueueEmitter` tells the cases apart:

| queue state | response |
| --- | --- |
| slow: a frame kept, then landing | keep offering; alert every 10 ms, raise the stall gauge after 200 ms |
| stalled: back-pressured for `sequencer.queueStallTimeoutMs`, default 5 s | skip the queue (below) |
| not connected for the stall timeout | fatal |
| a frame refused for good, or landed off the position its log gives | fatal at once |
| the agent's subscriber's image gone | fatal at the next check, within 1 s |

A skip logs the registration id of each subscriber at the queue's limit, as its driver's subscriber-position
counters show it, then revokes the queue's publication (`ExclusivePublication.revoke`), which takes down every image
on it at once; a plain close would wait for the held subscriber to drain. The agent drops that queue's kept frames
and derives its frames up to the commit position without offering them, then opens the queue again there under a new
session, so the queue stays at the positions its log gives. Its consumers see their image go and come back past a
groupSeqNo gap, as after an eviction, and heal by replay. The other queues' frames wait behind the held one until the
skip, then land in order. The member keeps running. A tethered subscriber that is still alive and still not reading
joins the reopened queue too, and holds it again a window later.

A lost image back-pressures nothing, since the untethered client subscriptions keep the publication
connected, so the agent checks its subscribers once a second. If the consensus module refuses the heartbeat timer
for 1 s without a break, that is fatal too (`HeartbeatTimer`); otherwise the cluster clock would stop with no
visible signal.

A fatal condition logs `FATAL: … terminating`, sets `seqeron_sequencer_queue_stalled` when it is the queue's, and
exits with code 70 (`NodeDriver.EXIT_FATAL`); [`ops.md`](../operations/ops.md) has the operator's procedure. It does not throw:
a cluster callback that throws has already had its log position advanced, and `AgentRunner` keeps the agent
running, so the frame would be silently dropped (spec §9.4).

How the process ends depends on where the condition is found. The queue agent runs the member's fatal handler and
the member shuts down gracefully. A refused timer is found inside a retry the service thread cannot leave, and a
graceful shutdown waits for that thread, so the process halts at once and a failed leader is replaced within the
election timeout. Any shutdown
after a fatal, including a Replayer's, is halted 15 s after it began (`FATAL_SHUTDOWN_BACKSTOP_MS`), since
it closes the archive that may be what failed. A halted member leaves its mark files active, and a restart
is refused until their liveness timeout (about 10 s) has passed.

The remaining members hold the same log and keep quorum, and an election moves leadership if the
failed member led. In a three-member cluster a second failure loses quorum. A restarted member replays the
log, from the start or from its newest safe snapshot (§0), and derives its queues again. Start-up has the same bound:
a queue whose own subscriber does not connect keeps its first frame for the stall timeout, so a member that exits 70
again at once still has a broken driver.

### 1.4 A node whose applied log is truncated takes itself down

Aeron Cluster 1.54.4 can lose an entry it has committed. A follower that restarts while the leader waits on a member
that cannot copy the log truncates the entries it acknowledged, and if the leader is cut before they are copied back,
the other two elect without them (`CommittedEntryLossTest` scripts it). Rejoining, the old leader truncates what it
committed and applied. Then it either never completes an election again, or, when the others' log has reached the same
position, rejoins with a queue that differs from theirs from the lost entry on. Its peers keep quorum, so nothing else
shows either.

Raft never truncates an applied entry, so the consensus module's truncation event says when it happens: the log cut
below the position the node has applied. `SequencerServer` exits 70 on it. The restart
replays the log the others kept and rebuilds the member's queues from it.

It cannot undo what was read before. The member's queue, and the restarted follower's, carried frames at
clusterSeqNos the log now gives to others, and a client that consumed them acted on history the cluster discarded.

### 1.5 A node whose snapshot skips its service takes itself down

A cluster snapshot is also a round: `onTakeSnapshot` publishes its `SnapshotStarted` and advances `clusterSeqNo`.
Aeron Cluster 1.54.4 calls it only after the member's archive has started the snapshot's recording, and acks a
failure before that, such as an archive connect timeout, as it acks a refusal: the member skips the snapshot and
sequences on. Every peer that took it applied the round, so from there on this member's queues would carry each frame
one `clusterSeqNo` and `groupSeqNo` below theirs, and below its own Replayer's derivation, which applies every round
in the log.

The failure reaches the service container's error handler on the service thread before the next log entry.
`SequencerService` recognises it by its stack, which passed through Aeron's `onTakeSnapshot` and not its own (a
failure after its own returned looks the same, and is treated alike), applies nothing more, takes no snapshot, and exits the node with 70 (`ClusterSnapshotTest` breaks one member's archive
connection to cause it). The restart replays the log, whose snapshot action it applies, and its peers keep quorum.

### 1.6 A node whose service throws takes itself down

Aeron advances the log position before it calls the service, and its container keeps the service running after a
throw, so a callback that throws has dropped its entry. `SequencerService` catches any `Throwable` in
`onSessionMessage`, `onSessionClose`, `onTimerEvent` and `onNewLeadershipTermEvent` (Aeron's
`AgentTerminationException` passes through), logs the callback, the log position and the stack, applies nothing more,
takes no snapshot, and exits the node with 70. The queue agent and the Replayer, which run their own `Sequencer`s over
the same log, exit 70 on any `Throwable` too, and so does a gateway host's relay, which raises a throw from its
derivation from its own duty cycle rather than leave it to the replay's `Image.controlledPoll`. Each derivation hands
on an entry's frames only once the entry completes (`LogDeriver`), so the entry that threw has published none of them.

A fault in the `Sequencer` is deterministic, so every member stops at the same log position and the cluster stops
with them. That is the intent: carrying on would leave the entry out of every queue without a trace. The entry is
never skipped; [`ops.md`](../operations/ops.md), "A node that terminates itself", has the recovery.

### 1.7 A node whose clock steps back takes itself down

The consensus module paces its timers by the host's wall clock, so a leader whose clock steps back by N sends no
`ClusterHeartbeat` for N. Past the queue-stall timeout, 20 s by default, that fences every instance that acts (§2.1),
though nothing else is wrong. The followers need not elect either: the leader's commits still reach them while messages
flow, and only an idle leader goes silent to them too.

`SteppedBackGuard` reads the clock for the consensus module. Once a reading is more than 10 s behind the latest one,
it exits the node with 70, and the others elect. 10 s is half the queue-stall timeout, which leaves the other half for
the election, so lower that timeout only with this in mind. Steps that add up past 10 s count together. A step of up
to 10 s holds the heartbeat back, and costs an idle cluster an election.
Any member exits on it, leading or not: a follower's election timeouts run on the same clock. Members whose clocks all
step back together all exit, and the cluster is down until they restart. A restarted member measures from the time it
starts with, and a clock that is behind its peers' is no fault (`ClusterClockStepTest`).

### 1.8 Shutdown and restart

`clusterctl shutdown` runs on the leader. It publishes a `ClusterStopped` marker, waits (best effort) for it
on the queue, then calls `ClusterTool.abort`. `SequencerServer` connects
`ConsensusModule.Context.terminationHook` to a shutdown barrier, so each member closes its archive and
flushes the log's recording before exiting. `clusterctl start` publishes `ClusterStarted` and waits for it on the
queue, confirming that a leader is elected and ingress is accepted. [`clusterctl.md`](../operations/clusterctl.md) has both
procedures.

## 2. Gateways

A gateway is an active/standby pair (spec §5). The client tier's `Gateway` façade, in every language,
implements everything seqeron defines for one instance: the list row, the designation, `GatewayStarted`,
connection ids, the connection lifecycle frames, confirmed ingress and the fences. The application supplies
its external connections. `TestGateway` is the reference consumer, and `ChaosTest` runs a pair of them
under fault injection (§6).

### 2.1 Fences

A gateway that keeps acting on a view of the log it can no longer trust may act on stale state. A fence
stops it first. Each is reported once, through the
listener's `onFenced(ClusterError, detail)`. The façade releases its cluster session first, which lets the
sequencer promote the standby (§2.2) whatever the application does next; it usually exits.

| `ClusterError` | condition |
| --- | --- |
| `CLUSTER_SESSION_LOST` | the cluster closed the session, or no new leader arrived within the sender's timeout, on an instance that had announced its activation on it; or, on any other, no new session replaced it within 20 s and the attempt then under way failed |
| `QUEUE_STALLED` | no `ClusterHeartbeat` on the co-located queue for 20 s (20 heartbeat intervals) while caught up, on a designated instance or the leader's replica |
| `RECOVERY_STALLED` | recovery has delivered nothing for 60 s (3 × the queue-stall timeout) on an instance that has been caught up before, on a designated instance or the leader's replica |
| `INGRESS_CONFIRM_FAULTED` | an own frame on the queue differs from the oldest pending one (spec §16 A-4) |
| `SNAPSHOT_DIVERGED` | the instance's snapshot of a round differs from the one its source sequenced (spec §16 A-7, §3.4) |
| `SNAPSHOT_UNRESTORABLE` | the instance cannot restore its newest confirmed snapshot (§3.4) |
| `GROUP_UNKNOWN` | a group the instance addresses is not in the log's group table (spec §16 A-9) |
| `CLIENT_PROTOCOL` | a hosted client broke the host protocol (`hosted-facade.md` §4); raised by a `ClientProxy`, never by a direct façade |
| `HISTORY_MISSING` | the node's history does not hold what the instance needs: its queue starts after `groupSeqNo` 1 and no snapshot file the instance has reaches it, the Replayer refused to resume where the instance stands, or the replayed history has a hole that no replay closed for 60 s (the recovery-stall timeout) |
| `SNAPSHOTTED_QUEUE` | a `Consumer`'s queue is under a `<snapshots>` policy: it showed the policy's row or a round's `SnapshotStarted`, or it starts at a cut. Only a client that writes and restores snapshots, an `Application`, can follow it |

- **The queue-stall timer runs on local monotonic time.** Consensus time arrives in the very
  `ClusterHeartbeat` frames being watched for, so it would stop with the queue.
- **A replay is not a stall.** The queue-stall check is suspended while the instance is not caught up. The
  recovery-stall fence (`RecoveryStallFence`) covers that time instead, armed after the first catch-up,
  because a cold start replays the whole log and has no useful bound, or by a hole in the replayed history, which
  waiting does not close.
- **A correct Replayer cannot trip it.** The recovery-stall timeout (60 s) exceeds the Replayer's longest
  pending wait of 20 s (spec §10.1).
- **Any instance fences on missing history,** acting or not: it can never catch up on that history, so following the
  queue further gains nothing.
- **Only an instance that acts fences on a stall:** the designated gateway instance, or the replica on the
  leader's member (any replica off the cluster). Another holds nothing a stale view could act on, so it logs
  `QueueStalled` or `RecoveryStalled` once, keeps following the queue and recovering, and logs when the stall
  clears. It cannot begin to act while stalled, since designation and leadership reach it on the queue. A
  standby that never recovers stays up and unready, so alert on that log line.
- **Only an announced instance fences on a lost session.** Closing the session a designated instance's
  `GatewayStarted` bound is what promotes its sibling (§2.2), so a replacement session could act before the
  instance has read, at that close's `SessionClosed`, whether it was superseded. Any other instance
  holds nothing the close changed — a standby, and one designated after its session was lost,
  which announces on the replacement instead: it opens a new session as the first was opened, starting an
  attempt at most once a second and advancing it a step per duty cycle, and fences with `CLUSTER_SESSION_LOST`
  only if none opens within the queue-stall timeout and the attempt then under way fails, since one whose request
  an election swallowed spends its whole timeout. What was unconfirmed on the old session holds new frames
  until the queue settles it, and what it lost is then resent by a gateway and dropped by an application replica (§5).

Being superseded is not a fence. When a `GatewayActive` names a sibling, the instance's listener gets
`onStandby`; it closes its external connections, keeps its cluster session and goes on following the queue,
so it can be designated again. It publishes nothing on the way out: to the cluster this looks the same as
the process dying. The sequencer refuses whatever its session sends after that `GatewayActive` (spec
**S-6**), including frames placed before the instance read it, so the instance drops what it still has
unconfirmed rather than resend it.

### 2.2 Promotion

The sequencer decides which instance is active by synthesizing `GatewayActive` naming one `gatewayId`. Every
instance and every replica sees the same frame at the same `clusterSeqNo`, so no two instances act as active
on inconsistent information. It does so on four triggers (spec §7.2):

1. **Bootstrap:** after the last `GatewayRegistered` row, the rank-0 instance of each gateway.
2. **Session close:** when the session an active instance's `GatewayStarted` bound closes — through a crash,
   a network loss or a shutdown, which Aeron Cluster reports alike as a session close. The binding is keyed on
   `GatewayStarted`, not on `sourceId`, because other producers may legitimately carry a gateway's
   `sourceId`. An instance that has since been superseded keeps its binding until its session closes, and
   that close promotes nothing. Every close, promotion or not, is then sequenced as `SessionClosed`.
3. **Activation timeout:** a designated instance that publishes no `GatewayStarted` within 5 s is passed
   over.
4. **Operator request:** `clusterctl activate <gatewayId>` publishes `GatewayActivationRequested` and waits
   for the resulting `GatewayActive`.

With no eligible sibling, the sequencer synthesizes nothing, and the gateway has no active instance until
one starts.

On the instance, `GatewayLifecycle` follows the most recent `GatewayActive` for its gateway rather than
latching the first, publishes `GatewayStarted`, calls `onActivated` only once its own `GatewayStarted` is on the
queue, and stands down without publishing when a sibling is named. By then the sequencer refuses its predecessor's
session (S-6), so every frame of it that will ever be sequenced is on the queue: none of it is still in flight
when the instance starts to serve.

### 2.3 Connections across a handover

A promoted instance rebuilds its connection state from the log. `onConnectionOpened` and
`onConnectionClosed` are delivered for every connection the logical gateway opened, whichever instance
opened it, during replay as live. `connectionData` carries whatever identity the application needs to map
a new connection onto an existing session (spec §7.1).

`GatewayStarted` carries `firstConnectionId`, chosen above the highest id seen in replay, so connection ids
never repeat across a handover. A crashed instance never publishes its connections' `ConnectionClosed` frames,
so an application that tracks connections treats `GatewayStarted` as closing every connection still open under
that `gatewaySourceId` (spec §7.1).

## 3. Stream recovery

A consumer reads the co-located queue directly for live data, untethered, so a slow consumer is dropped
instead of back-pressuring the sequencer (§1.3). It asks the co-located Replayer for history at a cold start
and after a gap.

### 3.1 `ReplayerService` (one per node)

The Replayer is not on the live path; clients use it only to catch up. Its job is to serve each queue's
history, correctly, to many clients at once, and to say so plainly when it cannot.

- **Derived from the log.** On a member it serves each queue as one recording that its derivation of the Raft
  log's recording holds (`DerivingReplayer`): it runs a sequencer of its own over the log up to the commit
  position, from where the member's service started, `clusterSeqNo` 1 or, under a `<snapshots>` policy, the
  restored cut (§0), and keeps a checkpoint of the sequencer's state every 8 MiB of log. A replay starts at the
  newest checkpoint at or below the position asked for, at the queue's positions, so the replay protocol is the
  one a recording would serve. It lists no queue until the derivation has caught up with the commit position as
  it stood at the start, and is not ready before then. A member has no recorded path to fall back on, so a start
  the log's recording does not hold ends the duty cycle and exits the node with code 70, and so does a log segment
  damaged below the commit position, which a replay over it closes on; an archive that will not record the member's
  announcements is asked again every second. A gateway host serves its own recordings instead (§3.3).
- **Integrity.** Each client checks that the first frame it dispatches is `groupSeqNo` 1 (or the frame at its
  snapshot's cut, §3.4), and that a resumed
  replay opens on the frame it resumed from; either failing is fatal to the client. A history that is missing or
  corrupt therefore stops the clients that read it rather than feeding them a short one.
- **Archive errors.** A request whose archive call throws is answered `ReplayPending`, without touching live
  delivery; the client's resend is the retry. The Replayer's own calls wait a second after one throws, and every
  error is counted (`seqeron_replayer_archive_errors_total`) and logged once per episode. The archive
  control session is read every duty cycle, because the archive closes a session whose pings go unread; a
  session it closes anyway cannot be reopened, so that ends the duty cycle.
- **Slots.** At most `MAX_CONCURRENT_REPLAYS` = 4 replays run at once, and a freed slot goes to a waiting
  client at once. On a gateway host, while a queue's recording trails the queue by more than a quarter of the
  publication window, a new replay starts only when none is running: replays compete with the recorder for the
  disk, and the recorder holds the relay back. A slot frees when its replay's publication is gone: when the
  client closes its replay subscription at the replay's end, or when the driver times out a client that died
  mid-replay. A replay that its subscriber reads nothing of for 10 s, from a client alive but stuck, is stopped,
  which frees its slot (spec §10, R-3). Many concurrent replays happen mainly when a member restarts and all
  its clients cold-start together.
- **Control replies** are offered with a bounded retry, then dropped, never blocked on. The client resends
  on a timer, so a client that is not reading cannot hold up replies to the others. A resend keeps its
  `requestId`, and the Replayer answers it with the replay it already started for that request, so a Replayer
  slower than the 500 ms resend still starts one replay per request (spec R-1).
- **Duty-cycle failure.** An exception escaping the duty cycle clears the ready counter and exits the
  process with code 70 — the member's, since the Replayer runs in its JVM — after closing the archive client,
  so a supervisor restarts it, rather than leaving a member that looks ready but serves nothing.

### 3.2 Client-side recovery (`ReplayerStreamReceiver`)

`ReplayerStreamReceiver`, in every language, is the Aeron adapter; its decisions are in `ReplayerRecovery`,
which is unit-tested directly, case for case across the languages.

- **Cold start.** It walks the queue's history from its start to the tip the Replayer reported when it
  answered, unless it restores a snapshot first (§3.4).
- **Gap.** A live frame whose `groupSeqNo` is ahead of the next expected one clears `isCaughtUp()` and
  requests a resume at the position of the last delivered frame, repairing only the gap. If the resumed
  replay's first frame is not the expected `groupSeqNo` — the member restarted, and its queue's history changed —
  the client falls back to a full walk. A frame is a duplicate by its `clusterSeqNo`, which increases along a
  queue but not by one (spec **F-6**).
- **Eviction.** A client that stops polling the queue for longer than its driver's untethered window allows is
  evicted from it, and rejoins at the tip after `aeron.untethered.resting.timeout`, 10 s. `isCaughtUp()` clears
  once the client's Aeron reports the queue image gone, and holds until the first live frame after the rejoin is
  contiguous or a resume has closed the hole it shows. Under a `SIGSTOP` the client's Aeron stops too, so one duty
  cycle can run after `SIGCONT` before it learns of the eviction.
- **Retained frames.** While a walk or resume is in progress, live frames beyond the gap are kept in a
  bounded FIFO (65,536 frames or 16 MiB) and delivered when the replay reaches them, so recovery ends without
  a second gap. Past the bound, the client drops them and walks again.
- **`isCaughtUp()` is not latched.** It can clear again on a later gap; the gateway fences (§2.1) and the
  leader gate (§4) depend on that.
- **The first frame is 1.** Without a snapshot to restore, the first frame a client ever delivers must have
  `groupSeqNo` 1, or recovery stops and the receiver's next poll throws: the member's history must reach the
  start of the queue, which under a `<snapshots>` policy it does not after a restart (§0).
- **One replay subscription per replay.** The replay stream (201) is shared by every client on the member,
  and an Aeron publication runs at its slowest tethered subscriber. A client therefore subscribes to it only
  for the duration of its replay, filtered to that replay's session id. A subscription held open between
  replays would never be polled for other clients' sessions, and would stop their replays about 32 MiB in,
  half of a 64 MiB term.
- **Stalled replays.** A bounded replay of a history still being written does not close its image at the
  bound, so an open, attached, stalled image would go unnoticed. A replay that makes no progress for 5 s
  (`REPLAY_STALL_TIMEOUT_MS`), or whose image never attaches, is requested again. A resume, and a walk that
  has delivered a frame, are retried by re-anchoring through `requestResume()`, so the anchor check above
  still applies.

### 3.3 Gateway host

A gateway host runs clients but no member (`start-gateway-host.sh`). Its `ReplayerServer` runs its own media
driver and archive, and a relay derives the member's queues onto the host's own: one archive replay of a
member's Raft log over UDP, bounded by that member's commit position, through a sequencer of its own, as a
member's Replayer derives them. The host's archive records those queues, and clients on the host then recover
exactly as §3.1 and §3.2 describe, against the host's recordings. The relay's decisions are in `LogRelay`, which
is unit-tested directly.

- **Start.** A member's Replayer announces where its service started, and the state it started from, on a
  stream its archive records (`DerivationAnnouncement`, stream 207). The relay's derivation starts where the
  first member it reads announces, so the host's queues start at `groupSeqNo` 1, at that member's cut, or at the
  checkpoint below the start a purge moved it to.
- **Member lost.** Nothing received for 3 s (`SOURCE_TIMEOUT_MS`, three cluster heartbeats), an ended
  replay, or an archive request unanswered for 1 s moves the relay to the next member in
  `SEQERON_ARCHIVE_ENDPOINTS`. It resumes there at the end of the last log entry it applied: members' log
  positions agree by construction, whatever their IPC term length or MTU. A member whose log does not hold that
  position, trimmed past it or not yet reached, is passed over. After every member has failed in a row, it waits
  500 ms before trying again.
- **History lost.** Once every member's log has been found to start past the position, they trimmed it while
  the relay was away, and no retry can serve it: the relay logs `FATAL: every member archive's log recording
  starts past position …` and the process exits with code 70. A connected relay holds its member's trim back,
  since the archive refuses to purge log a replay reads.
- **Restart.** A restarted relay starts new local recordings and derives again from a member's announced start
  ([`snapshot.md`](snapshot.md) §10). The cost is the log from that start over the network per restart.
- **The local recording.** A local queue that refuses a frame is not spun on: the frame is offered again next
  cycle, and the member's replay waits under Aeron flow control. A local recording that stops, or makes no
  progress for `replayer.queueStallTimeoutMs` (default 5 s) while the queue is back-pressured, exits the process
  with code 70.
- **No member reachable.** The host's queue goes silent, and its clients' queue-stall checks (§2.1) fire, as
  they would on a member whose cluster lost quorum.

### 3.4 Snapshot restore

A client whose façade has a `SnapshotListener` restores before it dispatches anything
([`snapshot.md`](snapshot.md) §7). It takes the newest confirmed file in its snapshot directory, one it named
only after its source's sequenced `SnapshotEnd` matched it, replays its member's queue from the file's cut
to see that the frame there is the round's `SnapshotStarted`, reads the file's records, and resumes after the
cut as it would after a gap. A file whose cut the member's history does not hold gives way to the next older
one; with none left, it walks the history as §3.2 describes.

- **One replay before the records.** The check of the cut is a replay whose first frame decides it; the
  records then come from the local file, and the resume after them is an ordinary one.
- **After the restore**, every fallback that would walk the history resumes at the snapshot instead: the
  history before its cut is no longer this client's to replay.
- **A crash.** A file is named only once its round is confirmed and the file forced to disk, and an older one
  is deleted only after that, so a crash costs at most the round in flight. A file torn regardless has no
  trailer and gives way to an older file.
- **A purged log.** Its rounds start again at 1, so a file from before the purge may name a round the new log
  also has. Its cut is a different frame, or none, in the new history, so the check of the cut rejects it.
- **A damaged file.** A file whose records do not match its trailer gives way to an older file, the instance
  keeping two, before the listener sees any of it. A `formatVersion` or header version the build does not
  read fences the client with `SNAPSHOT_UNRESTORABLE`; a restart repeats it until the build is fixed or the
  file is removed.
- **No file.** A new host or a lost disk has nothing to restore, and walks from `clusterSeqNo` 1. Every
  instance of a source writes the same bytes, so a peer's file copied into its directory restores it instead.
- **Divergence.** At every later round each instance compares its own serialization with the sequenced end.
  One that differs is fenced with `SNAPSHOT_DIVERGED` (spec §16 A-7). Its file of that round is never
  confirmed, so its restart restores the round before, or walks, and rebuilds the state from the log.
- **After a member restart.** The member derives its queue again from where its service started. A client whose
  cut the derivation has not reached is answered `ReplayPending` and waits for it.

## 4. Leader-only work

Some side effects must be performed by exactly one replica, the one beside the leader, and must survive a
failover: a reply, an order sent outward, a notification. The client tier provides `LeaderGate` and
`OutstandingWork` for this, in every language (spec §16 A-1 to A-3).

- **Whether work is outstanding is replicated.** A request is outstanding from its sequenced request until
  its sequenced reply, so every replica holds the same set.
- **Dispatch is local.** It records that this replica is handling a request. It is cleared when the gate
  closes, and when a reply offer fails; the request stays outstanding, since the log decides.
- **A newly promoted leader dispatches every outstanding request not yet dispatched.** A request is
  discharged only by a sequenced reply, so it is never answered twice by design and never lost; if a reply
  does not reach the log, the request stays outstanding for the next leader.
- **Every `LeadershipChanged` closes the gate**, including one naming the same member. A replica applies
  several frames per duty cycle and can see leadership change away and back within one; a reply sent during
  that election may have been lost with the old leader's uncommitted log. `OutstandingWorkPropertyTest` covers
  this case.
- **Off the cluster** (`Application`'s `offCluster`, §3.3), one instance is the only dispatcher: its gate
  opens once caught up, whoever leads, and closes on every `LeadershipChanged` as above. Exactly one must run,
  since nothing elects between two.
- **A lost cluster session closes the gate** until a new one opens: the replica replaces it without blocking, as
  §2.1 describes for a standby, and fences only if none opens within the queue-stall timeout and the attempt then
  under way fails. Whatever it
  dispatched meanwhile is redispatched when the gate reopens, since nothing elects a replica and its requests
  stay outstanding on the log.
- **Dispatch follows insertion order**, which is `clusterSeqNo` order. Side effects become visible in emission
  order, and a hash map's iteration order would differ between replicas.

Delivery is at least once across a failover. A reply that is a pure function of the sequenced request, keyed
on its `clusterSeqNo`, makes a re-emission byte-identical, so consumers can drop duplicates by key.

## 5. Ingress across a failover

A producer that must not lose a frame confirms each one on its own queue (spec §16 A-4, A-5).
`PendingSends` holds every placed frame until the producer's own queue shows it, matched by cluster session
id. After a `LeadershipChanged` with a newer term, any frame stamped with an older term that has not appeared
is lost, and the lost frames are exactly the newest ones stamped with that term.

A closed session is the same kind of boundary. The consensus module appends nothing from a session once it
begins closing it, and the close follows everything it did append, so a frame not on the queue before that
session's `SessionClosed` is lost. A session whose open never committed has no `SessionClosed`, but was lost
to an election, which the term bounds. A producer whose session the cluster closed replaces it (§2.1, §4), and
the queue's `SessionClosed` for its own session also counts as that loss.

From the first sign of a new term, or from a session's replacement, until every older frame is seen, resent or dropped,
`IngressPublisher` places nothing new, and the sender abandons a send already retrying through the election
(`setIngressHold`). What happens to the lost frames depends on who else could send them:

- **A `Gateway`, and a tool that uses `PendingSends` itself, resends them,** oldest first, never onto a session the queue
  has shown closed. Their messages exist nowhere else. The result is every frame sequenced exactly once, in order.
- **An `Application` drops them** (spec A-10). Every replica holds the state that called for them, so whichever leads
  next submits what the log still lacks, replies through `OutstandingWork` and unsolicited publishes by the same rule.
  Its gate opens only once its own `ApplicationStarted` is on its queue, behind everything the application's earlier
  sessions had sequenced, so what did land is in its state by then and is not submitted again. A resend could only add a
  second copy: after a takeover the new leader has published it already. The result is every payload sequenced exactly
  once, provided the application derives each from the log. One it does not derive is lost at an election.

A producer that cannot see the leader is gone keeps placing frames until `PendingSends` is full, then places
nothing until the new term; `ClusterProbe`'s holds 4,096, and after a leader's death resends all of them.

`FailoverProcessTest` runs two producers across a leader kill: the one using `PendingSends`
must see every frame on the queue exactly once and in order, and the other reports what it lost.
`csharp-client-test.sh` runs the same check with the C# client.

## 6. Operational tooling and verification

- **`clusterctl`** ([`clusterctl.md`](../operations/clusterctl.md)): `start` and `shutdown` bracket a run with sequenced
  markers; `activate` is the manual promotion (§2.2); `request-snapshot` starts an application snapshot round
  (§3.4); `snapshot` is refused.
- **Metrics** ([`ops.md`](../operations/ops.md)): `seqeron_sequencer_queue_stalled` (set while a queue is held back, and when
  a member terminates for one, §1.3),
  `seqeron_sequencer_gateway_promotion_total` (§2.2), the `seqeron_replayer_*` family (§3.1), and
  Prometheus's per-member `up`.

Each failure above has a test that produces it against a live cluster, in `seqeron-service/src/systemTest` (the
three client-tier harnesses are scripts under `seqeron-service/src/test/scripts`):

| test | what it does, and what must hold |
| --- | --- |
| `ChaosTest` | randomized faults against three members and a `TestGateway` pair, reproducible from its printed seed: kill and restart the leader or a follower, `SIGKILL` a follower, `SIGSTOP`/`SIGCONT` a member, drop one live queue frame (§3.2). After each round there must be one leader, the pair must still serve, and consumers must still deliver in order. At the end a replica cold-started on each member must replay its queue from `groupSeqNo` 1 in order, and all three must deliver the same number of frames (§1.1) |
| `FailoverProcessTest` | a leader kill with a replay consumer, and the confirmed-ingress check of §5 |
| `GapRecoveryTest` | a caught-up consumer drops one live frame after a leader failover, and must resume and keep delivering (§3.2) |
| `PausedSubscriberTest` | a caught-up consumer is `SIGSTOP`ped while more than two queue windows go by; its member must stay up, with no queue-stall fatal (§1.3), and once resumed the consumer must heal the gap its eviction left (§3.2) |
| `StoppedHolderTest` | a tethered queue subscriber on the leader is `SIGSTOP`ped under a flood; the leader must sequence on while its queue is held, the queue must be skipped at the stall timeout with every member up (§1.3), and a consumer of that queue must heal by replay (§3.2) |
| `ResumedProducerTest` | three `TestApplication` replicas number their markers from the last one sequenced; the leader's replica is killed and restarted, the leader is paused until deposed, then the leader and its replica are killed together, all under a flood. Every marker must be on the queue once and in order, with nothing resent (§5) |
| `SessionReplaceTest` | a `TestApplication` on a follower is `SIGSTOP`ped past its session timeout, then the other two members are, so its member has no quorum; the first time it must open a new session rather than fence (§2.1, §4), the second time too unless its session outlives the election and still works, and the cluster heartbeat must keep reaching it while an attempt is pending. Then both `TestGateway` instances are paused past their session timeout: the standby, designated while its own session was lost, must replace it and serve rather than fence (§2.1) |
| `ReplayerRestartTest` | member 0's `SequencerServer` is killed under a caught-up client; the client must fail fast, and a fresh cold start must be served from the member's new derivation alone (§3.1) |
| `ExternalDriverTest` | three members on media drivers of their own processes; the leader's driver is `SIGKILL`ed under a `confirm` producer, which must see every frame exactly once, in order, and a follower's is stopped. Each member must exit with 70 and rejoin on a new driver. In a second case a member is killed and restarted on its running driver, and the `confirm` producer beside it must outlive it |
| `GatewayHostTest` | a gateway host whose relay reads the leader, which is then killed; a `confirm` producer on the host must see every frame exactly once, in order, and the relay must move to another member. The host is then restarted, and a cold start there must catch up from its new recording (§3.3) |
| `SnapshotTest` | the `TestGateway` pair on three members with snapshot rounds every 2 s. The standby restarts and restores, the active instance is killed and the restored one takes over, and the killed one returns as a hot standby, restoring from the file it confirmed while it served. Each restore must report the state the client traffic implies, and no instance may be fenced, so every round is also compared against the restored state (§3.4) |
| `csharp-client-test.sh` | the C# client against three members: confirmed ingress across a leader kill (§5), an application killed with the leader and killed again under the next one, going on from its state each time (§5), a cold start from `clusterSeqNo` 1 (§3.2), a C# follow across a queue skipped under a stopped tethered subscriber (§1.3, §3.2), a C# gateway pair handed over when its active instance is killed (§2.2, §2.3), an application replica restored from a snapshot it confirmed (§3.4), and a cold start with no snapshot file on a member restarted at a cut, which must fail from its poll (§3.2) |
| `csharp-windows-test.sh` | the C# client on Windows beside a gateway host, against one member in WSL1: confirmed ingress (§5), a cold start through the gateway host (§3.2, §3.3), and the C# gateway pair handed over (§2.2, §2.3). One member, because three cannot hold Raft's heartbeats under WSL1; the leader kill is `csharp-client-test.sh`'s |
| `DockerFailoverSoakTest` | `ROUNDS` (default 15) leader kills against `docker/compose.yml` under continuous `ProbeMarker` load, restoring each killed member before the next. Every round must change leadership and the killed member must rejoin; an observer on each surviving member must deliver in `clusterSeqNo` order throughout; and a cold start at the end must replay the whole multi-tenure history and reach live. Needs Docker and `./gradlew operatorDist` (`networkFaultTest`); CI does not run it, since `ChaosTest`'s kill-leader leg covers it, and `ROUNDS=3` is a quick local run |
| `ReplayColdStartTest` | times a cold `ClusterProbe follow` from launch to caught up against a preloaded archive, quiet and under load. `REPLAY_PRELOAD=400000` builds the case that used to hang, which must converge in well under a second; failing to catch up indicates a replay stall (§3.2), not a slow machine |

`failover.yml` runs the faults no kill or pause produces, against the same `docker/compose.yml` cluster: a
leader partitioned from its peers while its clients stay connected, one link cut and no other, a follower without
NAKs or without retransmits, slow and duplicating leader links, a member whose ballots are dropped, a leader
starved of CPU, and a gateway host whose relay's member link is unrepaired, jittery or slow to answer archive control
(§3.3). The tests are `PartitionLeaderTest`, `AsymmetricPartitionTest`, `UnrepairedFollowerTest`, `JitteryLeaderTest`,
`MuteVoterTest`, `ThrottledLeaderTest`, `RelayLinkTest` and `SlowArchiveControlTest`, and drive
[faulteron](https://github.com/FredrikJDahlberg/faulteron), an eBPF injector, at a pinned commit
([`building.md`](../development/building.md)).

## 7. Not covered

- **Ingress lost outside one producer process.** `PendingSends` keeps its state in memory and counts losses
  against a leadership change or a session close, so a restarted producer, or a standby promoted in its place,
  starts with nothing pending. An application replica, restarted or newly leading, sends nothing again that an
  earlier session of its application got sequenced: it acts only once its `ApplicationStarted` is behind all of it
  (spec **S-10**), and a restarted gateway instance serves only once its own `GatewayStarted` is on its queue
  (spec **A-11**). What a producer process held unsent when it died is lost unless the producer can regenerate it: an
  application does, from its state (§5), and a gateway has to ask its counterparty again.
  (A frame lost within one process with neither boundary — an ingress image that drops and rejoins within the
  session timeout — the façades bound by closing the session once their pending frames have stood still for 10 s
  on a live queue.)
- **Producer authentication.** The cluster checks well-formedness, not identity (spec §7). Authentication
  belongs at the system's external edges.
- **Snapshots under cluster faults.** `SnapshotTest` kills the leader and restores its clients against
  the member's new history, but the property test injects replay faults and no failover or publisher change
  mid-round. A round missed because its publisher died mid-round is covered by unit tests only.
