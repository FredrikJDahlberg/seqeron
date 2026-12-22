# Implementation guide

This guide is for an experienced developer who knows trading or payment systems and is about to work on seqeron's
code. It says which class does what, follows a message through the source, and shows how to change the code without
breaking replication or replay.

[`architecture.md`](../architecture/architecture.md) explains the system: guarantees, failures, deployment and
decisions. Read its sections 1 to 6 first; this guide does not repeat them. The normative rules are in
[`seqeron-protocol-spec.md`](../architecture/seqeron-protocol-spec.md), and commands for every build and test are in
[`building.md`](building.md).

**Contents**

1. [First hour](#1-first-hour)
2. [Terms that mean two things](#2-terms-that-mean-two-things)
3. [Map of the code](#3-map-of-the-code)
4. [Reading order](#4-reading-order)
5. [Threads and hand-offs](#5-threads-and-hand-offs)
6. [One message through the source](#6-one-message-through-the-source)
7. [The Sequencer](#7-the-sequencer)
8. [Queues and replay](#8-queues-and-replay)
9. [The client](#9-the-client)
10. [Recovery in the client](#10-recovery-in-the-client)
11. [Snapshots](#11-snapshots)
12. [Gateway hosts, hosted façades and the other languages](#12-gateway-hosts-hosted-façades-and-the-other-languages)
13. [Tests](#13-tests)
14. [Making a change](#14-making-a-change)
15. [Finding a fault](#15-finding-a-fault)
16. [Exercises](#16-exercises)

## 1. First hour

Java 21 is enough for everything in this section. Run commands from the repository root.

```bash
./gradlew uberJar test
```

The unit tests start no media driver and no cluster, so they finish in seconds. `uberJar` builds the jar that every
script runs.

Next, run a one-member cluster and an application on it. The example, `SnapshotApp`, is a small ledger: eight accounts
of 1000 each, one random transfer a second, and an overdraft rejected when the transfer is applied.

```bash
SEQERON_NO_CONSUMERS=1 SEQERON_TOPOLOGY=seqeron-examples/topology.xml ./seqeron-service/src/main/scripts/start-cluster.sh
```

`SEQERON_NO_CONSUMERS=1` leaves out the script's own reader, a `ClusterProbe`. The probe keeps no snapshot, so it would
exit when the cluster is restarted after a snapshot round (section 10).

To restart the cluster later, leave out `SEQERON_TOPOLOGY`. The restored state holds the topology, and loading it again
fails for the same reason as the probe: `clusterctl load-topology` reads the queue from its first message.

In a second terminal:

```bash
./gradlew publishToMavenLocal
```

```bash
./gradlew -p seqeron-examples runSnapshot
```

Each output line starts with a `clusterSeqNo`. The numbers rise but skip values, because the queue does not carry
every message (section 2). Leave it running for more than 10 seconds, so that it takes a snapshot, stop it with
Ctrl-C and start it again. It prints `# restored after N transfers`, applies only the transfers after the snapshot,
and reports a total of 8000.

Then read [`SnapshotApp.java`](../../seqeron-examples/src/java/example/SnapshotApp.java). It is the shape of every
service built on seqeron: the state changes only in `onSequenced`, and publishing asks for a change without making it.

## 2. Terms that mean two things

Most early confusion comes from these words.

| term | meaning |
| --- | --- |
| **log** | the Raft log, one per cluster, replicated by Aeron Cluster. It holds messages as submitted, including ones the Sequencer rejects |
| **queue** | one group's ordered output, one per group on each member. It is computed from the log, never replicated. In code: stream `FrameLayer.QUEUE_STREAM_ID_BASE + groupId` |
| **`clusterSeqNo`** | the position in the total order. One counter for the cluster, so a queue shows gaps wherever a message went only to other groups |
| **`groupSeqNo`** | the position in one queue, without gaps. A gap here means a lost frame, and starts recovery |
| **position** | a byte offset. A *log position* and a *queue position* are unrelated numbers; check which one a parameter means |
| **session** | an Aeron *cluster session* is a client's connection to the cluster, `sessionId` in a frame. The class `Session` is the client-side core that `Application` and `Gateway` share, and it may replace its cluster session. Neither is a FIX session |
| **snapshot** | a *cluster snapshot* is the Sequencer's own state (`SequencerSnapshot`). An *application snapshot* is an application's state, written by the application to its own disk (`SnapshotListener`). One round takes both at the same place in the order |
| **round** | one coordinated snapshot, opened by a `SnapshotStarted` message |
| **cut** | the round's `SnapshotStarted` message, and its `clusterSeqNo`: a snapshot holds the effect of everything up to it |
| **gate** | whether this instance may publish |
| **fence** | the façade permanently stopping itself because it can no longer guarantee correct output. The process must restart |
| **term** | in Raft, one leader's period, `leadershipTermId`. In Aeron, a section of a stream's buffer, as in *term length* |
| **frame** | one seqeron message with its header. Aeron's fragments and data frames are a layer below |
| **derive** | compute a queue's frames by running the Sequencer over the log again |

Some familiar ideas carry over, up to a point:

| you know | in seqeron | where the comparison stops |
| --- | --- | --- |
| the matching engine's inbound sequence | `clusterSeqNo` | seqeron orders messages without reading application payloads |
| a multicast feed with `MsgSeqNum` gap detection | a queue with `groupSeqNo` | the replay comes from the reader's own host, and the library requests it |
| a book rebuilt from the journal | a replica's state rebuilt from its queue | every replica does this all the time, not only after a failure |
| an end-of-day balance as an opening position | an application snapshot | it is taken while running and compared across replicas by checksum |
| a FIX resend | `PendingSends.resendMissing` | it resends only what provably never entered the order, so there is no `PossDup` |

## 3. Map of the code

![Packages of the client and service modules and their dependencies](diagrams/packages.svg)

*Figure 1. Packages and their main dependencies. Green is the client module. Most packages also use `util`; those
arrows are left out.*

There are two Gradle modules, and the dependency goes one way:

- **`seqeron-client`** is the published library, `org.limitless:seqeron`. Applications use its `app` package and
  `protocol.Publish`, nothing else. `FacadeSurfaceTest` and the examples' `checkFacadeOnly` task keep that sufficient.
- **`seqeron-service`** holds the processes: a cluster member, a gateway host, the operator tools and the metrics
  exporter.

| package | start with | its job |
| --- | --- | --- |
| `app` | `Session` | the façades, the publishing gates, the fences, the application side of snapshots |
| `sequencer.client` | `PendingSends` | submitting to the cluster, and knowing what happened to each message |
| `replayer.client` | `ReplayerRecovery` | reading a queue in order: live, replayed or restored |
| `protocol` | `FrameLayer`, `SystemFrame` | frame layout, limits, system events, ports, counter ids |
| `sequencer` | `Sequencer` | the replicated state machine, and starting a member |
| `replayer.server` | `QueueAgent`, `ReplayerService` | writing the queues, serving replays, trimming the log |
| `tools` | `ClusterCtl` | operator commands, the probe, the log printer |
| `proxy` | `ClientProxy` | running a façade on behalf of a client in another process |
| `metrics` | `MetricsExporter` | counters as Prometheus metrics |

### Decisions and adapters

One pattern explains most of the class structure. A class that decides something has no Aeron runtime in it; it calls
out through a small interface. A second class implements the interface with real streams, files and clocks.

![Adapter classes on the left, decision classes on the right, joined by interfaces](diagrams/seams.svg)

*Figure 2. The main pairs. An arrow points to the class being called, and its label names the interface between
them.*

When you look for a rule, open the class on the right. When you look for the way bytes move, open the one on the left.
When you add logic, put it on the right, where a unit test can reach it.

### Where facts live

| fact | source |
| --- | --- |
| message layouts | `seqeron-client/src/main/sbe` and `seqeron-service/src/main/sbe` |
| system event types and which may be submitted | `SystemFrame`, and spec [§7](../architecture/seqeron-protocol-spec.md#7-system-messages) |
| size limits, group limit, heartbeat interval | `FrameLayer` |
| ports, channels, stream ids | `PortLayout`, `ReplayProtocol`, `ProxyProtocol` |
| counter ids | `SeqeronCounters` |
| deployment: groups, gateways, applications | the topology XML, validated by `seqeron-service/src/main/resources/topology.xsd` |
| library versions | `versions.properties` |

Comments cite rules such as **S-6** or **A-10**. The letter gives the subject, and searching the spec for the id finds
the text: **F** frames, **S** the sequencer, **R** replay, **A** producers and replicas, **T** transport, **V**
versions, **H** the hosted protocol.

## 4. Reading order

Read with a question in mind and stop when you can answer it. Several classes run to many hundreds of lines, and most
of each handles failures you can leave for later.

| step | read | stop when you can answer |
| --- | --- | --- |
| 1 | `SnapshotApp`, then the `Application.Listener` interface | Why does `submitTransfer` not check the balance? |
| 2 | `FrameLayer`, `SequencedFrameDecoder`, `seqeron-client/src/main/sbe/sbe-frame.xml` | Which header fields does the producer set, and which does the Sequencer? |
| 3 | `Sequencer.sequenceMessage`, `applySystem`, `publish` | What happens to `clusterSeqNo` when a message is rejected? |
| 4 | `SequencerTest`, `ConformanceTest` | How do you test the Sequencer without a cluster? |
| 5 | `SequencerService`, then `LogDeriver` | Why do two classes drive the same `Sequencer`, and what must they agree on? |
| 6 | `QueueAgent.doWork`, `QueueEmitter` | What happens to a member when a reader stops reading? |
| 7 | `Session.doWork`, `Application.doWork` | Which thread runs your listener? |
| 8 | the class comment of `PendingSends`, then `Gateway.doWork` | When is a sent message known to be lost? |
| 9 | `ReplayerRecovery.onFrame`, `ReplayerService` | How does a client switch from replay to live without a gap or a repeat? |
| 10 | `SnapshotTaker`, `SnapshotStore`, `LogFollower` | Why does the application's state never cross the network? |

Read `SequencerServer.launch` last. It wires everything together and is easier once you know the parts.

## 5. Threads and hand-offs

Each component below is confined to one thread. When behavior surprises you, first ask which thread you are on.

![Threads of a cluster member and what passes between them](diagrams/threads.svg)

*Figure 3. A member's ten threads, with what each passes on. Grey threads belong to Aeron. `<memberId>` is the member's
number.*

| thread | started by | runs |
| --- | --- | --- |
| clustered service | Aeron's service container | `SequencerService` callbacks |
| `queues-<memberId>` | `ReplayerServer` | `QueueAgent.doWork` |
| `replayer-<memberId>` | `ReplayerServer` | `ReplayerService.poll`, `DerivingReplayer` |
| `relay-<memberId>` | `ReplayerServer`, on a gateway host only | `AeronLogRelay` |

The service thread passes work to the others through four objects, created in `SequencerServer.launch`:

- `DerivationStart`: where in the log to start deriving, and the Sequencer's state there. Both seqeron threads wait
  for it.
- The topology rows: which group each gateway and application reads, for `QueueResolver`.
- `CutHandover`: a cluster snapshot was taken, for the restart-safety decision.
- `RestartSafeLog`: the file that records which snapshots a member may restart from.

Queue frames are not on that list. The queue and replayer threads read the log's files themselves, up to the
commit-position counter, so a slow queue reader cannot delay the service thread or consensus.

A client has one thread, yours. Every callback runs inside `doWork()`, so a listener that blocks also stops the
keep-alives that hold the cluster session open.

## 6. One message through the source

[Architecture, section 4](../architecture/architecture.md#4-the-life-of-a-message) describes the steps. This is the
same path by method.

![Call path from a producer's publish to a listener's onSequenced](diagrams/call-path.svg)

*Figure 4. The call path of an application message. The producer reads its own message back like every other client.*

**Submitting.** `publish` returns a `Publish` value at once:

- `PUBLISHED`: offered to the cluster. It is not yet ordered, and may still be lost to an election.
- `DECLINED`: not sent, for a reason that passes, such as a closed gate, back-pressure or a full tracker.
- `REFUSED`: not sent, and it never will be, such as an oversized payload.

`Session.publishPayload` adds the producer's own group to the message's group mask. That is what makes confirmation
work: the producer must see its own message come back.

**Ordering.** Aeron Cluster replicates the message and commits it. On every member, two `Sequencer` instances then
process the same log entry. The one in `SequencerService` keeps the state that goes into cluster snapshots, and
publishes nothing. The one in `LogDeriver` produces the frames for the queues.

**Delivery.** `ReplayerRecovery.onFrame` passes a frame on only if its `groupSeqNo` is the next one.
`Session.onSequenced` first lets `PendingSends` check off the producer's own message, then calls the listener.

### A request and its reply

Take a hypothetical order gateway and a risk service that runs a replica on each member.

1. The gateway publishes `NewOrder` to the risk service's group.
2. Every risk replica receives it at the same `clusterSeqNo` and updates its state. It records the open request with
   `OutstandingWork.onRequest`.
3. The replica on the leader's host has an open gate, so it dispatches the request and publishes `RiskAccepted`. On
   the other replicas `publish` would return `DECLINED`.
4. `RiskAccepted` comes back on the queue. Every replica calls `OutstandingWork.onReply` and changes its state now, not
   when the reply was sent.

### The leader fails between steps 3 and 4

Whether `RiskAccepted` survives depends only on whether it was committed.

- **It was committed.** It is in the new leader's log, so every replica sees it and nothing more happens.
- **It was not.** The queue shows `LeadershipChanged` with a later term and no `RiskAccepted` before it. The request is
  still outstanding in every replica. The new leader's replica opens its gate and `dispatchUndispatched` sends the
  reply.

An `Application` therefore never resends: its state says what is still owed. A `Gateway` must resend, because its input
came from a socket and exists nowhere else.

The gate prevents a double reply. A replica opens it only after its own `ApplicationStarted` has come back on the queue
(`ApplicationBinding`). By then it has seen everything the application's earlier sessions will ever have in the order.

This covers messages derived from the state, as a reply is. An application must derive everything it publishes that way
(**A-10**). A message that exists only in the sending process can be lost, and belongs on a gateway.

## 7. The Sequencer

`Sequencer` is the class to know best. It has no Aeron types, clock, randomness or I/O. Its inputs are method calls and
its output goes to `Sequencer.FrameSink`.

| entry point | caused by |
| --- | --- |
| `sequenceMessage` | a submitted message |
| `clusterHeartbeat` | the cluster timer, once a second |
| `leadershipChanged` | a new Raft term |
| `sessionClosed` | a client session's end |
| `takeSnapshot` | a cluster snapshot, which opens a round |

![Steps of Sequencer.sequenceMessage](diagrams/sequence-message.svg)

*Figure 5. `Sequencer.sequenceMessage`. Condition numbers are those of spec
[§9.2](../architecture/seqeron-protocol-spec.md#92-validation).*

Three properties of this method matter whenever you edit it:

1. **All checks come before any change.** `admitSystem` decodes and decides but changes nothing. `applySystem` makes
   the changes for system messages. A rejected message must leave no trace except `rejectedFrameCount`.
2. **A rejection is a normal result.** `reject` counts, logs and returns false. The message uses no `clusterSeqNo`. The
   producer is not told; `PendingSends` finds out when a later message of its own comes back out of turn, or
   `IngressLossFence` when none does.
3. **A throw stops every member.** Each member applies the same entry and throws at the same place. `SequencerService`
   catches it and halts the process with exit code 70 (`NodeDriver.EXIT_FATAL`), since carrying on would let members
   differ.

### Rules for code inside it

| do not use | because | use |
| --- | --- | --- |
| `System.nanoTime`, `currentTimeMillis` | each member reads another value | the `timestamp` argument, which is the cluster's |
| iteration over a hash map to produce output or pick a winner | the order is not part of the state | a list in log order, such as `gatewayRows`, or sorted keys |
| configuration read from the node | members may be configured differently | a constant, or a system message that puts the value in the log |
| random numbers, thread scheduling, node identity | they differ between members | nothing: the decision belongs to a producer |
| exceptions for bad input | see point 3 above | `reject` |

State falls into four areas: counters (`clusterSeqNo`, `groupSeqNos`), topology (`groupNames`, `sourceGroup`,
`gatewayRows`), who may act (`sessionGateway`, `applicationSession`, `designatedGateway`, `pendingActivations`) and
snapshot scheduling (`snapshotIntervalNs`, `roundDue`).

### Two drivers

`SequencerService` receives Aeron Cluster callbacks. `LogDeriver` decodes the raw log entries that caused those
callbacks and makes the same calls. **They must stay equivalent.** If you make `SequencerService` call the `Sequencer`
in a new situation or order, change `LogDeriver` to match, or the queues will disagree with the replicated state.

## 8. Queues and replay

### Writing the queues

`QueueAgent.doWork` runs a short cycle:

1. If `QueueEmitter` holds frames that could not be written, retry them and read nothing new.
2. Otherwise read committed log entries through `RecordingReader`, pass them to `LogDeriver`, and pass its frames to
   `QueueEmitter`.

Three details explain the rest of the code:

- **Positions are calculated.** A frame's size determines where the next one starts, so `QueuePositions` can work out
  every queue position without writing anything. All members agree on them, and the emitter treats a frame that lands
  elsewhere as fatal.
- **A stalled reader does not stop the member.** After `NodeDriver.DEFAULT_QUEUE_STALL_TIMEOUT_MS` (5 s) of
  back-pressure, the emitter closes the queue and reopens it at the commit position. Readers see a gap and recover it
  by replay.
- **An entry's frames appear together or not at all.** `LogDeriver` collects them in `EntryFrames` and releases them
  when the entry completes.

### Serving replays

A member keeps no recording of its queues. `DerivingReplayer` computes the requested range again from the log.

![How LogFollower builds runs and checkpoints, and how a replay uses them](diagrams/derivation.svg)

*Figure 6. The replayer thread follows the log once, and a replay reuses what it learned.*

Running the full `Sequencer` for every replay would be slow, so `LogFollower` prepares a shorter way. It runs the
`Sequencer` through `LogDeriver`, and beside it a `FramePredictor`, which knows only the entry and three counts. For
ordinary messages the two agree. Where they differ, the follower starts a new `Run` that stores the frames of that
entry. A replay continues from the last run at or before its start, with the predictor and the stored frames.

Runs are limited to `DerivingReplayer.MAX_RUN_BYTES` (64 MiB). Beyond that, a stretch of log is replayed with a full
`LogDeriver`, started from the state in the run. Checkpoints, taken every `CHECKPOINT_LOG_BYTES` (8 MiB) of log, hold a
complete state. The trim aims at the two newest restart-safe snapshots (section 11), but keeps any log that the queues
or the oldest checkpoint still need. Each checkpoint also starts a new run, so a replay never has far to read before its
first frame.

`ReplayerService` is the request side: at most `MAX_CONCURRENT_REPLAYS` (4) at once, a waiting list for the rest, and
an answer to "which queue do I read?". Its messages are in `seqeron-client/src/main/sbe/sbe-replay.xml`. They stay on
the host and are never recorded.

## 9. The client

`Application` and `Gateway` are thin. Both delegate to `Session`, which owns the receiver, the sender, the pending
messages and the fences. `Consumer` uses the receiver without a cluster session.

![The order of work in Session.doWork and the façades](diagrams/session-cycle.svg)

*Figure 7. One duty cycle. Green steps are common to both façades; the blue branches differ.*

The order is deliberate. The queue is read before the fences are checked, so a fence judges current information. Lost
messages are handled before the gate is updated, so a gate never opens over an unsettled message.

### Confirmed submission

`PendingSends` holds a copy of every submitted message until the queue settles it.

![States of a submitted message in PendingSends](diagrams/pending-frame.svg)

*Figure 8. States of one submitted message. The blue transitions are the difference between the façades.*

The reasoning rests on one fact: a queue is in log order. Messages submitted in term 5 can only be in the log before
the start of term 6. So once the queue shows `LeadershipChanged` for term 6, any message from term 5 that has not
appeared never will. `SessionClosed` gives the same proof for a cluster session. No timeout is involved, so nothing is
ever sent twice on a guess.

While older messages are unsettled, `isHolding()` keeps new ones back, so a resend cannot arrive out of order.

Losing messages without an election or a closed session leaves no such boundary. `IngressLossFence` covers that: when
the producer's own messages have not moved for `Session.INGRESS_LOSS_TIMEOUT_MS` (10 s) on a live queue, the session is
closed, which creates the boundary.

### Who may publish

| | `Application` | `Gateway` |
| --- | --- | --- |
| instances | one replica per member | an active and a standby |
| chosen by | Raft: the leader's host | the Sequencer, with `GatewayActive` |
| gate class | `LeaderGate`, with `ApplicationBinding` | `GatewayLifecycle` |
| announces itself with | `ApplicationStarted` | `GatewayStarted` |
| gate opens when | its announcement is on the queue | its announcement is on the queue |
| lost messages | dropped, and derived again from the state | resent |
| lost cluster session | replaced | fenced, once it has announced itself |

The gate keeps a replica from publishing out of turn, but it runs in the client, which can be paused or cut off. The
final check is the Sequencer's: it refuses messages from a replaced session (**S-6** for gateways, **S-10** for
applications). Even a process that was paused for a minute and wakes up believing it is active cannot get a message
into the order.

### Fences

A fence calls `onFenced` once with a `ClusterError`. The façade then stays stopped, and the process should exit and be
restarted.

| `ClusterError` | usual cause |
| --- | --- |
| `CLUSTER_SESSION_LOST` | a `Gateway` that had announced itself lost its session, usually because its duty cycle stopped for longer than the session timeout. Others fence only if no new session can be opened in time |
| `INGRESS_CONFIRM_FAULTED` | the Sequencer rejected an own message, so the next one did not match. Look for the rejection in the member's log |
| `QUEUE_STALLED` | no heartbeat on the queue for 20 s |
| `RECOVERY_STALLED` | replay made no progress for 60 s |
| `HISTORY_MISSING` | the node's history does not hold what the instance needs |
| `SNAPSHOT_DIVERGED` | this replica's state differs from the publisher's: application code is not deterministic |
| `SNAPSHOT_UNRESTORABLE` | the snapshot's format version is not one this build reads |
| `SNAPSHOTTED_QUEUE` | a `Consumer` reads a queue under a `<snapshots>` policy; use an `Application` |
| `GROUP_UNKNOWN` | a group named in the builder is not in the topology |

`CLIENT_PROTOCOL` concerns hosted clients only. `Tuning` sets the two stall timeouts and the size of `PendingSends`. The
stall fences stop only an instance that is acting. Elsewhere the stall is logged as an alarm, because stopping a standby
would only remove the backup.

## 10. Recovery in the client

`ReplayerRecovery` decides, and `ReplayerStreamReceiver` performs, through the interface `ReplayerRecoveryActions`.

![States of ReplayerRecovery from start to caught up](diagrams/recovery-states.svg)

*Figure 9. The normal route is start, restore or walk, then caught up. A gap returns to `resume`.*

- **Walk** replays the queue from its first message, and requires that message to have `groupSeqNo` 1.
- **Resume** replays from the last message delivered. That message is sent again as an *anchor*: if its `clusterSeqNo`
  is not the expected one, the client is looking at a different history and stops.
- **Restore** first finds the snapshot's cut in the replayed queue, then loads the file, then resumes after the cut.
  A file that the log does not confirm is never loaded.

During a replay, live messages keep arriving. `retainFrame` keeps them, up to `MAX_RETAINED_FRAMES` and
`MAX_RETAINED_BYTES`, and `drainRetained` delivers them when the replay reaches the first of them.

`isCaughtUp()` means that the client has reached the live queue. Both façades keep their gates closed until then.

A client without a snapshot can only walk. After a member restarts from a cluster snapshot, its queues begin at that
snapshot, so such a client stops: `ReplayerRecovery` logs `expected 1`, and a `Consumer` fences with
`SNAPSHOTTED_QUEUE`. That is why a topology with `<snapshots>` requires `snapshot="true"` on every row, and why a
service that reads a snapshotted queue is built on `Application` with a `SnapshotListener`, not on `Consumer`.

## 11. Snapshots

[`snapshot.md`](../architecture/snapshot.md) has the full design. In code, a round runs as follows:

| step | where | what |
| --- | --- | --- |
| 1 | `Sequencer.clusterHeartbeat` | the interval, the byte limit or an operator's request sets `roundDue` |
| 2 | `SequencerService.requestRound` | the leader asks Aeron Cluster for a snapshot |
| 3 | `SequencerService.onTakeSnapshot` | every member calls `Sequencer.takeSnapshot`, which publishes `SnapshotStarted`, and writes the state |
| 4 | `SnapshotTaker.onSnapshotStarted` | every replica writes its state to its own `SnapshotStore`, before the next message |
| 5 | `SnapshotTaker.submit` | the acting replica publishes `SnapshotEnd`: record count, length and CRC32C |
| 6 | `SnapshotTaker.onSnapshotEnd` | every replica compares, and confirms its file or fences with `SNAPSHOT_DIVERGED` |
| 7 | `RestartSafety`, `LogTrimmer` | the member marks the round safe to restart from, then deletes the log below its two newest such snapshots. `clusterctl trim-log` asks for the same |

Step 6 is also a consistency check in production, like comparing positions between two books. A service that uses a
hash map's iteration order or the local clock is found at the next round.

## 12. Gateway hosts, hosted façades and the other languages

**Gateway host.** `ReplayerServer` can run without a cluster member. `AeronLogRelay` copies the queues from a member
and `LogRelay` decides which member to follow and where to continue. This host does record its queues, because it has no
log to derive them from, and `AeronReplayer` serves replays from the recordings. Clients use the same code as beside a
member.

**Hosted façades.** `ClientProxy` runs a real `Application`, `Gateway` or `Consumer` in a Java process and relays the
callbacks to a client over shared memory. The C++ client is a stub of this kind. The protocol is spec
[§17](../architecture/seqeron-protocol-spec.md#17-hosted-façade-protocol); start with `ProxyProtocol` and
`seqeron-client/src/main/sbe/sbe-hosted.xml`.

**C#.** `seqeron-client/src/main/csharp` is a port of the Java client, class by class. Where a Java comment says "keep
the two in step", change both. The property tests draw the same random sequence in both languages, so a difference
shows up as a failing test.

**C++.** `seqeron-client/src/main/cpp` holds the hosted stubs, `ReplayScan` and the protocol constants.

## 13. Tests

| suite | runs | use it for |
| --- | --- | --- |
| unit, `./gradlew test` | decision classes alone | almost every change; run it constantly |
| `./gradlew :seqeron-service:integrationTest` | three members in one JVM | Aeron adapters, elections, network cuts |
| `./gradlew :seqeron-service:systemTest` | child processes | process death, pauses, the tools |
| `./gradlew :seqeron-service:systemTest -Pchaos` | the same, with random faults | changes to recovery or failover |
| C# and C++ unit tests | see [`building.md`](building.md) | any change to the client or the codecs |

Run a single class with:

```bash
./gradlew :seqeron-service:test --tests '*SequencerTest'
```

Some tests double as documentation:

| to understand | read |
| --- | --- |
| each validation rule | `ConformanceTest` |
| that a snapshot holds all state | `SequencerSnapshotTest` |
| that lost messages are neither repeated nor dropped | `PendingSendsPropertyTest`, `ExactlyOnceReplyPropertyTest` |
| recovery from any gap | `ReplayerRecoveryPropertyTest` |
| replays that match the sequencer | `LogFollowerTest` |
| what a member does with an entry that throws | `PoisonEntryTest` |

`FailoverPropertyTest` prints its seed when it fails. Repeat its faults with `-Pseed=<n>`. Thread timing is not
repeated, so a failure may need several runs.

## 14. Making a change

### Which kind of change is it?

Ask first: **would the new build produce a different queue from an old log?**

| the change affects | consequence |
| --- | --- |
| only code the `Sequencer` does not run: a tool, a metric, a client-side timeout | roll it out process by process |
| the replay (212) or hosted (218) schema | the messages stay on one host: upgrade that host's processes together |
| what the Sequencer accepts, emits or encodes | stop the cluster, purge the archives, start the new build. Raise `LogVersion.LOG_VERSION` |
| the Sequencer's snapshot layout | raise `Sequencer.SNAPSHOT_FORMAT_VERSION`, and `LOG_VERSION` if the new build cannot read the old layout |
| an application's own payload or snapshot | the application's decision: see [`upgrades.md`](../architecture/upgrades.md) |

The constants that `Sequencer` uses belong to the third row, wherever they are defined. `GATEWAY_ACTIVATION_TIMEOUT_MS`
decides when a `GatewayActive` enters the order, and it is computed from `FrameLayer.CLUSTER_HEARTBEAT_INTERVAL_MS` in
the client module.

A member that starts on a log from another `LOG_VERSION` stops with "incompatible version". That stop is intended:
the alternative is a member that computes a different history. Spec rule **V-3** gives the exact terms.

### Add state to the Sequencer

`applicationSession` is a good example to follow.

1. Add the field. Change it only in `applySystem` or in one of the other entry points of section 7.
2. Add a record to `seqeron-service/src/main/sbe/sbe-sequencer.xml`, and its count to `SequencerEnd`.
3. Write it in `Sequencer.onSnapshot` with keys sorted, and read it in `onRestore`.
4. Raise the versions given in the table above.
5. Run `SequencerSnapshotTest`. It compares every field of a restored `Sequencer` by reflection, so it finds a field you
   forgot, provided its random steps change that field. Extend the steps if they do not.

### Add a system event

Commit `384e6b99`, which added `ApplicationStarted`, shows every place.

1. Describe the event and its rules in the spec: §7 and §9.2.
2. Add the message to `seqeron-client/src/main/sbe/sbe-frame.xml`. Regenerate the committed C++ and C# codecs
   ([`building.md`](building.md)).
3. Add its type to `SystemFrame.java`, `SystemFrame.cs` and `SequencedFrame.hpp`, and to `ingressBlockLength` if clients
   may submit it.
4. In `Sequencer`, put the checks in `admitSystem` and the effect in `applySystem`.
5. Handle it in the Java client and in the C# port.
6. Raise `LOG_VERSION`.
7. Cover each new rejection in `ConformanceTest` and the behavior in `SequencerTest`.

### Add a counter

1. Take an unused id from the right range in `SeqeronCounters`. Never reuse a retired one. Mirror it in
   `SeqeronCounters.hpp`.
2. Create the counter where its value is known. `Gateway` does this for `GATEWAY_CONNECTIONS_TYPE_ID`.
3. Add its Prometheus name and help text to `MetricsExporter`, and a case to `MetricsExporterTest`.
4. Describe it in [`ops.md`](../operations/ops.md).

### Before you hand it over

- Does the change treat a message replayed at start-up the same as a live one? Nothing in a listener should ask.
- Does it still work if the process stops between any two lines?
- Is the C# twin changed too?
- Do the documents that state the old behavior still hold? `python3 .github/check-doc-paths.py` checks paths, not
  meaning.
- Is the pre-commit hook on? `git config core.hooksPath .githooks`

## 15. Finding a fault

Start with the counters and the log, before a debugger. A breakpoint longer than the session timeout changes what you
are looking at: the cluster closes the session of a stopped client and replaces a stopped leader.

```bash
./seqeron-service/src/main/scripts/clusterctl.sh counters
```

Print a queue, one JSON line per message:

```bash
./seqeron-service/src/main/scripts/sbe-log-printer.sh "${TMPDIR:-/tmp}/seqeron-seq/archive-0" --queue 2 --oneline
```

`--queue` derives the queue from the member's log with the code of section 8. `--schema cluster` prints Aeron Cluster's
own log entries instead. See [`log-printer.md`](../operations/log-printer.md).

| symptom | look at |
| --- | --- |
| a message never appears | `rejectedIngressCount`, then the reason in the member's log; then `Sequencer.sequenceMessage` |
| nothing appears at all | was a topology loaded? The Sequencer rejects everything else until the groups exist |
| a client never catches up | the member's log for `cannot tell … which queue to read`: the client's `sourceId` or gateway name has no topology row |
| `expected 1` when a client starts | the queue no longer reaches its first message, and the client has no snapshot (section 10) |
| `gatewayPromotionCount` grows every 5 s | the topology lists a gateway pair that nobody has started |
| `queueBackPressureAlerts` keeps growing | a reader on that host is slow or stopped. One alert per queue at start-up, before a reader attaches, is normal |
| replicas disagree | `SNAPSHOT_DIVERGED` in a log, then clocks, hash-map order and node identity in the listener |
| a member exits with 70 | the exception logged just before. If every member did, suspect the `Sequencer` |
| a member will not start: "incompatible version" | the log was written by a build with another `LOG_VERSION` |

A fault found in a decision class can nearly always be repeated in a unit test, because its input is a list of calls.
Take the messages from the printer, write the sequence down, and keep the test.

## 16. Exercises

Each has a result you can check. Use a branch or a copy of the repository for the ones that edit code.

**1. Follow a transfer.** With the cluster and `SnapshotApp` of section 1 running, note the `clusterSeqNo` of a transfer
and find it with the log printer. What is on the queue between two transfers? *Mostly `ClusterHeartbeat`. You should
also see `GatewayActive` every 5 s, because nobody has started the example's gateway pair.*

**2. Take a snapshot by hand.** Run `clusterctl.sh request-snapshot`, then find the round's `SnapshotStarted` and
`SnapshotEnd` on queue 2. *`SnapshotEnd` for `SnapshotApp` has a `recordCount` of 10: the façade's header, the counters
and eight accounts. The balances are not in the log.*

**3. Change the snapshot format.** After a round has completed, stop `SnapshotApp`, set its `FORMAT_VERSION` to 2 and
start it again. *It fences with `SNAPSHOT_UNRESTORABLE` and exits with 70. Now override `supportsFormatVersion` so that
it accepts version 1.*

**4. Forget to snapshot a field.** Add `private long exerciseCount` to `Sequencer` and increment it beside every
`++clusterSeqNo`. Run `SequencerSnapshotTest`. *It fails and names the field. Then remove the increments and run it
again: it passes, because the field is always 0. This is why step 5 of "Add state to the Sequencer" ends as it does.*

**5. Predict a rejection.** Pick a condition from spec §9.2, write a frame that breaks only that one, and test it in the
style of `ConformanceTest`. *`clusterSeqNo` must not move, and `FrameSink` must receive nothing.*

**6. Design a service.** Sketch the risk service of section 6 with one limit per account. Decide what is in its state,
what it publishes, what a snapshot record holds, and what the new leader sends after a failure. Check the last answer
against `ExactlyOnceReplyPropertyTest`.

## Diagrams

The sources are the `.dot` files in [`diagrams/`](diagrams/). After changing one, render them all with Graphviz, from
this directory:

```bash
for f in diagrams/*.dot; do dot -Tsvg "$f" -o "${f%.dot}.svg"; done
```
