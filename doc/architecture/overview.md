# Design overview

seqeron is a replicated sequencer. It takes messages from any number of producers, assigns each one a
place in a single global order, and gives every consumer that order, complete and without gaps, on the
consumer's own host. This document describes how it is built and why. The normative rules are in
[`seqeron-protocol-spec.md`](seqeron-protocol-spec.md); the failure handling is in
[`fault-tolerance.md`](fault-tolerance.md).

## The sequencer architecture

A trading venue, an order management system or a risk engine is a set of services that must agree on
what happened and in what order. The sequencer architecture settles that once, in one place: every input
is stamped with a sequence number by a single sequencer, and every service consumes the resulting stream
as a deterministic state machine. Services never coordinate with each other. Two replicas that apply the
same stream hold the same state; a hot standby is a replica that does not publish; an audit or a
reconciliation is a replay; a restart is a replay from a known point.

The sequencer is then the one component everything depends on, for both correctness and availability.
seqeron makes it a replicated state machine on Aeron Cluster (Raft): the order is decided by consensus,
survives the loss of a minority of nodes, and continues under a new leader with no gap and no
renumbering. It is not tied to any application protocol. A payload is an opaque byte range that the
cluster copies through unopened; what it means is the business of the producers and consumers that use it.

## Architecture

```
  producers: gateway pairs, co-located applications, clusterctl
      │
      │ ingress: UDP, or IPC on the leader's host
      ▼
  ┌─ cluster member ─────────────────────────────────────────────────┐
  │                                                                  │
  │  Aeron Cluster ──▶ Sequencer ──▶ a queue per group (aeron:ipc) ──┼──▶ consumers on this host:
  │  (Raft log)                                                      │      live, untethered
  │      │                                                           │
  │      ├──▶ Aeron Archive ──▶ Replayer (derives the queues) ───────┼──▶ consumers on this host:
  │      │    (records the log)                                      │      history and gaps
  └──────┼───────────────────────────────────────────────────────────┘
         │ Raft replication
         ▼
  every other member: the same Sequencer, queue, Archive and Replayer
```

A deployment is a cluster of **members** — one for development, three or more, up to seven, in
production — each running one JVM: the Aeron Cluster consensus
module, the sequencer, an embedded media driver, an Aeron Archive and a Replayer. Clients run in their own
processes beside a member and attach to its media driver. A **gateway host** is a host that runs clients
but no member; its own Replayer relays a member's Raft log and derives the queues onto local ones, so its
clients see exactly what they would see on a member.

### The cluster member

- **`Sequencer`** is the replicated state machine. It validates each committed ingress message, stamps it
  with the next `clusterSeqNo` and the Raft consensus timestamp, and synthesizes the messages the cluster
  owns. It has no Aeron dependency and no I/O; it is unit-tested directly.
- **`SequencerService`** is the Aeron Cluster adapter. It decides when to call the sequencer and publishes
  what comes back, and holds no replicated state of its own.
- **The queues** are node-local `aeron:ipc` publications, one per group (stream 2000 + `groupId`). A queue
  carries every system message and the application messages addressed to its group. Every member publishes
  its own, leader and follower alike, and since every member applies the same committed log in the same
  order, each queue carries the same frames in the same order on every member, from `groupSeqNo` 1 or from the cut a
  restarted member restored at. Queue positions are each node's own. A queue is created once, when the first
  topology load activates the groups, and survives leadership changes, so it is one continuous run across every
  leader the member has seen.
- **The archive** records the Raft log, and nothing else of the member's: the log is the one copy of history on
  disk, whatever the number of groups, and every member holds all of it.
- **The Replayer** serves history to the clients on its host: a cold start from `groupSeqNo` 1, or a resume
  after a gap. It derives each queue from the log's recording by running a sequencer of its own over it, which
  gives the frames the member's queue carried by the same determinism that makes every member's queue the same,
  and keeps a checkpoint every 8 MiB of log so a replay can start mid-history. It is off the live path, and
  nothing reads the archive except through it.

### The client tier

The client tier is a library in the application's process, in Java, C# (.NET) and C++ (header-only). Java and C#
have the parts below and speak seqeron's protocol directly. C++ has only the façades, as stubs: a Java host process
on the same node runs the façade for them, over shared memory (spec §17).

- **`ReplayerStreamReceiver`** follows the stream. It asks the Replayer for history, switches to the live
  queue once caught up, detects a gap on the queue and resumes over it, and delivers every message once, in
  `clusterSeqNo` order.
- **`ClusterStreamSender`** and **`IngressPublisher`** submit: a cluster session over IPC when the
  producer shares a host with the leader, over UDP otherwise.
- **`PendingSends`** confirms ingress on the queue and settles what a failover lost: a `Gateway` resends it, and an
  `Application` drops it and submits again what its state still calls for.
- **`Gateway`** and **`Application`** are the two façades, one per kind of producer. Each assembles the
  pieces above into one duty cycle, with the election or leader gate and the fences, so an application
  writes its own logic and none of seqeron's.

## The life of a message

1. A producer encodes its payload in whatever schema it owns. `IngressPublisher` wraps it in an
   `Unsequenced` message — 28 bytes of envelope — and offers it to the cluster session.
2. The leader appends the message to the Raft log and replicates it. The entry commits once a majority of
   members hold it.
3. Every member applies the committed entry. `Sequencer` validates the message against the fourteen ingress
   conditions of spec §9.2, copies its 20-byte header, and appends `clusterSeqNo`, the consensus timestamp and
   the queue's `groupSeqNo`. The payload is copied, never decoded or re-encoded.
4. The member's queue agent, on a thread of its own, reads the committed entry from the log's recording, derives
   the same `Sequenced` message, and publishes it on the member's queue, so the sequencer never waits on a
   consumer. The offer is reliable: a message the queue does not take is kept and offered again, since a dropped
   message would leave a hole between the queue and the history the log gives. Only a consumer its driver has not
   yet dropped can hold it back.
5. The archive has already recorded the Raft log entry, which is what a replay derives the message from.
6. Each client on the host reads the message off the queue, checks that its `clusterSeqNo` is the next one,
   and dispatches it. A consumer that falls behind is dropped by the media driver rather than slowing
   the queue, and heals by replay.
7. The producer, which also follows its own queue, sees its message arrive and stops tracking it. Only now
   is the message known to be sequenced.

A cold start runs steps 6 and 7 against a replay first. The client asks its member's Replayer for the
queue from its start, delivers the replay in order, keeps any live messages that arrive meanwhile, and
switches to the queue when the two meet.

## Messages

Everything on the wire is one SBE schema (210), in two families sharing one header layout.

- The **application family** carries a producer's payload: `Unsequenced` on ingress, `Sequenced` on the
  queue. `header.payloadId` names the payload's protocol. The cluster decodes no payload.
- The **system family** is seqeron's own vocabulary, named by `header.systemEventType` at the same offset:
  connections opening and closing, the gateway list and the election, the cluster's start and stop
  markers, the group table, the protocol registry, application bindings, and snapshot rounds. Producers submit
  fourteen such events; the
  sequencer synthesizes five (`LeadershipChanged`, `ClusterHeartbeat`, `GatewayActive`,
  `SnapshotStarted`, `SessionClosed`).

| offset | field | ingress | queue |
| --- | --- | --- | --- |
| 0 | `sourceId` — the producer | ✓ | ✓ |
| 4 | `connectionId` — the producer's connection, or −1 | ✓ | ✓ |
| 8 | `sessionId` — the cluster session it arrived on | ✓ | ✓ (set by the sequencer) |
| 16 | `payloadId` or `systemEventType` | ✓ | ✓ |
| 18 | `groupMask` — the groups whose queues the message reaches, bit *g* − 1 for group *g* | ✓ | ✓ |
| 20 | `clusterSeqNo` | | ✓ |
| 28 | `timestamp` — Raft consensus time, epoch ns | | ✓ |
| 36 | `groupSeqNo` — the message's sequence number on its own queue | | ✓ |

Every field sits at the same offset in every template, so a consumer tracks continuity without branching
on the message type. A consumer splits by family first, then dispatches on `(payloadId, templateId)`.
**Groups.** The topology declares up to 16 groups, each with its own queue. A producer names the groups an
application message reaches in `groupMask`, and the message is on each of those queues under that queue's
`groupSeqNo`; a system message is on every queue. `clusterSeqNo` is shared by all of them, so it jumps along
a queue and `groupSeqNo` does not. Until a `GroupsRegistered` activates the groups, the sequencer refuses
every other frame.

Payloads are at most 8,874 bytes, which keeps a message within one 8,960-byte IPC MTU.

## Time

The stream carries its own clock. Every message holds the Raft consensus timestamp it was sequenced under, and
the sequencer emits a `ClusterHeartbeat` once a second whether or not anything else arrives. A timer driven
by the heartbeat decides the same thing on every replica, and keeps advancing while every producer is
silent, which is when a watchdog most needs it. Every deadline that decides what the sequencer emits, such
as a gateway's activation timeout, is measured on this clock rather than a node's local one, so no decision
depends on which node made it.

## Producers

### Gateways

A gateway connects the system to the outside world: an exchange session, a client connection, a market
data feed. It runs as an active/hot-standby pair, and the cluster chooses which instance serves.

The pair is declared in a topology document that `clusterctl load-topology` puts on the log. The
sequencer designates an instance by synthesizing `GatewayActive`: the rank-0 instance at bootstrap, the
standby when the active instance's cluster session closes, the next instance when a designated one does
not announce itself within 5 s, and whichever instance an operator names. Because the designation is a
sequenced message, every instance and every replica sees the same decision at the same point in the order.

A designated instance announces itself with `GatewayStarted` and serves once its queue shows it (**A-11**), and the sequencer admits
frames only from the session the designated instance announced itself on, so an instance that has been
superseded but has not yet noticed cannot add to the log. It resumes the pair's
connection ids past the highest its predecessor issued, so no id is ever issued twice, and it learns of
every connection its predecessor held from the `ConnectionOpened` and `ConnectionClosed` messages on the log.

### Co-located applications

A co-located application runs one replica per member. Nothing elects it: `LeadershipChanged` already
names the leader, and only the replica on the leader's host publishes. Every replica reads the same
stream and so holds the same state, including which requests are outstanding. When leadership moves,
the new leader's replica dispatches every request still outstanding, in `clusterSeqNo` order. A request
is discharged only by its sequenced reply, so work is neither lost nor answered twice by design; across a
failover it is delivered at least once, and a reply that is a pure function of the request can be
de-duplicated by its key.

### Confirmed ingress

A send that succeeds means the message reached the leader, not the log. A leader that fails takes its
uncommitted ingress with it, and the producer's session survives, so neither side sees an error. The
client tier closes that gap: `PendingSends` holds every message until the producer's own queue shows it. A
term change, or the `SessionClosed` of the session a message went out on, identifies exactly which messages
were lost; the producer places nothing new until those are settled. A `Gateway` resends them, oldest first, and each of
its messages is then sequenced exactly once, in order, across any number of leader failovers and session replacements.
An `Application` drops them: every replica holds the state that called for them, so whichever leads next submits what the
log lacks, once everything its earlier sessions had sequenced is in that state.

## Failure handling

The model is crash faults, not Byzantine ones. The cluster checks that messages are well formed, not who
sent them; authentication belongs at the system's external edges.

| failure | what happens | recovery |
| --- | --- | --- |
| leader lost | Aeron Cluster elects a new leader; the sequencer emits `LeadershipChanged` | the stream continues at the next `clusterSeqNo`; gateways resend what the old leader had not committed, and the next leader's application replica submits what the log lacks |
| member lost | the others keep quorum | the member restarts and replays the log, rebuilding its queues |
| a queue held back by a subscriber for the stall timeout | the member revokes the queue and reopens it at the log's position; the member keeps running | its consumers heal the skipped frames by replay |
| a member cannot publish its queue | the member terminates (exit 70) rather than drop a frame | as for a lost member |
| a member's log is truncated below what it applied (an Aeron Cluster 1.54.4 fault) | the member terminates (exit 70) rather than go on from state the log no longer has | as for a lost member |
| a member's cluster snapshot fails before its service applies the round | the member terminates (exit 70) rather than sequence on without the round its peers applied | as for a lost member |
| a member's clock steps back more than 10 s | the member terminates (exit 70) rather than hold the cluster heartbeat for as long | as for a lost member; keep the clock slewed (`ops.md`) |
| a member's service throws on a log entry | the member terminates (exit 70) rather than drop the entry; a fault in the `Sequencer` stops every member at the same entry | as for a lost member; every member: a fix, then a restart (`ops.md`) |
| slow consumer | its media driver drops it within about 0.2 s; the queue is not held back | it resumes over the gap from the Replayer |
| message missed on the queue | the next message reveals the gap | the client resumes from the last message it delivered, holding live messages meanwhile |
| gateway instance fails | its cluster session closes | the sequencer designates the standby |
| gateway can no longer trust its view | a fence: session lost, queue or recovery stalled, ingress or snapshot mismatch | the instance releases its session, so the standby takes over, and exits |

The member's own recovery is always the same operation: replay the log from `clusterSeqNo` 1. All state
downstream of the log — `clusterSeqNo`, the gateway list, which instance is active — is
a function of it, with no separate persistence and no separate recovery procedure.

**Durability is replication, not fsync.** A message is committed once a majority of members have written it to
their Raft log, and nothing is fsynced: the archive writes to the page cache. A committed message survives the
crash of any minority of members, and of every member process; it can be lost if a majority of hosts lose
power before their kernels write it back.

**The network is the access control.** Nothing is authenticated or encrypted. Whoever reaches a member's
ports can submit messages at ingress, the operator's events included, read and delete recordings through
archive control, and send Raft traffic. The port block belongs inside a trusted network, or beneath an
encrypted, authenticated layer.

## Snapshots

Without a `<snapshots>` policy the cluster takes no snapshots, and a member's recovery time and archive size
grow with the history its archive holds, so it suits a deployment that resets the archive between runs. With one, a cluster snapshot is also an application round: a restarted member starts each
queue from the round's cut, purging moves each queue's start forward while it runs, and the member trims its
log below what its snapshots and queues need. Neither member can
then serve history from `groupSeqNo` 1, so every consumer of its queues must be able to restart from a snapshot
file.

Applications can snapshot their own state instead, and the log makes those snapshots safe. The sequencer
starts a round by sequencing `SnapshotStarted`, whose position in the order is the round's cut. Every
instance of a participating source serializes its state at that cut into its own local file, and the
instance that may publish submits the round's `SnapshotEnd`: a record count, a length and a CRC32C. Every
instance compares its own file with the sequenced end, keeps it on a match, and stops on a difference. A
restarting instance restores its newest confirmed file once a replay shows the log holds its cut, then replays
only what follows the cut. This
shortens an application's restart, not a member's. [`snapshot.md`](snapshot.md) is the design in full.

## Deployment

- **Members.** Three is the usual cluster; the port layout allows up to seven. Each member is one JVM with
  its media driver embedded, configured through system properties and the `SEQERON_HOSTS` list of member
  hosts ([`running-a-cluster.md`](../operations/running-a-cluster.md)).
- **Clients** attach to a member's media driver, or a gateway host's, and submit over IPC or UDP.
- **Topology.** The groups, the gateway pairs, the co-located applications, the payload protocols and the
  snapshot policy are declared in one XML document, validated against a packaged schema and published once onto
  the log.
- **Operations.** `clusterctl` starts and stops the cluster, designates gateways, loads the topology and
  requests snapshot rounds ([`clusterctl.md`](../operations/clusterctl.md)). Each member exports its counters to
  Prometheus ([`ops.md`](../operations/ops.md)). `SbeLogPrinter` decodes any recording, the Raft log included
  ([`log-printer.md`](../operations/log-printer.md)).
- **Versions.** Every process uses the Aeron, Agrona and SBE versions seqeron was built with, since a
  mismatch corrupts messages rather than failing a build. The C# client is the exception: Aeron.NET trails
  the Aeron the members run, and it is verified against the cluster on every Aeron upgrade (spec **V-1**).
- **Application upgrades.** An application upgrades without touching the cluster: payloads are opaque to
  it, and each application versions its own (spec **V-2**). Whether the application's producers and
  consumers must move together depends on its encoding; a format with schema evolution, such as SBE's
  `sinceVersion` or Protocol Buffers, lets old and new builds run side by side. A new build can start from a
  snapshot and publish a new payload version from there, reading only what was recorded after the cut,
  provided it can read the snapshot. seqeron does not yet specify these rules
  ([`upgrades.md`](upgrades.md)).
- **seqeron upgrades.** seqeron's own protocol — the message envelope and system messages — changes
  rarely, and a change cannot be rolled out across a running cluster: every member, gateway host and
  client moves together, on purged archives, so the recorded history does not survive it (spec **V-3**).

## Limits

| | |
| --- | --- |
| members | up to seven, bounded by the 70-port cluster block |
| payload | 8,874 bytes per message, or less by a topology row's `schemas` or `maxPayload`; larger payloads are split by the application |
| node recovery | full-log replay without a `<snapshots>` policy, so time and archive size grow with the history the archive holds (the heartbeat alone is about 86,400 messages a day); with one, a replay of the log since a cluster snapshot |
| queue history | with a `<snapshots>` policy, purged on each member and each gateway host below its newest restart-safe cut |
| Raft log | with a `<snapshots>` policy, trimmed by each member below its two newest restart-safe snapshots and the derivation's first checkpoint; otherwise it grows |
| replay rate | a member derives a replay from the log, at a third to a half of the rate an archive replays a recording, and rebuilds its checkpoints at each start before it serves |
| gateway relay | one cut off from every member while they trim their logs past it stops until its host restarts |
| concurrent replays | four per member; on a gateway host, one while a queue recording falls behind; more clients wait |
| ingress confirmation | within one producer process: a restarted producer starts with nothing pending |
| faults | crash, not Byzantine; network faults are injected in CI, but a standalone media driver is never killed |
| durability | majority replication, no fsync: a power loss across a majority of hosts can lose committed messages |
| security | none on the wire: no authentication, no encryption; the network is the access control |
| upgrades | applications independently of the cluster, compatibility rules unspecified; a seqeron protocol change is whole-deployment and purges history |
| performance | measured on EC2, on an earlier release and Aeron 1.53.2 ([`ec2-results.md`](../performance/ec2-results.md)); the current release is not measured |

## Further reading

1. [Getting Started](../clients/getting-started.md) — a node and a first consumer and producer
2. [Client API](../clients/client-api.md) — Java, C++ and C#
3. [Protocol Specification](seqeron-protocol-spec.md) — normative
4. [Fault Tolerance](fault-tolerance.md) — each failure and its recovery
5. [Application Snapshots](snapshot.md)
6. [Upgrades and Versioning](upgrades.md) — seqeron and application versions
7. [Running a Cluster](../operations/running-a-cluster.md)
