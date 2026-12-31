# seqeron architecture

This document describes seqeron's architecture in detail, for architects and engineers who build trading, risk and
post-trade systems. It assumes that you know those systems and distributed systems in general, but not Aeron or
seqeron. It describes release 0.20.0.

[`overview.md`](overview.md) is the short version. The normative rules are in
[`seqeron-protocol-spec.md`](seqeron-protocol-spec.md) ("the spec"), and rule names such as **S-6** refer to it.

**If you have ten minutes**, read §1, §2, the guarantees in §8.3, the failure table in §12 and the limits in §16.

1. [What seqeron is](#1-what-seqeron-is)
2. [System context](#2-system-context)
3. [Inside a cluster member](#3-inside-a-cluster-member)
4. [The life of a message](#4-the-life-of-a-message)
5. [Messages, order and time](#5-messages-order-and-time)
6. [Groups and queues](#6-groups-and-queues)
7. [Producers and who may act](#7-producers-and-who-may-act)
8. [Confirmed ingress and delivery guarantees](#8-confirmed-ingress-and-delivery-guarantees)
9. [How a consumer recovers](#9-how-a-consumer-recovers)
10. [Gateway hosts and hosted façades](#10-gateway-hosts-and-hosted-façades)
11. [Snapshots and retention](#11-snapshots-and-retention)
12. [Failure model](#12-failure-model)
13. [Deployment and operations](#13-deployment-and-operations)
14. [Performance](#14-performance)
15. [Design decisions](#15-design-decisions)
16. [Limits and risks](#16-limits-and-risks)
17. [Further reading](#17-further-reading)

## 1. What seqeron is

seqeron is a replicated sequencer. Producers submit messages. seqeron puts them in one total order, stamps each with a
sequence number and a time, and delivers the result to every consumer without gaps.

### 1.1 The problem

An order management system, a pre-trade risk check and a position keeper must agree on what happened and in what
order. Did the cancel arrive before the fill? Was the limit lowered before the order was checked? If each service
answers for itself, the answers can differ, and the differences surface as breaks in reconciliation.

A sequencer answers once. Every input goes through it, and every service consumes the same numbered stream as a
deterministic state machine. Several things then follow from the design rather than from extra machinery:

- **Replicas agree.** Two instances that apply the same stream hold the same state, without talking to each other.
- **A hot standby** is an instance that does not publish.
- **Recovery** is a replay of the stream, or of its tail.
- **Audit and reconstruction** read the same record that the live services acted on.

The price is that everything depends on the sequencer. seqeron therefore runs it as a replicated state machine on
[Aeron Cluster](https://github.com/aeron-io/aeron), an implementation of the Raft consensus protocol. It survives the
loss of a minority of its members and continues at the next sequence number.

### 1.2 What it does not do

seqeron does not match orders, check limits or speak FIX. It carries application payloads as opaque bytes and never
decodes them. It does not authenticate or encrypt (§13.3), and it does not span sites (§12.3).

### 1.3 Terms

| term | meaning |
| --- | --- |
| **member** | one node of the cluster: one JVM process. One member **leads**; the others **follow** |
| **Raft log** | the replicated log of everything submitted. An entry is **committed** once a majority of members have recorded it |
| **term** | one leader's tenure. Every election starts a new one |
| **Sequencer** | the class that turns committed log entries into numbered messages. It is deterministic and does no I/O |
| **queue** | the numbered stream that consumers read, in shared memory on each host |
| **group** | a set of services that share a queue |
| **source** | a producer's logical identity, its `sourceId`. All instances of one gateway or application share it |
| **façade** | the client library's top-level class: `Gateway`, `Application` or `Consumer` |
| **fence** | an instance stopping itself because it can no longer trust its view of the stream |
| **Aeron Archive** | Aeron's recorder, which writes streams to disk and replays them |
| **IPC** | Aeron's shared-memory transport between processes on one host |

## 2. System context

![System context: gateways, the cluster and the replicated services](diagrams/context.svg)

*Figure 1. An example deployment. Green is application code, blue is seqeron. The service names are illustrative.*

There are two kinds of producer, and the difference shapes most of the design:

- **A gateway** connects to the outside: an exchange session, client connections, a price feed. It holds something
  that only one process can hold, such as a socket, so it runs as an active/hot-standby pair. The cluster chooses the
  active instance.
- **An application** is a service such as order management or risk. It runs one replica beside every member. All
  replicas apply the same stream and hold the same state, and only the replica on the leader's host publishes.

A **consumer** only reads. All three run in their own processes and attach to the shared memory of the seqeron process
on their host.

As an example, take a client order that needs a risk check. The order gateway submits `NewOrder`. Every risk replica
receives it at the same place in the order and computes the same decision, and the leader's replica submits it. The
gateway sees the decision on the stream and routes the order. Each step is a sequenced message, so each can be
replayed.

## 3. Inside a cluster member

![The parts of a cluster member](diagrams/member.svg)

*Figure 2. A cluster member. Grey is Aeron, blue is seqeron, yellow is storage.*

A member is one JVM. It contains the Aeron Cluster consensus module, an Aeron media driver, an Aeron Archive and
seqeron's own parts.

**The Raft log is the only copy of history.** The archive records the log to disk. Queues live in shared memory and
are not recorded on a member. Anyone who needs an old queue message gets one derived again from the log.

**One state machine runs in three places.** `Sequencer` is a plain class with no clock, randomness or I/O. Each of
these runs its own instance over the same committed entries:

| part | what it uses the `Sequencer` for |
| --- | --- |
| `SequencerService` | the member's replicated state, the 1 Hz heartbeat timer and cluster snapshots. It publishes nothing |
| `QueueAgent` | deriving the live messages and publishing them on the queues, on a thread of its own |
| Replayer | deriving old messages for clients that are starting or have missed something |

Because the `Sequencer` is deterministic, all three produce the same messages, as do the same parts on every other
member. This is why there is no replication of queues between members, and why a client can recover from the member it
sits beside.

**Consensus does not wait for consumers.** The queue agent, not the service, writes the queues. If a queue is held up,
the member continues to accept and sequence messages. Two rules limit how long a reader can hold a queue:

- seqeron's clients subscribe *untethered*: a client that stops reading is dropped from the queue within about 0.2 s
  and recovers by replay (§9).
- Any other subscriber that holds a queue still for 5 s causes the member to skip that queue forward. The queue's
  consumers see a gap and replay it.

**The Replayer** follows the log as it grows and keeps checkpoints of the derivation in memory, every 8 MiB of log at
first and wider apart once there are 1,024. A replay can then start in mid-history without starting over.

A member runs ten agent threads: three for the media driver, three for the archive, and one each for the consensus
module, the service, the Replayer and the queue agent. On a dedicated host each can have a core of its own and
busy-spin; the default is to back off when idle.

## 4. The life of a message

![The path of a message from producer to consumer](diagrams/message-path.svg)

*Figure 3. The path of one message in a three-member cluster.*

1. **Offer.** The producer encodes its payload in its own format. The client library adds a 20-byte header and offers
   the message to the leader, through shared memory if the producer is on the leader's host and over UDP otherwise. It
   also keeps a copy, as pending.
2. **Append and replicate.** The leader appends the message to the Raft log and sends it to the followers. Every
   member's archive records it.
3. **Commit.** The entry is committed once a majority have recorded it. With three members, that is the leader and the
   faster follower.
4. **Sequence.** Each member reads the committed entry from its own recording. The `Sequencer` validates it, gives it
   the next sequence number and copies the payload unopened.
5. **Publish.** The queue agent publishes the result on the member's queue for each group the message addresses.
6. **Deliver.** Clients on that host read it, check that it is the next in order, and hand it to the application.
7. **Confirm.** The producer reads its own message back from its queue. Only now does it know that the message is in
   the log, and it drops the pending copy.

Step 7 carries much of the design. **A successful send does not mean that the message was sequenced.** The leader may
fail between steps 1 and 3 without either side seeing an error. Section 8 describes what the client library does about
it.

**Validation** in step 4 consists of fourteen conditions on the message's form, on who may send it and on the groups
it addresses (spec §9.2). A message that fails is counted and logged, uses no sequence number and reaches no consumer.
Every member rejects the same messages, because the conditions depend on the log alone.

## 5. Messages, order and time

### 5.1 The header

![The 44-byte sequenced header](diagrams/frame-header.svg)

*Figure 4. The header of a sequenced message. The first 20 bytes are as submitted.*

All messages use one Simple Binary Encoding (SBE) schema, and every field is at the same offset in every message. The
sequencer copies the first 20 bytes, sets `sessionId`, appends 24 bytes and copies the payload. A message costs 54
bytes on the queue beyond its payload, before Aeron's own 32-byte header.

There are two families:

- **Application messages** carry a payload. `payloadId` names its protocol. Payloads are at most 8,874 bytes.
- **System messages** are seqeron's own. Producers and operators submit fourteen kinds, such as `GatewayStarted` and
  `ConnectionOpened`. The sequencer creates five itself: `LeadershipChanged`, `ClusterHeartbeat`, `GatewayActive`,
  `SnapshotStarted` and `SessionClosed`.

System messages are sequenced like any other. A change of leader, a gateway handover and a closed session each have a
place in the order, so every replica reacts to them at the same point.

### 5.2 Two sequence numbers

- **`clusterSeqNo`** numbers every message in the cluster. It rises by exactly one per message, is never reused, and
  does not reset at a failover.
- **`groupSeqNo`** numbers the messages on one queue. A queue carries only its group's messages, so `clusterSeqNo`
  jumps along it and `groupSeqNo` does not. Consumers use `groupSeqNo` to detect a gap.

### 5.3 Time

`timestamp` is in epoch nanoseconds, read from the leader's clock when it appends the entry. All members, and all
replays, see the same value.

- **It is sequencing time.** The time an order was received at the edge belongs in the payload, stamped by the
  gateway.
- **Order by sequence number, never by timestamp.** If the leader's clock steps back, or a new leader's clock is
  behind, timestamps step back too.
- **`ClusterHeartbeat`** is sequenced once a second. It gives applications a clock that is part of the stream. A
  time-in-force expiry driven by it happens at the same point on every replica and on replay, and it still runs when
  no producer is sending.

### 5.4 Determinism

Replicas agree only while each is a pure function of the stream. seqeron holds its own code to that rule (**S-3**) and
cannot enforce it on yours. In an application, decisions must not depend on local time, random numbers, the iteration
order of a hash map, thread timing, or anything read from outside the stream. Reference data that affects a decision
should arrive on the stream. Snapshots give a check on this: replicas that have drifted apart are detected at the next
round and stopped (§11).

## 6. Groups and queues

![Two groups, each with its own queue](diagrams/groups.svg)

*Figure 5. Two groups. The execution goes to both, and the system message to every queue. The numbers are examples.*

A deployment declares up to 16 groups in its topology. Each gateway and application belongs to one, and reads only
that group's queue. The producer chooses which groups a message reaches by setting bits in `groupMask`; a system
message reaches all of them.

Groups let post-trade services avoid the cost of the order flow, both live and when they replay. Choosing them is an
architectural decision:

- **Order holds within a queue, and `clusterSeqNo` relates queues to each other.** A service that must see two kinds
  of message in order needs both on its queue.
- **Groups pay off when most messages address one group.** If most messages address all of them, declare one group.
- **Groups are not access control.** The producer sets the mask, and any process with access to the host's shared
  memory can read any queue.
- **Groups are fixed for the life of the log.** Adding, renaming or removing one, or moving a source to another group,
  means starting from an empty archive.

Until an operator loads the topology, the cluster refuses everything else.

## 7. Producers and who may act

A sequencer keeps replicas consistent. It does not by itself stop two instances from both acting. seqeron does this
for submissions by having the log decide who may act, and refusing messages from anyone else.

### 7.1 Gateways: an elected pair

![The states of a gateway instance](diagrams/gateway-states.svg)

*Figure 6. A gateway instance. PASSIVE is drawn twice, before and after the instance has announced itself.*

The sequencer designates an instance by sequencing `GatewayActive`. It does so when the topology is first loaded, when
the active instance's cluster session closes, when a designated instance has not answered within 5 s, and when an
operator asks for it.

A handover then works as follows:

1. `GatewayActive` naming the standby is sequenced. From this point the sequencer refuses anything the old instance
   sends (**S-6**), even if that instance is alive and has not noticed.
2. The standby submits `GatewayStarted` and waits until its own queue shows it.
3. By then every message of its predecessor that will ever be sequenced is behind it. It opens its connections and
   serves.

The new instance knows its predecessor's connections, because their opening and closing are on the stream. It issues
connection ids above every earlier one. The connections themselves are not moved: counterparties must reconnect.

The log controls what is *sequenced*, not what a superseded instance does with its external socket. That instance
closes its connections when it reads `GatewayActive`, so for a short time it may still hold them. Where a venue
accepts one session per identity, the venue's own logon rules still matter.

### 7.2 Applications: the leader's replica

Applications need no election of their own, since `LeadershipChanged` already names the leader. The replica on the
leader's host submits `ApplicationStarted` for the current term, and may act once its queue shows it. The sequencer
then refuses the application's earlier session (**S-10**), so a deposed or restarted replica cannot add a late
duplicate.

**A request is outstanding until its reply is sequenced.** Every replica tracks the same set of outstanding requests.
When leadership moves, the new leader's replica dispatches those that are left, in order. The client library provides
this as `OutstandingWork`.

### 7.3 Fencing

An instance that may act stops itself when it can no longer trust what it sees. The main causes are:

- it lost its cluster session, under the conditions in [`fault-tolerance.md`](fault-tolerance.md) §2.1;
- no heartbeat arrived on its queue for 20 s;
- a recovery made no progress for 60 s;
- its own message came back different from what it sent;
- its snapshot differs from the one its source published.

It releases its session first, so that a standby can take over, and reports the reason once. The process normally
exits and its supervisor restarts it.

## 8. Confirmed ingress and delivery guarantees

### 8.1 What an election can lose

When a leader fails, submissions that it had not committed are gone. The producer's session survives the election, so
nothing reports the loss. A producer on another host can have several seconds of sends in this state.

Two facts make the loss exact:

- A leader accepts only messages stamped with its own term. When the next term's `LeadershipChanged` appears on the
  queue, any message of an older term that has not appeared before it never will.
- Nothing from a session is sequenced after its `SessionClosed`.

### 8.2 What the client library does

![What happens to a pending message when the leader fails](diagrams/failover.svg)

*Figure 7. A pending message across a leader failover.*

The two kinds of producer settle a lost message differently, because they know different things:

- **A gateway resends.** Its messages came from outside and exist nowhere else. It resends the lost ones, oldest
  first, before anything new.
- **An application drops.** What it publishes must follow from the stream, so every replica can work it out. The next
  replica to act submits what the log lacks. Resending could only create a duplicate.

This puts a requirement on applications: **derive everything you publish from the stream.** A message that exists only
in one process's memory belongs on a gateway.

### 8.3 Guarantees

| scope | guarantee | does not cover |
| --- | --- | --- |
| **consumer** | every message on its queue once, in order, across gaps and reconnects | a restart replays from the beginning or a snapshot, so effects outside the stream need their own protection |
| **gateway** | each message placed by a running, active instance is sequenced exactly once and in order, across leader failovers | messages still pending when the process dies, or when a sibling is designated |
| **application** | no reply sent through `OutstandingWork` is sequenced twice or left out, across failovers and restarts | messages not derived from the stream |
| **effects outside the log** | at least once | an email, a database write or an order to a venue needs a key of its own that the receiver can use to detect a repeat |

These guarantees assume that committed entries are kept. §12.2 and the Aeron defect in §16 give the exceptions.

`clusterSeqNo` is a good key for the last case: it is unique, stable across replay and the same on every replica.

An order gateway should therefore not acknowledge an order to a client when `publish` returns. It should do so when
the order appears on its queue. Anything accepted from a client and not acknowledged when the gateway fails is
resolved by the session protocol at the edge, such as FIX resend.

## 9. How a consumer recovers

![How a client starts and recovers](diagrams/recovery.svg)

*Figure 8. Start and recovery in the client library.*

Starting, filling a gap and rejoining after a long pause are the same operation: ask the host's Replayer for history
from some point, deliver it, and switch to the live queue where the two meet.

- **Live messages are kept** while a replay runs, up to 65,536 messages or 16 MiB, so that the switch leaves no gap.
- **A client that is behind says so.** It counts as not caught up, and a gateway or application that is not caught up
  does not act.
- **A slow client harms only itself.** It is dropped from the queue and replays what it missed.
- **At most four replays run at a time per member.** Others wait. This matters when a host restarts and all its
  clients start together, so stagger restarts or use snapshots where recovery time is important.

The application sees none of this except the messages, in order, and a notification when it has caught up.

## 10. Gateway hosts and hosted façades

![A gateway host with a direct and a hosted client](diagrams/gateway-host.svg)

*Figure 9. A gateway host.*

**A gateway host** runs clients on a machine that is not a cluster member, for example in a network zone next to an
exchange connection. It reads one member's Raft log over UDP, up to the commit position, and derives the queues
locally with the same `Sequencer`. Unlike a member it records those queues, and serves replays from the recordings.
Clients work as they do on a member, except that they always submit over UDP.

If its member is lost, the relay moves to another at the same log position. It has no vote and adds one archive replay
to the member it reads.

**A hosted façade** splits the client in two. `ClientProxy`, a Java process on the same host, runs the real façade:
session, confirmation, fencing, recovery and snapshots. The application links a thin stub and exchanges events and
commands with it through shared memory. The aim is to avoid writing the same state machines again in each language.

| language | how it connects |
| --- | --- |
| Java | directly; the reference implementation |
| C# | directly; a port of the Java client on Aeron.NET |
| C++ | hosted only: a header-only stub with a `ClientProxy` beside it |

For C++ this costs one shared-memory hop per message in each direction and a second process to supervise. If either
process fails, the pair is restarted, and the cluster treats it as it would the loss of a direct client.

## 11. Snapshots and retention

Without snapshots, a restarting member replays the whole log, and so does every client. That suits a deployment that
starts each day with an empty archive. The heartbeat alone adds 86,400 messages a day. For longer runs, a
`<snapshots>` policy in the topology bounds both the restart and the disk.

### 11.1 A round

![A snapshot round](diagrams/snapshot-round.svg)

*Figure 10. A snapshot round, for the cluster and its applications together.*

A round is one cut, `R`, in the sequence. Everyone snapshots their state as of `R`:

- **The cluster** saves the `Sequencer`'s state. Sequencing pauses only while that small state is written.
- **Each gateway and application instance** writes its own state to a local file. The state never crosses the cluster.
  Only a digest does: a record count, a length and a CRC32C, submitted by the instance that may publish.
- **Every instance compares** its file with the digest. If they match, the file is confirmed. If not, the instance has
  diverged and is fenced.

The comparison means that drift between a primary and its standby is found within one round. Without it, the drift
would appear at the next failover.

A member restarts from a cut only once it is **restart-safe**: every instance on the member that joined the round has
confirmed its file. Otherwise a member could restart at a point its own applications cannot reach. An unsafe round
costs a longer replay.

### 11.2 What a snapshot policy changes

- **History is removed.** Each member trims its log below the older of its two newest restart-safe snapshots. If the
  log is a regulatory or audit record, copy it out first. Aeron's `ClusterBackup` is meant to keep such a copy, but
  seqeron neither starts nor tests it.
- **Snapshot files become essential.** A client without a usable file can no longer rebuild its state from the queue.
  It is fenced with `HISTORY_MISSING` until an operator copies the file from another instance of the same source.
- **A member that is down too long may not catch up.** The others may have trimmed log that it still needs. It must then
  be rebuilt from a backup, with the conditions in §12.3.
- **Every gateway and application must take part.** A plain `Consumer` cannot, and refuses to start on such a queue.

[`snapshot.md`](snapshot.md) is the full design.

## 12. Failure model

seqeron tolerates crashes, stalls and network faults. It does not tolerate members or clients that lie.

**When in doubt, a member stops.** A member that cannot be sure it matches its peers exits with code 70 and is
restarted by its supervisor. The others hold the same log and keep quorum. Stopping loses redundancy for a time.
Carrying on could give two services different histories.

### 12.1 What fails and what happens

"Kept" is subject to the Aeron 1.54.4 defect in §16.

| failure | effect | committed data | recovery |
| --- | --- | --- | --- |
| a follower | none on sequencing, while a majority remains | kept | restart: it replays its log and catches up |
| the leader | sequencing pauses for the election, about 3 to 4 s from the default timeouts; a client saw 4.1 s on EC2 (§14) | kept | automatic; producers settle what was in flight (§8) |
| a majority of members | sequencing stops | kept, if their disks survive | restart members until there is a majority |
| power, on a majority of hosts at once | sequencing stops | **recent messages can be lost** (§12.2) | restart; reconcile with counterparties |
| active gateway process | its connections drop | kept | the standby is designated when the session closes: up to 5 s after the last keep-alive |
| an application replica | none, unless it is on the leader's host. There, its work waits | kept | restart. Leadership does **not** move because an application died |
| a slow or paused consumer | none on others | kept | it replays what it missed |
| a member's clock stepping back over 10 s | that member exits | kept | fix the clock and restart |
| a defect that makes the `Sequencer` throw | **every member stops** at the same log entry | kept | deploy a fix; never skip the entry |

Two rows deserve attention in a design review:

- **An application replica that fails on the leader's host stops that application** until it restarts, although the
  cluster is healthy. Supervise it, alert on it, and size its snapshot interval for the outage you accept.
- **A deterministic fault stops everything**, in the `Sequencer` or in your application. Replication protects against
  failing machines. It does not protect against a message that every replica fails on.

### 12.2 Durability

A message is committed when a majority of members have written it to their logs. **By default the writes are not
forced to disk.** They go to the operating system's page cache. A committed message survives the crash of every
seqeron process, and the loss of any minority of hosts, except in the rare Aeron 1.54.4 defect described in §16. It
may not survive a power failure that takes a majority of hosts before their kernels write the data back.

Aeron can force them: set `aeron.archive.file.sync.level` and `aeron.archive.catalog.file.sync.level` to 1. On
members with network-attached EBS volumes, at 20,000 messages a second, that raised the median round trip from about
36 µs to 6.5 ms ([`ec2-tests.md`](../performance/ec2-tests.md), test 3). That run was on an earlier release. Local
drives with power-loss protection should cost far less, but have not been measured.

Place members in separate power domains. Treat an external record, such as the venue's own, as the reference after
such an event.

### 12.3 Recovery objectives

| event | data loss (RPO) | time to recover (RTO) |
| --- | --- | --- |
| loss of a minority of members | none committed, except in the Aeron defect in §16 | none for a follower; about 3 to 4 s by configuration for the leader |
| loss of a gateway instance | none committed; what was pending is lost to the process | up to 5 s to detect, then the time to open connections |
| loss of a site | everything since the last backup, if the backup can be restored (see below) | seqeron has no automatic site failover. `ClusterBackup` copies the log and cluster snapshots to another machine; seqeron does not test it and has no runbook for restoring from it, so design and rehearse that yourself |

**A restored member may not accept the backup's snapshots.** Under a `<snapshots>` policy, a member starts only from a
snapshot that its local `restart-safe.log` names. A backup without that file is usable only if it holds the log from
its first term, for a full replay. Test the restore before you rely on it.

## 13. Deployment and operations

### 13.1 Shape

Three members on three hosts is the usual production cluster, and tolerates one failure. Five tolerate two. The port
layout allows at most seven. Members should be close together, since every commit waits for a round trip to a
follower.

Each member uses a block of five fixed ports. All processes learn the members' hosts from one setting,
`SEQERON_HOSTS`. Aeron's shared memory belongs on tmpfs and the log on a real disk.
[`running-a-cluster.md`](../operations/running-a-cluster.md) has the details.

### 13.2 Topology

One XML document declares the groups, gateway pairs, applications, payload protocols and snapshot policy. `clusterctl
load-topology` validates it and submits it to the log. The configuration that affects sequencing is therefore itself
sequenced, and every member applies it at the same point.

```xml
<topology xmlns="http://limitless.org/seqeron/topology/1">
    <groups>
        <group name="orders" id="1"/>
        <group name="trades" id="2"/>
    </groups>
    <gateways>
        <gateway name="ORDER-GW-A" id="1" sourceId="100" rank="0" group="orders" snapshot="true"/>
        <gateway name="ORDER-GW-B" id="2" sourceId="100" rank="1" group="orders" snapshot="true"/>
    </gateways>
    <applications>
        <application name="RISK" sourceId="200" group="orders" snapshot="true"/>
        <application name="POSITIONS" sourceId="201" group="trades" snapshot="true"/>
    </applications>
    <snapshots interval="3600"/>
</topology>
```

### 13.3 Security

**There is no authentication, authorization or encryption.** Anyone who can reach a member's ports can submit
messages, including operator requests, and can read or delete recordings. Any process with access to the shared-memory
directory can read the queues.

Run the cluster in a trusted network segment, restrict the ports and the directory, and add an encrypted,
authenticated network layer if policy requires one. Authenticate external parties at the gateways. `sourceId`
identifies a producer but does not prove who it is.

### 13.4 Clocks

seqeron passes on the leader's clock and does nothing to discipline it. Where traceability to UTC is required, as
under MiFID II RTS 25, provide PTP or an equivalent on every member and on the gateways that stamp business events,
and monitor the offset separately. Clocks must be slewed while a member runs, never stepped.

### 13.5 Audit and replay

The Raft log holds every accepted submission with its sequencing time, and also those the sequencer rejected.
`SbeLogPrinter` decodes it to JSON, given the application's own schema for payloads. Three gaps matter if you rely on
it as a record:

- It holds what was *submitted*. The numbered messages are derived from it, and there is no offline tool for that.
- Trimming and seqeron protocol upgrades remove it (§11.2, §13.6).
- It is not tamper-evident. The archive writes a checksum with each frame, which finds damage and not alteration.

### 13.6 Upgrades

| change | how it is rolled out |
| --- | --- |
| an application or its payload format | independently of the cluster. Compatibility between versions is the application's concern |
| a seqeron release that changes its protocol | everything stops, all members, gateway hosts and clients move together, and **the archives are purged** |

The second row needs planning. Schedule it when the state can start afresh, such as a weekend, and export any history
you must keep. A member started on an incompatible log refuses to run. [`upgrades.md`](upgrades.md) has the policy.

### 13.7 Monitoring

Each member exports its counters to Prometheus. The ones to alert on first are:

| signal | meaning |
| --- | --- |
| `up` for each member | redundancy is reduced |
| `seqeron_cluster_commit_position` not moving | nothing commits. The heartbeat alone moves it every second |
| `seqeron_cluster_election_state` below 17 for long | an election is stuck |
| `seqeron_sequencer_rejected_ingress_total` rising, or differing between members | a faulty producer; or, if members that have applied the same log differ, diverged queues |
| `seqeron_sequencer_gateway_promotion_failed_total` | a gateway has no standby |
| `seqeron_app_recovery_stalled` | a client is waiting and not serving |
| `seqeron_app_snapshot_round` behind its peers | an instance is missing snapshot rounds |

No alert rules are supplied. [`ops.md`](../operations/ops.md) lists every metric and has the runbooks.

## 14. Performance

The measurements below come from three AWS `c6in.8xlarge` hosts in one placement group, with 100-byte messages and one
producer on the leader's host. Latency runs from the moment a message was due to be sent until the producer reads it
back, sequenced. It therefore includes replication and the queue.

The latest are of 29 to 31 December 2026, with the Java client and code after release 0.20.0. "Polling" is no interrupt
delay on the network card, and busy polling of the sockets:

| media driver, network settings | p50 / p99 at 100,000 messages/s | highest rate held |
| --- | --- | --- |
| Aeron's C driver over AF_XDP, with [xdperon](https://github.com/FredrikJDahlberg/xdperon) | 27 / 38 µs | 2,023,000, 2,226,000 and 2,448,000 messages/s, in three ramps |
| Aeron's C driver over UDP, polling | 30 / 44 µs | 1,313,000 messages/s in three ramps of five; two ended lower |
| the member's own Java driver, polling | 31 / 44 µs | 728,000 messages/s in all five ramps |
| the member's own Java driver, the hosts' defaults | 75 / 117 µs | 909,000 messages/s in all five ramps |

The top rates on the C driver are those of a faster Java client, on 31 December. The rest is of the client before it,
which was itself the limit over AF_XDP, at 1,313,000 to 1,379,000 messages/s.

Release 0.20.0 was measured on 23 December, on its own Java driver and the hosts' defaults:

| measurement | result |
| --- | --- |
| rate to plan for, one producer | 728,000 messages/s; 909,000 was held in 6 of 13 steps |
| interruption when the leader stops | 4.07 to 4.13 s |
| replay of 4 million 100-byte messages on a member | 4.2 s from a cold disk cache; 7.2 s under load |

**Read these as indications, not as a capacity figure:**

- **One producer.** Many producers at once were not measured.
- **Few launches.** Hosts vary from one launch to the next, and p99.9 is not settled on the C driver.
- **Cold starts are worse.** A client that starts at a high rate falls behind first and has to catch up.

**Disk throughput is the first thing to size.** A 100-byte message takes 224 bytes of log on every member:

- At 909,000 messages/s, that is 204 MB/s.
- At an average of 50,000 messages/s over an eight-hour day, it is about 320 GB per member.

A volume limited to 125 MB/s held 582,000 messages/s and saturated at 727,000. The kernel's writeback timers also need
to be shortened, as [`ops.md`](../operations/ops.md) describes.

[`ec2-results.md`](../performance/ec2-results.md) has the method, the full results and what they do not show.

## 15. Design decisions

| decision | alternative | why | cost |
| --- | --- | --- | --- |
| **One total order for everything** | an order per instrument or partition | one answer to "what happened first", across instruments and services | throughput is bounded by one sequencer; there is no sharding |
| **Consensus (Raft)** | a primary with a backup | a majority decides, so there is no split brain and no manual failover | at least three hosts, and a network round trip per commit |
| **Do not force writes to disk, by default** | fsync before commit | commits do not wait for the storage device | a power failure across a majority can lose committed messages |
| **Opaque payloads** | a shared schema that the cluster understands | applications change without touching the cluster | the cluster cannot validate or route on content |
| **Record only the log, derive the queues** | record every queue as well | one disk write per message, however many groups | replays cost CPU, and run slower than reading a recording |
| **Consumers replay, and never hold up the queue** | back-pressure from slow consumers | one slow service cannot stop the trading day | a consumer that cannot keep up keeps replaying, and must be watched |
| **Confirm on the queue** | an acknowledgement to the producer | the same evidence that every consumer has, and exact across elections | the producer must follow its own queue |
| **The log decides who may act** | leases or an external lock service | a superseded instance's messages are refused at a known point | takeover waits for a session timeout |
| **Applications re-derive lost messages** | resend, as gateways do | no duplicates when leadership moves | everything published must follow from the stream |
| **Snapshots stay local, with a digest in the log** | send state through the cluster | state of any size, with divergence detected | files must be kept safe, and copied by hand to a new host |
| **Stop on doubt** | carry on in a degraded state | histories do not silently differ | a deterministic defect stops every member |

## 16. Limits and risks

**Limits by design**

| | |
| --- | --- |
| members | up to seven |
| groups | up to 16, fixed for the life of the log |
| payload | 8,874 bytes; larger ones are split by the application |
| scaling | one leader and one order. More members add resilience, not throughput |
| sites | one. No automatic failover between sites |
| security | none built in (§13.3) |
| durability | replicated; not forced to disk by default (§12.2) |
| protocol upgrades | whole deployment at once, on purged archives (§13.6) |
| maturity | before 1.0: minor releases break the API |

**Known risks**

- **Aeron Cluster 1.54.4 can lose a committed entry.** It takes a rare sequence: a follower restarts, the entries it
  had acknowledged are truncated, and the leader is cut off before they are copied back. A member that had applied
  such an entry detects it, exits and rebuilds. Clients that had already read the message have acted on something that
  is no longer in the log, and the sequence numbers go to other messages. Avoid restarting a follower while another
  member is unhealthy, and reconcile if a member logs that its log was truncated below what it applied
  ([`fault-tolerance.md`](fault-tolerance.md) §1.4).
- **A restarting follower may fail to rejoin** if the leader stops at the same moment. This was seen once in testing.
  Nothing ends the wait or alerts on it, so watch the election state.
- **The C# client runs on Aeron.NET 1.52.2** against members on Aeron 1.54.4. The combination is tested in CI and
  re-verified at each Aeron upgrade, but it is an exception to the rule that all processes use one version (spec
  **V-1**).
- **Performance is measured with one producer only**, on EC2 (§14).

**How the behavior is tested.** The `Sequencer` and the recovery and confirmation logic are free of Aeron, and are
unit-tested and driven with randomized fault sequences. System tests run real member processes and kill leaders,
partition networks, pause processes and damage links. The same conformance cases run in each language that implements
them. No test covers the loss of power.

**Questions to settle before adopting it**

1. Is every decision in your services a function of the stream, including time and reference data?
2. Which effects leave the system, and what key makes each safe to repeat?
3. Can you accept losing the last moments of data if a majority of hosts lose power together?
4. Who keeps the history that trimming and upgrades remove, and for how long?
5. What is the plan for the loss of the site?
6. Does your security policy accept network-level protection alone?
7. What do your own rates, payloads and hardware give when measured?

## 17. Further reading

| to learn about | read |
| --- | --- |
| running a node and a first client | [`getting-started.md`](../clients/getting-started.md) |
| programming against the façades | [`client-api.md`](../clients/client-api.md) |
| each failure in detail | [`fault-tolerance.md`](fault-tolerance.md) |
| snapshots | [`snapshot.md`](snapshot.md) |
| message formats and rules | [`seqeron-protocol-spec.md`](seqeron-protocol-spec.md) |
| the source code | [`implementation-guide.md`](../development/implementation-guide.md) |
| operating a cluster | [`running-a-cluster.md`](../operations/running-a-cluster.md), [`ops.md`](../operations/ops.md) |

**Diagrams.** The sources are the `.dot` files in [`diagrams/`](diagrams/). After changing one, render them all with
Graphviz, from this directory:

```bash
for f in diagrams/*.dot; do dot -Tsvg "$f" -o "${f%.dot}.svg"; done
```
