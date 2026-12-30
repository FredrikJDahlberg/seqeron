<picture>
  <source media="(prefers-color-scheme: dark)" srcset="doc/branding/seqeron-wordmark-dark.svg">
  <img src="doc/branding/seqeron-wordmark.svg" alt="seqeron" width="248" height="60">
</picture>

[![ci](https://github.com/FredrikJDahlberg/seqeron/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/FredrikJDahlberg/seqeron/actions/workflows/ci.yml)
[![windows](https://github.com/FredrikJDahlberg/seqeron/actions/workflows/windows.yml/badge.svg?branch=main)](https://github.com/FredrikJDahlberg/seqeron/actions/workflows/windows.yml)
[![chaos](https://github.com/FredrikJDahlberg/seqeron/actions/workflows/chaos.yml/badge.svg?branch=main)](https://github.com/FredrikJDahlberg/seqeron/actions/workflows/chaos.yml)
[![failover](https://github.com/FredrikJDahlberg/seqeron/actions/workflows/failover.yml/badge.svg?branch=main)](https://github.com/FredrikJDahlberg/seqeron/actions/workflows/failover.yml)
[![JitPack](https://jitpack.io/v/FredrikJDahlberg/seqeron.svg)](https://jitpack.io/#FredrikJDahlberg/seqeron)
[![NuGet](https://img.shields.io/nuget/v/Org.Limitless.Seqeron)](https://www.nuget.org/packages/Org.Limitless.Seqeron)
[![API reference](https://img.shields.io/badge/docs-API%20reference-blue)](https://fredrikjdahlberg.github.io/seqeron/)
[![License](https://img.shields.io/github/license/FredrikJDahlberg/seqeron)](LICENSE)

The replicated core of the sequencer architecture. Every message from every producer is
assigned one global, gap-free total order by an [Aeron Cluster](https://github.com/aeron-io/aeron) (Raft) state machine, stamped with the
consensus clock, and recorded on every node. Services downstream of it become deterministic state machines
over a single log rather than peers that coordinate with each other: a replica, a hot standby or an audit
process that reads the same log reaches the same state, and a restart is a replay.

The cluster is protocol-agnostic: it carries no FIX, no order flow and no reference data, and copies every
application payload through unopened. Application protocols are defined by the producers and consumers that
speak them.

To run a node and a first consumer and producer, start with [Getting Started](doc/clients/getting-started.md). To
evaluate the design, [the documentation index](doc/README.md) gives a reading order.

Features
--------

- **Sequence numbering and timestamping.** Every message gets a cluster-wide `clusterSeqNo`, advancing by
  exactly one per message with no gaps or reuse, and the Raft consensus timestamp in nanoseconds. A 1 Hz
  `ClusterHeartbeat` gives every consumer the same clock, which keeps advancing while producers are silent.
- **Replication.** The order is decided by Raft consensus: a message is sequenced once a majority of members
  hold it. Every member records the Raft log in its own Aeron Archive and publishes the sequenced stream from it
  onto node-local queues, one per group, so each member holds a complete, identical copy of history without
  copying it from a peer.
- **Application groups.** The topology declares up to 16 groups, and every gateway and application belongs
  to one. Each group has its own queue, numbered by its own gap-free `groupSeqNo`. A producer chooses, message
  by message, which groups an application message reaches by setting their bits in its `groupMask`, and every
  system message reaches every group. An instance reads, replays and relays only its group's queue, so its
  read cost and recovery time follow the traffic addressed to its group rather than the whole deployment's.
  The cost is one queue write per group a message reaches, and on a gateway host one archive write per queue it
  relays.
- **Fault tolerance.** The cluster runs one to seven members, three or five in practice, survives the loss of a
  minority of them, and a new leader resumes at the next `clusterSeqNo`. Producers confirm their messages on the
  stream, and what a failover lost is sent again, by the gateway that sent it or by the next leader's application
  replica from its state, so each is sequenced exactly once. Edge producers run as active/hot-standby pairs that the
  cluster elects and hands over, and a member that can no longer record its history stops rather than keep a gap.
- **Determinism.** Every decision the cluster makes is a function of the log alone: the order, the clock,
  gateway promotions, connection lifecycle and snapshot rounds are all sequenced messages, byte-identical on
  every member. Any replica that applies the log reaches the same state, with nothing to ask anyone else.
- **Replay and snapshots.** A client recovers by replaying the log, never by state transfer. A Replayer on
  each host serves cold starts and gaps from the queue history it derives from the local recording of the Raft
  log, while consumers read the live stream untethered, so a slow consumer is dropped and heals by replay instead
  of holding up the cluster. A tethered subscriber that stops reading is cut off at the stall timeout and heals
  the same way, and its member keeps sequencing throughout. To restart
  from a known point rather than the start of its queue, a client takes snapshots of its own state: at each round's
  cut in the log every instance writes its state to a local file, and the log carries a digest every
  instance checks its file against. The API hides all of it: an application supplies only a listener that
  writes and reads its records, and a directory; the façade takes, confirms and restores the snapshots, and
  replays what follows.
- **Independent application upgrades.** The cluster copies payloads through unopened, so an application
  versions its own protocol and upgrades without touching the cluster. Whether its producers and consumers
  must move together depends on its encoding: a format with schema evolution, such as SBE's `sinceVersion`
  or Protocol Buffers, lets old and new builds run side by side. A new build can also start from a snapshot
  and publish a new payload version from there, reading only what was recorded after the cut, provided it
  can read the snapshot. These rules are the application's; seqeron does not yet specify them
  ([Upgrades and Versioning](doc/architecture/upgrades.md)).
- **APIs.** Two façades cover the two kinds of producer: `Gateway`, one instance of an elected pair, and
  `Application`, one replica per member that publishes from the leader's. Each assembles the session,
  the stream, confirmed ingress and the failure fences into one duty cycle. Beneath them, the receiver,
  sender and confirmed-ingress classes serve a client that runs its own.
- **Language support.** The cluster is Java. Clients are available for Java, C++ (header-only) and C# (.NET,
  on Aeron.NET), written as ports of one another, with their core state machines tested case for case in
  every language. All three exchange the same messages, encoded with Simple Binary Encoding (SBE).
- **Choice of media driver.** A member embeds Aeron's Java media driver, or runs on one of its own process, such as
  Aeron's C driver. With [xdperon](https://github.com/FredrikJDahlberg/xdperon), a separate project, the C driver uses
  AF_XDP on Linux for lower latency ([how](doc/operations/running-a-cluster.md#a-media-driver-of-its-own-process),
  [measurements](doc/performance/ec2-results.md#27-media-drivers-and-af_xdp-29-and-30-december-after-0200)).

Limitations
-----------

- **Without a `<snapshots>` policy, a node replays the whole Raft log on restart.** Recovery time and archive size
  grow with the history the archive holds, so it suits a deployment whose archive is reset between runs. With a
  policy, each node purges its queues' history below its newest restart-safe cut, so the snapshot files become
  the only copy of an application's state: every consumer of a snapshotted queue must restart from one, which
  only an `Application` or `Gateway` writes, and a `Consumer` on such a queue is halted
  ([design](doc/architecture/snapshot.md#10-cluster-snapshots)).
- **The Raft log is trimmed only with a `<snapshots>` policy.** Aeron's open-source release trims nothing; each
  member trims its own log below its two newest restart-safe snapshots, and `clusterctl trim-log` asks it to.
- **A gateway host left behind by every member's trim stops.** A host whose relay is cut off from every member
  while they trim their logs past it stops with a fatal, and its restart derives its queues again from a member's
  start.
- **Groups are fixed for the life of an archive.** A deployment that starts from an empty archive can declare any
  groups. On an existing archive no group can be added, removed or renamed, and no gateway or application can move
  to another group.
- **No authentication or encryption.** Anyone who reaches the cluster's ports can submit messages, operator
  events included, and read or delete recordings. Run it inside a trusted network.
- **seqeron protocol changes are not rolling.** seqeron's own protocol — the message envelope and system
  messages — changes rarely, but a change cannot be rolled out across a running cluster: every member,
  gateway host and client moves together, and the recorded history is purged. seqeron is pre-1.0, and minor releases break the API.
- **No production performance figures.** Latency, throughput and capacity have not been measured on production
  hardware, so a deployment is sized by measuring on its own. The measurements on EC2 are in
  [Benchmark Results](doc/performance/ec2-results.md); the method is in [Tests on EC2](doc/performance/ec2-tests.md).
- **C# trails by one Aeron version.** Aeron.NET is a release behind Aeron. Spec **V-1** records the
  exception and the evidence that the two interoperate; it is re-verified on every Aeron upgrade.

How do I use seqeron?
---------------------

1. [Getting Started](doc/clients/getting-started.md)
2. [Client API: Java, C++ and C#](doc/clients/client-api.md)
3. [Examples](seqeron-examples/README.md)
4. [API Reference](https://fredrikjdahlberg.github.io/seqeron/)
5. [Running a Cluster](doc/operations/running-a-cluster.md)
6. [Operator Tooling](doc/operations/clusterctl.md)
7. [Monitoring](doc/operations/ops.md)
8. [Log Printer](doc/operations/log-printer.md)

How does seqeron work?
----------------------

1. [Design Overview](doc/architecture/overview.md)
2. [Protocol Specification](doc/architecture/seqeron-protocol-spec.md)
3. [Fault Tolerance](doc/architecture/fault-tolerance.md)
4. [Application Snapshots](doc/architecture/snapshot.md)
5. [Upgrades and Versioning](doc/architecture/upgrades.md)
6. [Benchmark Results](doc/performance/ec2-results.md)
7. [Architecture deck](doc/presentation/seqeron-architecture.pptx)

How do I hack on seqeron?
-------------------------

1. [Building and Testing](doc/development/building.md)
2. [Releasing](doc/development/releasing.md)

License (See LICENSE file for full license)
-------------------------------------------

Copyright 2026 Fredrik Dahlberg

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

[NOTICE](NOTICE) records the copyright, and §4(d) of the License obliges anyone redistributing seqeron to
carry it forward. Aeron, Agrona and SBE, which the uber jar redistributes, are under the same License, and
both files ship inside the jar under `META-INF/`.
