# Operations

What an operator watches on a running seqeron deployment, and what the platform settings beneath it mean.
It covers the metrics stack (a per-member exporter, Prometheus and a Grafana dashboard), the ports and
client ids a deployment allocates, the Aeron term lengths, MTU and subscriber timeouts that bound
the queue, what it means when a member or a gateway stops itself, and the clock every frame is stamped with.
[`running-a-cluster.md`](running-a-cluster.md) covers starting and configuring the cluster itself.

## Monitoring

### Architecture

Metrics are pulled, not pushed, from a static list of targets rather than through service discovery.

- **One exporter per member.** `metrics-exporter.sh` (`MetricsExporter`) runs beside a `SequencerServer`,
  as `clusterctl` does, sharing that member's Aeron directory. It reads the member's counters live from the
  CnC file (`CountersReader.forEach`) and serves them as `/metrics` in Prometheus text format. It maps the file
  per scrape rather than holding an Aeron client, so it follows the member across restarts, and a scrape fails
  while no live driver holds the directory.
- **Prometheus scrapes every exporter directly**, one target per member
  (`seqeron-service/src/main/ops/prometheus/prometheus.yml`). Its own `up{job="seqeron",member="N"}` is the
  member's reachability: a member that is down reads 0.
- **The exporter trusts its network.** It does not touch cluster ingress and does not authenticate
  callers; reachability is the access control, as for `clusterctl`. Put it, and Prometheus, inside the
  same network boundary as the members.

### Running it

**The exporter**, one per member, beside that member's `SequencerServer`. It needs no cluster session,
and the script sets the `--add-opens` flags every seqeron process that touches Agrona needs.

```
metrics-exporter.sh          # serve /metrics on port 9400 + memberId
```

| environment variable | property | default |
|---|---|---|
| `METRICS_EXPORTER_MEMBER_ID` | `metricsExporter.memberId` | `0` |
| `METRICS_EXPORTER_AERON_DIR` | `metricsExporter.aeronDir` | `/dev/shm/seqeron-seq-aeron-<memberId>`, or under `$TMPDIR` on a host without `/dev/shm` |
| `METRICS_EXPORTER_PORT` | `metricsExporter.port` | `9400 + memberId` |

The paths below are this checkout's; in an installed distribution (`./gradlew operatorDist`) the same tree
is `ops/`, beside `bin/` and `lib/`.

**Prometheus** takes `seqeron-service/src/main/ops/prometheus/prometheus.yml`: one job, one target per
member's exporter.

```
prometheus --config.file=seqeron-service/src/main/ops/prometheus/prometheus.yml
```

Its targets are the local three-member cluster's (`localhost:9400`, `9401` and `9402`, as
`start-three-node-cluster.sh` runs it); a deployment names its real hosts. Each target carries a `member`
label so `up` names the member, and `honor_labels: true` keeps the `member` label the exporter already
puts on every sample.

**Grafana** takes `seqeron-service/src/main/ops/grafana/provisioning/`: a Prometheus datasource
(`http://localhost:9090`) and one dashboard (`seqeron.json`, uid `seqeron`), both provisioned from files.
Mount the whole tree at Grafana's provisioning root, which in the standard Docker image is
`/etc/grafana/provisioning`:

```
docker run -p 3000:3000 -v "$(pwd)/seqeron-service/src/main/ops/grafana/provisioning:/etc/grafana/provisioning" grafana/grafana
```

Run natively, point `GF_PATHS_PROVISIONING` at the same directory. The dashboard provider resolves its
path from that variable (`$GF_PATHS_PROVISIONING/dashboards`) rather than from a fixed container path, so
both work:

```
GF_PATHS_PROVISIONING="$(pwd)/seqeron-service/src/main/ops/grafana/provisioning" grafana server ...
```

The dashboard has one panel per metric family below, but two for all of [xdperon's](#xdperons-metrics), and one
derived panel. **Node apply lag (ms)** is
`time() * 1000 - seqeron_sequencer_last_tick_timestamp_ms`: how far behind the cluster each member's
`SequencerService` is. It is the one place a member that publishes a contiguous but stale queue shows up;
neither the queue-stall nor the recovery-stall fence can see that state.

## Metrics reference

Every metric carries a `member="N"` label, read from the counter's key (`SeqeronCounters.addCounter`,
`KEY_MEMBER_ID_OFFSET`). Aeron Cluster's counters key by cluster id instead, and xdperon's by a number of their own, so
theirs is the exporter's `metricsExporter.memberId`.

### Counter type ids

The exporter maps a counter to a metric by its Aeron type id. Aeron reserves 0–999 for itself.

| type ids | published by |
|---|---|
| 5000–5099 | `SequencerService` |
| 5100–5199 | `ReplayerService` |
| 5200 | `ReplayerStreamReceiver`, inside every client: `seqeron_app_recovery_stalled` |
| 5201–5296 | an application's own counters, allocated by the deployment |
| 5297 | `ClientProxy`, inside every host: `seqeron_hosted_lag_bytes` |
| 5298 | `Application` and `Gateway`, inside every instance with a `SnapshotListener`: `seqeron_app_snapshot_round` |
| 5299 | `Gateway`, inside every gateway instance: `seqeron_gateway_connections` |
| 5300–5303 | `ClientProxy` (5302, 5303) and the client stub it serves (5300, 5301); not exported. A proxy labels its counters with its `proxy.hostName`, a stub with the `hostName` it attaches to |

The ids are defined in `SeqeronCounters` in each language, and the copies must stay in step. Of the
counters outside these ranges, only [Aeron Cluster's](#aeron-clusters-metrics) and [xdperon's](#xdperons-metrics) below
are exported.

The application range (5200–5299) is published by clients, several per member, so its counters carry a
second label, `client="M"`, the client's `clientId` ([Client ids](#client-ids)); `member` alone would merge them into one
series. The exporter names only seqeron's own counters. An application's counter is exported under the
first token of its label, so an application labels its counters `<app>.<area>.<metric> member=…
client=…`: `myapp.fix.sessionsUp member=0 client=3` scrapes as `myapp_fix_sessionsUp{member="0",client="3"}`.
Two applications that use the same type id appear as one metric, named by whichever was scraped first.

### seqeron's metrics

| metric | type | meaning |
|---|---|---|
| `up` | gauge | Prometheus's own, not a counter: 1 if its last scrape of that member's exporter succeeded, else 0 |
| `seqeron_sequencer_cluster_seq_no` | gauge | the last `clusterSeqNo` on this member's queue |
| `seqeron_sequencer_queue_backpressure_alerts_total` | counter | times the queue's back-pressure alert has fired |
| `seqeron_sequencer_rejected_ingress_total` | counter | ingress frames refused by spec §9.2, and messages with no client session |
| `seqeron_sequencer_leadership_change_total` | counter | leadership changes this member has observed and sequenced |
| `seqeron_sequencer_current_leader_member_id` | gauge | the leader this member's sequencer last recorded |
| `seqeron_sequencer_last_tick_timestamp_ms` | gauge | the consensus timestamp of the last `ClusterHeartbeat`, in ms (the frame carries ns) |
| `seqeron_sequencer_gateway_promotion_total` | counter | `GatewayActive` frames promoting a standby: on a gateway session closing, or on a designated instance not publishing `GatewayStarted` within 5 s (`GATEWAY_ACTIVATION_TIMEOUT_MS`) |
| `seqeron_sequencer_gateway_promotion_failed_total` | counter | times a gateway lost its active instance and had no standby to promote |
| `seqeron_sequencer_bootstrap_activated` | gauge | 1 once the bootstrap `GatewayActive` is in this cluster's log, else 0 |
| `seqeron_sequencer_queue_stalled` | gauge | 1 while a queue frame has been kept back-pressured for more than 200 ms, until it lands or the queue is skipped ([below](#a-queue-that-is-skipped)), else 0; stays 1 when the member terminates for a queue it cannot publish ([below](#a-node-that-terminates-itself)) |
| `seqeron_sequencer_ingress_messages_total` | counter | ingress frames sequenced; the frames the sequencer synthesizes are not counted |
| `seqeron_replayer_ready` | gauge | 1 once every queue it serves is listed, and replay requests are served: on a member once its derivation has caught up with the log, on a gateway host once its archive records each queue |
| `seqeron_replayer_active_slots` | gauge | replays in progress |
| `seqeron_replayer_pending_requests` | gauge | replay requests waiting for a free slot |
| `seqeron_replayer_replays_served_total` | counter | replays started since this member came up |
| `seqeron_replayer_control_replies_dropped_total` | counter | control replies dropped, rather than retried indefinitely, because a client stopped reading. Each costs that client one resend interval, so the rate, not the total, identifies a stuck client |
| `seqeron_replayer_throttled_requests_total` | counter | replay requests answered `ReplayPending` only because, on a gateway host, a queue recording trailed the queue by more than a quarter of the window while a replay was running ([Term lengths](#term-lengths)). A held client resends about every 500 ms, so the rate is about twice the number of clients held. A sustained rate means the host's recorder is falling behind the queue. A member, which records no queue, never throttles |
| `seqeron_replayer_archive_errors_total` | counter | local-archive calls that threw. A request one fails is answered `ReplayPending` and the client's resend is the retry; the Replayer's own call, its readiness check, waits a second before the next. Live delivery is unaffected, so a sustained rate means only that history is not being served. A replay its client does not subscribe to within the archive's 5 s connect timeout counts one too, logged as a refused replay with `no connection established`: a client paused that long between its request and the answer, by a GC pause for one, requests again 5 s after it resumes, so isolated counts are not an archive fault |
| `seqeron_replayer_log_records_dropped_total` | counter | log records the process dropped because its logging thread had fallen 4096 records behind, such as on a stderr pipe that blocks; the logging thread writes a line with the number once it catches up. The process's duty cycles never wait on the write |
| `seqeron_app_recovery_stalled` | gauge | 1 while this client's recovery has dispatched nothing for 30 s while not caught up, else 0; also labelled `client`. The client is holding, which is safe, but not serving, and nothing else says so. The causes are a Replayer that never answers and a gap this member's recording cannot cover; the client's own log line names which |
| `seqeron_hosted_lag_bytes` | gauge | how far a hosted client trails its host: the bytes of the queue the host has dispatched and the client not yet applied (`seqeron-protocol-spec.md` **H-14**). The counter exists only while a client is attached, so no client is no series rather than 0. Labelled `client` with the host's `proxy.clientId`, its façade's, which is unique on the node as every client's is ([Client ids](#client-ids)). A lag that only grows is a client falling behind |
| `seqeron_app_snapshot_round` | gauge | the last snapshot round this client confirmed against its source's sequenced `SnapshotEnd` and holds a durable file for ([`snapshot.md`](../architecture/snapshot.md) §5), 0 until its process confirms one; also labelled `client`, and its label names the `source`. Every instance of a participating source should follow the latest round; one that lags is missing rounds |
| `seqeron_gateway_connections` | gauge | connections this gateway instance holds open: taken with `openConnection` and not yet closed. 0 on a standby, and reset when the edge closes. Labelled `client` as well as `member`; `sum` over every instance gives a deployment's total |

### Aeron Cluster's metrics

The consensus module's and service container's own counters (Aeron's `AeronCounters.CLUSTER_*` type ids),
on every member:

| metric | type | meaning |
|---|---|---|
| `seqeron_cluster_errors_total` | counter | errors the consensus module has raised. `clusterctl errors` lists them ([`clusterctl.md`](clusterctl.md)) |
| `seqeron_cluster_service_errors_total` | counter | errors the service container has raised, `SequencerService`'s included; listed the same way |
| `seqeron_cluster_timed_out_clients_total` | counter | client sessions closed for missing keep-alives for `sequencer.sessionTimeoutMs` ([Cluster sessions](#cluster-sessions)) |
| `seqeron_cluster_commit_position` | gauge | the log position this member knows committed. The 1 Hz heartbeat advances it, so a flat line means nothing is committing |
| `seqeron_cluster_node_role` | gauge | 0 follower, 1 candidate, 2 leader. Exactly one member reads 2 |
| `seqeron_cluster_election_state` | gauge | Aeron's `ElectionState` code: 17 (`CLOSED`) between elections, so one that stays below 17 is stuck |
| `seqeron_cluster_module_state` | gauge | Aeron's `ConsensusModule.State` code: 1 (`ACTIVE`) while serving, 2 suspended, 4–6 shutting down |

### xdperon's metrics

Only on a member whose C driver runs with [xdperon](https://github.com/FredrikJDahlberg/xdperon)
([`running-a-cluster.md`](running-a-cluster.md)). They are read from its counters of type 7880, so a driver started
with another `XDPERON_COUNTER_TYPE` exports none. The totals start again with the driver. Watch `seqeron_xdperon_state`
first: without AF_XDP the kernel carries everything, and the cluster goes on, only slower.

| metric | type | meaning |
|---|---|---|
| `seqeron_xdperon_state` | gauge | 0 AF_XDP is lost and the kernel carries everything, 1 the interface is down, 2 copying, 3 zero-copy |
| `seqeron_xdperon_sent_total` | counter | datagrams sent by AF_XDP |
| `seqeron_xdperon_received_total` | counter | datagrams received by AF_XDP |
| `seqeron_xdperon_kernel_sent_total` | counter | datagrams the kernel sent instead. The first to a peer always are; a sustained rate means AF_XDP cannot carry them, or the peer is silent |
| `seqeron_xdperon_kernel_received_total` | counter | datagrams the kernel received instead |
| `seqeron_xdperon_kernel_channels` | gauge | open channels AF_XDP cannot carry. AeronStat shows each with the reason |
| `seqeron_xdperon_shared_multicast_channels` | gauge | multicast channels the kernel carries, as others on the host have joined their group; since xdperon 0.2.0 |
| `seqeron_xdperon_other_queue_total` | counter | datagrams left to the kernel, as they arrived on a queue xdperon does not use |
| `seqeron_xdperon_damaged_total` | counter | datagrams dropped for a wrong checksum |
| `seqeron_xdperon_kernel_dropped_total` | counter | datagrams the kernel dropped before AF_XDP: the driver does not keep up, without zero-copy |
| `seqeron_xdperon_interface_dropped_total` | counter | packets the interface dropped, of any traffic: with zero-copy, the driver not keeping up shows here |
| `seqeron_xdperon_send_buffers_full_total` | counter | times no send buffer was free: the network card does not keep up |
| `seqeron_xdperon_send_refused_total` | counter | times the kernel refused to send for AF_XDP; grows when AF_XDP is lost |
| `seqeron_xdperon_unclaimed_total` | counter | datagrams dropped for a channel just closed; harmless |

## Channel aliases

Every `aeron:ipc` channel seqeron opens carries an `alias`, so AeronStat and the driver's counters name
each stream. An alias changes no matching: IPC publications and subscriptions match by stream id.

| alias | streams |
|---|---|
| `seqeron-queue` | the queues, 2000 + `groupId` (2001–2016) |
| `seqeron-replay` | the replay protocol, 201–203, and the Replayer's own replays, 204 and 207, and a log trim's request and answer, 208 and 209 |
| `seqeron-archive` | archive control, 100, and its responses: 120–122 in a member or gateway host |
| `seqeron-ingress` | a co-located producer's cluster ingress, 101 |

## Ports

seqeron's processes bind these ports, and an application's own must stay clear of them.

| port | used by |
|---|---|
| `base + memberId*10 + 1` | the member's archive |
| `base + memberId*10 + 2` | cluster ingress |
| `base + memberId*10 + 3` | consensus between members |
| `base + memberId*10 + 4` | the Raft log |
| `base + memberId*10 + 5` | catch-up transfer |
| `9400 + memberId` | `metrics-exporter.sh`'s `/metrics` (TCP) |
| 9200, 9201 | `TestGateway`'s TCP listeners (test harnesses only) |
| `9202 + memberId` | `seqeron-examples`' cluster egress (UDP) |
| 9500–9569 | `:seqeron-service:integrationTest`'s cluster block (`SEQERON_PORT_BASE=9500`, test runs only) |

- **`base`** is 9300 unless `SEQERON_PORT_BASE` sets it, to a value from 1024 to 65466; a process given an
  invalid value fails at startup. Moving the base does not move the other ports in the table.
- **The cluster block**, `base` to `base + 69`, is seven members wide, so a cluster has at most seven
  members: Raft's 3, 5 or 7.
- **Set it everywhere alike.** `SEQERON_PORT_BASE` must be identical for every seqeron process on every
  host; a member and a client that disagree bind and dial different ports, and the symptom is a connection
  that never completes. `SEQERON_HOSTS` (`h0,h1,h2`, member `i` at entry `i`) is set the same way. A member
  builds its `clusterMembers` from it, and a client's default ingress endpoints, `clusterctl`'s egress host
  and a gateway host's member archives follow from it.
- **Four copies of the formula** exist: `seqeron-service/src/main/scripts/ports.sh` and `PortLayout` in Java,
  C++ and C#, pinned to the same values by their `PortLayoutTest`s and `SequencerServerTest`. Change all
  four together. An application checks its own ports against the cluster block with
  `PortLayout.isClusterPort()`.
- **Every co-located process needs its own ports**, since two media drivers on one host cannot bind the same
  UDP port. `clusterctl` binds none: its egress uses an ephemeral port, as the C# examples' does.
- **A gateway host binds no fixed port either.** Its relay reaches each member's archive port, and the member
  replies and replays to ephemeral UDP ports at the name `SEQERON_HOST` gives, so a firewall between them
  must let the members reach those.
- **Members use ephemeral ports between themselves too.** A member that catches up in an election replicates
  the log from a peer's archive, which replies and replays to its archive's and consensus module's `:0`
  subscriptions. `-Daeron.receiver.wildcard.port.range="<low> <high>"` on a member's or gateway host's
  driver confines every `:0` subscription on it, a client's egress included, to that range. Each holds one
  port while it is open, a few at a time per process, and a range that runs out fails the subscription. A
  publication's source port is outside it, since Aeron leaves that to the OS; its subscribers' status
  messages and NAKs come back to it, which a stateful firewall admits as replies.

## Cluster sessions

Every producer holds a cluster session: each gateway instance, its standby included; each replica of a
co-located application, on every member, a follower's over UDP; and `clusterctl` and `ClusterProbe` while
they submit. Three members with two applications and two gateway pairs hold 10. A session whose client
died keeps its place until `sequencer.sessionTimeoutMs` closes it.

The cluster refuses a connection past `aeron.cluster.max.sessions` with "concurrent session limit". Aeron's
default is 10; a member sets 64 unless the property is set. Set it on every member, above the deployment's
count with room for the sessions a failover leaves behind. It is a ceiling: nothing is allocated for it.

## Client ids

Every client on a node — façade, `ReplayerStreamReceiver`, probe — takes a `clientId`, the `client` label of
its counters. Keep it unique among the clients on a node: two that share one share their counters' series. The
Replayer does not use it; it addresses each client by an id the client draws from its media driver (spec
**R-4**).

This repository's processes use the ids below. An application's should start at 24 and skip 31–38 and
41–43.

| `clientId` | used by |
|---|---|
| 1 | `start-three-node-cluster.sh` per-member probe; `DockerFailoverSoakTest` observer |
| 7 | `ReplayColdStartTest` probe; `seqeron-examples` (Java) |
| 8 | `seqeron-examples` (C++) |
| 9 | `ClusterProbe follow`/`confirm` default |
| 10 | `TestGateway serve` default; `ChaosTest` second consumer |
| 11, 12 | `FailoverProcessTest` producers |
| 13, 14 | `seqeron-examples` `ColocatedApp`, Java, C++ |
| 15, 16 | `seqeron-examples` `GatewayApp`, Java or C++, GW-EX-A, GW-EX-B |
| 17, 18 | `seqeron-examples` `SnapshotApp`, Java, C++ |
| 19 | `seqeron-examples` `FollowStream` (C#) |
| 20 | `seqeron-examples` `ColocatedApp` (C#) |
| 21, 22 | `seqeron-examples` `GatewayApp` (C#), GW-EX-CS-A, GW-EX-CS-B |
| 23 | `seqeron-examples` `SnapshotApp` (C#) |
| 31–37 | `csharp-client-test.sh` C# probes |
| 41–43 | `csharp-windows-test.sh` C# probes |

## Consensus timeouts

A member that hears no heartbeat from the leader for `sequencer.leaderHeartbeatTimeoutMs` (2 s) starts an
election, and each election stage waits `sequencer.electionTimeoutMs` (1 s) on the others; the leader heartbeats
every `sequencer.leaderHeartbeatIntervalMs` (200 ms). These are Aeron's ratios, and a failover takes about 3 to 4 s.
Set them alike on every member.

The heartbeat timeout is also how long a member copying the log from the leader waits on progress before it gives up,
and a copy that keeps giving up is part of how Aeron Cluster 1.54.4 loses a committed entry
([`fault-tolerance.md`](../architecture/fault-tolerance.md) §1.4). Lowering it buys a faster failover with more elections that only a
GC pause or a starved thread started, and more abandoned copies. Raising it is bounded by the clients: the new-leader
wait (5 s), a send's spin through an election (10 s) and the queue-stall fence (20 s) must each outlast a failover,
and the 5 s startup canvass must be at least twice the heartbeat timeout.

`sequencer.sessionTimeoutMs` (5 s) must stay well above the heartbeat timeout. A leader cut off from its followers
still leads until the heartbeat timeout tells it otherwise, and a client session it stops hearing in that time it
closes, telling the client, which drops the session once the cut heals.

## Driver threads

A member runs ten agent threads: the media driver's conductor, sender and receiver, the archive's
conductor, recorder and replayer, the consensus module, the service container, the Replayer and its queue agent.
Each idles on `sequencer.idleStrategy` (`replayer.idleStrategy` on a gateway host), and the driver's three are dedicated
unless `aeron.threading.mode` names `SHARED_NETWORK` (sender and receiver on one thread) or `SHARED` (all three
on one). The archive's follow `aeron.archive.threading.mode`, Aeron's property, whose default is dedicated too.
Every process also runs a logging thread, which writes its log lines and sleeps 1 ms whenever it has none, so
it needs no core of its own.

Dedicated threads pay only when each has a core. Where they do not, as with several members on one host, a
small virtual machine or a container with a CPU quota, a starved member can miss the 2 s leader heartbeat
timeout and force an election. Pass `-Daeron.threading.mode=SHARED` and
`-Daeron.archive.threading.mode=SHARED` there, and keep `backoff` as the idle strategy.

## Network interrupts

A network card may hold back its interrupts to handle several packets at once, and a commit waits for a network round
trip. On 16-core EC2 hosts, turning that delay off and busy polling on cut p50 at 100k msg/s from 93 to 39 µs, but
lowered the highest rate held from 909k to 728k msg/s. Consider it only where all of this holds:

- the member's threads spin on cores of their own (`busyspin`, pinned);
- the network card's interrupts stay off those cores: check `/proc/interrupts`, and stop Ubuntu's `irqbalance` service,
  which moves them whatever `irqaffinity` says;
- the peak rate stays well below 728k msg/s, or you have tested your own.

Otherwise keep the defaults. On a small host, where the threads share cores, the effect is not measured. The settings
and measurements are in [`network-settings.md`](../records/plans/network-settings.md).

## Garbage collection

A garbage collector's stop-the-world pause stops every thread in the member's JVM: the consensus module,
the service, the embedded driver and the Replayer. A pause on the leader longer than the 2 s leader
heartbeat timeout (`sequencer.leaderHeartbeatTimeoutMs`) costs an election, and one in a gateway longer than
the 5 s session timeout (`sequencer.sessionTimeoutMs`) hands it over to its standby.

The sequencer allocates nothing per frame (`SequencerTest` checks it), so the pauses to guard against are
the long ones: a full collection, or a heap being resized.

- **Fix the heap.** Set `-Xms` equal to `-Xmx`, well above the live set, so it is never resized.
- **Choose the collector for the timeouts.** G1, the JDK's default, aims for 200 ms pauses
  (`-XX:MaxGCPauseMillis`), well inside both timeouts but missed on a loaded host; lower the target, or use
  generational ZGC (`-XX:+UseZGC -XX:+ZGenerational` on JDK 21), whose pauses are typically under a millisecond.
- **Read the pauses.** `start-cluster.sh`, `start-gateway-host.sh` and the container pass `-Xlog:gc`
  (`SEQERON_SERVER_JAVA_OPTS`), which writes each pause and its duration into the process's own log:
  `[0.264s][info][gc] GC(0) Pause Young (Normal) (G1 Evacuation Pause) 25M->3M(516M) 1.502ms`. Pass it
  yourself when launching the jar directly. A pause near a timeout explains an election or a handover
  that nothing else does.

## Term lengths

Every Aeron stream is a log buffer of three terms, and its term length sets three things: its largest
message (term / 8); its publication window, how far a publisher may run ahead of the consumer it waits for
before `offer` back-pressures (term / 2); and its memory, 3 × term, mapped sparse but resident once the
stream has cycled through all three terms. A UDP stream costs another 3 × term per receiving image.

| stream | channel | term length | set by |
|---|---|---|---|
| each queue (stream 2000 + `groupId`), every co-located producer's ingress, replay control | `aeron:ipc` | 16 MiB | `aeron.ipc.term.buffer.length` on the member's or gateway host's driver |
| ingress from a producer not beside the leader, egress, consensus between members | `aeron:udp` | 16 MiB | `aeron.term.buffer.length` on the sending driver |
| the Raft log | `aeron:udp` | 64 MiB | `aeron.cluster.log.channel`, default `aeron:udp?term-length=64m` |
| a replay | IPC or UDP | the queue's | on a member, the IPC term length the queue was started with; on a gateway host, its recording's |
| a gateway host's relay | `aeron:udp` | 64 MiB | the Raft log's recording |

16 MiB is seqeron's IPC default; Aeron's own is 64 MiB. The other rows are Aeron's defaults. A client
attached to a member's driver uses that driver's IPC term length and sets none of its own.

**Choosing one.** A term length is a power of two from 64 KiB to 1 GiB, and must be at least:

- 8 × the largest frame, so a frame fits Aeron's message limit: 128 KiB, for an 8,944-byte message on the
  Raft log;
- 2 × peak bytes per second × the longest stall to absorb. The window is the room a stalled consumer has.
  On a member the queue's one tethered subscriber is the service's own, which reads past every frame as it is
  offered, so the window is what an untethered subscriber may fall behind before its driver drops it; it then
  heals through replay. On a gateway host the archive records each queue as its one tethered consumer, so a
  recorder stall longer than window / rate back-pressures the relay. At 16 MiB the queue's window is 8 MiB: 0.4 s
  at 20 MB/s. A member's recorder stall still stops its sequencer, by another path: the archive records the Raft
  log, and a member commits and reads no further than its own log recording (`ec2-tests.md`, "Archive writes on
  EBS"). No term length absorbs that.
`vm.dirty_expire_centisecs=50` and `vm.dirty_writeback_centisecs=20` keep each kernel flush small, and a
member on Linux whose two timers are the kernel's defaults warns at start. They stay required although a member
writes only its log: under the kernel's defaults a member at 909k msg/s of 100-byte messages sequenced 680k in one
ramp, with a 2.7 s tail, and its p99.9 rose above 466k msg/s. The archive's volume bounds the rate too: on gp3 at
its default 125 MB/s a member holds about 580k msg/s of 100-byte messages, where the log writes about 130 MB/s
(`ec2-results.md` §2.2).

Two things keep the stalls short. Every log buffer is a memory-mapped file in the driver's
Aeron directory, so on Linux it belongs on tmpfs, such as `/dev/shm`: on a disk, writing back its dirty pages
stalls the threads that write them, the sequencer's included. A member or gateway host whose directory is not
on tmpfs warns at start. And on a gateway host, while a queue recording trails the queue by more than a quarter of
the window, the Replayer starts a new replay only when none is running, since replays compete with the recorder for
the disk.

Beyond that, a larger term costs memory and cache. At 16 MiB a member maps 48 MiB for the queue, 48 MiB per
co-located producer's IPC ingress and 48 MiB per replay in progress, besides the Raft log's 192 MiB.

**Setting one.** Pass `-Daeron.ipc.term.buffer.length=32m` (or `aeron.term.buffer.length` for UDP) to the
`java` command that runs `SequencerServer` or `ReplayerServer`; the scripts and the Docker image read it
from `JAVA_TOOL_OPTIONS`. Set the IPC term length identically on every member and gateway host: a queue's
positions depend on it, since a term ends in padding, and a client that moves between nodes resumes by
position. A gateway host's relay resumes on the next member at the log position, which every member agrees on
whatever its IPC term length.

A queue keeps the term length it was started with, and so do its replays. A member starts its queues afresh at
every start, so a new IPC term length takes effect at its next start, which then starts each queue from
position 0 rather than at a restored cut's position (`snapshot.md` §10.3). The Raft log's cannot
change on a cluster with history: the cluster extends one log recording, and the archive refuses to extend
it with a different term length.

## MTU

A frame longer than its stream's MTU less 32 bytes is fragmented, and every seqeron consumer reassembles
it, so the MTU decides packet sizes, not correctness. Aeron's default of 1408 keeps payloads up to 1,314
bytes whole everywhere, and suits a deployment whose payloads stay below that.

Larger payloads, up to `MAX_PAYLOAD_LENGTH` (8,874 bytes), stay whole on the queue with
`-Daeron.ipc.mtu.length=8960`, passed as the term length is. A replay carries its recording's MTU, so every
UDP replay of the queue — a gateway host's relay, a client following a member on another host
— then sends datagrams of up to 8,960 bytes, with small frames batched into them. The network between them
needs a 9000-byte MTU; otherwise the kernel fragments each datagram, and a lost piece loses all of it.

Set the IPC MTU identically on every member and gateway host, for the reason the term length must be:
once frames fragment, a recording's positions depend on it, and a relay resumes at the same position on
the next member only when both recordings agree. Change it on all of them in one restart window; a rolling
change leaves them disagreeing until the last one restarts.

A recording keeps the MTU it was made with. A member's queue is recorded afresh at every start, so a new IPC
MTU takes effect at its next start. The Raft log's UDP MTU, `aeron.mtu.length` unless the log channel
names one, cannot change on a cluster with history: the archive refuses to extend the log recording with a
different MTU.

## Untethered subscribers

Every application subscribes to the queue untethered, so one that stops polling — a GC pause, a long
snapshot — is dropped and heals through replay rather than holding the member's queue agent back. Its driver drops it
on a timer: once it has been three quarters of a window behind for `aeron.untethered.window.limit.timeout`,
and then lingered for `aeron.untethered.linger.timeout`, each checked every `aeron.timer.interval`. Until
then it still holds the window, and a full window behind it back-pressures the queue.

A member's queue agent skips a queue after the queue stall timeout of back-pressure with no progress ("A queue that
is skipped"), and a gateway host's relay terminates ("A node that terminates itself"). A subscriber not yet dropped is
what back-pressures the queue, so seqeron's drivers set those three to 10 ms, 100 ms and 100 ms. At Aeron's defaults
of 1 s, 5 s and 5 s, a subscriber that stops for a window's worth of traffic would cost every consumer of its queue a
skip. When overriding them, keep both timeouts plus two timer intervals under half the stall
timeout. A dropped subscriber rejoins at the live position after `aeron.untethered.resting.timeout`, 10 s.

## Recording checksums

A member's and a gateway host's archive write a CRC-32C of every frame they record into the frame's
session id field, which a replay rewrites anyway. `aeron.archive.record.checksum` overrides it, and an empty
value turns it off. The cost is the recorder thread's, which records a member's Raft log and a gateway host's
queues, at hardware CRC speed.
Agrona computes them through `java.util.zip`'s internals, so the JVM needs
`--add-opens=java.base/java.util.zip=ALL-UNNAMED`, which the launch scripts and the jar's manifest pass; a
process without it warns at start and records without checksums.

Nothing checks them on replay unless `aeron.archive.replay.checksum` is set, because a check fails every frame
recorded without one, and a member replays its Raft log, recorded since the cluster first started, at every
start. An archive whose recordings all carry checksums can turn the check on: one written with checksums
since its first start, or an older one that `ArchiveTool <archiveDir> checksum CRC-32C -a` has rewritten with
its process stopped. Then `-Daeron.archive.replay.checksum=CRC-32C` fails a replay at the first damaged frame
rather than serve it.

To check one recording without the check on, stop its process and run, against a copy of the archive
directory, `ArchiveTool <copy> verify <recordingId> -a -checksum CRC-32C`; `describe-all` lists the ids.
`ArchiveTool` is `java -cp seqeron-<version>-uber.jar io.aeron.archive.ArchiveTool`. Never run `verify -checksum`
over an archive that holds recordings made without checksums: it marks every recording that fails `INVALID`,
the Raft log included.

## Cluster snapshots

A `<snapshots>` policy turns on cluster snapshots ([`snapshot.md`](../architecture/snapshot.md) §10); without one a member's recovery is
a replay of its whole log.

- **Rounds start no closer than `sequencer.sessionTimeoutMs` plus 1 s apart**, the leader's own value. The consensus
  module resets every client session's inactivity clock at each snapshot, so closer rounds would keep a dead client's
  session from ever timing out, and a dead gateway from ever being replaced by its standby. An `interval`, a `bytes`
  threshold or an operator's request that falls due sooner waits out the gap, so an `interval` below it is the gap,
  and `bytes` bounds history only while the cluster sequences less than `bytes` in it. The first round waits for
  nothing. Request rounds with `clusterctl request-snapshot`, never Aeron's `ClusterTool snapshot`: it sets the
  consensus module's toggle directly, so its rounds skip the gap, and run more often than the session timeout they
  keep a dead gateway's session open.
- **Every consumer of a member's queue must be able to restart from a snapshot file.** A restarted member's queue starts
  at a cut, so a process that can only walk the queue from `groupSeqNo` 1, a bare `ReplayerStreamReceiver` such as
  `ClusterProbe follow`, stops with `FirstFrameNotOne`. Only an `Application` or `Gateway` with a
  `SnapshotListener`, a stateless one writing no records included, and a row in the topology, writes the file.
- **`replayer.snapshotJoinMs`** (default 5000) is how long after a cut an application has to join its round. One that
  joins later is not waited for, and the cut is restart-safe without it: its restart then stops with
  `FirstFrameNotOne` until a peer's file is copied in ([below](#an-instance-whose-history-is-gone)). Keep it
  above the longest time an application takes to serialize.
- **A gateway host purges its queue recordings too**, below the newest cut that every instance on the host that joined
  the round has confirmed ([`snapshot.md`](../architecture/snapshot.md) §10.6). Its join window is `replayer.snapshotJoinMs` on the
  host's own JVM, default 10000, above a member's because a host's purge cannot be undone. An instance that is down or
  late at a round and restarts after the host has purged past its file stops the same way until a peer's file is copied
  in, so this window is the operator's knob for that risk. A host with no `<snapshots>` policy sees no markers and purges nothing.
- **A gateway host's relay holds its member's log trim back** while it is connected, however far behind it is: the
  archive refuses to purge log a replay is reading. A relay that was disconnected from every member while they trimmed
  their logs past the next entry it needs has nothing left to relay: it stops with a fatal naming the position, and the
  host's process exits. Its restart derives from a member's announced start into new recordings, which stops only an
  instance on the host whose newest snapshot file is below that start (`FirstFrameNotOne`).
- **A member's archive may log `recording segment file not created`**, with `response publication is closed` on the
  relay's control session (stream 122), when a relay starts its replay of that member's log while the member trims it.
  The archive checks a replay's start before it registers the replay, and a purge in between deletes the segment the
  replay starts in. The relay times out after 1 s and tries the next member, so isolated pairs are not a fault.
- **The two instances of a gateway pair never run on one node**, member or host. They share a `sourceId`, so a node
  holding both would count them as one. The Replayer logs the second `clientId` it sees join for a `sourceId` in a
  round and leaves that round unsafe: that node marks no cut restart-safe and purges nothing.
- **An instance more than a round behind blocks purging** on its node. The Replayer tracks one round, and a later one
  replaces an unfinished one, so such an instance keeps every round unfinished. Nothing is fenced and the recording
  grows. `seqeron_app_snapshot_round` names the instance, on a host as on a member.
- **`restart-safe.log`** in each member's cluster directory holds `cut` and `safe` lines. Do not edit it. A
  member that has not marked its newest snapshot safe starts from the one before, so a missing mark costs replay and
  nothing else.
- **`LogVersion`** is the major of Aeron's `appVersion` on the consensus module and the service. A node started on a
  log of another major stops with "incompatible version"; so does one on a log written before there was a version.

## A queue that is skipped

A queue that makes no progress for `sequencer.queueStallTimeoutMs` (default 5 s) under back-pressure is held by a
subscriber its driver has not dropped: a tethered one whose client is alive and not reading, since seqeron's own
consumers subscribe untethered. The member's queue agent then skips the queue
([`fault-tolerance.md`](../architecture/fault-tolerance.md) §1.3): it revokes the queue, which takes every image on it down, drops the
queue's frames up to the commit position, and opens it again there. The member keeps running, and the queue's
consumers heal the skipped frames by replay, as after an eviction.

- **The stall timeout** counts while one frame waits on the queue, and each frame that lands restarts it: a queue
  that is slow but still taking frames never trips it, and the `seqeron_sequencer_queue_stalled` gauge rises after
  200 ms as the warning. While it runs, the member goes on sequencing but its queues fall behind, so a long one
  holds its co-located applications up; a short one turns a write stall of the storage into a skip, and so into a
  replay for every consumer of the queue. The 5 s default rides out such stalls; lower it only where its stalls are
  measured. It may not go below 1000, which keeps it over twice an untethered subscriber's eviction ("Untethered
  subscribers").
- **What you see.** A `[ReplayerServer/N] group G's queue is held at position P by subscription registrationId=R`
  line for each subscriber at the queue's limit, a `SKIPPED: group G's queue made no progress …` line, and a
  `RECOVERED: group G's queue reopened at position …` line once the agent has reached the commit position. The
  registration id is the subscription's, as `AeronStat` lists it on the member's driver (`sub-pos: R …`).
- **Find the subscriber** by that registration id and fix or stop its process. While it stays alive and unread, it
  joins the reopened queue too and holds it again a window later, costing the queue's consumers a skip each time.

## A node that terminates itself

A queue frame may not be dropped in place, since the history a replay derives from the log must match what the queue
carried. A member exits with code **70** when its queue agent cannot publish a queue: its own subscriber to a queue
not connected for `sequencer.queueStallTimeoutMs`, or gone, which means its driver is. This is deliberate, not a
crash. A gateway host's relay exits the host's process after the same bound of back-pressure on its local queue
recordings, as `replayer.queueStallTimeoutMs` in the host's JVM.

- **What you see.** A `[ReplayerServer/N] FATAL: … terminating it` line naming the reason, and
  `seqeron_sequencer_queue_stalled{member="N"}` at 1 until the process goes; then `up{job="seqeron",member="N"}`
  falls to 0.
- **The cluster carries on** with the remaining members. Every member holds the same log, so nothing is lost with
  this one, and an election moves leadership if it led. **A second member
  down is a loss of quorum**: treat it as an emergency, not a repeat.
- **Restart it** once its driver is healthy. Recovery is the usual replay of the log, and its queue agent derives
  the queues again. Under a supervisor this is automatic: exit 70, against the 0 of an orderly
  `clusterctl shutdown`, is the signal to restart. A member that halted rather than shut down
  ([`fault-tolerance.md`](../architecture/fault-tolerance.md) §1.3) leaves its mark files active, and a restart within
  about 10 s fails with "active mark file detected"; delay the restart by 12 s or retry it.
- **If it exits 70 again immediately**, the driver is still broken: at start-up each queue's own subscriber must
  connect within the stall timeout. Fix the driver first.

A member also exits 70 when its Replayer's duty cycle dies (a `[ReplayerService/N]` error names it), and 71
when its shutdown gave up waiting for that duty cycle. Both mean restart it.

It exits 70, too, when its log is truncated below what it applied ([`fault-tolerance.md`](../architecture/fault-tolerance.md) §1.4):
`[SequencerServer/N] FATAL: the log was truncated below what this node applied …`. Restart it as above, and see that section before
serving its history.

It exits 70 when a cluster snapshot failed before its service applied the round ([`fault-tolerance.md`](../architecture/fault-tolerance.md) §1.5):
`[SequencerService/N] FATAL: a cluster snapshot failed outside this node's service …`, behind the archive error
that failed it. Restart it as above; if it exits 70 again at the same snapshot, its archive is the fault.

It exits 70 when its clock stepped back more than 10 s ([`fault-tolerance.md`](../architecture/fault-tolerance.md) §1.7):
`[SequencerServer/N] FATAL: this node's clock stepped back N ms …`. Find what stepped the clock and stop it, then
restart the member.

It exits 70 when a service callback threw ([`fault-tolerance.md`](../architecture/fault-tolerance.md) §1.6):
`[SequencerService/N] FATAL: <callback> threw at log position P …`, with the stack. A member that exits alone had a
fault of its own; restart it as above. **Every member exiting at the same log position** means the log holds an entry
this build cannot apply, and each restart replays to it and exits again:

- Give the supervisor a backoff, so the members do not restart in a loop.
- Keep the archives. Never skip the entry or purge the log to get past it.
- Deploy a fix that leaves the output for every earlier entry unchanged, and restart. When the stack shows the throw
  in `Sequencer`, spec V-3 exempts the fix from a `LOG_VERSION` raise. A fix that changes earlier output is a seqeron
  protocol change, deployed on a purged archive.

## A gateway or application that fences itself

An instance built on the client tier's `Gateway` or `Application` stops itself when it can no longer trust its view of
the log ([`fault-tolerance.md`](../architecture/fault-tolerance.md) §2.1). A fence is final for the process: nothing
clears it, and a restart is what brings the instance back. The façade reports the reason once, through
`onFenced(ClusterError, detail)`, having released its cluster session, and the application normally exits.
`TestGateway`, `TestApplication` and the examples exit **70**; a production process chooses its own code,
and 70 is this repository's convention for "fenced, restart me". Neither is a cluster member, so this is never a quorum question.

| `ClusterError` | usual cause, and what it needs besides a restart |
|---|---|
| `CLUSTER_SESSION_LOST` | the cluster closed the session, or no new leader arrived after a failover, on an instance that had announced its activation on it; on any other, no new session opened within 20 s and the attempt then under way failed. Before the restart, check that one member reads 2 in `seqeron_cluster_node_role` and that the instance's host can reach it |
| `QUEUE_STALLED` | no `ClusterHeartbeat` on the co-located queue for 20 s, usually because that member's `SequencerServer` terminated (above); they share the queue. A standby instance or a replica not on the leader's member logs `QueueStalled` instead and keeps running |
| `RECOVERY_STALLED` | recovery delivered nothing for 60 s after the instance had been caught up; see `seqeron_app_recovery_stalled`. A standby or non-leader replica logs `RecoveryStalled` instead and keeps running |
| `SNAPSHOT_DIVERGED` | the instance's snapshot of a round differs from the one its source sequenced: its state is not the log's (spec §16 A-7). A restart rebuilds the state; an instance that diverges again has broken determinism (A-6) |
| `SNAPSHOT_UNRESTORABLE` | the instance cannot restore its newest confirmed snapshot: a `formatVersion` or header version its build does not read, or records that stopped matching the file's trailer after they were checked ([`snapshot.md`](../architecture/snapshot.md) §7). A file damaged before the restore gives way to the older one the instance keeps, with a `SnapshotStoreFailed` warning, and fences nothing. The log line `SnapshotRestoreFailed` names the round. A restart repeats it until the build is fixed or the file, `<round>.snapshot` in the instance's snapshot directory, is removed; the instance then restores the older file, or replays from `clusterSeqNo` 1, which needs a queue that still starts there ([below](#an-instance-whose-history-is-gone)) |
| `INGRESS_CONFIRM_FAULTED` | an own frame on the queue did not match the oldest pending one, most often because the sequencer rejected one (`seqeron_sequencer_rejected_ingress_total`). The member's `MalformedIngressMessage` log line gives the reason. Fix what sent the frame, since an instance that sends it again fences again |
| `GROUP_UNKNOWN` | a group the instance addresses is not in the log's group table (spec §16 A-9). A restart fences again: correct the group's name in the instance's configuration. A later topology load cannot add a group |
| `CLIENT_PROTOCOL` | a hosted client broke the host protocol; raised by its `ClientProxy`, never by a direct façade. Restart both; if it recurs, the client's build is at fault |
| `HISTORY_MISSING` | the node's history does not hold what the instance needs. A restart cures it if the instance has a snapshot file that reaches the history, and otherwise repeats it until a peer's file is copied in ([below](#an-instance-whose-history-is-gone)) |
| `SNAPSHOTTED_QUEUE` | a `Consumer` on a cluster with a `<snapshots>` policy. A restart fences again: move the reader to an `Application` with a `SnapshotListener` |

To recover:

1. Read the `ClusterError` in the instance's log, and do what its row above asks for.
2. **For `QUEUE_STALLED` and `RECOVERY_STALLED`, check the co-located member first.** A stopped
   `SequencerServer` or an unavailable Replayer (`seqeron_replayer_ready`) explains both.
3. Restart the instance. Under a supervisor this is automatic, so alert on repeated restarts: some causes fence again
   until they are repaired. The instance restores its newest confirmed snapshot file and replays what follows it, or
   replays the whole log if it keeps no snapshots.
4. Check that it is back ([below](#checking-that-an-instance-is-back)).

An instance fences only in its log: no metric counts fences.

### While a gateway instance is down

- **The standby takes over by itself**, if one is running. A fenced instance looks to the cluster like a
  process that died, and the sequencer promotes the standby when its session closes
  (`seqeron_sequencer_gateway_promotion_total`). The new instance opens new external connections; nothing
  moves across live.
- **With no standby running, the gateway is down until an instance starts.** A gateway with a single instance counts
  one in `seqeron_sequencer_gateway_promotion_failed_total`. For a pair, the sequencer names the two in turn, one
  every 5 s or so, and `seqeron_sequencer_gateway_promotion_total` keeps climbing. Either way an instance that starts
  and catches up becomes active, with no command from the operator. With three or more instances only the two of
  lowest `preferenceRank` are named in turn (spec §7.2), so another one that starts alone needs
  `clusterctl activate <gatewayId>`.
- **The restarted instance returns as a standby** if another took over, active only when named. To hand the role back,
  wait until it has caught up, then run `clusterctl activate <gatewayId>` ([`clusterctl.md`](clusterctl.md#activate)).
  This closes the other instance's external connections, so do it at a quiet time, or not at all: the instances are
  equal.

### While an application replica is down

- **Nothing is promoted.** An application has one replica per member, and only the one on the leader's member
  publishes.
- **If the leader's replica fenced, the application publishes nothing** until that replica is back or another member
  becomes leader. The cluster does not see this and elects nobody for it, so treat it as an outage of the application.
  When a replica leads again, it takes up what was left outstanding on the log
  ([`fault-tolerance.md`](../architecture/fault-tolerance.md) §4).
- **If another member's replica fenced, nothing stops.** Restart it before that member leads. On a cluster with a
  `<snapshots>` policy, restart it soon: a replica that misses rounds may find its history gone
  ([below](#an-instance-whose-history-is-gone)).

### Checking that an instance is back

- **Its own log is the only direct sign.** `onCaughtUp` reports that the instance follows the live queue; then
  `onActivated` reports that a gateway serves, and `onLeadershipChanged` that a replica may publish. seqeron logs none
  of them, so the application should.
- **`seqeron_app_recovery_stalled` at 0** for its `client` rules out a recovery that is stuck. It does not say that
  the recovery is finished.
- **`seqeron_app_snapshot_round`**, for an instance that keeps snapshots, reaches the other instances' round at the
  next one. That shows it is caught up and that its state agrees with theirs. `clusterctl request-snapshot` starts a
  round without waiting for the interval.
- **`seqeron_gateway_connections`** rises on a gateway's active instance as counterparties reconnect, and stays 0 on a
  standby.

### An instance whose history is gone

A `Gateway` or `Application` with no snapshot file that reaches its node's queue, on a node whose queue starts at a
cut, cannot rebuild its state. It logs `FirstFrameNotOne` and fences with `HISTORY_MISSING`. Two other cases raise the
same fence, each with its detail:

- **The Replayer refused to resume where the instance stands**, or the recording does not hold the frame it stood at.
  A restart begins again from its newest snapshot file.
- **The replayed history has a hole** that no retry closed within the recovery-stall timeout, 60 s by default. An
  instance that does not act fences on it too, since it cannot get past the hole. If a restart meets it again, the
  node's history is at fault: restart the member, or the gateway host's Replayer, and see its log.

With no file that reaches the queue, a restart repeats the fence until one is copied in, so give the supervisor a
backoff:

1. Stop the instance.
2. Copy the newest `<round>.snapshot` from the snapshot directory of another instance of the same source into its own.
   Every instance of a source writes the same bytes ([`snapshot.md`](../architecture/snapshot.md) §4.1).
3. Start it. If it stops again, the file's cut is below the start of this node's queue too: copy a newer round.

## The consensus clock

Every frame's `timestamp` is epoch nanoseconds read from the leader host's clock when it appends the entry
(spec §9.3). The unit is fixed; the precision and accuracy are the host's, and seqeron does nothing to
discipline them.

- **Discipline every member, not only the leader.** Any member can be elected, and an offset between
  members shows in the timestamp at the leadership change. Where UTC traceability is required (MiFID II
  RTS 25), that means PTP or an equivalent traceable source on every member, with its offset monitored
  outside seqeron.
- **It is commit time, not event time.** It stamps when the cluster ordered a message, after ingress
  transit and Raft replication. A regulatory event timestamp — an order's receipt, an execution — belongs
  to the application that saw the event, taken at its own edge and carried in its payload.
- **Slew the clock, never step it after boot** (chrony: `makestep` at startup only). Consensus time is the leader's
  clock read on every call, so a backward step of N holds the next `ClusterHeartbeat` back N, and every frame's
  `timestamp` goes back N with it. A backward step of more than 10 s on any member terminates that member
  ([`fault-tolerance.md`](../architecture/fault-tolerance.md) §1.7). The rest of the cluster elects and loses no frame, so no instance
  fences at the default queue-stall timeout (`ClusterClockStepTest`). Stepping every member's clock at once takes the
  whole cluster down.
- **Clock skew is the time daemon's to report.** Node apply lag reads the leader's clock against
  Prometheus's, so a gross offset shows there as a lag that is implausibly large or negative; anything
  finer comes from the host's own clock monitoring.

## Not provided

- **No clock-offset metric.** `/metrics` reports no member's offset from UTC or from its peers; that comes
  from the host's time daemon.
- **No authentication on `/metrics`.** It is meant to sit inside the members' network boundary
  ([Architecture](#architecture)).
- **No alerting rules.** Neither Prometheus alerts nor Grafana alert provisioning: dashboard only.
- **No service discovery.** `prometheus.yml`'s target list is maintained by hand; for a cluster whose
  membership changes, keep it in step with `SEQERON_HOSTS`.
- **No gateway fence counters.** Beyond `seqeron_app_recovery_stalled` and `seqeron_gateway_connections`, a
  gateway exports nothing of seqeron's: no fence counts. `seqeron_sequencer_gateway_promotion_total` shows that
  a promotion happened, not why; the gateway's log does. An application can export its own counters in
  the application range ([Counter type ids](#counter-type-ids)).
