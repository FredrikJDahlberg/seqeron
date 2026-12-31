# Benchmark results: three-member cluster on EC2

What a three-member seqeron cluster sustains on AWS, what limits it, and what the measurements leave open. Each member
derives its queues from the Raft log and records nothing but the log.

The newest results come first:

- **29 to 31 December 2026** (§2.7): code after release 0.20.0, on the member's own media driver and on Aeron's C
  driver, over UDP and over AF_XDP with [xdperon](https://github.com/FredrikJDahlberg/xdperon), and with other network
  settings on the hosts. On 31 December the top rates on the C driver were measured again, with a faster Java client.
- **23 December** (§2.6): release 0.20.0 on Aeron 1.54.4, on three launches, with the hosted C++ client and, on the
  second, the Java client.
- **11, 13 and 21 November** (§2.1–§2.5): Aeron 1.53.2, before the queue agent, which now publishes the live queues, and
  with the direct C++ client, since retired. "Later code" and "earlier code" in those sections are after and before one
  change, the removal of a per-cycle allocation (§2.2).

The sections keep their numbers, which other documents cite, so §2 starts with §2.7.

## 1. Summary

**The latest: media drivers and network settings** (§2.7), 100-byte messages from one Java client on the leader's host.
Latencies are p50 / p99. The C driver's top rates are those of the faster client of 31 December, the rest is of the
client before it:

| Media driver, network settings | 100k msg/s | 400k msg/s | Highest rate held |
| --- | --- | --- | --- |
| Aeron's C driver over AF_XDP, with xdperon | **27 / 38 µs** | **30 / 43 µs** | **2,023k**, **2,226k** and **2,448k msg/s**, in three ramps |
| Aeron's C driver over UDP, polling | 30 / 44 µs | 37 / 50 µs | 1,313k msg/s in three ramps of five; two ended lower |
| The member's own Java driver, polling | 31 / 44 µs | 37 / 50 µs | 728k msg/s in all five |
| The member's own Java driver, the hosts' defaults | 75 / 117 µs | 86 / 119 µs | 909k msg/s in all five |

The rates below, with 1.14M msg/s saturated, are those of the Java driver on the hosts' default network settings. They
are not a limit of seqeron on the C driver.

**Release 0.20.0**, 100-byte messages, one producer on the leader's machine. The *hosted C++ client* reaches the cluster
through its client host, a separate JVM. The *Java client* connects to the cluster from its own process, as the C# client
does, which was not measured.

| Question | Hosted C++ client | Java client | Evidence |
| --- | --- | --- | --- |
| What rate does one producer sustain? | **728k msg/s** held in all eight ramps that reached it, but two of ten ramps saturated below it, at 582k. 909k held in three of eight. | **728k msg/s** held in all five ramps. 909k held in three of five. | C++: ten ramps, two launches. Java: five ramps, one launch. |
| And 1.14M msg/s? | Saturated in all three ramps that tried it. | Saturated in all three. | As above. |
| What latency at 20k, 100k and 400k msg/s? p50 | 38–58, 81–87 and 95–100 µs | 39, 87 and 97 µs | Medians of five 30 s runs per launch. |
| p99 | 49–87, 117–119 and 131–133 µs | 53, 124 and 125 µs | As above. |
| p99.9 | **0.37–0.41, 0.47–0.54 and 0.71–0.98 ms** | **0.07, 0.14 and 0.15 ms** | As above. |

| Question | Result | Evidence |
| --- | --- | --- |
| How long is the service interrupted when the leader stops? | 4.07–4.13 s until the C++ client sees the next sequenced message. 1,848–2,702 messages it had offered were never sequenced; none was duplicated or reordered. | Five runs, one launch. |
| How long does a cold replay of 4,000,000 messages take? | 4.2 s on a member, or 7.2 s while the cluster takes more load. A gateway host on a fourth machine says it is serving after 1.0 s; its end-to-end time was not measured. | One run each. |
| Do the members agree? | Every order check passed, over up to 60 million messages. No message was lost in any saturation or latency run. | All latency and failover runs. |

**For sizing**, on the member's own driver and the hosts' default network settings. Plan for at most 728k msg/s of
100-byte messages from one client, and leave a margin. A C++ client that must take 582k msg/s or more should build up to
it over some seconds: starting at that rate failed twice in ten ramps. The log costs about 224 bytes of disk per
100-byte message, so a volume must sustain at least the message rate × 224 B/s: 163 MB/s at 728k msg/s, against 125 MB/s
for gp3 by default. A client that must not lose messages at a leader change has to resend them itself. On the C driver
over UDP, with polling, plan for at most about 900k msg/s
([`network-settings.md`](../records/plans/network-settings.md)); no such figure is set for AF_XDP yet.

**Against November.** The direct C++ client held 909k msg/s in all four ramps, with a p99.9 mostly of 0.13–0.23 ms. The
Java client's p99.9 is at that level, on the same release and launch as the hosted client's 0.4–1.0 ms. That points to
the hosted C++ client's path for the longer tail, not to the release or to Aeron. Neither client held 909k as reliably
as in November; the client, the release, Aeron and the launch all changed, so that is not attributed.

**November, earlier releases and the direct client**

| Question | Result | Evidence |
| --- | --- | --- |
| What rate does one producer sustain? | **909k msg/s** of 100-byte messages held in all four ramps that reached it. **1.14M msg/s saturated** in both ramps that tried it. The ceiling of that set-up lies between the two. | Six runs, one launch. |
| What latency, below that? | From 62k to 909k msg/s: p50 83–104 µs; p99 0.12–0.14 ms in every step but one (8.0 ms); p99.9 0.13–0.23 ms in 22 of 26 steps, and 0.8–22 ms in the other four, which are not traced. | Two ramps, one launch. |
| What does a log volume at gp3's default 125 MB/s cost? | The cluster holds 582k msg/s and saturates at 727k, where the log needs 163 MB/s and single writes take 37–44 ms. | Two ramps, one launch, earlier code (§2.2). |
| What do the kernel's default writeback timers cost? | In one of two ramps the 909k step sequenced 680k msg/s, with a 2.7 s tail. The cause is not established. | Two ramps, one launch, earlier code (§2.2). |
| How long does a cold replay of 4,000,000 messages take? | 5.3 s on a member, or 10.8 s while the cluster takes more load. A gateway host on a fourth machine is serving after 1.5–1.6 s; its end-to-end time was not measured. | One run each, earlier code (§2.3). |
| Does the disk stall commits at a moderate rate? | No interval of 10 ms or more without a commit in two 600 s runs at 49k msg/s. | Two runs, three members on one host. |
| How much later than the sequencer's queue does a queue derived from the log arrive? | At 20k, 100k and 400k msg/s: p50 0.5–1.2 µs, p99 1.4–10.7 µs, p99.9 8–17 µs, in 17 of 18 member runs; one follower's p99.9 was 880 µs. | Six runs, one launch (§2.5). |

## 2. Measurements

### Terms

| Term | Meaning |
| --- | --- |
| Ramp | A fresh three-member cluster, then a series of steps at rising offered rates, each 25% above the last: 50k, 62k, 78k, 98k, 122k, 153k, 191k, 238k, 298k, 373k, 466k, 582k, 727k, 909k and 1.14M msg/s. |
| Step | 10 s at one offered rate. The first 2 s are warm-up; latency is reported over the other 8 s. |
| Held, saturated | A step is held when its p99 is at most 10 ms, no message is lost and the leader does not change. Otherwise it saturates and the ramp stops. Held does not mean every percentile is low: a held step can have a p99.9 of 22 ms. |
| Latency | Open-loop: from the moment a message was due to be sent, at the offered rate, until the producer receives that message back on its queue, sequenced. A stall delays every message due during it, and the delay counts. |
| Declined | The leader's ingress refused an offer for back-pressure. The producer retries it at once, and its latency still runs from when it was due. |
| p50, p99, p99.9 | The latency below which 50%, 99% and 99.9% of a step's messages fall. |
| Launch | One set of EC2 instances. Placement and neighbours vary between launches more than between runs on one launch. |

### What one message goes through

The producer runs on the leader's host and submits each message over shared memory. The leader appends it to the
Raft log, and it is replicated over UDP to the two followers. Each member's archive writes the log through the page
cache to EBS, with no forced write. The message commits once the leader and one follower have written it. Every member
then sequences it and publishes it on its queue in shared memory, where the producer reads the leader's copy.
Measured latency therefore covers one network round trip, two page-cache writes and the sequencer, and a slow write on
the leader holds every commit. A slow write on one follower holds only that follower, since the other can complete the
majority.

### Environment

Of the November sessions. §2.6 and §2.7 say how theirs differ.

| Item | Setting |
| --- | --- |
| Members | 3 × c6in.8xlarge in one cluster placement group, one member per host (§2.4 excepted). |
| CPU | Intel Xeon Scalable (Ice Lake), up to 3.5 GHz all-core turbo, hyper-threading off: 16 cores per host. Interrupts on cores 0–1, the member on 2–11, the producer on 14–15. |
| Memory | 64 GiB per host. |
| Member process | One JVM: Aeron Cluster with its media driver and archive embedded, the sequencer and the replayer. About nine busy-spinning agent threads on ten pinned cores: the driver's conductor, sender and receiver, the archive's conductor, recorder and replayer, the consensus module, the sequencer and the replayer. G1, with the JVM's default sizing, 1 GB committed. |
| Shared memory | The driver's directory on tmpfs (`/dev/shm`). Each queue is an IPC stream with 16 MiB terms; the Raft log's terms are 64 MiB. |
| Disk | The archive and cluster directories on a 100 GB gp3 root volume, ext4, provisioned at 1,000 MB/s and 4,000 IOPS. The small-volume arm of §2.2 uses a second 100 GB gp3 at its defaults, 125 MB/s and 3,000 IOPS. |
| Kernel writeback | `vm.dirty_expire_centisecs=50` and `vm.dirty_writeback_centisecs=20`, so the kernel flushes a few MB at a time, unless a row says otherwise. Under these the members' dirty pages peaked at about 130 MB; under the kernel's defaults at 3.1–3.4 GB. |
| Network | 50 Gbps per host, one Availability Zone, 16 MiB socket buffers. At 909k msg/s the leader sends each follower about 204 MB/s (1.6 Gbps), computed from the log's size. |
| Producer | One C++ client submitting directly to the cluster, one message at a time, at the offered rate. |
| Gateway host | A fourth host, c6in.4xlarge (8 cores, 32 GiB), used only by the replay test of §2.3. |
| Software | Aeron 1.53.2. |
| Sampling | Each member's counters (commit position, the archive recorder's write times) every 10 ms, and the host's dirty and writeback pages every 100 ms. |
| Not recorded | CPU and network utilisation, and whether the producer or the cluster sets §2.1's ceiling between 909k and 1.14M msg/s. |

### 2.7 Media drivers and AF_XDP (29 to 31 December, after 0.20.0)

A member can run on a media driver of its own process ([`running-a-cluster.md`](../operations/running-a-cluster.md)).
Here that is Aeron's C driver 1.54.4, over UDP and over AF_XDP. AF_XDP bypasses most of the kernel's network path; the
transport for it is [xdperon](https://github.com/FredrikJDahlberg/xdperon), a separate project. "Polling" is no interrupt
delay on the network card, and busy polling of the sockets. AF_XDP ran with no interrupt delay and zero-copy.

**Latency**, 100-byte messages from the Java client on the leader's host. Medians of three 15 s runs:

| Rate | Driver | p50, µs | p99, µs | p99.9, µs |
| --- | --- | --- | --- | --- |
| 100k | Java, the hosts' defaults | 75 | 117 | 3,274 |
| | Java, polling | 31 | 44 | 60 |
| | C over UDP, polling | 30 | 44 | 911 |
| | C over AF_XDP | **27** | **38** | 75 |
| 400k | Java, the hosts' defaults | 86 | 119 | 1,580 |
| | Java, polling | 37 | 50 | 181 |
| | C over UDP, polling | 37 | 50 | 317 |
| | C over AF_XDP | **30** | **43** | 117 |

**Top rate**, 10 s a step. The Java driver's rows had steps of a quarter, on one launch, and the first client's on the C
driver steps of 5 %, on another. The faster client had a third launch, with steps of 5 %, and of 10 % from 1,520k msg/s:

| Driver | Client | Highest step held |
| --- | --- | --- |
| Java, the hosts' defaults | first | 909k msg/s in all five ramps |
| Java, polling | first | 728k msg/s in all five |
| C over UDP, polling | first | 1,251k msg/s in all five |
| | faster | 1,313k msg/s in three of five, 1,191k in one; one failed at its first step |
| C over AF_XDP | first | 1,313k msg/s in three of five, 1,379k in two |
| | faster | 2,023k, 2,226k and 2,448k msg/s in three ramps |

- **Over AF_XDP the first client was the limit**: it fell behind its schedule with hardly a send refused. On the launch
  of 31 December it again held no more than 1,313k msg/s, on the same hosts as the faster one.
- **AF_XDP holds 54 to 86 % more than UDP's best** with the faster client. At 1,313k msg/s its p50 / p99 were 44 / 60 µs
  against 70 / 85 µs over UDP, and at 2,023k, which every ramp held, 53 / 70 µs.

- **The network settings are most of the gain** in latency, on either driver. With them the Java driver's top rate is
  lower.
- **AF_XDP has the lowest p50 and p99** in every latency run, and its lead over UDP grows with the load: at 1,137k msg/s
  p50 / p99 were 44 / 65 µs against 76 / 98 µs with the first client.
- **p99.9 is not settled** with three runs a row. One AF_XDP run at 400k had 24 ms, in a stall that came with CPU time the
  hypervisor took.

[`network-settings.md`](../records/plans/network-settings.md) has the ranges, the method, the hosts and what was not
looked for. Compare these rows with each other and not with §2.1–§2.6: the code is later, and the hosts ran Amazon's own
`ena` driver 3.0.0 with an MTU of 1500.

### 2.6 Release 0.20.0 (23 December)

**Set-up.** As in *Environment*, with these differences. The code is tag `v0.20.0` with two later commits that change
only benchmark scripts and tools. Aeron is 1.54.4. The producer is the hosted C++ client, whose client host, a JVM
beside the member, places its messages on the cluster, or the Java client, `JavaHopBench`, on the same schedule. A
member has ten busy-spinning threads, pinned to cores 2–12; the client host spins on core 13, which is idle with the
Java client, and the producer runs on cores 14–15. All messages are 100 bytes. The first launch ran everything below but
the Java client; the second repeated the C++ client's saturation and latency runs and then ran the Java client's, on the
same machines.

**Saturation.** Per client and launch, three ramps from 50k msg/s with 10 s steps, and two from 582k with 20 s steps. The
first 20% of a step is warm-up. Latency is in µs, as the range over the steps that held.

| Offered, msg/s | C++: held | p50 | p99 | p99.9 | Java: held | p50 | p99 | p99.9 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 50k | 6 of 6 | 57–75 | 105–1,078 | 581–3,004 | 3 of 3 | 65–74 | 95–111 | 245–1,577 |
| 62k | 6 of 6 | 65–73 | 110–119 | 1,026–1,668 | 3 of 3 | 70–87 | 106–118 | 114–126 |
| 98k | 6 of 6 | 78–86 | 112–122 | 539–1,075 | 3 of 3 | 78–88 | 112–118 | 129–174 |
| 191k | 6 of 6 | 84–97 | 118–132 | 511–2,079 | 3 of 3 | 86–98 | 116–125 | 127–138 |
| 298k | 6 of 6 | 88–102 | 121–135 | 578–698 | 3 of 3 | 87–94 | 116–128 | 128–227 |
| 373k | 6 of 6 | 90–103 | 120–140 | 705–2,819 | 3 of 3 | 88–100 | 115–134 | 126–158 |
| 466k | 6 of 6 | 90–105 | 122–146 | 607–976 | 3 of 3 | 89–95 | 117–132 | 127–363 |
| 582k | 8 of 10 | 93–104 | 126–146 | 673–3,018 | 5 of 5 | 92–105 | 120–147 | 148–6,466 |
| 728k | 8 of 8 | 95–114 | 132–206 | 776–3,132 | 5 of 5 | 94–108 | 124–202 | 143–312 |
| 909k | 3 of 8 | 102–119 | 141–3,246 | 1,591–5,349 | 3 of 5 | 99–122 | 134–864 | 472–1,150 |
| 1.14M | 0 of 3 | — | — | — | 0 of 3 | — | — | — |

The steps at 78k, 122k, 153k and 238k all held. Each launch gave the C++ client the same picture: 582k held in four of
five ramps, 728k in four of four, and 909k in one of four and then two of four.

| Saturated at | C++: p99 | Java: p99 |
| --- | --- | --- |
| 582k | 66 and 138 ms | — |
| 909k | 31, 166, 182, 330 and 440 ms | 44 and 57 ms |
| 1.14M | 0.41, 0.42 and 2.4 s | 22 ms, 59 ms and 4.1 s |

**The start of a step.** Each step starts a new client process, and with the C++ client a new client host. In every
step examined at 582k and above the client falls behind its schedule in the first second and then catches up. A step
saturates when that takes longer than its warm-up. The C++ client falls 0.2–0.8 s behind; in the Java client's five
saturated steps the first quarter-second cost 0.07–0.14 s.

| Saturated step, second launch | Furthest behind | Rate while catching up | On schedule after |
| --- | --- | --- | --- |
| C++, 582k, 10 s | 0.36 s | 0.72M msg/s | 2.5 s |
| C++, 909k, 10 s | 0.42 s | 1.0–1.1M msg/s | 3.3 s |
| C++, 909k, 20 s | 0.45 s | 0.92–0.95M msg/s | not within the step |
| Java, 909k, 10 s | 0.10 s | 0.95–1.0M msg/s | 1.5 s, then about 4 ms behind |
| Java, 909k, 10 s | 0.11 s | 0.91–0.96M msg/s | 4 s |
| Java, 1.14M, 10 s | 0.07 s | 1.16–1.18M msg/s | 3.3 s |
| Java, 1.14M, 20 s | 0.11 s | 1.13–1.16M msg/s | 16 s |
| Java, 1.14M, 20 s | grew to the end | 0.94–0.97M msg/s | not within the step |

"Behind" is measured on the sequenced messages, sampled every 10 ms. In two of the Java steps the cluster then followed
1.14M msg/s to the end, so the rate itself is within its reach; the step saturated on its start.

**What limits a client that is behind.** Two limits show, and they differ by step.

- **The client host**, in two steps of the first launch: the 582k step that saturated and a 60 s step at 909k. They ran
  at 560–770k msg/s and, after the first second, with few refused publishes or none.
- **Refused publishes**, in the other steps examined. While behind, the client host was refused from tens of thousands
  to 1.5 million times a second, and far less once it had caught up. A publish is refused when 1,024 of the client's
  messages are not yet sequenced (`pendingCapacity`), or when the cluster's ingress takes no offer. The recordings do
  not tell the two apart.

The rate while catching up varies from one step to the next, with either client, and the cause is not established. The
slower start of the C++ client points to its host's JVM, which has not yet compiled its message path;
[`client-host-warm-up.md`](../records/plans/client-host-warm-up.md) has the evidence and a proposed fix.

**A larger `pendingCapacity`.** The third launch ran single 10 s steps with the limit at 1,024, 4,096 and 16,384 in turn,
each on a fresh cluster that started at the step's rate.

| Step | 1,024 (default) | 4,096 | 16,384 |
| --- | --- | --- | --- |
| C++, 582k: held | 5 of 8 | 8 of 8 | 6 of 8 |
| p99 of the steps that saturated | 44, 63 and 284 ms | — | 25 and 115 ms |
| C++, 909k: held | 0 of 8 | 0 of 8 | 0 of 8 |
| median p99 | 431 ms | 575 ms | 594 ms |
| Java, 1.14M: held | 0 of 5 | 0 of 5 | 0 of 5 |
| median p99 | 1.2 s | 1.6 s | 0.96 s |

The limit does not decide whether a step holds. Both 582k steps that saturated at 16,384 had about 14,000 refused
publishes, among the fewest of the 24, while steps that held had up to 570,000. The 8 of 8 at 4,096 is not significant
against 5 of 8 (Fisher's exact test, one-sided p = 0.1), and 16,384 does not repeat it. The default stays at 1,024.

**One or two cores for the client host.** To test whether the single core caused the slow start, single steps were run
on fresh clusters with the host on core 13, and with it on cores 12–13 and the member on 2–11. This ran on the first
launch.

| Step | Client host | Held | p99 of each run |
| --- | --- | --- | --- |
| 582k, 10 s | one core | 3 of 3 | 0.21, 0.57, 0.77 ms |
| 582k, 10 s | two cores | 2 of 3 | 2.6, 4.1, 31 ms |
| 909k, 60 s, the first 12 s dropped | one core | 2 of 2 | 0.20, 5.0 ms |
| 909k, 60 s, the first 12 s dropped | two cores | 0 of 2 | 44 ms, 13.6 s |

A second core did not help. The member also had one core fewer in those runs, so they do not show that it hurts. With
one core and a long warm-up 909k held twice for 48 s, so the rate can be reached; the ramps show it cannot be relied on.

**Latency.** Five 30 s runs at each rate, on a fresh cluster per rate, the first 6 s of each run dropped. The table has
the median of the five runs and their range.

| Rate | Client, launch | p50, µs | p99, µs | p99.9, ms | Worst message, ms |
| --- | --- | --- | --- | --- | --- |
| 20k | C++, first | 58 (56–59) | 87 (85–91) | 0.41 (0.36–2.60) | 9.0 |
| | C++, second | 38 (38–39) | 49 (49–51) | 0.37 (0.27–0.68) | 5.8 |
| | Java, second | 39 (37–40) | 53 (46–54) | **0.07** (0.05–0.08) | 2.8 |
| 100k | C++, first | 81 (76–83) | 117 (115–117) | 0.54 (0.42–0.60) | 5.1 |
| | C++, second | 87 (87–88) | 119 (118–120) | 0.47 (0.44–0.62) | 3.3 |
| | Java, second | 87 (85–87) | 124 (121–127) | **0.14** (0.13–2.63) | 19.1 |
| 400k | C++, first | 95 (92–95) | 131 (130–134) | 0.98 (0.85–2.81) | 5.8 |
| | C++, second | 100 (98–100) | 133 (133–138) | 0.71 (0.63–0.93) | 3.1 |
| | Java, second | 97 (92–98) | 125 (120–128) | **0.15** (0.13–0.16) | 3.0 |

- **Up to p99 the two clients are within 8 µs of each other** on the same machines. The client host costs most messages
  next to nothing.
- **At p99.9 the C++ client is three to six times slower.** At 20k and 400k every Java run is below every C++ run, at
  100k four of five are. The cause is not established. The client host's own JVM pauses, on the first launch, add up to
  about 0.2 ms a second, against 1.7–3.6 ms a second of messages slower than 200 µs, so they explain a small part.
- **One Java run at 100k** had a p99.9 of 2.6 ms and the worst message of all, 19 ms. It is not traced.
- **The launches differ at 20k only**, by 20 µs at p50. That is not explained.

**Failover.** The client and its host ran on the fourth machine and offered messages as fast as they were taken. Five
seconds in, the leader was paused for 4.5 s, long enough to be deposed. The outage is the longest time between two
sequenced messages, as the client sees it: 4.07, 4.10, 4.11, 4.13 and 4.13 s. Each run offered 8.9–10.0 million
messages.

**Cold replay.** The method of §2.3 with 100-byte messages, which left 896 MB of log. The November run used 193 bytes
and 1,152 MB, so compare the rates, not the times.

| Reader | Quiet | Under load |
| --- | --- | --- |
| A new subscriber on member 1 | 4.2 s (215 MB/s) | 7.2 s (124 MB/s) |
| A gateway host on a fourth machine: time until it says it serves | 1.0 s | 1.0 s |
| A new subscriber on that gateway host, once it held every message | 1.0 s | 1.0 s |

As in §2.3 the gateway host serves before it has copied the history, so the subscriber was started again until it
received all 4 million: once more when quiet, twice more under load. The rate the script prints for the gateway host
leaves that time out and is not used here.

### 2.5 The shadow queue's lag (21 November, before the queue agent)

**Method.** `ec2-tests.md` Test 7. The members ran with `sequencer.shadowQueues=true`, so `ShadowQueueAgent` published
each queue a second time from the committed log, beside the sequencer's. On every member `ClusterProbe shadow` read
both on one thread and reported each frame's arrival on the shadow less its arrival on the queue, matched by
`clusterSeqNo`. One cluster served every rate, lowest first: a 10 s warm-up at 20k msg/s, not reported here, then two
30 s runs at each of 20k, 100k and 400k msg/s of 100-byte messages from the producer on the leader's host. The members
ran pinned to cores 2–12, a core wider than in §2.1 for the shadow's thread, each probe on core 13, every agent
busy-spinning. The hosts were a new launch in another Availability Zone. Member 2 led throughout.

| Rate, run | p50 | p99, followers | p99, leader | p99.9 | p99.99 | Producer's loop p50 |
| --- | --- | --- | --- | --- | --- | --- |
| 20k, 1 | 0.54–0.63 µs | 2.0–2.5 µs | 5.1 µs | 12–14 µs; member 1, **880 µs** | 0.24–2.8 ms | 51 µs |
| 20k, 2 | 0.54–0.60 µs | 1.4–1.6 µs | 4.9 µs | 8.4–10.4 µs | 73–108 µs | 52 µs |
| 100k, 1 | 0.50–0.67 µs | 1.7–2.0 µs | 8.0 µs | 11.4–16.3 µs | 124–524 µs | 94 µs |
| 100k, 2 | 0.56–0.69 µs | 1.9–2.4 µs | 8.0 µs | 14.5–16.6 µs | 0.12–1.6 ms | 92 µs |
| 400k, 1 | 0.64–1.23 µs | 3.1–3.2 µs | 10.7 µs | 13.5–16.9 µs | 91–109 µs | 101 µs |
| 400k, 2 | 0.61–1.12 µs | 2.8–2.9 µs | 8.0 µs | 13.4–14.5 µs | 81–103 µs | 99 µs |

Every frame arrived on both streams in every run. The producer kept up at every rate: 54 offers were declined, all in
the first run at 400k. The leader's p99 is 2–5 times a follower's: its shadow publishes at commit, while its sequencer
publishes as it applies the entry. Every run had a maximum of 3–9 ms, and five of the six a minimum of −1 to −6 ms,
where the sequencer's queue arrived that much after the shadow's: stalls that hold either stream, not the shadow's
lag.

**Against the rule.** Test 7's rule is p50 5 µs, p99 25 µs and p99.9 250 µs on both roles at every rate. 17 of the 18
member runs are within it. The exception, follower 1's p99.9 in the first run at 20k, is not traced: the host's steal
time did not move during the run, and its JVM's longest safepoint was 0.12 ms. The same follower's p99.9 was 8.4 µs in
the second run. It is taken as a pass: the queue agent's lag does not need the plan's fast path.

### 2.1 Saturation (13 November, later code)

**Method.** 100-byte messages. Two ramps from 50k msg/s, two that start at 466k and two single steps at 909k, each on
a freshly started cluster.

| Start | Highest step held | Saturated at | p99 at 909k |
| --- | --- | --- | --- |
| 50k | 909k, in both ramps | — (the ramp ended at 909k) | 0.14 ms |
| 466k | 909k, in both ramps | 1.14M, in both: p50 of 0.84 and 1.32 s | 1.5 and 3.6 ms |
| 909k | — | 909k, in both: p50 of 116 and 551 µs, p99 of 165 and 287 ms | 165 and 287 ms |

At 1.14M msg/s the median itself passes 0.8 s: the offered rate exceeds what the cluster sequences, and the backlog
grows for the whole step. A cluster that starts cold at 909k falls behind at the start of the step while most of its
messages still take well under a millisecond; its p99 of 165 and 287 ms is that early backlog, and what builds it is not
traced. A ramp reaches 909k without one.

**The ramps from 50k, step by step**, latency in µs:

| Offered, msg/s | Ramp 1: p50 | p99 | p99.9 | Ramp 2: p50 | p99 | p99.9 |
| --- | --- | --- | --- | --- | --- | --- |
| 50k | 81 | 125 | 5,174 | 79 | 126 | 2,047 |
| 62k | 83 | 119 | 132 | 87 | 125 | 133 |
| 78k | 87 | 122 | 133 | 90 | 124 | 135 |
| 98k | 88 | 130 | 228 | 92 | 126 | 138 |
| 122k | 94 | 133 | 3,298 | 93 | 128 | 140 |
| 153k | 93 | 130 | 190 | 94 | 128 | 141 |
| 191k | 96 | 129 | 150 | 95 | 128 | 139 |
| 238k | 96 | 129 | 150 | 99 | 130 | 143 |
| 298k | 96 | 128 | 141 | 97 | 129 | 142 |
| 373k | 96 | 128 | 164 | 99 | 131 | 145 |
| 466k | 96 | 130 | 143 | 100 | 132 | 144 |
| 582k | 97 | 8,025 | 21,742 | 101 | 134 | 170 |
| 727k | 102 | 142 | 1,375 | 100 | 133 | 233 |
| 909k | 101 | 139 | 226 | 104 | 140 | 816 |

The first step of each ramp runs on a cluster started seconds before, and its p99.9 of 2.0–5.2 ms is left out of the
summary's ranges. The 582k step of ramp 1 held by the rule above, with a p99 of 8.0 ms, while 10% of its offers were
declined.

**Garbage collection.** A leader allocates about 3 MB/s, so young-generation pauses are rare. From a member's start to
the end of its ramp, about four minutes, the leader took three, of 2.1–3.3 ms, and each follower one. A pause on the leader holds every
message in flight; one on a follower is covered by the other follower.

### 2.2 The log's volume and the kernel's writeback (13 November, earlier code)

**Method.** The ramp of §2.1 from 50k msg/s, twice per configuration, on a separate launch earlier the same day. Its
ramps stopped at 909k by configuration and tried no higher rate. That code allocated 40–98 MB/s per member, whatever
the rate, from one object built on each duty cycle, so a young-generation pause came every 6–9 s: about 2 ms below
150k msg/s, 0.8 ms above. The baseline
row is that code on the set-up of §2.1, and the other two rows change one thing each against it. Its tails are
therefore higher than §2.1's.

| Configuration | Highest step held | p99, from the second step | p99.9, from the second step | Leader's longest disk write | Dirty pages, peak |
| --- | --- | --- | --- | --- | --- |
| Baseline | 909k in both ramps | 0.10–0.23 ms | 0.12–0.74 ms; 1.8 ms once | 2.3–3.0 ms | 130 MB |
| Kernel's default writeback | 909k, and 727k | 0.10–0.14 ms to 727k; 5.2 ms and 2.7 s at 909k | 0.12–0.16 ms to 466k; 0.15–12 ms above, bar the saturated step | 1.4–2.2 ms | 3.1–3.4 GB |
| Log on gp3 at 125 MB/s | 582k in both ramps | 0.12–0.14 ms to 582k; 22 and 28 ms at 727k | 0.13–0.37 ms to 582k, with 2.6 and 3.7 ms once each; 35 and 42 ms at 727k | 37–44 ms | 240–320 MB |

**The small volume.** At 727k msg/s the log is written at about 163 MB/s, above what a 125 MB/s volume sustains.
Single writes of 37–44 ms held the leader's commit position for up to 44 ms, and both ramps saturated there. At 582k
the log needs about 130 MB/s, and both ramps held. The volume's IOPS limit changed too, from 4,000 to 3,000; that the
ramps saturated where the write rate crossed 125 MB/s points to throughput.

**The default writeback.** In ramp 2 the 909k step sequenced only 680k msg/s of the 909k offered, so its latency grew to
2.7 s and the ramp saturated. In ramp 1 the same step held. During the failure the commit position kept moving, the
leader's longest write was 2.2 ms and no flush coincided with it. The 12 ms p99.9 at 582k in ramp 1 had no slow write on
the leader either. The samples taken do not explain either result; per-CPU time would show whether the kernel's flusher
threads took the member's cores.

### 2.3 Cold replay (13 November, earlier code)

**Method.** 4,000,000 messages of 193 bytes were submitted, which left each member's archive holding 1,152 MB of log.
Before each phase every member's page cache was dropped, so the replay reads from EBS. "Under load" means another
16,000,000 messages were submitted, as fast as ingress took them, while the replay ran. Each time includes the reading
process's JVM start.

| Reader | Quiet | Under load |
| --- | --- | --- |
| A new subscriber on member 1, served by that member's replayer over shared memory, which derives the queue from the log | 5.3 s (216 MB/s) | 10.8 s (107 MB/s) |
| A gateway host on a fourth machine: time until it serves replays | 1.6 s | 1.5 s |
| A new subscriber on that gateway host, after it serves | 1.5 s | 2.1 s |

A gateway host copies a member's log over UDP, derives the queues itself and records them on its own disk; its
subscribers replay from that recording. It reports that it is serving once its recording exists, before the copy
has finished. A subscriber that starts then catches up to the recording's end as it stood, so in all four phases the
first subscriber stopped at 2.6–3.5 million messages, and the test started a second, which received all 4 million. The
table gives the second subscriber's time. Its total from the host's start is therefore longer than 1.5 + 1.5 s and was
not measured. The gateway host's page cache was not dropped, and its subscriber reads a recording just written.

### 2.4 Stalls at a moderate rate (11 November, earlier code)

**Method.** One c6in.8xlarge ran all three members, unpinned, each with its log on its own gp3 volume, under the
kernel's default writeback. A producer sent 18-byte messages at 49k msg/s for 600 s, and each member's commit position
was read every 3 ms. Two runs, on one launch. The three members shared one kernel, so their flushes coincided, which
makes this a harder case than one member per host.

| Run | Intervals of 10 ms or more without a commit, any member | Longest interval | Longest disk write, any member | Leader's longest disk write | Log growth | Dirty pages, peak |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 0 | 7 ms | 3.4 ms | 0.6 ms | 3.7 GB | 619 MB |
| 2 | 0 | 9 ms | 9.0 ms | 1.4 ms | 3.7 GB | 615 MB |

Each run had 67–79 intervals of 5–9 ms without a commit; the 3 ms sampling resolves no finer. At 18 bytes a message
costs about 126 bytes of log (3.7 GB over 29.4 million messages), so these runs wrote about 6 MB/s: they show the
writeback's bursts at a low write rate, not at the rates of §2.1.

## 3. What this does not show

- **A second launch, for all but the C++ client's rate and latency on 0.20.0.** Each table of §2.7 is from one launch.
  The Java client, failover and replay on 0.20.0 were measured on one launch. §2.1's 909k held on one launch and §2.2's
  on another, but with different code; November's 1.14M ceiling and every tail figure of it were measured once.
- **Many producers.** A sequencer exists to merge many, and every run had one. Any of the top rates may be the producer's
  and not the cluster's, as the first ones over AF_XDP were (§2.7).
- **What limits a cluster on the C driver**, at about 1,313k msg/s over UDP, where the driver's sender thread is
  suspected, and 2,023k to 2,448k over AF_XDP.
- **Latency below 20k msg/s, the C# client and forced writes.** None was measured on 0.20.0.
- **Where the hosted C++ client's p99.9 comes from.** §2.6 places it in that client's path: the C++ stub, the two
  shared-memory streams or the client host. It does not tell them apart.
- **Which of its two causes refuses a publish** while a client is behind, and why the rate at which it catches up varies.
- **Other payloads at high rates.** The ramps use 100 bytes. The log's size per message, and so the volume a rate needs,
  grows with the payload.
- **Other failovers.** §2.6 pauses the leader. A killed process, a lost machine and a network partition were not
  measured, nor was a client on the leader's own machine.
- **The disk and queue results on 0.20.0.** §2.2, §2.4 and §2.5 predate the queue agent and Aeron 1.54.4.
- **The volume and writeback results on the later code.** §2.2 ran before the allocation was removed. Its comparison
  is valid within the launch; its absolute tails are higher than the later code's.
- **Bare metal.** A virtualised host has worse tails, so the p99.9 figures are an upper bound for the same CPU. The p50
  should carry.
- **Six untraced results.** The p99.9 of 21.7 ms (with a p99 of 8.0 ms) at 582k and 3.3 ms at 122k in §2.1's ramp 1; the
  p99 of 1.5–3.6 ms at 909k after a start at 466k, against 0.14 ms after the full ramp; the backlog of a cluster that
  starts at 909k; and in §2.2 under default writeback, the 909k step that sequenced 680k and the 12 ms p99.9 at 582k.
- **The shadow's lag under other conditions.** §2.5 ran on one launch, with the sequencer still publishing its own
  queues, and without a slow subscriber on either stream.
- **Raw data.** The result files and logs are not in the repository.

## 4. Reproducing

§2.7 is `hop-matrix.sh` and `hop-knee.sh` with `HOP_MODES=java`, on a driver that `node.sh` starts
(`MULTIHOST_MEDIA_DRIVER`). The scripts that set up those hosts and took the drivers in turn are not in the repository.

The scripts are in `seqeron-service/src/test/scripts/multihost`. `disk-session.sh` runs §2.2 and §2.3 in one launch.
§2.1 is `hop-knee.sh` with `KNEE_SECONDS=10`, `KNEE_PAYLOADS=100`, `HOP_MODES=direct`, `MULTIHOST_IDLE=busyspin`,
`MULTIHOST_MEMBER_CPUS=2-11` and `MULTIHOST_BENCH_CPUS=14-15`: from `KNEE_START=50000` with the default `KNEE_MAX`, and
from 465656 and 909483 with `KNEE_MAX=5000000`. The cold replay is `replay-remote.sh` with `REPLAY_PRELOAD=4000000` and `REPLAY_COLD=1`, and
`REPLAY_LOAD_DURING=1` for load; its frames were 193 bytes then, and are 100 now. §2.5 is `shadow-lag.sh`, since retired, with `MULTIHOST_IDLE=busyspin`,
`MULTIHOST_MEMBER_CPUS=2-12`, `MULTIHOST_PROBE_CPUS=13` and `MULTIHOST_BENCH_CPUS=14-15`.

§2.6 sets `MULTIHOST_IDLE=busyspin`, `MULTIHOST_MEMBER_CPUS=2-12`, `MULTIHOST_HOST_CPUS=13` and
`MULTIHOST_BENCH_CPUS=14-15`, and `HOP_MODES=hosted-spin` for the first two scripts:

- Saturation: `hop-knee.sh` with `KNEE_PAYLOADS=100` and `KNEE_MAX=5000000`; `KNEE_START=50000`, `KNEE_SECONDS=10` and
  `KNEE_RUNS=3`, then `KNEE_START=582070`, `KNEE_SECONDS=20` and `KNEE_RUNS=2`. The single steps set `KNEE_START` and
  `KNEE_MAX` to the same rate.
- Latency: `hop-matrix.sh` with `HOP_RATES="20000 100000 400000"`, `HOP_REPEATS=5`, `HOP_SECONDS=30` and
  `HOP_PAYLOADS=100`.
- `pendingCapacity`: single steps with `KNEE_SECONDS=10`, `KNEE_RUNS=8` (5 for Java) and `HOP_MODES="hosted-spin@1024
  hosted-spin@4096 hosted-spin@16384"`, or `java@…`. The number after `@` is the limit.
- The Java client: the same two scripts with `HOP_MODES=java`. It runs `JavaHopBench`.
- Failover: `hop-gate-edge.sh` with `HOP_EDGE_ARMS=hosted`, `MULTIHOST_HOST_CPUS=2-5` and `MULTIHOST_BENCH_CPUS=6-7`.
- Cold replay: `replay-remote.sh` with `REPLAY_PRELOAD=4000000` and `REPLAY_COLD=1`, without and with
  `REPLAY_LOAD_DURING=1`.
