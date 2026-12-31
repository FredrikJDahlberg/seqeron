# Network settings for lower latency (measured; for loads below the top rate)

On 29 December 2026 two host settings were tried on EC2: first with a UDP ping, then on a three-member cluster (§3), and
again with the network card's interrupts kept off the members' cores (§4). In that last run p50 at 100k msg/s fell from
93 to 39 µs and p99 from 125 to 51 µs, and no cluster was slow throughout. The highest rate held was lower: 728k msg/s
in four ramps of five, against 909k in all five with the defaults.

**So they suit a cluster on hosts of this size whose peak stays well below 728k msg/s**, with the interrupts pinned.
Above that, keep the defaults. Hosts with few cores are not measured.

Two later sessions put the members on Aeron's C driver with the same settings (§5). It held 1,137k msg/s in every ramp,
with p50 at 100k msg/s at 30 µs. **So the lower top rate belongs to the Java driver. On the C driver over UDP the
settings suit loads to about 900k msg/s**, as 1,137k is near its limit. AF_XDP under the C driver has a lower p50, by
3 µs at 100k msg/s and by 32 µs at 1,137k.

On 30 December smaller steps told the top rates of the two apart (§5): 1,251k msg/s over UDP, and 1,313k to 1,379k over
AF_XDP. **Over AF_XDP that was the limit of the benchmark's client, not of the cluster.** With a faster client on
31 December (§5) the cluster held **2,023k to 2,448k msg/s over AF_XDP, and at most 1,313k over UDP**.

## 1. The settings

```bash
sudo ethtool -C ens5 adaptive-rx off rx-usecs 0 tx-usecs 0    # 1: no interrupt delay
sudo sysctl -w net.core.busy_read=50                          # 2: busy polling
```

1. **Interrupt delay.** The network card holds back its interrupts to handle several packets at once. On these hosts it
   adapted the receive delay to the load and waited up to 64 µs to report what it had sent. At a sequencer's rates that
   wait is a large part of a round trip.
2. **Busy polling.** A thread that reads an empty socket has the driver look for packets at once, instead of waiting for
   the interrupt. It suits threads that spin on their sockets anyway, as a member's do with `busyspin`.

Both are lost at a reboot. The second applies only to sockets opened after it is set, so set it before the member
starts.

## 2. The ping test

`xdperon-ping`, a round-trip test outside this repository: one thread on each of two hosts, reading and writing a
non-blocking UDP socket in a loop, with 100-byte payloads. Latency runs from when a message was due to be sent, as in
[`ec2-results.md`](../../performance/ec2-results.md). Each figure is the median of five 10 s runs, or three where
marked, with the configurations interleaved. No message was lost.

| Rate | Settings | p50, µs | p99, µs | p99.9, µs |
| --- | --- | --- | --- | --- |
| 20k msg/s | The hosts' defaults | 65 | 113 | 122 |
| | No interrupt delay | 35 | 44 | 59 |
| | The same, and busy polling set on the socket | 25 | 37 | 49 |
| 100k msg/s | The hosts' defaults | 81 | 121 | 133 |
| | No interrupt delay | 36 | 57 | 73 |
| | The same, and busy polling set on the socket | 25 | 42 | 58 |
| | No interrupt delay, and `net.core.busy_read=50` (three runs) | 24 | 36 | 55 |

The runs of one configuration were within 4 µs of each other at p50, far less than the differences between them.
Where busy polling was set on the socket, the interface's `napi_defer_hard_irqs` was also 2 and its `gro_flush_timeout`
200000. The last row, without them, did as well, so they are not proposed.

**Hosts.** Two c6in.8xlarge in one cluster placement group in us-east-1b, hyper-threading off, Ubuntu 24.04 with kernel
7.0.0-1021-aws and its own `ena` driver. The interface had one queue and an MTU of 1500; the test's thread and the
interface's interrupts were on different cores. One launch.

## 3. The cluster

`network-settings.sh`, with the Java client on the leader's host and 100-byte messages: three c6in.8xlarge members and
the driver host on the image of [`ec2-tests.md`](../../performance/ec2-tests.md) §4, one launch, 16 queues on each
interface. *No delay* is setting 1, *polling* is both settings with `net.core.busy_poll` also at 50.

**Latency**: three rounds of the settings in turn, a fresh cluster for each setting and rate, two 20 s runs on each.
Medians of the six runs, with their range. No message was lost, and the members' queues agreed after every run.

| Rate | Settings | p50, µs | p99, µs | p99.9, µs |
| --- | --- | --- | --- | --- |
| 20k msg/s | Defaults | 41 (37–47) | 67 (53–75) | 86 (79–93) |
| | No delay | 39 (37–41) | 53 (51–55) | 66 (58–417) |
| | Polling | 33 (32–34) | 47 (44–49) | 57 (51–1548) |
| 100k msg/s | Defaults | 82 (79–93) | 116 (114–127) | 133 (125–151) |
| | No delay | 43 (38–47) | 60 (55–65) | 76 (67–569) |
| | Polling | 32 (31–35) | 44 (43–48) | 58 (53–60) |
| 400k msg/s | Defaults | 92 (91–95) | 126 (122–132) | 159 (139–184) |
| | No delay | 48 (48–715) | 72 (65–1647) | 960 (164–8657) |
| | Polling | 41 (37–45) | 60 (52–80) | 208 (115–2081) |

**Top rate**: five ramps each, in turn, 10 s a step, from 582k msg/s by a quarter up to 1,137k. The highest rate before
the first step whose p99 passed 10 ms:

| Settings | Ramp 1 | 2 | 3 | 4 | 5 |
| --- | --- | --- | --- | --- | --- |
| Defaults | 909k | 909k | 1,137k (the last tried) | 909k | 909k |
| Polling | 728k | 728k | 728k | below 582k | 728k |

What this shows:

- **p50 and p99 are lower with polling at all three rates**, in every run.
- **p99.9 is not reliably lower.** At 400k msg/s its median is higher than with the defaults, and at 20k one run of six
  had 1.5 ms.
- **Some clusters were slow throughout.** Without delay, both runs on one cluster of three at 400k msg/s had a p50 of
  0.7 ms. With polling, one ramp of five had a p50 of 0.6–0.7 ms at 582k and 728k. A setting that does this cannot be
  adopted, whatever its median.

**Interrupts ran on the members' cores.** The image's `irqaffinity=0-1` should keep them on CPUs 0–1, but Ubuntu's
`irqbalance` service was running and had moved them: after the session each host's 16 queues were spread over nearly all
CPUs, among them 2–12, where the member's threads spin. An interrupt there stops the thread it lands on, more often
without the delay, and which thread that is changes as `irqbalance` moves them. §4 repeats the
comparison without that.

**Limits.** One launch, one client, one payload. The interface's delay under *defaults* adapted to the load from a start
of 20 µs in the first round and from 0 in the later ones, as the script did not yet restore that start; the defaults'
p50 at 100k msg/s was 93 µs in the first round and 79–84 µs after it.

## 4. The cluster, with interrupts pinned

A second launch of the same kind. `NET_IRQ_CPUS="0 1"` stopped `irqbalance` on the members and shared the interface's 16
interrupts between CPUs 0 and 1. The counts in `/proc/interrupts` confirm it: the other CPUs took at most a few in any
run. *Polling* is no delay with busy polling, as in §3; *short* is a fixed delay of 10 µs with busy polling.

**Latency**, six runs a row on three clusters each, medians with their range:

| Rate | Settings | p50, µs | p99, µs | p99.9, µs |
| --- | --- | --- | --- | --- |
| 20k msg/s | Defaults | 43 (42–45) | 65 (56–71) | 89 (71–195) |
| | Polling | 35 (33–44) | 48 (44–61) | 59 (53–110) |
| 100k msg/s | Defaults | 93 (91–96) | 125 (122–129) | 137 (132–147) |
| | Polling | 39 (36–44) | 51 (50–57) | 73 (60–105) |
| 400k msg/s | Defaults | 94 (93–95) | 123 (122–127) | 206 (141–564) |
| | Polling | 47 (46–49) | 61 (60–62) | 285 (153–23,874) |

**Top rate**, the highest rate held in each of five ramps:

| Settings | Ramp 1 | 2 | 3 | 4 | 5 |
| --- | --- | --- | --- | --- | --- |
| Defaults | 909k | 909k | 909k | 909k | 909k |
| Polling | 909k | 728k | 728k | 728k | 728k |
| Short | 909k | 728k | 728k | 728k | 728k |

- **No cluster was slow throughout**, of nine latency clusters and ten ramps with polling. That fits interrupts on the
  members' cores as the reason in §3, though it is one launch against another.
- **The top rate is still lower**, so those interrupts were not the reason for that, and a short delay does not help.
  Both losing settings poll; no delay without polling was not ramped, so polling is suspected, not shown.
- **p99.9 at 400k msg/s is no better**, and one run of six had 24 ms, likely the host's doing (§5).

**Packets.** One more ramp with the defaults, with the leader's packets counted each second and samples of 5,000 taken
with `tcpdump`. A 100-byte message is a 224-byte frame, so a 1,408-byte datagram holds six:

| Rate | Sent by the leader | Average size | Messages per log datagram |
| --- | --- | --- | --- |
| 25k msg/s | 98k packets/s | 188 B | 1.0 |
| 100k msg/s | 309k packets/s | 227 B | 1.0 |
| 200k msg/s | 501k packets/s | 265 B | 1.2 |
| 400k msg/s | 522k packets/s | 430 B | 2.3 |
| 800k msg/s | 511k packets/s | 787 B | 4.6; 58% held six |

The packets include both followers' copies of the log and the consensus module's small messages. They level off at about
0.5 million a second from 200k msg/s, and above that the datagrams fill instead. That suggests the driver's sender
thread can send no more packets than that; its CPU time was not measured.

## 5. The media drivers

The settings again, and members on a driver of its own process (`sequencer.externalDriver`), Aeron's C driver 1.54.4.
The interrupts were on CPUs 0 and 1 throughout.

| | Driver | Driver threads | Interface |
| --- | --- | --- | --- |
| Java | the member's own | 3 | the hosts' defaults, 16 queues |
| Java, polling | the member's own | 3 | no delay, busy polling, 16 queues |
| C, polling | C | 3 | no delay, busy polling, 16 queues |
| C, AF_XDP | C with the xdperon transport, zero-copy | 2, the most the transport allows | no delay, 1 queue |

**Latency**, 100-byte messages from the Java client on the leader's host, three 15 s runs a row, each on a cluster of
its own, the drivers in turn. Medians with their range:

| Rate | Driver | p50, µs | p99, µs | p99.9, µs |
| --- | --- | --- | --- | --- |
| 100k msg/s | Java | 75 (74–76) | 117 (117–1,007) | 3,274 (1,907–7,859) |
| | Java, polling | 31 (30–32) | 44 (43–44) | 60 (52–2,406) |
| | C, polling | 30 (30–32) | 44 (42–45) | 911 (87–1,281) |
| | C, AF_XDP | 27 (26–27) | 38 (38–38) | 75 (49–77) |
| 400k msg/s | Java | 86 (84–88) | 119 (117–120) | 1,580 (159–25,588) |
| | Java, polling | 37 (35–47) | 50 (49–65) | 181 (175–814) |
| | C, polling | 37 (36–39) | 50 (50–51) | 317 (230–692) |
| | C, AF_XDP | 30 (30–30) | 43 (43–44) | 117 (87–24,304) |

**Top rate**, in a session of its own: five ramps each, 10 s a step, from 466k msg/s by a
quarter. All five ramps of a driver ended at the same step. Medians of p50 / p99 in µs:

| Rate | Java | Java, polling | C, polling | C, AF_XDP |
| --- | --- | --- | --- | --- |
| 466k msg/s | 92 / 123 | 40 / 54 | 42 / 55 | 32 / 46 |
| 582k msg/s | 92 / 122 | 40 / 54 | 43 / 56 | 33 / 46 |
| 728k msg/s | 93 / 126 | 42 / 57 | 47 / 61 | 34 / 48 |
| 909k msg/s | 100 / 135 | not held | 56 / 72 | 37 / 52 |
| 1,137k msg/s | not held | | 76 / 98 | 44 / 65 |
| 1,421k msg/s | | | not held | not held |

The single ramp of each in the latency session agrees, but for the Java driver with polling: a stall ended that at 728k.

No message was lost in the latency runs and the members' queues agreed after each of them.

- **The settings are most of the gain** in latency, on either driver.
- **The C driver over UDP is no faster than the Java driver** at rates both hold, with the same settings, but it holds
  1,137k msg/s where the Java driver holds 728k with them and 909k without.
- **1,137k msg/s is near its limit**: p50 there was 59–85 µs in four ramps and 322 µs in one. At 909k it was 49–64 µs.
- **AF_XDP has the lowest p50 and p99** in every latency run, and its lead grows with the load. In these steps it does
  not hold more, but was steadier: at 1,137k msg/s its p50 was 41–51 µs.
- **p99.9 is not settled** with three runs a row.
- **Stalls of about 25 ms** hit one Java run and one AF_XDP run, and one run of §4. They came with CPU time that the
  hypervisor took, the *steal* that `node.sh sample` records around each latency run.
  In each of those two sessions one host lost 30–40 ms at a time, again and again and nearly always on the same CPU, one
  of the member's. The leader was on that host in all three latency runs with a stall. Other such runs had none, which
  fits if it matters which thread is on that CPU. Whether a neighbour or the host itself took the time cannot be seen
  from the instance. No JVM pause on the leader was longer than 4 ms, and AWS counted no exceeded allowance.
- **Such a host can be found before a session.** Before the ramps, every CPU of the members was kept busy for three
  minutes with nothing of seqeron running. One host lost 110 ms on one CPU, the others none, and was replaced. In the
  ramps no leader's host lost 20 ms or more in a step, and no message took over 5.1 ms at a rate that was held.

**Top rate, in steps of 5 %**, 30 December 2026, on a launch of its own: the C driver over UDP with polling, and over
AF_XDP, in turn. Five ramps each, 10 s a step, with one step at 466k msg/s to warm up and then from 1,080k:

| Driver | Held, ramp by ramp | Not held |
| --- | --- | --- |
| C, polling | 1,251k in all five | 1,313k |
| C, AF_XDP | 1,313k, 1,313k, 1,313k, 1,379k, 1,379k | 1,379k in three, 1,448k in two |

Medians of p50 / p99 in µs, with the range of p99:

| Rate | C, polling | C, AF_XDP |
| --- | --- | --- |
| 466k msg/s | 49 / 64 (61–68) | 43 / 56 (55–57) |
| 1,080k msg/s | 68 / 94 (83–1,112) | 51 / 68 (67–69) |
| 1,134k msg/s | 70 / 95 (85–1,691) | 52 / 72 (68–74) |
| 1,191k msg/s | 74 / 98 (93–107) | 54 / 83 (76–89) |
| 1,251k msg/s | 77 / 105 (101–230) | 57 / 84 (81–101) |
| 1,313k msg/s | not held | 76 / 147 (97–2,483) |

- **AF_XDP holds one or two steps more with this client**, and at 1,251k msg/s its p50 is 27 % lower. 1,251k is also
  where it is still steady: at 1,313k its p99 differed much between ramps.
- **The network is probably not the limit over AF_XDP.** Two Aeron clients on two such hosts held 5.4M msg/s each way
  over it the same day. The client was the limit, as the next session showed.
- **Every member's host lost CPU time**, 30–40 ms about once a minute on one CPU, and none was replaced. In the steps
  that decided the top rates it was nearly all on CPU 13, which nothing of these runs used.
- **The leaders were not spread evenly**: member 1 led four of the five AF_XDP ramps and one of the UDP ramps. UDP ended
  at the same step under each of the three members.
- seqeron was `73683488` and xdperon `d8e02b5`, which verifies the checksums of what it receives, as the version of the
  tables above did not.

**Top rate with a faster client**, 31 December 2026, on a launch of its own. In the failed AF_XDP steps of 30 December
the client fell behind its schedule with hardly a send refused, so the client itself was too slow. The new one compares
a returned message with the sent one eight bytes at a time (`PendingSends`), and the bench sends up to 16 due messages a
duty cycle instead of one (`JavaHopBench`). The old and the new client took turns on the same hosts, with the members'
code the same. The steps are as before, then of 10 % from 1,520k msg/s. The highest rate held, ramp by ramp:

| Driver | Client | Held |
| --- | --- | --- |
| C, polling | old | 1,191k, 1,251k, 1,251k, 1,251k, 466k |
| | new | 1,313k, 1,313k, 1,313k, 1,191k, and one that failed at the first step |
| C, AF_XDP | old | 1,251k, 1,313k, 1,313k |
| | new | 2,023k, 2,226k, 2,448k |

Medians of p50 / p99 in µs with the new client, over the ramps that ran the step:

| Rate | C, polling | C, AF_XDP |
| --- | --- | --- |
| 1,080k msg/s | 62 / 225 | 42 / 57 |
| 1,251k msg/s | 69 / 84 | 44 / 59 |
| 1,313k msg/s | 70 / 85 | 44 / 60 |
| 1,379k msg/s | not held | 45 / 60 |
| 1,672k msg/s | | 49 / 65 |
| 2,023k msg/s | | 53 / 70 |
| 2,226k msg/s | | 56 / 3,217; held in two of three |

- **AF_XDP holds 54 to 86 % more than UDP's best**, and 2,023k msg/s in every ramp.
- **The client made little difference over UDP**, one step. The limit there is probably the C driver's sender thread: at
  1,379k msg/s the leader sent 5.2 Gbit/s, about 460,000 packets a second to both followers, with next to no
  retransmissions. That is near where the packets level off in §4. The thread's CPU time was not measured.
- **What limits AF_XDP now is not known.** In every failed ramp the client's window of 1,024 unseen messages was full:
  the cluster was slow to return them, or the client to read them. At 2,448k msg/s the leader sent 8.8 Gbit/s and wrote
  544 MB/s to its log.
- **Three UDP ramps ended early**, all with member 1 as the leader: the old client's at 466k, and the new one's at
  1,191k and at the first step. That member also led the best AF_XDP ramp, so the reason is open.
- No message was lost. Hosts lost 30–40 ms of CPU time at a time, in many steps that held as well.
- One launch, one client, 100-byte messages. xdperon was `d8e02b5` again, and seqeron `953d8e55` with the client's
  changes.

**What each needs.** The C driver over UDP needs its own process on each member and the settings of
[`running-a-cluster.md`](../../operations/running-a-cluster.md), "A media driver of its own process". AF_XDP also needs
Amazon's own `ena` driver on the hosts, an MTU that XDP accepts (1500 here), the privileges to load an XDP program, and
xdperon.

**Hosts.** Three c6in.8xlarge members in one placement group, a launch for each session, with Amazon's `ena` driver
3.0.0 and an MTU of 1500 for every row, where §3 and §4 had the image's own `ena` driver. So compare the rows with each
other, not with §4. In the ramps of 29 December the first three drivers took turns and AF_XDP came last, on the same
hosts. The benches are `hop-matrix.sh` and `hop-knee.sh`, with `node.sh` starting the C driver
(`MULTIHOST_MEDIA_DRIVER`); the scripts that set up the hosts and took the drivers in turn are outside this repository.

## 6. Next

1. **The C driver over UDP under a cluster in use**: its failover on hosts of this size, and long runs. Those here are
   10 to 15 s each.
2. **Steal.** Check the hosts before each session and replace one that loses CPU time (§5). `hop-knee.sh` now records it
   for each step of a ramp.
3. **Hosts with few cores.** A member there shares its threads and sleeps when idle, so polling may cost more than it
   saves. Compare the defaults, no delay and a short delay at low rates, with the threading `ops.md` advises.
4. **What limits a cluster on the C driver** with the faster client, at about 1.3M msg/s over UDP and 2.0 to 2.4M over
   AF_XDP: the CPU time of each of the leader's threads near the top, and a second client or a larger window over
   AF_XDP.
5. **Why the top rate falls with the Java driver**: ramp no delay without polling.
6. **The next image**: disable `irqbalance`, so `irqaffinity=0-1` holds.

Values will differ by network card, driver and message rate.

## 7. AF_XDP in the ping test

**AF_XDP** bypasses most of the kernel's network path. With zero-copy it was the fastest in the ping test, in a session
of its own with Amazon's `ena` driver 3.0.0 on both hosts. Round trips at p50, one thread on each host:

| Rate | UDP, no delay | UDP, no delay and `busy_read=50` | AF_XDP, zero-copy |
| --- | --- | --- | --- |
| 20k msg/s | 40 µs | 29 µs | 26 µs |
| 100k msg/s | 39 µs | 29 µs | 26 µs |
| 400k msg/s | 66 µs | fell behind | 36 µs |

These compare with each other, not with §2: the hosts and the driver were others. Ubuntu's own `ena` driver has no
zero-copy, and in copy mode AF_XDP was slower than UDP with busy polling. §5 has it under a cluster.

**Busy polling costs UDP capacity here too.** With `busy_read` the ping held 300k msg/s and fell behind at 400k, which
UDP without it held. That fits the lower top rate in §3 and §4.
