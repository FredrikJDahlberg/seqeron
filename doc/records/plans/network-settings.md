# Network settings for lower latency (measured; for loads below the top rate)

On 29 December 2026 two host settings were tried on EC2: first with a UDP ping, then on a three-member cluster (§3), and
again with the network card's interrupts kept off the members' cores (§4). In that last run p50 at 100k msg/s fell from
93 to 39 µs and p99 from 125 to 51 µs, and no cluster was slow throughout. The highest rate held was lower: 728k msg/s
in four ramps of five, against 909k in all five with the defaults.

**So they suit a cluster on hosts of this size whose peak stays well below 728k msg/s**, with the interrupts pinned.
Above that, keep the defaults. Hosts with few cores are not measured.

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
- **p99.9 at 400k msg/s is no better**, and one run of six had 24 ms.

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

## 5. Next

1. **Hosts with few cores.** A member there shares its threads and sleeps when idle, so polling may cost more than it
   saves. Compare the defaults, no delay and a short delay at low rates, with the threading `ops.md` advises.
2. **Why the top rate falls**: ramp no delay without polling.
3. **The next image**: disable `irqbalance`, so `irqaffinity=0-1` holds.

Values will differ by network card, driver and message rate.

## 6. Alternatives

**AF_XDP** bypasses most of the kernel's network path. With zero-copy it was the fastest in the ping test, in a session
of its own with Amazon's `ena` driver 3.0.0 on both hosts. Round trips at p50, one thread on each host:

| Rate | UDP, no delay | UDP, no delay and `busy_read=50` | AF_XDP, zero-copy |
| --- | --- | --- | --- |
| 20k msg/s | 40 µs | 29 µs | 26 µs |
| 100k msg/s | 39 µs | 29 µs | 26 µs |
| 400k msg/s | 66 µs | fell behind | 36 µs |

These compare with each other, not with §2: the hosts and the driver were others. Ubuntu's own `ena` driver has no
zero-copy, and in copy mode AF_XDP was slower than UDP with busy polling. For seqeron it would also need a transport
written for Aeron's C driver, and members that run on that driver (`sequencer.externalDriver`).

**Busy polling costs UDP capacity here too.** With `busy_read` the ping held 300k msg/s and fell behind at 400k, which
UDP without it held. That fits the lower top rate in §3 and §4.
