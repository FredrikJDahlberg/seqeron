# Network settings for lower latency (measured, not adopted)

On 29 December 2026 two host settings were tried on EC2, first with a UDP ping between two hosts and then on a
three-member cluster. With both, the cluster's p50 at 100k msg/s fell from 82 to 32 µs and its p99 from 116 to 44 µs.
But the highest rate it held fell too, from 909k to 728k msg/s in most ramps, and one ramp failed at 582k. **So they are
not recommended yet.** The likely reason is that interrupts ran on the members' own cores, which can be fixed (§4).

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
without the delay, and which thread that is changes as `irqbalance` moves them. That would explain both the slow
clusters and the lower top rate, but it is **an inference, not measured**.

**Limits.** One launch, one client, one payload. The interface's delay under *defaults* adapted to the load from a start
of 20 µs in the first round and from 0 in the later ones, as the script does not restore that start; the defaults' p50
at 100k msg/s was 93 µs in the first round and 79–84 µs after it.

## 4. Next

1. **Keep interrupts off the members' cores**: disable `irqbalance` in the image, or ban CPUs 2–15 for it with
   `IRQBALANCE_BANNED_CPULIST`, and confirm in `/proc/interrupts` that only CPUs 0–1 count up. Two cores may be too few
   for 16 queues without delay; `ethtool -L` lowers the number of queues.
2. **Repeat §3**, with the defaults measured again too, as this change may move them as well.
3. **If the top rate still falls**, try a short fixed delay between 0 and the defaults, with polling.

Adopt what lowers p50 and p99 without slow clusters or a lower top rate. Then set it in the image and recommend it in
[`ops.md`](../../operations/ops.md). Values will differ by network card, driver and message rate.

## 5. Alternatives

**AF_XDP**, which bypasses most of the kernel's network path, was measured in the same runs as the ping test, with the
interrupt delay off. At 100k msg/s it took 32 µs at p50 and 88 µs at p99.9, more than UDP with busy polling. Ubuntu's
`ena` driver offers it only in copy mode; Amazon's own driver has zero-copy, which was not tested. It would also need a
transport written for Aeron's C driver, and members that run on that driver.
