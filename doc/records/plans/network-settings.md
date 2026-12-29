# Network settings for lower latency (proposed)

A finding of 29 December 2026: on EC2, two host settings cut the round trip of a UDP datagram from 81 to 24 µs at p50.
They need no change to seqeron. **They have not been measured on a cluster**, which is what §4 proposes.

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

## 2. What was measured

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

## 3. What it means for seqeron

- **It probably explains much of the present p50.** A message commits after one network round trip, and `ec2-results.md`
  §2.6 has a p50 of 81–87 µs at 100k msg/s. The image in `ec2-tests.md` §4 does not change the interrupt delay, so those
  hosts had their defaults.
- **The saving is not simply 57 µs.** A commit also waits for disk writes and the threads of three members, some of
  which happens during the network's wait.
- **It should not help the hosted C++ client's p99.9**, which §2.6 places in that client's own path.

**What could be worse:**

- **The top rate.** The card interrupts more often, which costs CPU time on the cores that take interrupts. At 728k
  msg/s that may matter.
- **Busy polling with Aeron's Java driver** is not tested. The driver reads its sockets one by one when it has few, and
  through a selector when it has many; `busy_read` covers only the first. `net.core.busy_poll` is the setting for the
  second.
- **Other processes.** `busy_read` applies to every socket opened on the host. A thread that blocks on one spins for up
  to 50 µs before it sleeps.

## 4. How to confirm it

On the usual three members and driver host (`ec2-tests.md` §5), on one launch:

1. **Latency.** `hop-matrix.sh` at 20k, 100k and 400k msg/s, with the defaults, with setting 1, and with both. Repeat
   the three in turn, at least five times, restarting the members for setting 2. Use the producer on the leader's
   machine, as in §2.6, so the figures compare.
2. **Top rate.** `hop-knee.sh` with the defaults and with the best of the others, at least five ramps each.
3. **Record the settings with the results**: `ethtool -c`, `sysctl net.core.busy_read` and the cores that take the
   interrupts.

Adopt what lowers p50 and p99 without lowering the rate that is held reliably. Then set it in the image of
`ec2-tests.md` §4 and recommend it in [`ops.md`](../../operations/ops.md).

## 5. Alternatives

**AF_XDP**, which bypasses most of the kernel's network path, was measured in the same runs, with the interrupt delay
off. At 100k msg/s it took 32 µs at p50 and 88 µs at p99.9, more than UDP with busy polling. Ubuntu's `ena` driver
offers it only in copy mode; Amazon's own driver has zero-copy, which was not tested. It would also need a transport
written for Aeron's C driver, and members that run on that driver.
