# Warming up the client host (proposed)

A proposal of 23 December 2026, on v0.20.0; none of it is implemented. The client host is `ClientProxy`, the JVM that
runs a hosted client's façade beside a member or inside a gateway host. The measurements are in
[`ec2-results.md`](../../performance/ec2-results.md) §2.6, on three launches.

**This concerns C++ clients only.** The Java and C# clients connect to the cluster from their own process and have no
client host.

The proposal: `ClientProxy` runs its message path with synthetic messages before it logs `host ready`, so that the JVM
has compiled that path before a client's load arrives.

## 1. What was seen

**A new client host falls behind when it takes a high load at once.** Every step of the benchmark starts a new host and
offers the full rate immediately. In every step examined at 582k msg/s and above, the client fell 0.2–0.8 s behind its
schedule within about a second. At 582k it was back on schedule within three seconds; at 909k that took up to about
nine, and one host never got there. One 582k step failed for this reason alone: it was still 171 ms behind when its 2 s
warm-up ended.

**Some hosts stay slow.** Two hosts took only 700–770k msg/s, where others took 0.9–1.1M. One of them ran for 60 s at
that rate and ended 14 s behind an offered 909k.

**The second launch** repeated the slow start: the C++ client fell 0.36–0.45 s behind in the three steps that saturated
at 582k and 909k. The Java client starts slowly too, but lost only about 0.1 s in the same phase.

No message was lost in any of these steps. This is a matter of latency and capacity, not of correctness.

## 2. Why the client host, and why its compilation

| Observation | What it says |
| --- | --- |
| In the two slow steps the cluster's ingress stream was empty, or refused almost nothing. In the 60 s step, commands waited in the client's stream to its host. | The cluster had room. The client host was the limit. |
| In the other steps examined, the client host was refused from tens of thousands to 1.5 million times a second while it caught up. | The façade's limit of unconfirmed messages (`proxy.pendingCapacity`) or the ingress refused it. The recordings do not tell which. |
| Raising that limit from 1,024 to 4,096 or 16,384 did not keep steps on schedule: 909k failed in all 24, and 16,384 also failed twice at 582k, with few refusals. | The limit is not the cause of the slow start. |
| The Java client, without a client host, lost about 0.1 s at its start, on the same machines. | Most of the C++ client's slow start belongs to its own path. |
| No packet was lost and no election took place in the failed 582k step. The leader's longest pause was 2.6 ms. | Not the network, the disk or a garbage collection. |
| The same machine passed and failed at the same rate, in consecutive steps. | Not a faulty machine. |
| The JVM compiled 160–550 methods in the first 0.5 s of load and was mostly done after 1–1.5 s, in all ten steps logged. | Compilation falls when the client falls behind. |
| In the 909k step that stayed slow, the JVM compiled `ClientProxy`'s fragment handlers and `Session.onSequenced`'s, among others, as methods of their own. The other three 909k steps did not. | The compiled code differs between processes, and may stay slower for the life of one. |

**What is established** is that the client host was the limit in the two slow steps, and that the C++ client loses more at
its start than the Java client. **What is inferred** is that compilation is the cause. The start fits it in every step.
The second effect, a host that stays slow, rests on one logged process.

**What a warm-up would probably not change:** the hosted client's longer p99.9, which also shows in long, steady runs.
The Java client also starts slowly, by about 0.1 s, and a warm-up of `ClientProxy` does nothing for it.

The host had been idle for several seconds before the load came, so starting the process faster would not help. It is the
message path that has not run yet.

## 3. When it matters in production

`ClientProxy` is the shipped code, so this is not an artefact of the benchmark. The benchmark meets it more often,
because it starts a host for every step.

- **It matters** when a host starts or restarts while its client already has a high load to send.
- **It hardly matters** when load builds up over seconds, or stays far below the ceiling.
- **A host that stays slow** matters whenever the load comes near 700k msg/s, however it started.

Until this is built, a deployment can start a client at a low rate for some seconds before its full load, and keep its
normal load well below 728k msg/s. That needs no change to seqeron.

## 4. The change

Before `ClientProxy.run` logs `host ready`, and before it subscribes to attach requests, it runs a warm-up on the same
thread, with the same classes that later carry the client's messages.

**What it should cover**, in the order a message meets it:

1. `onCommand` and `onPublish`: decoding a `Publish`, the window check, the append to the command queue.
2. `placeCommands` and `place`: consuming the queue, `CommandLedger`, and the façade's `publish`.
3. The façade's receive path: reading the node's queue, decoding a frame, dispatching it.
4. `onSequenced` and `send`: encoding a `Payload` and offering it to the client's event stream.

**What it cannot cover simply** is the offer to the cluster's ingress, which needs a cluster session. A first version
leaves it out. If the measurements of §6 show that it matters, that is a second step.

**Rules it must keep:**

- **Nothing leaves the process's own streams.** The messages use private IPC streams that the warm-up opens and closes.
  They never use streams 301–304 or the ingress. No cluster session exists yet, so none can be sequenced.
- **Nothing remains afterwards.** The command queue, `CommandLedger`, `lastCommandSeq`, `frames`, the dispatched
  positions and the retired counter are what they would be without it. The safe way is a separate instance, discarded at
  the end, rather than resetting the real one.
- **The same types as real traffic.** The JVM specialises code for the types it has seen. A stand-in façade or a test
  buffer class on a hot call could leave the real path worse than no warm-up at all.
- **Representative messages.** `Publish` for an application or gateway, with several body lengths. A `Consumer` has no
  command path, so it covers only steps 3 and 4.
- **A bound.** It stops after a fixed time or number of messages, whichever comes first, and logs both. A failure in it
  is logged and does not stop the host.

**Configuration.** `proxy.warmupMs`, where 0 turns it off. The default stays 0 until the tests of §6 have passed. With
`proxy.hosts` each host warms up on its own thread, which competes for cores at start.

**Cost.** `host ready` comes later by the warm-up's length, so a restarted host is away longer. For a host that serves a
low rate this is a loss, which is why it can be turned off.

## 5. Alternatives

| Alternative | Verdict |
| --- | --- |
| A second core for the client host | No. In the comparison of §2.6 it was worse at 582k and failed both 909k steps, though the member also had a core less. |
| Moving the client host to another machine | No. The same JVM start happens there, and the path to the cluster becomes a network one. |
| A larger `proxy.pendingCapacity` | No. Tested at 4,096 and 16,384 (§2.6 of `ec2-results.md`): no reliable gain at 582k and none at 909k. |
| A larger `proxy.commandWindow` | No. It holds more waiting messages and makes the host no faster. |
| Class data sharing (Java 21) | Little. It shortens class loading, not compilation. |
| `-XX:TieredStopAtLevel=1` | Not without a test. It shortens the warm-up, but probably lowers the top rate. |
| Java 25's AOT cache with method profiles | The next thing to try. It needs Java 25 (the build is on 21) and a training run in the build or deployment. |
| CRaC: restoring a warmed-up process | Only if the others fall short. It needs a JVM with CRaC, and Aeron's mappings and connections closed before the checkpoint and reopened after. |
| A longer warm-up in the benchmark | Worth doing for cleaner figures, but it changes nothing for a deployment. |

## 6. How to decide

The change is worth keeping only if it is measured to help. The baseline is the set of single steps in §2.6, with one
core for the client host.

1. **Locally, first.** Confirm that the host's state after a warm-up equals its state without one, that nothing
   reaches streams 301–304, and that `HostedAllocationTest` still passes.
2. **On EC2, interleaved on one launch:** 582k msg/s for 10 s, with the warm-up off and on, at least ten of each. Three of
   each, as in §2.6, is too few: one step in five failed there on two launches, and three in eight on the third.
3. **At 909k msg/s for 60 s**, off and on, at least five of each, with the compilation log on.

| Question | Measure | Keep the change if |
| --- | --- | --- |
| Does it shorten the slow start? | the most the client falls behind its schedule, and the time until it is within 1 ms | both fall clearly, beyond the spread of the runs without it |
| Does it prevent slow hosts? | the rate at which a host that is behind catches up | none stays below 800k msg/s, over enough runs that some without it do |
| Does it cost anything? | p50 and p99 at 20k, 100k and 400k msg/s | they are within the ranges of §2.6 |

If the slow start does not change, the inference of §2 is wrong or the uncovered ingress offer dominates. The
compilation log tells the two apart: look for compilations of the ingress path after the load has started.

If the first question is answered with yes and the second with no, the warm-up is still worth having for restarts, and the
sizing advice in `ec2-results.md` §1 stays as it is.
