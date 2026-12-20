# Open issues and proposed solutions

Written 2026-11-25, at `5ae0f9f4` (after v0.19.0); 2.2 and 2.3 revised 2026-11-28. It collects what the reviews and plans in `doc/records/` leave
open. 2.1, 2.2, steps 1 to 7 of 2.3 and the first row of 2.4 are implemented; every other solution here is proposed. Items marked *(not rechecked)* are taken from their source
without a second look at the code. No test was run.

## 1. Summary

| # | issue | protocol or log change | size | order |
|---|---|---|---|---|
| 2.1 | an exception in a cluster callback does not stop the node | no | small | 1 |
| 2.2 | an entry that throws can publish part of its output | no | small | 2 |
| 2.3 | exactly-once ingress ends with the producer process | schema 210 (one system event), `LOG_VERSION` | medium | 3, before 1.0 |
| 2.4 | a topology reload can move a `gatewayId` | `LOG_VERSION` | small | with 2.3 |
| 3 | configuration, snapshot operations and tooling | no | medium | after 2 |
| 4 | test gaps | no | medium | alongside |
| 5 | performance | no | measure first | later |

Sizes are estimates.

## 2. Correctness

### 2.1 Fail-stop in the service's callbacks

`SequencerService.onSessionMessage`, `onSessionClose`, `onTimerEvent` and `onNewLeadershipTermEvent` catch nothing.
Aeron has advanced the log position before the callback, so a throw drops the entry and the node carries on. The
error handler stops the node only for a skipped snapshot round. `QueueAgent` runs the `Sequencer` over the same log and
is fatal on a `RuntimeException`, so a deterministic `Sequencer` bug probably stops the member shortly afterwards
(inferred from the code, untested). That leaves the window until the agent reaches the entry, code only the service runs
(a throw before `scheduleHeartbeat` stops the cluster heartbeat until the next term), and `Error`s, which
`QueueAgent.run` does not catch.

Solution:

- Generalize the `skippedRound` latch to a halt latch. Each of the four callbacks catches `Throwable`, sets it, logs the
  log position and runs the fatal handler (exit 70). Aeron's `AgentTerminationException` is rethrown.
- A halted service applies nothing and refuses a snapshot, as `onTakeSnapshot` already does after a skipped round.
- Catch `Throwable` in `QueueAgent.run` too.
- Keep the container's error handler as it is: it also receives client errors a remote peer can provoke.
- Never skip the entry automatically.
- Runbook entry in `ops.md` for a poison log entry: every member stops at the same position; ship a fix that leaves
  earlier history unchanged (2.2), restart, replay past it. Restarts need a backoff.

Done when an injected throw in each callback ends the process with 70 and nothing further is published or snapshotted.

### 2.2 A poison entry publishes nothing

A member derives every queue by running the current `Sequencer` over the log, and the `Sequencer` hands each frame on
as it encodes it. An entry that throws partway through a system event's loop over the queues, or an application
frame's over its groups, has already published part of its output. The 2.1 runbook's fix then contradicts what
consumers read, even when it leaves every earlier entry's output unchanged.

Solution:

1. `LogDeriver` holds an entry's frames until the entry completes, and drops them on a throw.
2. Narrow V-3 in the spec: a change that alters output only from an entry on which the build it replaces threw in
   the `Sequencer` needs no `LOG_VERSION` bump. A throw in code only the service runs does not qualify, since the
   derivations published that entry. Review enforces it, as it enforces the bump.

Not chosen: a committed golden log whose derived digest fails the test when `LOG_VERSION` is not raised with it. It
would catch a forgotten bump, which review is left to, as Aeron leaves `appVersion`. Equivalent state after a restore
is already tested: `SequencerSnapshotTest` compares a restored `Sequencer`'s fields and every later frame with the
original's.

Versioning the sequencing rules inside the log, so that a fix to published output needs no purge, is a larger change
(`doc/architecture/versioning-prior-art.md`).

Done when the frames held for an entry that throws never reach the sink, and the derivation tests pass unchanged.

### 2.3 Exactly-once ingress across producers

`PendingSends` is held in memory and counts loss against a leadership change or a session close. A restarted producer or
promoted standby starts with nothing pending, and loss with neither boundary is not detected as such
(`doc/architecture/fault-tolerance.md` §7).

Where duplicates and losses come from, read from the code and not reproduced:

| case | result |
|---|---|
| same member re-elected: a reply still unseen when the gate reopens, lost and resent by `PendingSends` or only in flight, is dispatched again by `OutstandingWork` (`ExactlyOnceReplyPropertyTest`) | duplicate |
| the old leader's replica resends a lost reply while the new leader redispatches it | duplicate |
| an application restarts with the old session's frame still in flight | possible duplicate |
| a gateway instance restarts and serves before its queue shows its `GatewayStarted` | possible duplicate |
| the producer process dies holding unsent frames | loss, unless it can regenerate them |
| a frame is lost with no leader change or session close | undetected if no later own frame follows; otherwise `PendingSends` fences |

Solution: fence the previous writer. A new writer publishes nothing until its queue shows a frame after which the
sequencer refuses the old writer's. By then it has seen everything of the old writer's that will ever be sequenced, so
it sends only what is missing. The frame header does not change.

1. **Drain before redispatch** (client only), until step 2 replaces it. The `Application` gate opens only with nothing
   pending, or once the timeout in step 4 has settled what was lost. Closes the first case.
2. **`ApplicationStarted`**, a submitted system event, the application counterpart of `GatewayStarted`.
   - Fields: `applicationSourceId`, `memberId`, `leadershipTermId`.
   - Accepted only for a listed application, with the current term and leader, so that a late one from an old leader
     cannot take the binding back. The sequencer holds both. An off-cluster application sends `memberId` −1, which
     skips the leader check: the last binding wins.
   - It binds the session to the application. A frame on an earlier session of that application is refused, as S-6
     case 3 refuses a deposed gateway's, until that session closes. Bindings are snapshotted state.
   - A replica sends it before every gate opening, after any resends, and opens the gate when its queue shows it. By
     then every earlier frame on its session is sequenced or refused, which is step 1's drain.
   - It is never resent on its session. It is pending like any own frame, so the timeout in step 4 closes the session
     if it is lost. A `LeadershipChanged` drops it from the pending frames, since a stale term is refused.
   - A replica that sees another session bound discards its pending frames and closes its gate. It sends no further
     `ApplicationStarted` until a later term makes its member leader, or, off-cluster, until it restarts, so two
     off-cluster instances do not take the binding from each other in turn.
3. **Gateway.** A promoted standby is already fenced from its sibling: `GatewayActive` deposes it. A restarted
   instance is not, so `GatewayLifecycle` opens the gate when the queue shows its `GatewayStarted`, not when it is
   placed.
4. **Loss with no boundary.** If the oldest pending frame stays unseen past a timeout while the queue is live, the
   producer closes its session, and `SessionClosed` settles what was lost. An application resends on a new session; a
   serving gateway fences and its standby is promoted.
5. **Unsent frames** are recovered by the producer:

| producer | recovers from |
|---|---|
| `Application` | snapshot plus replay, then `OutstandingWork`. An unsolicited `publish` must also be derivable from state, which becomes a requirement |
| `Gateway` | the external protocol's identity, carried in the payload: read the last from the queue, then ask the counterparty again |
| other | a durable outbox, matched against the queue by an id in the payload once the old session's `SessionClosed` is on it |

External side effects still need their own idempotency keys.

Not chosen: a producer sequence number in the ingress header, deduplicated by the sequencer. `sourceId` cannot key it,
since a reply carries its requester's, so the header would need a producer id as well as the number, and every replica
would have to assign the same numbers to replies that complete out of request order. It would let a producer resend
without reading its queue, which no producer here needs: each publishes nothing before it has caught up.

The cost: a frame lost in the middle of a live session still ends in a fence, after later frames are sequenced. If that
is not acceptable, a frame number per session closes it without involving `sourceId`.

Order of work:

1. Failing tests for the four duplicate cases.
2. The timeout, which bounds every wait below.
3. Drain before redispatch.
4. `ApplicationStarted`: spec rule, sequencer, its snapshot format, the three `systemEventType` tables, the façades, a
   `LOG_VERSION` raise. Remove the drain.
5. The gateway gate.
6. Check the hosted resend rule (H-17) across a host restart. Traced: a restarted host binds a new session (A-10, A-11), so replies are neither lost nor duplicated; an unsolicited `Publish` undecided at the host's death is lost, as for a producer that dies. Stated in spec §17.6.
7. Spec §16, `fault-tolerance.md` §7, `client-api.md`.
8. **Report discarded frames.** A replica that another session's `ApplicationStarted` deposes drops its unconfirmed
   frames (A-10) and says only how many, in the log, so an application cannot tell which unsolicited `Publish` was
   lost; a hosted stub has already freed them at `Resolved` (H-17 covers only commands the host did not place). Give
   the façade a callback naming what was dropped, in the three languages, and for the hosted façade an event to the
   stub. `PendingSends` holds bytes and sequence numbers, not application ids, so it needs the frame's payload id or
   a caller's token kept beside each pending frame. Decide first whether to do it at all: the contract today is that
   an unsolicited `publish` is derived from state, and a report helps only an application that cannot derive it.
   Test: a deposition under a flood names exactly the frames missing from the queue.

Done when a producer killed and restarted mid-send, across a leader kill, leaves each frame on the queue exactly once,
in every client language that confirms sends.

#### Two more duplicates

Found 2026-12-20 by reading the code. The first is fixed; `ExactlyOnceReplyPropertyTest`'s second property covers it.
The second is open: `HostedCppStubTest`'s `aCppStubResendsNothingOnceAnotherReplicaHasTakenTheApplication` fails until
its fix lands, and runs only with `-PknownDuplicates` and `HOSTED_PROBE`.

| case | cause |
|---|---|
| **Gap recovery.** The leader's replica loses its place on the queue with a reply in flight, catches up and dispatches the request again | falling behind shuts the gate, so `onNotLeader()` forgets the dispatch. The session and term are unchanged, so `ApplicationBinding.isBound` still holds and the gate reopens without looking at `PendingSends`. Step 3's drain looked; step 4 (`384e6b99`) removed it. Rare: an eviction from the queue rests longer than the session timeout, so it takes a short gap with the reply still in flight. Reproduced in the model only |
| **Stale hosted resend.** A C++ stub resends a `Publish` after another member has led and published the same from state | the stub keeps what the host dropped at an edge (H-17) until its gate next opens, whoever led in between. A direct replica drops its pending frames on a takeover (A-10). Reproduced on a cluster: all 16 commands retained were sequenced after the takeover |

The fix of the first holds whatever is decided below: the gate also waits for nothing pending before it reopens
(`ApplicationBinding.mayOpen`, Java and C#; A-10).

#### Alternative: an `Application` drops at an election instead of resending

Proposed, not decided. `Gateway`, and a producer that uses `PendingSends` itself, keep the resend: nothing else holds
their messages.

`PendingSends` resends an `Application`'s lost frames under the new term. For a reply that is redundant, since
`OutstandingWork` would dispatch the request again. For an unsolicited `publish` it helps only when the same replica
goes on leading: on a takeover the frame is dropped, so the application must derive it from state anyway.

The change:

1. At a `LeadershipChanged`, or when its session is replaced, an `Application` drops every pending frame and resends
   none. Its gate is shut by then.
2. It sends `ApplicationStarted` and opens when its queue shows it, as today.
3. At every opening the application sends what its state says is missing: `OutstandingWork` for replies, and the same
   rule for an unsolicited `publish`. One caused by a sequenced message can be tracked in `OutstandingWork` too, keyed
   by that message's `clusterSeqNo` and discharged when the publish is sequenced.

Why it should be safe:

- After an election, an earlier term's frame not on the queue before the `LeadershipChanged` is lost (A-4).
- After a session is replaced, a frame of the old one is either ahead of the new `ApplicationStarted` on the queue, and
  so in the state, or refused (S-10).

What must stay:

- **Tracking.** It confirms frames, detects one lost with neither boundary (the 10 s timeout), and says when nothing is
  in flight.
- **The ingress hold** from `NewLeader` to the `LeadershipChanged`. Without it a frame stamped with the new term could
  be dropped from the tracker, still arrive, and be taken for a mismatch, which fences.
- **No drop on gap recovery.** The session and term are unchanged and the frames may still arrive, so the gate waits for
  them, as above.

| | resend (today) | drop |
|---|---|---|
| unsolicited `publish` in flight, same member re-elected | resent | the application sends it again |
| the same, another member takes over | lost | the same |
| stale hosted resend | needs an event from host to stub, and the stub to discard | cannot happen: the stub keeps nothing |
| C++ stub | `RetainedCommands`, and H-17's `Dropped` and `Resolved` for an epoch | removed; a refused command is still reported |
| step 8, reporting discarded frames | open | not needed: nothing in flight at an election survives |
| `SnapshotEnd` in flight at an election | resent if the same member leads | lost, so that round is not confirmed for this source; `SnapshotTaker` could keep it until sequenced |
| contract | `Published` survives an election unless another replica takes over | `Published` never survives an election |

The cost is the last row. An application that publishes unsolicited and does not derive it from state loses messages at
every election rather than at some. `client-api.md` does not state that requirement today, and must either way.

Recommendation: take it. It removes code and leaves one recovery rule. The other choice is to keep the resend, have the
host tell the stub of a takeover, and have the stub discard what it retained.

Order of work, if taken:

1. Failing tests for the two duplicates above. Done.
2. The gap-recovery fix. Done.
3. Drop instead of resend in the Java and C# `Application`; extend `ExactlyOnceReplyPropertyTest` with an
   unsolicited publish derived from state.
4. Retire the stub's retention, and change H-4, H-17 and §17.5.
5. A-5, A-10, `fault-tolerance.md` §5 and §7, and `client-api.md`, with the derive-from-state requirement. Update the
   tests that count an `Application`'s markers across an election.
6. The done-when above: a producer killed mid-send that resumes its own work, in Java, hosted and C#.

### 2.4 Small defects

| defect | solution |
|---|---|
| `addGatewayRow` updates `gatewaySourceId` in place, and S-8 checks only the group; `designatedGateway` keeps the old key | refuse a row that changes an instance's `gatewaySourceId` |
| `ReplayerService.MAX_CONCURRENT_REPLAYS` is fixed at 4 | a property, once a host needs it |
| stray punctuation in comments: `LogDeriver` (also a lone `;`), `SequencerServer`, `Sequencer`, `SnapshotListener` | delete |
| the truncated-log guard matches Aeron's message text; its test runs only with `-PknownAeronFaults` | add that run to the Aeron upgrade checklist |

## 3. Operations

| issue | solution |
|---|---|
| configuration is spread over system properties with few cross-checks; `sessionTimeoutMs` against the leader heartbeat timeout is documented, not enforced | validate in `SequencerServer.Config`, refuse to start on an inconsistent set, print the effective values |
| the only snapshot metric is `seqeron_app_snapshot_round` | add serialization time and size, restore time and source, the current round and whether it is restart-safe, age of the newest safe cut, purge floor per queue, Raft log size; alert on the last two *(not rechecked beyond the metric names)* |
| serialization blocks the publishing instance's dispatch | `snapshot-offload.md`; measure the pause first |
| an application that serializes longer than `replayer.snapshotJoinMs` joins a round late *(not rechecked)* | the serialization-time metric, and a stated rule for sizing the window |
| no runbook for rebuilding a member from `ClusterBackup`; `SnapshotChoice` invalidates every snapshot `restart-safe.log` does not name | decide between seeding that file from a peer (sound only if the peer's cut was safe for this member's clients) and a full replay. A full replay needs a backup holding the log from its first term. Write the runbook and test it |
| no tool to inspect, verify or copy a snapshot file | a command that checks header, count, length and CRC, and a documented peer copy |
| a nondeterministic `SnapshotListener` is found only when a round fences it | a test harness, per client language, that drives two instances through the same frames and compares records |
| a replayed `SNAPSHOT` action on an empty `restart-safe.log` is treated as live *(not rechecked)* | accept: the cost is a burst of node-local messages |

## 4. Tests

| gap | solution |
|---|---|
| `FailoverPropertyTest` and `CommittedEntryLossTest` run without snapshots | add a `<snapshots>` policy, with purging and trimming |
| no member is killed between a round's cut and its mark | an integration test that does, and restarts from the previous set |
| a follower down past the trim horizon: `snapshot.md` §10.7 says the integration suite covers it, and no test by that description was found | find or write it, then correct the section |
| the C++ and C# client harnesses are shell scripts | port when they next need real changes |
| `ChaosTest` is a seeded loop | a property test with shrinking, if a failure proves hard to reduce |

## 5. Performance

From `disk-load-plan.md`; each needs a measurement before a design *(not rechecked)*.

| issue | direction |
|---|---|
| start-up on a long log rebuilds the derivation's checkpoints | persist them |
| the announcement recording grows with each purge | purge its old segments |
| a gateway host's first cold follow in `replay-remote.sh` is short | reproduce and explain |
| throughput drops under the kernel's default writeback | keep the documented `sysctl` settings; a member warns at start |
| no production hardware figures; local NVMe untested | the deferred metal runs |

## 6. Upstream: Aeron 1.53.2

| fault | state | action |
|---|---|---|
| a committed entry can be lost when a follower restarts and the leader is then cut off | the member that applied it exits with 70; the loss remains | report or follow upstream; run `-PknownAeronFaults` on each upgrade |
| a backward clock step over 10 s terminates a member | documented: slew, never step | recheck on each upgrade |

## 7. Undecided and housekeeping

- **Replayer topology rows.** Reading them from the recording would give members and gateway hosts one path. The
  in-process queue ties the Replayer to its sequencer, so they fail together. Keep it unless the two must be deployed
  apart.
- **Proposals.** [`upgrade-model.md`](upgrade-model.md) and [`snapshot-offload.md`](snapshot-offload.md) have their own
  open questions.
- **`Sequencer`'s size.** Move the gateway election and the snapshot codec into their own classes under the existing
  tests.
- **Distribution.** Artifacts are built by JitPack from tags, unsigned and without an SBOM.
- **Three client implementations.** State the support level of each language.

## 8. Known limits, not covered here

Authentication, encryption and authorization of operator events; no fsync; single site; fixed groups; protocol changes
that are not rolling. See the [README](../../../README.md) and
[`overview.md`](../../architecture/overview.md). Authorization, when added, belongs in replicated state.

## Sources

- [`enterprise-review.md`](../reviews/enterprise-review.md): 2.1–2.4, 3, 7, 8
- [`snapshot-review.md`](../reviews/snapshot-review.md): 3, 4
- [`disk-load-plan.md`](disk-load-plan.md): 5
