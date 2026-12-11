# Coordinator Runtime

This document specifies the coordinator's concurrency architecture: the
long-lived tasks inside a coordinator process, the channels between them,
who owns mutable state, how a proposal travels from a caller to a committed
apply result, and what changes when leadership moves. It is the
implementation contract for the coordinator daemon (`coppice-coordinator`)
and the consensus seam (`coppice-consensus`).

It builds directly on decisions made elsewhere and does not restate them:
the Raft substrate and storage layer ([ADR 0002](../decisions/0002-openraft-with-custom-segment-storage.md)),
read-consistency classes ([ADR 0007](../decisions/0007-per-endpoint-read-consistency.md)),
event delivery ([ADR 0008](../decisions/0008-event-delivery-guarantees.md)),
fencing and reconciliation ([ADR 0009](../decisions/0009-fencing-and-reconciliation.md)),
terminal-job eviction ([ADR 0012](../decisions/0012-data-retention.md)),
and rebuild-by-learner-join ([ADR 0016](../decisions/0016-coordinator-rebuild-learner-join.md)).
The apply contract, the command catalog, and the `RejectionReason` taxonomy
this runtime drives live in [command-catalog.md](command-catalog.md); the
subsystem overview is [components.md](components.md); the HA model is
[high-availability.md](high-availability.md).

The governing design choice is **single-writer state ownership with
lock-free snapshot fan-out**: exactly one task mutates the state machine,
and everyone else reads immutable snapshots. Almost every hard property in
this document — no deadlock, no `&mut` held across an `.await`, serial
deterministic apply — falls out of that choice by construction rather than
by discipline.

## The consensus seam

The compiler-checked boundary lives in `coppice-consensus`. openraft types
never cross out of that crate; everything above it speaks the seam's own
vocabulary:

- **`Consensus`** — the async trait the rest of the coordinator programs
  against: `propose`, `read_index`, a status watch, membership operations,
  and `trigger_snapshot`. Per [ADR 0002](../decisions/0002-openraft-with-custom-segment-storage.md)
  this is a *thin adapter* over openraft, not an abstraction meant to swap
  Raft libraries.
- **`StateView` / `StateViews`** — an `Arc` snapshot of the state machine
  plus its applied index, published over a `tokio::sync::watch`. `StateViews`
  is the reader handle; `StateView` is one immutable point-in-time snapshot.
- **`ViewPublisher`** — the apply-side counterpart that publishes new views.
- **`EventBatch` / `EventTap` / `EventTapReceiver`** — non-blocking,
  apply-side event emission, **one batch per committed command** tagged with
  that command's log index, so the stream and its cursors are invariant under
  how openraft batches entries into apply requests. The tap carries a dense
  sequence so a dropped batch is recoverable as a synthesized gap
  ([ADR 0008](../decisions/0008-event-delivery-guarantees.md)).
- **`ConsensusError`** — split into *retryable* (`NotLeader`, `Timeout`,
  `MembershipInProgress`, `LearnerNotCaughtUp`) and *fatal* (`Shutdown`,
  `Fatal`).

**A deterministic rejection is not an error.** A committed command that
apply refuses is a *successful* propose result:
`Applied { log_index, outcome: Result<state::Applied, RejectionReason> }`.
`ConsensusError` is reserved for the cases where the command's fate is
genuinely undetermined or the node cannot act (not leader, timed out, shutting
down). This distinction is load-bearing everywhere downstream: the API maps a
`RejectionReason` to a user error, the scheduler maps it to "recompute," and
ingestion ignores benign ones — none of them treats a rejection as a fault.

## Task inventory

Every long-lived task in a coordinator process. "Leader-only" tasks exist on
every replica but self-gate on the status watch (see [Leader
transitions](#leader-transitions)); the unmarked tasks run identically on
followers, which is what lets followers serve reads and event streams.

| Task | Crate | Leader-only? | Owns | Wakes on |
| --- | --- | --- | --- | --- |
| openraft core + replication + election | `coppice-consensus` (openraft) | no | the Raft log, election, membership | its own internal machinery |
| Apply task | `coppice-consensus` | no | the mutable `StateMachine` (by value) | apply requests, view demand, cadence tick |
| API server | `coppice-coordinator` (handlers in `coppice-api`) | no | client connections | HTTP requests |
| Event fanout | `coppice-coordinator` | no | the reconnection ring, subscriptions | event-tap batches, subscribe/unsubscribe, recent-events queries |
| Derived stats | `coppice-coordinator` | no | the queue-bucket window ([ADR 0032](../decisions/0032-advisory-event-timestamps.md) tier 3) | its fanout subscription, a 30 s bucket tick |
| Usage history | `coppice-coordinator` | no (but only the leader has samples) | the per-node/cluster usage window ([ADR 0039](../decisions/0039-best-effort-node-usage-telemetry.md)) | a 30 s bucket tick |
| Agent gateway (session mgr + per-session tasks) | `coppice-coordinator` | accept: yes | agent sockets, session state | socket reads, router sends |
| Ingestion / normalizer | `coppice-coordinator` | yes | the ObservedSet diff, dedupe state | agent inbound reports |
| Dispatch loop | `coppice-coordinator` | yes | in-flight dispatch bookkeeping | the event stream |
| Scheduler driver | `coppice-coordinator` | yes | the current scheduling pass | its own loop + view updates |
| Housekeeping | `coppice-coordinator` | yes | the eviction cadence, the leader health monitor, and interval-charge renewal | a 60 s tick |
| Leaf renewal | `coppice-coordinator` | no | this replica's own cluster-owned machine-plane material at `<data_dir>/pki` ([ADR 0037](../decisions/0037-coordinator-discovery-and-self-converging-membership.md) §4) | a timer at ~2/3 of the served leaf's remaining lifetime |
| Snapshot builder | `coppice-consensus` | no | snapshot serialization/IO | openraft's `SnapshotPolicy`, or an explicit `trigger_snapshot` |

1. **openraft core + replication + election.** A black box. Its internal
   channels are its own business. It calls our storage layer (the segment
   files of [ADR 0002](../decisions/0002-openraft-with-custom-segment-storage.md))
   and our `RaftStateMachine` adapter, which is the only thing that talks to
   the apply task.

2. **Apply task** (in `coppice-consensus`, on *every* replica — followers
   included, since their reads and event streams derive from applied state).
   It is the **sole owner of the mutable `StateMachine`, held by value with
   no lock.** Because nothing else can name the value, holding `&mut` across
   an `.await` is impossible by construction, not by review. The task
   receives `ApplyRequest`s from the openraft state-machine adapter over a
   **bounded `mpsc(64)`** where the adapter awaits each reply — so
   backpressure lands on openraft replication, which is the correct pressure
   point for a serial apply loop. The loop is a `select!` over:
   - **apply requests** — apply each command via `StateMachine::apply` (sync,
     deterministic, bounded per the apply contract), emit events through the
     `EventTap`, `maybe_publish` a view, and reply;
   - **cursor advances** — blank (Raft no-op) and membership entries touch
     neither state nor the event stream, so the sm-adapter applies them itself
     and never forwards them as commands. But the published applied index must
     still advance past them (it is the read/event cursor — see "The two
     coordinates trap"), or a strong read whose `read_index` barrier lands on
     such an entry would block forever. So when a committed batch ends on one,
     the adapter sends an `ApplyRequest::Advance` carrying that batch's final
     index; the loop moves the cursor forward and lets the publish machinery
     carry the view up to it;
   - **view-demand wakeups** — a strong read is waiting on an index at or
     below the committed frontier;
   - **a cadence tick** — so a strong-read barrier resolves even when the log
     is idle.

   Snapshot requests are answered by publishing the current state and handing
   out the `Arc`; serialization happens in the snapshot-builder task, never
   on the apply task.

3. **API server** (every replica). Serves reads from views according to the
   [ADR 0007](../decisions/0007-per-endpoint-read-consistency.md) classes;
   forwards or redirects writes to the leader. The write path is
   `Consensus::propose`, mapping an `Applied.outcome` rejection to a
   user-facing error.

4. **Event fanout** (every replica). Consumes the `EventTapReceiver`, owns
   the [ADR 0008](../decisions/0008-event-delivery-guarantees.md)
   reconnection ring (bounded: 1 h / 1M events / 256 MiB), and manages
   subscriptions (capped; a subscriber whose receiver is gone is removed).
   Subscribers receive `(ordinal, event)` pairs — ordinals assigned per full
   batch before any filtering, so an event's `(index, ordinal)` identity is
   scope-invariant ([ADR 0032](../decisions/0032-advisory-event-timestamps.md))
   — and the ring backs `SubscribeEvents` catch-up on reconnect plus the
   tier-1 window behind `GetJobTimeline` (both queries on the fanout inbox).
   The fanout replays nothing itself: each `GET /api/v1/events` connection
   has its own task that pages the ring up to the head it subscribed at and
   then relays its live queue, ending on the shutdown watch
   ([ADR 0043](../decisions/0043-filtered-job-event-subscriptions.md)).
   Subscribers that ask for them also get a periodic progress bookmark.
   Exports the `proposer_skew` histogram.

5. **Derived stats** (every replica). Subscribes to the fanout (`All` scope)
   and counts queue transitions into 30 s rolling buckets (≤ 1 h retained,
   task-local — [ADR 0032](../decisions/0032-advisory-event-timestamps.md)
   tier 3), sampling queue depth from `views.latest()` at each bucket close —
   `sample_depth` counts jobs `Queued` plus jobs whose current attempt is
   `Accruing`, the identical predicate the overview's headline `depth` uses,
   so `history[].depth` matches it. Publishes the closed-bucket window over a
   watch the API's overview handler projects rates and history from. An
   event-stream gap drops the whole window: a bucket's presence is the claim
   its counts are complete. The rates are narrower than the depth predicate:
   `arrival_rate_per_minute`/`drain_rate_per_minute` count only `Queued`
   transitions, so a job opening an accrual counts as a drain without
   lowering `depth`.

6. **Usage history** (every replica). The sampling sibling of derived stats:
   at each 30 s tick it reads capacity and funded allocations from
   `views.latest()` and the freshest heartbeat `used` readings from the
   leader's in-memory usage sink, and closes one bucket per node plus a
   cluster bucket (≤ 1 h retained, task-local —
   [ADR 0039](../decisions/0039-best-effort-node-usage-telemetry.md)). It
   subscribes to nothing, so there is no coverage to lose: each bucket is a
   standalone reading, and a node that reported nothing records `used: null`
   rather than a zero. Nodes that leave the replicated state lose their
   window (and their sink entry) at the next close. Because agent sessions
   terminate on the leader, a follower's buckets carry capacity and allocated
   but never `used` — honestly absent, and deliberately not forwarded.
   Publishes over a watch backing the API's usage reads — and, through the
   same read, the `coppice_node_*` `/metrics` series, which `/metrics`
   renders directly from the live view at scrape time so a departed node's
   series disappears rather than freezing.

7. **Agent gateway.** A session manager plus one task per agent session.
   **Sessions terminate on the leader only** — a follower refuses an agent
   connection with a leader hint. The justification is not arbitrary: every
   inbound report must be normalized and proposed by the leader anyway (the
   ingestion boundary in [command-catalog.md](command-catalog.md#the-agent-report-ingestion-boundary)),
   so a follower-hosted session would only add a forwarding hop with no
   consistency benefit. Revisit only if leader connection fan-in becomes a
   *measured* bottleneck. Sessions re-fence with the new
   `(leader_term, node_epoch)` on every leader change ([ADR 0009](../decisions/0009-fencing-and-reconciliation.md)).

8. **Ingestion / normalizer** (leader-only). The boundary of
   [command-catalog.md](command-catalog.md#the-agent-report-ingestion-boundary):
   fencing check, dedupe by `(AttemptId, attempt_state)`, timestamping, and
   the ObservedSet diff — then `propose` (`RecordAttempt*`, `ReconcileNode`,
   `RegisterNode`). It ignores benign apply rejections (`StaleAttemptState`
   and the like) rather than treating them as failures. Two side effects
   ride alongside the proposals: *stop* verdicts are routed straight to the
   session (never the log), and a successful `RegisterNode` is followed —
   after a read-your-writes barrier on its log index — by the
   `RegisterAccepted` command that hands the agent its fresh epoch
   ([ADR 0009](../decisions/0009-fencing-and-reconciliation.md) step 2). It
   also marks node liveness (a shared map, not a channel) for the health
   monitor in housekeeping.

9. **Dispatch loop** (leader-only). Consumes the event stream. On an attempt
   reaching `Ready` it proposes `DispatchAttempt`, and **only after that
   applies** does it send `StartJob` — the commit-before-send ordering of
   [command-catalog.md](command-catalog.md#dispatchattempt). A crash in the
   window between commit and send reconciles as *lost*, never as an untracked
   container. On a `StopRequested` event it routes a `StopJob`, and on a
   `PreemptRequested` event a `PreemptJob` built from the event (the victim's
   declared notice; the stop path's grace is the `abort_grace` the agent
   journaled from `StartJob`) — ADR 0044 §4. After any
   event gap it resyncs by scanning the latest view for `Ready` attempts,
   pending aborts and pending preemptions; at-least-once delivery plus
   idempotent commands make the rescan safe. The live `StopJob` and
   `PreemptJob` are dropped when the node has no session, so the ingestion
   ObservedSet diff re-derives both on every session open, using the same
   predicates as the resync scan (`dispatch::attempt_has_pending_abort`,
   `dispatch::attempt_has_pending_preempt`: a `Running` current attempt with
   an unacknowledged `Priority`/`Relocation` record).

10. **Scheduler driver** (leader-only). A loop of: take `views.latest()`, run
   the CPU-heavy `Scheduler::schedule` pass in `spawn_blocking` (the trait
   stays *sync* — it is pure CPU over an immutable view), propose
   `CommitPlacements`, await the outcome. **At most one proposal is in flight
   by construction.** A rejection (`InvalidBatch`, `AccrualLimitExceeded`,
   `PerNodeAccrualExceeded`) is
   a recompute, the normal path of [scheduling-model.md](../scheduling/scheduling-model.md#operating-model).
   `expected_version` comes from `StateView::version()` — see the [two
   coordinates](#the-two-coordinates-trap) distinction. The pass's tuning
   knobs come from the node's `[scheduler]` TOML table, read once at startup
   and handed to `HeuristicScheduler::new` (node config per
   [ADR 0020](../decisions/0020-node-config-vs-replicated-policy.md); see
   [configuration.md](../operations/configuration.md)).

11. **Housekeeping** (leader-only, 60 s tick). Scans the view for terminal
   jobs past retention — measured from each job's `terminal_at_us`, never
   from submission, so a job that queued longer than the retention interval
   still gets the full interval after it finishes (KOI-1) — and proposes
   `EvictTerminalJobs` according to the configured `[history]` mode
   ([ADR 0012](../decisions/0012-data-retention.md)). A `[history]` section is
   **required** node config, never inferred from a missing backend; the only
   implemented mode today is `mode = "none"`, the ADR's explicit lossy mode:
   eviction is gated on the replicated `terminal_retention` TTL alone — no
   history write is claimed, and housekeeping logs the discard when it evicts.
   A future durable mode (issue #43) writes terminal jobs to the backing store
   first — an *external* network call, therefore outside apply, with retries —
   and proposes `EvictTerminalJobs` only once that write is durable: the
   history-write durability is sequenced *before* the evict proposal, never
   concurrent with it. Snapshot cadence is **not** housekeeping's job: openraft drives it
   from `SnapshotPolicy::LogsSinceLast(snapshot_log_entries)`, and purges
   behind it down to `max_in_snapshot_log_to_keep = snapshot_keep_log_entries`
   ([ADR 0002](../decisions/0002-openraft-with-custom-segment-storage.md)
   / [ADR 0017](../decisions/0017-log-manifest-truncation-and-purge.md):
   sealed segments are deletable only once a snapshot covers them). Both
   values come from `[raft]` in the node config and are passed through at
   node assembly (`coppice-consensus::node`); coalescing and retry live in
   openraft, and `Consensus::trigger_snapshot` remains for operators and
   tests that need a snapshot *now*. Duplicate
   evict proposals across a leader change are harmless — apply absorbs them
   (missing ids are skipped) — and in a future durable mode, duplicate history
   writes would be too (idempotent by job id).
   Eviction proposes in **capped batches**: each `EvictTerminalJobs` names at
   most `MAX_EVICTIONS_PER_COMMAND` (512) jobs, longest-overdue `terminal_at`
   first (ties by job id, so two leaders scanning the same state propose the
   same batch), and one pass proposes at most
   `MAX_EVICTION_BATCHES_PER_PASS` (16) such commands *sequentially*, leaving
   any remainder to the next tick — the backlog drains oldest first across
   ticks, and a rejection or error ends the pass rather than retrying the
   rest. Unbounded, a burst of jobs aging out together would be one
   multi-megabyte raft entry, one long serial apply, and one enormous
   `EventBatch` — which
   [ADR 0043](../decisions/0043-filtered-job-event-subscriptions.md) delivers
   as a single unsplittable SSE frame per raft index and the fanout ring holds
   as one item. 512 matches the scheduler's `max_placements_per_cycle`, so
   eviction is no longer the outlier; 16 batches a tick is ~11.8 M evictions a
   day against a ~1 M jobs/day design rate, so the cap is pure liveness — it
   delays an eviction, never makes one due. The same tick's **node-retention
   GC** (`EvictNodes`,
   [ADR 0041](../decisions/0041-graceful-scale-in-drain-and-node-eviction.md))
   follows exactly the same rule, longest-silent first, which additionally
   narrows a rejection's blast radius: apply rejects a whole `EvictNodes`
   batch if any one listed node turns out ineligible.
   The same tick is the **leader health monitor** of
   [command-catalog.md](command-catalog.md#declarenodelost): it seeds the
   liveness map on gaining leadership (grace) and proposes `DeclareNodeLost`
   for any node silent past `AGENT_LIVENESS_DEADLINE` that is still
   not yet drained (no `drain` record) or holds live allocations (the guard that stops re-declaring
   an already-lost node every tick). The deadline is a node-local constant
   today; [configuration.md](../operations/configuration.md) records it as
   replicated policy, where it migrates once the policy schema grows it.
   The same tick also runs **interval renewal**
   ([ADR 0046](../decisions/0046-interval-charging-for-unbounded-jobs.md)):
   it scans the jobs in `Attempting`, and for each current attempt that is
   `Running` with an interval-charged record whose runtime has reached the end
   of its paid intervals (`⌊(now − started_at) / seconds⌋ + 1 > paid`), it
   proposes an actor-less `RenewIntervalCharges` item carrying the observed
   `paid` count as a compare-and-set token, so a duplicate across a leader
   change is a no-op. The pass uses the same capped shape as eviction, most
   overdue first: at most `MAX_RENEWALS_PER_COMMAND` (512) renewals per
   command and `MAX_RENEWAL_BATCHES_PER_PASS` (16) commands per tick, all
   stamped with the one clock reading the scan used. Renewal lag is therefore
   at most one tick; a job that ends inside it pays the excess through its
   true-up's surcharge, and catch-up after a leader outage charges every
   missed interval in one step.

12. **Snapshot builder.** Serializes the `Arc`'d state handed out by the
    apply task and writes it through the storage layer, keeping CPU and IO
    off the apply path.

### Task and channel topology

```
  agents (RPC)                              clients (UI / CLI / HTTP)
      |                                                |
      v                                                v
+----------------------+                 +----------------------------+
|    Agent gateway     |                 |         API server         |
|   (leader accepts;   |                 |       (every replica)      |
|   one task/session)  |                 |  reads    <- StateViews    |
+----------------------+                 |  streams  <- event fanout  |
    |            ^                       +----------------------------+
    | inbound    | outbound per session               |
    | (mpsc 8192,| (mpsc 256, try_send;               | propose
    |  await)    |  full => disconnect)               |
    v            |                                    |
+--------------+ +-----------------+                  |
| Ingestion /  | | Session manager |                  |
| normalizer   | +-----------------+                  |
+--------------+    ^  command router                 |
    |               |  (mpsc 1024, await)             |
    | propose       |                                 |
    |        +------+--------+  +---------------+  +------------------+
    |        | Dispatch loop |  | Scheduler drv |  |   Housekeeping   |
    |        +---------------+  +---------------+  +------------------+
    |           | propose          | propose        | propose   \
    v           v                  v                v            v
 ~~~~~~~~ proposal admission: semaphore, 4096 in flight ~~~~~~  [history sink:
                          |                                     mode=none (only
                          v                                     mode today) —
        +--------------------------------------+               no write, TTL-
        | openraft core (black box):           |               gated evict
        | election, replication, log +         |               only. Future
        | segment storage, membership          |               durable mode
        +--------------------------------------+               (issue #43)
                          |                                     writes here,
                          |                                     BEFORE the
                          |                                     evict is
                          |                                     proposed]
                          | ApplyRequest (mpsc 64;
                          v  adapter awaits each reply)
        +--------------------------------------+
        |  APPLY TASK  (runs on every replica) |
        |  sole owner of mutable StateMachine: |
        |  apply -> emit events -> publish     |
        +--------------------------------------+
           |               |                |
           | view watch    | event tap      | snapshot Arc handoff
           | (overwrite)   | (mpsc 4096,    |
           v               v  try_send)     v
     [ StateViews ]  +--------------+  +------------------+
      read by: API,  | Event fanout |  | Snapshot builder |
      scheduler,     | ring 1h/1M   |  +------------------+
      dispatch,      +--------------+
      ingestion,        | per-subscriber queues
      housekeeping      | (mpsc 1024, try_send; full => gap)
                        v
        [ subscribers: clients via API; dispatch loop internally ]
```

Every solid `propose` edge funnels through the openraft core and comes back
out through the apply task; every read edge terminates at the `StateViews`
watch. The only edges *out* of the apply task are the view watch (overwrite),
the event tap (`try_send`), the snapshot `Arc` handoff, and the apply reply —
none of them can block apply. That is the whole safety argument, made precise
in [the deadlock-freedom invariant](#deadlock-freedom).

## State ownership and views

**Single writer, own-don't-share.** The apply task owns the `StateMachine` by
value. No mutex, no `RwLock`, no shared `&mut`. Every other task reads a
`StateView` — an `Arc<StateMachine>` plus its `applied_index` — over a
`tokio::sync::watch`, which is latest-wins by construction: a reader always
observes a complete, internally consistent snapshot and never a torn
mid-apply state.

### Publish policy

The apply task publishes a new view:

- **after an apply batch, when dirty and ≥ 100 ms have passed since the last
  publish** — this 100 ms is the bounded-read staleness ceiling; or
- **early, when a strong-read demand exceeds the published index.** Demand is
  registered by `StateViews::at_least(n)` through an `AtomicU64`
  max-demanded-index plus a `Notify`; an early publish is rate-limited to a
  **10 ms minimum spacing** so a burst of strong reads cannot turn the apply
  loop into a publish storm.

Idle wakeups — the demand `Notify` and the cadence tick, both arms of the
apply loop's `select!` — guarantee a strong-read barrier resolves even on a
cluster with an idle log, where no apply request would otherwise wake the
task.

### Clone-cost analysis

Publishing a view clones the state machine. That cost was the load-bearing
risk of this design, so it is worth the arithmetic.

The state targets **1M live jobs**. Jobs, attempts, allocations, and accrual
entries together come to roughly **3–4M ordered-map entries**; at a few
hundred owned bytes per entry that is **on the order of 1 GB**, and a deep
clone of that runs **hundreds of milliseconds to about a second** —
unacceptable against the 100 ms cadence, and already marginal (tens of ms)
around 100k jobs.

That arithmetic sat inside the documented operating envelope, so the escape
hatch this section used to only *name* has been taken:
[ADR 0028](../decisions/0028-persistent-state-maps.md) makes the four
job-scaled maps persistent (`imbl::OrdMap`). A whole-state clone is now O(1)
structural sharing regardless of job count; apply pays O(log n) path copying
per mutation (bounded by the recovery-replay benchmark); deterministic
ordered iteration and structural `Eq` are preserved. Snapshot capture reuses
the published view's clone, so a capture costs at most the one clone the
read path was going to pay anyway. The cadence/spacing machinery remains as
a bound on watch-channel churn, no longer as protection against clone cost.

Publishing is **instrumented**, as originally promised: a
`coordinator_view_clone_seconds` histogram, apply-batch and
snapshot-capture stall histograms, and state-size gauges, all behind the
`describe_metrics()`/`gather_metrics()` module pattern. Snapshot health rides
the same pattern: `coordinator_snapshot_build_seconds` (duration),
`coordinator_snapshot_last_index` (the log index the newest adopted snapshot
covers — seeded at startup from the snapshot recovery finds on disk, and read
against `coordinator_view_applied_index` for how far the log has run past it),
`coordinator_snapshot_age_seconds` (sampled, and absent until this process
adopts a snapshot rather than falsely zero after a restart — no durable stamp
carries a snapshot's wall clock), and
`coordinator_snapshot_failures_total{phase}` for builds and installs that
returned an error. Both gauges are written by the engine at the manifest flip,
the one moment adoption becomes a fact, so a snapshot that commits and then
fails its cleanup still reports a fresh age and index; the failure counter
rising *with* a climbing age is what distinguishes a replica that cannot
snapshot at all. These are served on the
`/metrics` endpoint mounted on the client API listener (issue #46): the recorder
is installed at bootstrap before consensus starts, so metrics accrue from the
first apply, and a periodic upkeep task drains the histogram buckets on a timer
independent of scrapes. The original trigger — sustained
`p99(coordinator_view_clone_seconds) > 25 ms`, or clone time exceeding 10%
of the interval between publishes — stands as the regression alarm for the
new representation, alongside the ignored release-mode test that bounds a
1M-job clone.

### The two coordinates trap

Two monotonic counters travel with every view and they must never be
interconverted:

- **Raft applied log index** — counts *every* applied log entry, including
  membership changes and blank/no-op entries. It is the cursor for read
  barriers and for event sequence numbers ([ADR 0007](../decisions/0007-per-endpoint-read-consistency.md)
  / [ADR 0008](../decisions/0008-event-delivery-guarantees.md)).
- **`StateMachine.version`** — counts *applied commands* (accepted or
  rejected). It is the scheduler's `expected_version`
  ([command-catalog.md](command-catalog.md#version-and-expected_version)).

`StateView` exposes both. They advance at different rates (a membership entry
bumps the log index but not `version`), so treating one as the other silently
corrupts either a read barrier or a scheduling precondition. There is no
conversion function on purpose.

## Channel inventory

Every channel in the coordinator, and every one is bounded. "Policy when
full" is the crux: it is what makes the blocking graph acyclic.

| Channel | Producer → consumer | Type | Capacity | Policy when full |
| --- | --- | --- | --- | --- |
| apply requests | openraft sm-adapter → apply task | mpsc | 64 | **await** (backpressure into openraft replication) |
| proposal admission | proposers → openraft | semaphore | 4096 in-flight | **await permit** (backpressure to proposers) |
| event tap | apply task → fanout | mpsc | 4096 batches | **`try_send`; on full DROP the batch** — the receiver synthesizes a gap from the dense tap sequence ([ADR 0008](../decisions/0008-event-delivery-guarantees.md) drop+gap). Apply NEVER awaits fanout. |
| fanout ring | fanout-internal | ring | 1 h / 1M events / 256 MiB (approximate) | **evict oldest** — it is a reconnection buffer, not history; backs `SubscribeEvents` catch-up and the `GetJobTimeline` tier-1 window ([ADR 0032](../decisions/0032-advisory-event-timestamps.md) tier 1) |
| per-subscriber queue | fanout → subscriber (internal task, or an event connection task) | mpsc | 1024 | **`try_send`; on full mark the subscriber gapped**, drop its backlog, deliver `Gap{earliest_available}`; a progress bookmark that does not fit is skipped, never a reason to gap; a closed receiver removes the subscriber; client resyncs via query ([ADR 0008](../decisions/0008-event-delivery-guarantees.md)) |
| event stream queue | event connection task → SSE handler | mpsc | 64 | **`send().await`, raced against the shutdown watch and the client hanging up** — a slow client parks its own connection task, which backs up its per-subscriber queue and gaps *that* subscriber only ([ADR 0043](../decisions/0043-filtered-job-event-subscriptions.md)) |
| queue-window watch | derived stats → API server | watch | latest-value | **overwrite** — the overview projects rates/history from whatever window is current ([ADR 0032](../decisions/0032-advisory-event-timestamps.md) tier 3) |
| agent inbound | session tasks → ingestion | mpsc (shared) | 8192 | **await** ⇒ the session stops reading its socket ⇒ TCP backpressure to the agent. Never touches apply. |
| agent outbound | router → per-session | mpsc | 256 | **`try_send`; on full DISCONNECT the session** — commands are idempotent and reconciliation ([ADR 0009](../decisions/0009-fencing-and-reconciliation.md) ObservedSet) heals on reconnect |
| command router | dispatch/ingestion → session manager | mpsc | 1024 | **await** (producers are leader-only loops that tolerate backpressure) |
| session control | session accept/close → session manager | mpsc | 64 | **await** (open/close notifications from per-session tasks; tiny and bursty, never on the apply path) |
| view / status / shutdown watch | various | watch | latest-value | **overwrite** (lossy by design, latest wins) |

### Deadlock-freedom

**Invariant: the blocking-edge graph is acyclic, and no blocking edge points
*into* the apply task.**

Consider only the *await-on-full* edges (an `mpsc` send that awaits, a
semaphore permit acquisition). `try_send`, watch-overwrite, ring-evict, and
disconnect-on-full are non-blocking and cannot participate in a wait cycle.
The apply task's only outbound edges are the event tap (`try_send`), the view
watch (overwrite), the snapshot `Arc` handoff (non-blocking), and its reply to
the adapter. **Apply never awaits a full channel.** Therefore apply can always
make progress, and since every cycle would have to pass through some task's
blocking edge, no cycle can route through apply.

The one non-trivial cycle candidate is:

```
ingestion --propose--> openraft --apply req--> apply
   ^                                             |
   |                                             | event tap
   +----------- fanout <-- subscriber <----------+
```

It looks circular, but it is not a *blocking* cycle: the apply→fanout edge is
the event tap, which `try_send`s and **drops on full**. Apply never waits on
fanout, so back-pressure cannot propagate from a slow subscriber back into
apply and stall ingestion's proposals. The cycle is broken exactly at the tap.
The same argument covers the agent path: agent-inbound backpressure stops at
the *session socket* (TCP), never reaching apply.

## Proposal lifecycle

End to end, for any proposer:

1. **Build the command.** Ids and timestamps are minted proposer-side per the
   apply contract ([command-catalog.md](command-catalog.md#apply-is-a-pure-function-of-state-command)) —
   apply never generates either.
2. **Acquire an in-flight permit** from the proposal-admission semaphore
   (4096). This is the only backpressure a proposer feels from consensus.
3. **Leader check inside openraft `client_write`.** On a follower, openraft
   returns `ForwardToLeader`; the seam maps this to the retryable
   `NotLeader { leader_hint }`, and the API forwards or redirects per
   [components.md](components.md#external-api-layer).
4. **Replication → commit.** openraft appends, replicates to a quorum, and
   commits.
5. **Apply.** The adapter hands the committed entry to the apply task over the
   `mpsc(64)`; the apply task applies it, emits events, `maybe_publish`es a
   view, and replies.
6. **Resolve.** `client_write` resolves; the seam returns
   `Applied { log_index, outcome }`.
7. **Map the outcome.** The waiter interprets `outcome`: the API turns a
   `RejectionReason` into a user error, the scheduler turns it into a
   recompute, ingestion ignores benign rejections.

**Waiter cleanup on leader change.** openraft resolves *every* in-flight
`client_write` with `ForwardToLeader` the moment leadership is lost; the seam
maps that to the retryable `NotLeader`. Waiters therefore **never hang** — a
step-down cannot orphan a proposal.

**The unknown-outcome window.** A `Timeout` (or a step-down mid-proposal)
means the outcome is genuinely *unknown* — the command may still commit later.
Safe re-proposal rests entirely on the catalog's idempotency points: a
job in `SubmitJobs` repeated with its client-minted id and identical spec is an
accepted no-op (ADR 0026 — this covers the *client's* retry at the request
boundary, not just re-proposal of the same command), a re-observed attempt
transition rejects as `StaleAttemptState`, an evict skips already-missing ids.
Every re-proposal resolves to a deterministic rejection or no-op, so a retry
after an unknown outcome can never double-apply.

## Read paths

The three [ADR 0007](../decisions/0007-per-endpoint-read-consistency.md)
classes map onto the runtime as follows. Followers run the apply task, the
view publisher, and the fanout *precisely so* these paths work off-leader.

- **Strong.** `Consensus::read_index()` on the leader (the quorum/lease check)
  yields a committed index `n`; the server then awaits `views.at_least(n)` and
  serves from that view. Latency is bounded by the demand-publish spacing
  (10 ms) plus apply catch-up — never unbounded, because the demand `Notify`
  wakes the apply task immediately.
- **Bounded-stale.** A follower serves `views.latest()`; the response carries
  `applied_index` and `known_committed` (from the status watch), so staleness
  is *surfaced*, not hidden. A follower that cannot bound its lag —
  partitioned, or installing a snapshot — rejects with a redirect to the
  leader.
- **Eventual.** In today's `none` history mode (`[history] mode = "none"`,
  [ADR 0012](../decisions/0012-data-retention.md)) there is no durable sink
  for this class to serve from: a job evicted from
  replicated state answers 404 on state-backed reads, and ring-backed reads
  (the event fanout, the timeline) remain best-effort, bounded by the ring's
  own window rather than by retention. A future durable mode would serve this
  class from an external history store, outside consensus entirely, so an
  evicted job would remain queryable there (issue #43).

## Leader transitions

**Leader-only tasks self-gate; nothing is killed.** Each leader-only task
waits on the status watch (`wait_for(role.is_leader())`), then runs its body
under a `select!` on the status change and the shutdown watch. There is **no
supervisor that kills tasks**: a task always stops at an `.await` point *it
chose*, never mid-invariant. That is what makes leadership handoff safe
without distributed locks.

**On gaining leadership:**

- the scheduler driver, housekeeping, dispatch, and ingestion loops start;
- the agent listener begins accepting sessions;
- every command a session sends carries the new `leader_term` (re-fence,
  [ADR 0009](../decisions/0009-fencing-and-reconciliation.md));
- **dispatch resyncs from the current view before trusting the event stream**
  — it scans for `Ready` attempts and pending aborts, because events emitted
  under the previous leader may predate this task's subscription.

**On losing leadership:**

- in-flight proposals fail retryable (`NotLeader`, per the lifecycle above),
  so no waiter hangs;
- the scheduler abandons its pass — its `CommitPlacements` would fail anyway;
- housekeeping's `EvictTerminalJobs` proposal may fail on the term change —
  harmless, because the next leader re-scans and re-proposes idempotently
  ([ADR 0012](../decisions/0012-data-retention.md)); in a future durable mode,
  a completed history write whose evict proposal then fails is equally
  harmless for the same reason;
- the session manager closes agent sessions; agents rediscover the leader and
  re-register. A deposed leader's already-sent `StartJob`/`StopJob` **fail
  closed at the agents** on the term check ([ADR 0009](../decisions/0009-fencing-and-reconciliation.md)).

**Step-down mid-proposal and the unknown-outcome window** are covered by
fencing plus idempotency: a command committed under the old term either
applied on every replica or on none, so state cannot diverge, and any
re-proposal by the new leader resolves deterministically (above).

**Shutdown order** (one flip, then drain in dependency order):

1. flip the shutdown watch;
2. the API and agent listeners stop accepting new work;
3. the leader-only loops drain and exit at their chosen await points;
4. derived stats exits (it subscribes to the fanout, so it drains first),
   then fanout closes its subscribers;
5. openraft shuts down — the apply task drains its request queue and exits
   when the adapter drops the `mpsc(64)`;
6. the storage layer flushes and closes.

**Every drain step is bounded**, and the bound is correctness, not politeness.
Steps 2-4 wait for in-flight handlers to finish, but a handler parked on a
consensus write (`propose`, `change_membership`, a view wait) is released only
by step 5 — so on a replica that cannot commit when the watch flips (quorum
lost, leader unreachable), an unbounded drain is a deadlock, not a slow stop:
the daemon never exits and `systemctl stop` hangs until `TimeoutStopSec`
SIGKILLs it (issue #111). `runtime::run` therefore gives its whole task-join
sequence one absolute deadline, `SHUTDOWN_DRAIN` (10 s), naming and dropping
any task still running at it, and `bootstrap` bounds tonic's graceful shutdown
of the raft/admin transport with `RAFT_SERVER_DRAIN` (5 s) before proceeding to
step 5. Dropping such a request is safe: it is blocked on exactly the step the
wait is delaying, and its caller retries against a coordinator that is still up.

## Traps appendix

Each hazard and the by-construction reason it cannot bite:

- **No `&mut StateMachine` across an `.await`.** The apply task owns the state
  by value and nothing else can name it — ownership, not review discipline.
- **Event emission happens inside apply but never blocks it.** The event tap
  `try_send`s and drops on full, synthesizing a gap; apply never awaits
  fanout.
- **The `[history]` mode is declared config, never inferred.** A missing
  `[history]` section is a startup error; today's only implemented mode,
  `mode = "none"`, is the ADR's explicit lossy mode and never claims a
  durable write. A future durable mode's history-store write would sit
  outside apply and be sequenced before the evict — a proposer-side
  obligation of housekeeping, with `EvictTerminalJobs` proposed only after
  the write is durable ([ADR 0012](../decisions/0012-data-retention.md),
  issue #43).
- **openraft types are confined to `coppice-consensus`.** The `Consensus`
  seam is the only surface; a rejection is a successful `Applied` result, not
  a `ConsensusError`.
- **Followers run apply, views, and fanout.** The topology is leader-only
  *only* where the table marks it; every read and event path works off-leader
  by design.
