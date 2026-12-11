# Command Catalog and Apply Contract

This document is the authoritative catalog of every command in the Raft log
and the precise contract under which `StateMachine::apply` executes them. The
protobuf schema (ADR
[0003](../decisions/0003-protobuf-serialization-and-cluster-version-gates.md))
is frozen from this catalog as `coppice.command.v1`
(`proto/coppice/command/v1/command.proto`, evolved per
[schema-style](schema-style.md)); the code-side anchor is
`crates/coppice-state/src/command.rs` and `apply.rs`.

Settled inputs, not re-decided here: the three state machines and abort
semantics ([ADR 0013](../decisions/0013-job-attempt-allocation-state-machines.md)),
accruing allocations and commit-order funding
([ADR 0014](../decisions/0014-accruing-allocations-replace-reservations.md)),
fencing and reconciliation
([ADR 0009](../decisions/0009-fencing-and-reconciliation.md)), commanded
eviction ([ADR 0012](../decisions/0012-data-retention.md)), cost-based soft
quotas ([ADR 0005](../decisions/0005-cost-based-soft-quotas.md)) with the
fixed-point arithmetic of
[ADR 0019](../decisions/0019-deterministic-quota-arithmetic.md).

## The apply contract

### Apply is a pure function of (state, command)

`apply(state, command) → (state′, result)` — nothing else. Recovery replays
committed commands from a snapshot, so any dependence on anything but the
two arguments is a divergence bug. Concretely:

- **No wall clock.** Every command that needs a time carries it as an
  explicit `*_at` field (a `Timestamp`), stamped by the proposer.
  Apply only ever reads timestamps out of the command — never
  `Timestamp::now()`.
- **No randomness, no id minting.** Every `JobId`, `AttemptId`,
  `AllocationId`, and `GroupId` is minted by the proposer and carried in the
  command. Apply never generates an identifier — this is why a retry
  resolution returns the job to `Queued` rather than creating the next
  attempt: the fresh `AttemptId` belongs to the next `CommitPlacements`.
- **No unordered iteration.** All state collections are `BTreeMap`; where
  the ADRs demand an order other than key order (funding), the order is an
  explicit part of state (the per-node accrual queue, keyed by commit
  sequence).
- **No panics on bad input, ever.** A command that cannot be applied is a
  rejection (below), not a crash. All arithmetic is saturating
  (`coppice_core::quota`, `Resources` helpers).

### Rejection semantics

A command that fails validation **was still committed to the log on every
replica** — Raft already accepted it; only application can refuse it. The
contract:

- A failed command applies as a **deterministic no-op**: no state field
  changes except `version`.
- The apply result is `Result<Applied, RejectionReason>`. `RejectionReason`
  is a closed taxonomy (see the table at the end); every replica computes
  the identical rejection for the identical command. The proposer observes
  the rejection **through the apply result on the leader** (the client
  response / scheduler feedback path), never by comparing state across
  replicas — state never diverges, so it cannot carry the signal.
- **`version` bumps on rejection too.** `version` counts applied log
  entries, accepted or not, so it is a stable coordinate for
  `expected_version` and for read-consistency cursors (ADR 0007/0008).
- Validation runs **before** any mutation. Apply for each command is
  organized as a read-only validation phase that either produces a
  rejection or a plan whose application is infallible. There is no partial
  application: a rejected command has zero effects, including inside
  batches. The one command judged per item is `SubmitJobs` (ADR 0048): there
  each job is validated and applied on its own, a refused job has zero
  effects, and the command reports an outcome per job.

Proposers are expected to pre-validate (the API rejects bad submissions
synchronously; the leader's ingestion layer drops stale agent reports), so
apply-time rejections are the backstop for races — two commands in flight
where the earlier one invalidates the later — and for proposer bugs. Both
are normal operation, not exceptional control flow.

### `version` and `expected_version`

`CommitPlacements` carries the `expected_version` its scheduler snapshot was
taken at, per the "assign these jobs to these nodes under this expected
state version" rule in
[high-availability.md](high-availability.md). Its semantics:

- **Semantic validation is authoritative, not version equality.** Every item
  in the batch is re-validated against *current* state (job still `Queued`,
  node accepting placements, allocation still `Accruing`, ids fresh, capacity sane,
  accrual cap respected). If every item passes, the batch commits even if
  `version` has advanced past `expected_version`. Rationale: `version`
  bumps on *every* command, including `SubmitJobs` that cannot invalidate a
  placement; strict equality would starve the scheduler on any busy cluster.
  [scheduling-model.md](../scheduling/scheduling-model.md) says failed
  proposals are normal — it does not say all proposals fail. A rejection
  must mean "the world changed in a way that invalidates these decisions",
  and the per-item checks are exactly that predicate. `expected_version`
  remains in the payload as the audit/debugging record of what the
  scheduler saw.
- **All-or-nothing per batch, with per-item diagnostics.** If any item fails,
  the whole batch rejects with `InvalidBatch`, listing `(item index,
  reason)` for every failing item. A batch is one atomic re-plan: its
  placements may depend on capacity its revocations free, its quota charges
  land together, and the accrual-cap check is a property of the batch as a
  whole. Applying the valid subset would commit a cluster state the
  scheduler never computed and reasoned about; rejecting the whole batch
  costs one recomputation, which the scheduler's operating model already
  treats as routine.

### The agent-report ingestion boundary

**Raw agent messages are not commands.** The leader runs a normalization
layer between the agent protocol (`coppice_proto::agent`) and the log:

1. **Fencing check** (ADR 0009): reports carrying a stale `node_epoch` are
   demoted to reconciliation input; they never become attempt-progress
   commands.
2. **Dedupe** by `(AttemptId, attempt_state)`: the attempt machine is
   monotonic, so the normalizer proposes at most one command per attempt
   per state. Duplicates that slip through (leader change mid-stream) are
   caught deterministically at apply by the same monotonicity check and
   reject as `StaleAttemptState` — a benign rejection the proposer ignores.
3. **Timestamping**: the leader stamps `observed_at` on the command at
   proposal time. Apply never asks what time it is.
4. **Decision-making**: anything judgement-shaped is resolved *before* the
   log. The ObservedSet diff (adopt / stop / lost) is computed by the
   leader; the command carries the verdicts. Outcome classification
   (`PullFailed { user_error }`) is resolved by the normalizer from error
   detail. Lost-attempt runtimes are computed by the normalizer and carried
   in the command.

The commands in the *agent ingestion* section below are therefore already
deterministic facts ("this attempt was observed running at T"), and apply's
only job is to order them against everything else in the log and fold them
into state.

The "stop" verdict of the ObservedSet diff never appears in a command: a
running container with no replicated intent has, by definition, nothing in
state to mutate. The leader sends `StopJob` directly (the agent journals a
tombstone); replicated state is untouched. The same direct route re-sends
a pending abort's `StopJob` when a session opens: the live send at
`StopRequested` is dropped for a node with no session, so the ObservedSet
diff stops any running allocation whose attempt is the job's current one and
whose job has `abort_requested` set.

A **delivered notice** (ADR 0044 §3) is not an attempt state, so it rides
its own report arm, `AttemptNotice`, rather than a repeated `Running`
status (which the dedupe above drops), and is repeated as
`ObservedAllocation.notice` in the ObservedSet after a reconnect. Both
normalize to `RecordAttemptNotified`, carrying the time *remaining* as a
duration: the leader stamps `observed_at` with its own receive time and the
deadline is `observed_at + remaining`, so no agent wall-clock time enters
the log. The normalizer proposes it only when it would change the record
(none yet, unacknowledged, or an earlier deadline), and for an attempt
still `Dispatching` in the view it proposes the `Running` transition first
(`RecordAttemptStarted`, or the ObservedSet's `ReconcileNode` adoption),
since apply records a notice only for a `Running` attempt.

### The funding algorithm

Funding is deterministic bookkeeping in the apply loop (ADR 0014). Exactly:

- **Order.** `StateMachine.next_allocation_seq` is a monotonic counter in
  replicated state; every allocation created by `CommitPlacements` takes the
  next value as its `seq`. `seq` is the tie to log order: allocation A was
  committed before B iff `A.seq < B.seq`. **Commit order means `seq` order,
  never `AllocationId` order** — ids are UUIDs and their ordering is
  meaningless and nondeterministic across histories.
- **The queue.** `accrual_queue: BTreeMap<(NodeId, seq), AllocationId>`
  holds exactly the allocations in state `Accruing`, keyed so that a range
  scan over one node yields its accruing allocations in commit order. The
  queue is part of replicated state and of state equality.
- **The trigger.** Whenever capacity on node N becomes free during apply —
  an allocation on N is `Released` (attempt terminal, abort, revocation,
  node re-registration growing capacity) — apply runs one **pledge pass**
  over N.
- **The pledge pass.** Compute N's free capacity (advertised capacity minus
  the `funded` vectors of all non-`Released` allocations on N, saturating).
  Walk N's accrual queue in ascending `seq`. For each allocation, pledge
  per-dimension `min(free_d, requested_d − funded_d)`, add it to
  `funded`, subtract it from `free`. Partial pledges accumulate
  monotonically; `funded` never decreases while the allocation lives. The
  head of the queue takes what it needs of each dimension before anything
  flows to the next — dimensions it doesn't need flow past it.
- **`Funded` flips** when `funded == requested` on every dimension. The
  allocation leaves the accrual queue and becomes stable: funded
  allocations are never revoked in v1.
- **The `Ready` barrier** is an AND over the placement group: when an
  allocation flips `Funded`, apply checks every *live* (non-terminal)
  attempt in the same `GroupId`; if each has all of its allocations
  `Funded`, all of the group's `Accruing` attempts flip to `Ready` in the
  same apply. In v1 every group is a singleton (`GroupId` = the job's id),
  so the barrier is per-attempt; the evaluation is written over the group
  from day one so gang scheduling adds members, not mechanism.
- Nodes that are drained (a `drain` record) keep funding their
  existing accruing allocations — drain blocks *new placements*, not the
  completion of committed holds. A *lost* node's allocations are all
  released with the attempts, so no pledge pass runs there.

### Resolution on attempt `Terminal`

The job carries the id of its one in-flight attempt via `Attempting(id)`
(ADR 0030); there is no job-level `Finalizing` rest state. Every attempt end
resolves the job in the same apply that lands the attempt's
`Terminal(outcome)`, and the resolution rules live **here, in apply** —
never in the agent (ADR 0013). On an attempt reaching `Terminal(outcome)`
the same apply resolves the job:

1. **Truth wins the race.** The recorded terminal state derives from the
   outcome that actually ended the attempt. `Aborted` job state is reached
   only when the attempt outcome is `Aborted` — a container that exited
   naturally while an abort was in flight keeps its real outcome
   (`Succeeded` for exit 0, `Failed` otherwise), with `abort_requested`
   still visible in history.
2. **Abort wins over retry.** If `abort_requested` is set, resolution never
   returns the job to `Queued`, whatever the outcome class. (The only
   non-`Aborted` terminal a pending abort can produce this way is the
   truth-wins case above, or `Aborted` job state when a revocation raced
   the abort — a combination the ordered log makes unreachable, specified
   for completeness.)
3. **`Revoked` and `Preempted` requeue free.** Job returns to `Queued`;
   `retries_used` is not incremented, for every `PreemptReason`, and there
   is no cap on how often a job is preempted (ADR 0044 §2). Both are
   `Platform`-class, so true-up's refund fraction (ADR 0029) is 1000:
   `Revoked` is pre-`Running` and returns the full (decayed) charge, and a
   `Preempted` attempt that ran is refunded its unused charge in full. A
   pending abort still wins (rule 2): a preempted attempt that raced an
   abort ends the job `Aborted`, the attempt keeping its `Preempted`
   outcome.
4. **Retry policy** for everything else:
   - `Success` → job `Succeeded`.
   - `UserError` outcomes (including all three limit breaches, ADR 0033) →
     retried only if the job's retry policy opts in (`retry_user_errors`)
     and `retries_used < max_retries`;
     otherwise `Failed`.
   - `Platform` outcomes → retried while `retries_used < max_retries`;
     otherwise `Failed`.
   - A retry is: `retries_used += 1` (except `Revoked` and `Preempted`), job → `Queued` —
     the state transition drops the attempt id. The next attempt is created
     by a future `CommitPlacements`.
5. **Quota true-up** (ADR 0019, refund fraction per ADR 0029) runs in the
   same apply: actual cost is computed from the rate and multiplier stored
   in the attempt's charge record (policy edits never retroactively
   reprice); an attempt that never reached `Running` has actual cost zero;
   the refund is `unused × f / 1000` where `f` is the fraction recorded on
   the charge record at placement, decayed from charge time to the
   command's timestamp; every ancestor entity is touched then settled. `f`
   is always 1000 (full refund) unless the attempt reached `Running`, the
   outcome's `OutcomeClass` is not `Platform`, and the job declared an
   enforced `max_runtime` — otherwise the recorded `refund_fraction_milli`
   applies. For an interval-charged (unbounded) attempt the full refund
   of the unused tail is split by when it was charged: up to
   `last_tranche` of it decays from `charged_at` (the latest charge,
   placement or renewal), and any remainder — an attempt that exited just
   before a renewal whose outcome applied after it — decays from
   `prior_charged_at`, the charge before that. This is exact unless the
   report delay reaches back past the previous charge, where the oldest
   part slightly over-refunds (per-tranche history would grow without
   bound). A run past its paid intervals bills the excess through the
   existing surcharge (ADR 0046).
6. **Allocations release** in the same apply, running the pledge pass on
   each affected node.
7. **Terminal timestamp.** A resolution that lands terminal stamps the
   job's `terminal_at` from the resolving command's proposer timestamp —
   an abort's `requested_at`, an outcome or reconcile report's
   `observed_at`, a loss declaration's `declared_at`. A requeue
   leaves it unset. The `EvictTerminalJobs` retention clock (ADR 0012)
   runs from this stamp, never from `submitted_at`: a job may
   legitimately queue longer than the retention interval before it runs.

The job stays `Attempting(id)` for the whole attempt lifetime, including the
window between `RecordAttemptExited` (exit observed) and
`RecordAttemptOutcome` (outcome recorded) — that window is the *attempt*
resting in `Finalizing`, not the job. The job itself changes state exactly
once, atomically, when the attempt reaches `Terminal`.

### Idempotency under replay

Replay safety follows from purity plus explicit idempotency points:

- Snapshot-then-replay reproduces state exactly because every apply is a
  function of (state, command) — the determinism harness
  (`crates/coppice-state/tests/`) asserts replica equivalence and
  mid-stream snapshot equivalence on generated command sequences.
- *Re-proposal* (the same logical fact proposed twice, e.g. across a leader
  change) is absorbed by monotonicity: duplicate attempt-progress commands
  reject as `StaleAttemptState`; duplicate `EvictTerminalJobs` entries skip
  already-evicted ids; a duplicate job in `SubmitJobs` with the identical spec is an
  accepted no-op — the job id is client-minted and is the submission's
  idempotency identity (ADR 0026), so this same point also absorbs a
  *client retry* after an unknown outcome, not just command re-proposal.
  Every duplicate resolves to a *rejection or no-op that is itself
  deterministic*, so replicas agree on the non-effect.

### Events

Each accepted command returns the list of change events it produced
(`JobStateChanged`, `AttemptStateChanged`, `AllocationFunded`,
`StopRequested`, `PreemptRequested`, `AttemptNotified`, …). Events are **derived output, not state**: they feed the
ADR 0008 event fanout and the coordinator runtime (dispatch and stop
signals), are produced deterministically, and are never read back by apply.
`StopRequested` is how apply tells the runtime "this abort needs a `StopJob`
sent" without doing I/O itself; `PreemptRequested` does the same for a
scheduler preemption's `PreemptJob` (ADR 0044 §4).

---

## Command catalog

Field types below are the frozen vocabulary for the proto task: ids are
UUIDs (16 bytes), timestamps are `int64` Unix µs named `*_at_us`, resource
vectors are `Resources`, cost quantities are `uint64` µCU (`CostUnits`),
fixed-point weights/multipliers are `uint64` Q32.32, the decay factor is
`uint64` Q0.64 (ADR 0019). Every command is one arm of the versioned
envelope `Command { version, oneof body }` (ADR 0003); all v1 commands are
cluster-version 1.

These are the **proto** field names and types, and they are unchanged. The
Rust domain types drop the `_us` suffix and carry a `Timestamp` or a
`Duration` instead (`submitted_at_us: int64` on the wire is
`submitted_at: Timestamp` in `coppice-state`); `coppice_proto::convert`
maps between them at the boundary. See `coppice_core::time`.

Every **API-proposed** command additionally carries
`actor: Actor { principal: string, groups: string[], operator_cert: bool,
auth_disabled: bool }`, transcribed by the API layer from the verified token
or operator certificate ([ADR 0023](../decisions/0023-scoped-role-bindings.md)).
`auth_disabled` marks a node running the formally-supported open posture,
where every request resolves to a static anonymous actor with implicit
unscoped admin: auth posture is node config, and apply may never read node
config, so the posture rides *in* the actor. Together with `operator_cert`
it is the pair of implicit unscoped-admin grants — neither representable in,
nor revocable through, the bindings list. The field is **optional** on the
wire, and that optionality is the structural distinction between an
API-originated command and an internal proposal: a command with no actor
carries the system's own authority and skips the check entirely. Apply
re-checks the actor's authority against the replicated bindings and job
ownership in its read-only validation phase — a pure lookup, rejecting
`PermissionDenied` — so authorization races resolve in log order. The
actor-carrying commands are `SubmitJobs`, `AbortJobs`, `UpdateJobMetadata`,
`SetNodeDrain`, `EvictNodes`, `ConfigureQuotaEntity`, `UpdatePolicy`,
`UpdateAuthorization`, and `BumpClusterVersion`; internal proposers
(scheduler, ingestion, node lifecycle, housekeeping) carry no actor and their command types are not
reachable through the API.

### API-proposed

#### `SubmitJobs`

| | |
| --- | --- |
| Proposer | API layer (`POST /api/v1/jobs`), after synchronous admission checks — the leader splits a submission's accepted jobs into commands of at most `MAX_JOBS_PER_COMMAND` (128) jobs and 1 MiB encoded, proposed in order (ADR 0048) |
| Payload | `jobs: [JobSubmission { job, multiplier }]` in request order, plus one `actor: Actor` and one `submitted_at_us` for the whole submission. Each `job: Job` (id — **client-minted**, the job's idempotency identity per ADR 0026 —, image, `requests: Resources`, `priority: PriorityClass` (an `int32` on the wire), `max_runtime_us: optional uint64`, `quota_entity: QuotaEntityId`, `retry: RetryPolicy { max_retries: u32, retry_user_errors: bool }`, `env: JobEnv` — an immutable `BTreeMap<String, String>` set only at submission, written on the wire as `repeated EnvVar { name, value }` in ascending name order, never a proto `map`; `preemption: PreemptionSpec { preemptible: bool, notice_us: optional uint64, notice_signal: NoticeSignal }` — ADR 0044 §1, absent = all defaults, the signal a closed enum of `SIGHUP`/`SIGINT`/`SIGUSR1`/`SIGUSR2`/`SIGTERM`), `multiplier: PriorityMultiplier` (Q32.32 — the API resolves the user's `priority` through the replicated multiplier table at proposal time; apply never sees the raw class in arithmetic, per ADR 0019; per job, since classes may differ within a submission) |
| Validation | **Whole command:** `jobs` is non-empty and holds at most `MAX_JOBS_PER_COMMAND` jobs, else `InvalidCommand` — the only rejection of the command as a whole. **Per job**, each judged on its own (a job id already seen earlier in `jobs` → `DuplicateJobInSubmission`, so no job's verdict depends on another's insert): `abort_requested` unset; `env` satisfies `coppice_core::env::validate` (at most 64 variables, POSIX portable names none of which starts with the reserved `COPPICE_` prefix — ADR 0044 §2, UTF-8 values, and a 32 KiB total-bytes bound). An absent `preemption.notice_us` resolves to the replicated `preemption_notice_floor` before anything else, so the stored job always carries a concrete notice (ADR 0044 §1). If `job.id` is already in state (including terminal jobs not yet evicted): identical client-supplied spec, `env` included, from the original submitter → **accepted no-op** (idempotent resubmission, no events — the retryer observes success and the original job; the no-op still re-checks the actor's submit authority at its own log position, per the revocation guarantee, but never changes `submitted_by`); different spec → `SubmitSpecMismatch` (the comparison uses the resolved notice, so a retry that again omits it matches); identical spec from an authorized actor whose principal is not the job's `submitted_by` → `SubmitSpecMismatch` (ADR 0026 amendment; authority is checked first, so an unauthorized actor gets `PermissionDenied`). A retry is never subject to the id-window check below. Otherwise `job.id` is a UUIDv7 whose timestamp lies at most `JOB_ID_MAX_AGE` (24 h) before and `JOB_ID_MAX_AHEAD` (5 min) after the command's `submitted_at` (ADR 0026 amendment), the notice satisfies `preemption_notice_floor ≤ notice ≤ preemption_notice_cap` (re-checked here because policy may have moved since the API checked it), `quota_entity` exists and the actor holds `submitter` (or higher) over it (ADR 0023). |
| Apply effects | **Per job: a refused job has zero effects** and the others still apply. `Applied.jobs` carries one `JobOutcome` per job in payload order — `Submitted`, `AlreadySubmitted` (an idempotent repeat: nothing changed, nothing emitted), or `Refused(reason)`. In payload order, each fresh job that passes: insert the job record with `submitted_by = actor.principal`; walk `Submitted → Accepted → Queued` in this one apply (admission is synchronous in v1 — the intermediate states exist for observability and appear as distinct events). No quota charge: cost is charged at placement, not submission. |
| Rejections | Per job, as `JobOutcome::Refused`: `DuplicateJobInSubmission`, `SubmitSpecMismatch`, `InvalidJobId` (fresh id not a UUIDv7 inside the admission window), `UnknownQuotaEntity`, `InvalidJobEnv`, `InvalidJobMetadata`, `InvalidJobPreemption` (notice outside the policy bounds), `InvalidCommand` (pre-set abort flag), `PermissionDenied`. Command-level: `InvalidCommand` (empty, or over the per-command job cap) |

#### `AbortJobs`

| | |
| --- | --- |
| Proposer | API layer (`POST /api/v1/jobs/abort`, and the single-job `POST /api/v1/jobs/{job}/abort` as an abort of one; "abort" is the vocabulary everywhere), after the leader screens each job against its view — the leader splits a request's screened jobs into commands of at most `MAX_ABORTS_PER_COMMAND` (128), proposed in order (ADR 0049) |
| Payload | `jobs: [JobAbort { job: JobId, reason: optional string }]` in request order, plus one `actor: Actor` and one `requested_at_us` for the whole command |
| Validation | **Whole command:** `jobs` is non-empty and holds at most `MAX_ABORTS_PER_COMMAND`, else `InvalidCommand` — the only rejection of the command as a whole. **Per job**, in this order: `reason` at most `MAX_ABORT_REASON_BYTES` (1,024) bytes, else `InvalidAbortReason`; job exists, else `UnknownJob`; job is non-terminal, else `JobTerminal`; actor is the job's `submitted_by` or holds `operator`/`admin` over the job's quota entity (ADR 0023), else `PermissionDenied`. Every occurrence of a job after its first in the same command is refused `DuplicateJobInAbort`, whatever the first came to — the API refuses such a request whole, so this is the backstop. |
| Apply effects | **Per job: a refused job has zero effects** and the others still apply. `Applied.jobs` carries one `JobOutcome` per job in payload order — `AbortAccepted` or `Refused(reason)`. For each job that passes, in payload order: set `abort_requested` (first request wins; a later abort is an accepted no-op preserving the original). Then by current state: **no live attempt** (`Submitted`/`Accepted`/`Queued`) → job `Aborted` immediately, `terminal_at_us` stamped from `requested_at_us`. **Attempt `Accruing`/`Ready`** → attempt `Terminal(Aborted)` with the full terminal path (allocations released + pledge pass, true-up with actual cost 0, job `Aborted`) — no agent interaction; one per-node funded-hold memo is threaded through every such release in the command, so the command costs one allocation scan. **Attempt `Dispatching`/`Running`** → flag only, emit `StopRequested { node, allocation }`; the runtime sends `StopJob` (tombstone rule / SIGTERM–grace–SIGKILL per ADR 0013) and the outcome arrives later via `RecordAttemptOutcome`. **Attempt `Finalizing`** → flag only; resolution honors abort-wins-over-retry. |
| Rejections | Per job, as `JobOutcome::Refused` (the API reports `UnknownJob` as `not_found` and `JobTerminal` as `already_terminal`): `DuplicateJobInAbort`, `InvalidAbortReason`, `UnknownJob`, `JobTerminal`, `PermissionDenied`. Command-level: `InvalidCommand` (empty, or over the per-command cap) |

#### `UpdateJobMetadata`

| | |
| --- | --- |
| Proposer | API layer (`PUT`/`POST /api/v1/jobs/{job}/metadata`, and a submitted job's metadata rides `SubmitJobs` instead) |
| Payload | `job: JobId`, `update: oneof { replace: MetadataMap, patch: MetadataPatch { set: MetadataEntry[], unset: string[] } }` — metadata is `repeated MetadataEntry { key, value }` of strings, written in ascending key order and never a proto `map` ([ADR 0042](../decisions/0042-job-metadata.md)); plus `actor: Actor`, `updated_at_us` |
| Validation | Job exists (terminal included — annotating a finished job is a primary use); actor is the job's `submitted_by` or holds `operator`/`admin` over the job's quota entity, evaluated by the same `Verb` rule as an abort with ownership re-derived from the stored record; the **resulting** map satisfies every ADR 0042 limit (key 1–64 bytes from `[A-Za-z0-9._\-/:]`, one value ≤ 1024 bytes of UTF-8 with empty allowed, ≤ 64 keys) |
| Apply effects | Compute the result — `replace` is the whole map, `patch` merges `set` over the stored map and then removes `unset` (a key in both is refused at the API, and apply's fixed order keeps even a command that slipped past deterministic) — then store it and emit `JobMetadataUpdated { job }`. A result equal to the stored map is an **accepted no-op**: no event, no state change, so a retried forward is safe; the authorization check still runs at its own log position, exactly as an idempotent resubmission does. Metadata is descriptive only — the scheduler, admission, quota arithmetic and the executor never read it. |
| Rejections | `UnknownJob`, `InvalidJobMetadata`, `PermissionDenied` |

### Scheduler-proposed

#### `CommitPlacements`

| | |
| --- | --- |
| Proposer | Scheduler engine via the leader — one batch per scheduling pass |
| Payload | `expected_version: u64` (audit record of the snapshot version; see contract), `proposed_at_us` (the charge timestamp), `revocations: AllocationId[]`, `placements: Placement[]` where `Placement = { job: JobId, attempt: AttemptId, group: GroupId, allocations: AllocationSpec[], evictions: Eviction[] }`, `Eviction = { allocation: AllocationId, rule: Priority | Relocation }`, `AllocationSpec = { id: AllocationId, node: NodeId, requested: Resources }`. The proto field is repeated; **v1 writers emit exactly one allocation per placement and set `group` = the job's id** (singleton groups); apply rejects other shapes until the gang-scheduling ADR. `evictions` is the placement's **eviction group** (ADR 0044 §4): running allocations on the placement's node whose release the job waits for, each named with the rule the pass chose it under; empty for every placement but a scheduler preemption. |
| Validation (all-or-nothing, per-item diagnostics) | Revocations: allocation exists and is `Accruing` (funded allocations are stable — revoking one is always a rejection). Placements: job exists and is `Queued`; attempt and allocation ids are fresh; node exists and admits the job (`NodeRecord::admits(job, proposed_at)`, ADR 0044 §5): an open node admits anything; a node whose agent announced `draining` admits nothing; a node with a `drain` record admits only **bounded backfill** — the job has an enforced `max_runtime`, `proposed_at + max_runtime + abort_grace` is at or before the node's cutoff — under a regular drain its horizon `H` (the latest enforced completion bound among its live commitments, computed once per batch; none when any commitment is unbounded or the node is empty), under a deadline drain its `T_notice`, regardless of the horizon — and the request fits the node's free capacity before the batch less the batch's earlier seats there, so it is funded in full; otherwise `NodeDraining`; a `preemptible_only` node only for a job that is effectively preemptible, resolved as the effects phase records it (ADR 0044 §4); `requested` fits within the node's total advertised capacity; exactly one allocation, `group` = job id. Batch-level: after simulating the batch (revocation frees → pledge pass → new placements in order), the number of distinct jobs holding accruing allocations must not exceed the replicated accrual cap K, and no node the batch touches may be left accruing for more than one job (ADR 0027 — hardcoded at one, so a same-batch swap on an occupied node passes and a second accrual on it does not). **Eviction groups** (ADR 0044 §4; a refusal is `InvalidPreemption { allocation, refusal }`, a proposer bug): the node is not draining by either flag; the per-node guard holds — no live attempt on the node already carries a `Priority`/`Relocation` record, the job is not the `for_job` of any live record, and no earlier placement in the batch evicts on the node; each victim is named once in the batch, is on the placement's node, its allocation is `Active`, its attempt is its job's current `Running` attempt with no termination record and recorded `effective_preemptible`, and its named rule holds — for a `Priority` victim the **class rule** (`victim.priority < job.priority`), for a `Relocation` victim the **relocation condition**: the job is not effectively preemptible, the node is not `preemptible_only`, the victim's job is effectively preemptible now, and some non-draining `preemptible_only` node has free capacity for the victim before the batch, less what the batch's earlier relocations counted on (first fit in `NodeId` order, the victim's request then counted against that node for the rest of the batch); and the job fits once the group is released — `requested` fits the node's capacity less the funded holds of every other live allocation on it except those the batch revokes and those with a guaranteed release (`start + max_runtime`, or an acknowledged `deadline + abort_grace`) at or before `proposed_at + max(victims' declared notice) + abort_grace`. The ledger and per-node scan are handler-scoped memos built only for a batch that preempts. The score rule is **proposal-side only** — `effective_score` depends on the scheduler-local `w_age` and `age_weights`. |
| Apply effects | In order: **(1) Revocations** — each attempt `Terminal(Revoked)`, allocations `Released`, true-up (full decayed refund; the attempt never ran), job → `Queued` free of retry budget (or `Aborted` if an abort is pending), freed capacity pledged onward in commit order. **(2) Placements**, in payload order: assign the allocation the next `seq`; insert attempt + allocation; run the pledge from the node's current free capacity — fully covered → allocation `Funded`, attempt starts `Ready` (accrual skipped, the common case); partially or not covered → allocation `Accruing` in the accrual queue, attempt starts `Accruing`. A drain-backfill placement records `drain_cutoff = H` on its attempt. Job → `Attempting(attempt)`. A placement with an eviction group is committed like any other — normally `Accruing`, since its victims still hold the node — and then each victim's attempt gets `preemption = { reason: Priority | Relocation { for_job: job }, requested_at: proposed_at, acknowledged: None }` and `PreemptRequested { attempt, allocation, job, node, reason, notice }` is emitted (the victim job's declared notice), for dispatch to send `PreemptJob`; the victims stay `Running`/`Active` until they end, and their release funds the accrual in commit order once the agent's mark is acknowledged (`RecordAttemptNotified`). **(3) Quota charge**: a job with no *enforced* `max_runtime` first has its multiplier inflated, `m' = ⌊multiplier × unbounded_runtime_multiplier / 2³²⌋` (else `m' = multiplier`); an attempt that is *effectively preemptible* — the job's `preemption.preemptible` and every entity on its quota chain switched on, resolved now and recorded on the attempt as `effective_preemptible` — then has the discount folded the same way, `m' = ⌊m' × preemptible_multiplier / 2³²⌋` (ADR 0044 §1); the job's cost `C = rate(requests, current weights) × ceil(max_runtime_s) × m'` is charged to every ancestor of its entity at `proposed_at_us`; a job with no `max_runtime` is charged **one interval**, `C = rate × unbounded_charge_interval_s × m'` (ADR 0046), and the record also captures `interval { seconds, paid = 1, last_tranche = C, prior_charged_at = proposed_at_us }` (renewed later by `RenewIntervalCharges`); the attempt records `(C, rate, m', proposed_at_us, refund_fraction_milli[, interval])` for true-up, where the recorded fraction is the replicated `refund_fraction_milli` for a bounded job or 1000 for an unbounded one (ADR 0029). |
| Rejections | `InvalidBatch[(index, reason)]` wrapping `UnknownAllocation`, `AllocationNotAccruing`, `UnknownJob`, `JobNotQueued`, `DuplicateAttempt`, `DuplicateAllocation`, `UnknownNode`, `NodeDraining`, `NodeRequiresPreemptible`, `RequestExceedsNodeCapacity`, `UnsupportedPlacementShape`, `UnknownQuotaEntity`, `InvalidPreemption`; batch-level `AccrualLimitExceeded`, `PerNodeAccrualExceeded` |

#### `DispatchAttempt`

| | |
| --- | --- |
| Proposer | Leader dispatch loop. Ordering is load-bearing: `Dispatching` is committed **before** `StartJob` is sent, because the replicated `Dispatching`/`Running` set is the "intended" side of the ObservedSet diff (ADR 0009) — a crash between commit and send is reconciled as *lost*, never as an untracked container. |
| Payload | `attempt: AttemptId`, `dispatched_at_us` |
| Validation | Attempt exists and is `Ready` |
| Apply effects | Attempt → `Dispatching`. Allocations stay `Funded` (they flip `Active` when the container is observed). |
| Rejections | `UnknownAttempt`, `StaleAttemptState` |

### Agent ingestion (leader-normalized; see the boundary contract)

#### `RecordAttemptStarted`

| | |
| --- | --- |
| Proposer | Ingestion, from an `AttemptStatus` report observing the container running |
| Payload | `attempt: AttemptId`, `observed_at_us` |
| Validation | Attempt exists and is `Dispatching` (the agent can only start what was dispatched; anything else is a stale or duplicate report) |
| Apply effects | Attempt → `Running`, `started_at_us` recorded (the anchor for "reached Running" in true-up); allocation → `Active`; job state is unchanged — it stays `Attempting(id)` (ADR 0030: agent-observed transitions no longer move the job). |
| Rejections | `UnknownAttempt`, `StaleAttemptState` |

#### `RecordAttemptExited`

| | |
| --- | --- |
| Proposer | Ingestion, when exit is observed but agent-side finalization (log flush, usage summary) is still running |
| Payload | `attempt: AttemptId`, `observed_at_us` |
| Validation | Attempt exists and is `Running` |
| Apply effects | Attempt → `Finalizing`; job state is unchanged — it stays `Attempting(id)` (there is no job-level `Finalizing`; see ADR 0030). Skipping this command (outcome arriving directly) is legal — the terminal edge exists from every non-terminal state. |
| Rejections | `UnknownAttempt`, `StaleAttemptState` |

#### `RecordAttemptOutcome`

| | |
| --- | --- |
| Proposer | Ingestion, from the terminal `AttemptStatus` report (natural exit, OOM, `max_runtime` kill, abort completion, pull/start failure) |
| Payload | `attempt: AttemptId`, `outcome: AttemptOutcome` (the full ADR 0013 taxonomy; `Revoked` only for a drain-backfill launch the agent refused at the door — ADR 0044 §5 — otherwise only `CommitPlacements` produces it), `actual_runtime_us: uint64` (normalizer-computed), `observed_at_us` |
| Validation | Attempt exists and is non-terminal; outcome `Revoked` only when the attempt carries a `drain_cutoff` and never started (`started_at` absent) — a drain backfill whose launch the agent refused past its `latest_start`; it then resolves like any revocation, a free requeue |
| Apply effects | Attempt → `Terminal(outcome)` (legal from any non-terminal state — early endings arrive without prior started/exited commands); allocations `Released` + pledge pass; quota true-up (actual cost 0 if the attempt never reached `Running`, else from recorded rate × `ceil(actual_runtime_s)` × recorded multiplier; refund is the recorded `refund_fraction_milli` of the unused portion, or the full unused portion whenever the attempt never reached `Running` or `outcome`'s `OutcomeClass` is `Platform` — ADR 0029); job resolution per the rules above (retry / terminal / abort-wins / truth-wins), moving `Attempting(id)` directly to a terminal state or back to `Queued`. |
| Rejections | `UnknownAttempt`, `StaleAttemptState`, `InvalidCommand` (outcome `Revoked` other than a refused backfill launch) |

#### `RecordAttemptNotified`

| | |
| --- | --- |
| Proposer | Ingestion, from an `AttemptNotice` report or a notice mark repeated on a running `ObservedAllocation` (ADR 0044 §3) |
| Payload | `attempt: AttemptId`, `reason: PreemptReason` (`priority { for_job }` / `relocation { for_job }` / `drain` / `interruption`), `remaining_us: uint64` (time from the report to the agent's stop time), `shortfall_us: uint64` (declared notice minus notice given), `observed_at_us` (the leader's receive time) |
| Validation | Attempt exists and is `Running` (the termination record exists only for a running attempt; a mark for one that has not been observed running, or has exited, is a stale report) |
| Apply effects | Let `deadline = observed_at + remaining`. **No record**: create `AttemptRecord.preemption = { reason, requested_at: observed_at, acknowledged: { notified_at: observed_at, deadline, notice_shortfall: shortfall } }`. **Unacknowledged record** (a scheduler preemption): acknowledge it with those values, keeping its own `reason` and `requested_at`. **Acknowledged record**: the deadline only ever moves earlier — if `deadline` is earlier, replace it and `notice_shortfall`; otherwise an accepted no-op with no event. `notified_at` and `reason` never change once set. No allocation phase changes: the allocation stays `Active` until the attempt ends, and the scheduler publishes `deadline + abort_grace` as its release bound. Emits `AttemptNotified { attempt, job, node }` when the record changed. |
| Rejections | `UnknownAttempt`, `StaleAttemptState` |

#### `ReconcileNode`

| | |
| --- | --- |
| Proposer | Ingestion, from an ObservedSet report (agent restart registration, or the periodic heartbeat diff). The leader computes the diff; the command carries verdicts. |
| Payload | `node: NodeId`, `node_epoch: u64` (the epoch the set was observed under), `adopted: AttemptId[]`, `lost: LostAttempt[]` where `LostAttempt = { attempt: AttemptId, outcome: AttemptOutcome, actual_runtime_us: uint64 }` (normalizer picks the outcome — typically `AgentError`; `NodeLost` and `StartFailed` are legal), `observed_at_us` |
| Validation | Node exists; `node_epoch` equals the node's current epoch (a stale epoch means the whole set predates a re-registration and is worthless); every referenced attempt exists and lives on this node; lost outcomes ≠ `Revoked` |
| Apply effects | **Adopted** (intended and running): attempt confirmed `Running` — `Dispatching → Running` with allocation `Active` (job state is unchanged, per ADR 0030); already-`Running` or already-terminal entries are no-ops (stale info, benign). **Lost** (intended but absent): the full terminal path with the carried outcome, identical to `RecordAttemptOutcome` — retry policy applies. The *stop* verdict never reaches apply (see the ingestion boundary). |
| Rejections | `UnknownNode`, `StaleNodeEpoch`, `InvalidBatch` wrapping `UnknownAttempt` / `AttemptNotOnNode` / `InvalidCommand` |

### Node lifecycle

#### `RegisterNode`

| | |
| --- | --- |
| Proposer | Leader, on agent (re)registration |
| Payload | `node: Node` (id, `capacity: Resources`, labels), `registered_at_us`, `service_addr`, `host_facts`, `detected_capacity`, `draining: bool` (the agent's own shutdown announcement, from its `Register` report — ADR 0041), `preemptible_only: bool` (the agent's `[preemption] preemptible_only`, spot capacity — ADR 0044 §4), `interruption_deadline_us: optional int64` (the provider's interruption deadline as the agent's clock read it, display-only — ADR 0044 §5) |
| Validation | None beyond shape — registration is always legal |
| Apply effects | New node: insert with `epoch = 1`, `drain = None`, `draining` from the command. Existing node: **bump `node_epoch`** (invalidating all commands issued under earlier epochs, per ADR 0009), update capacity, labels, `preemptible_only`, `interruption_deadline` (rewritten with `draining`), `service_addr`, and the display-only `host_facts` / `detected_capacity` (overwritten wholesale — a re-imaged host must not leave half the previous machine's story behind); the operator's `drain` record is **not** touched — it is desired state owned by the admin, and an agent restart must not undo it, while `draining` **is** rewritten from the report, so an agent that comes back voids its earlier "I am leaving" at the same log position that bumps the epoch. Live allocations are untouched (the ObservedSet reconciliation that follows registration settles them). If capacity grew, run a pledge pass. |
| Rejections | — (structurally infallible) |

#### `DeclareNodeLost`

| | |
| --- | --- |
| Proposer | Leader health monitor, when a node misses the replicated heartbeat deadline |
| Payload | `node: NodeId`, `declared_at_us` |
| Validation | Node exists |
| Apply effects | Bump `node_epoch`; set `drain = Some(Drain { requested_at: declared_at, deadline: None })`, a regular drain (an existing drain is kept). Every non-`Released` allocation on the node, **in `seq` order**: attempt `Terminal(NodeLost)` via the full terminal path (release, true-up, job resolution — platform outcome, so retry policy applies). The node's accrual queue empties as a consequence; no pledge pass runs on a lost node. The node record remains (it may re-register). |
| Rejections | `UnknownNode` |

#### `SetNodeDrain`

| | |
| --- | --- |
| Proposer | Admin API (drain / undrain) |
| Payload | `node: NodeId`, `drain: Option<Drain>` (`Drain { requested_at, deadline: Option<Timestamp> }`), `actor: Actor`, `updated_at_us` |
| Validation | Node exists; actor holds unscoped `operator` or `admin` (node operations are cluster verbs — `Verb::Drain`, ADR 0023). The HTTP handler stamps `requested_at` from the coordinator clock, the same source as `updated_at`; the command's `requested_at` is the receipt time ("now") for the deadline rules. A deadline drain (ADR 0044 §5) with deadline `D`: a no-op when `D` is the deadline already on record (checked first, so a retried request stays idempotent); otherwise rejected `DrainDeadlineTooSoon` when `D − now < preemption_notice_cap + abort_grace + drain_cleanup_margin`; when the record already holds a different deadline `D0`, rejected `DrainNoticeStarted` once `now ≥ T_notice(D0)` (`T_notice = D − drain_cleanup_margin − abort_grace − preemption_notice_cap`, `PolicyConfig::deadline_drain_times`) |
| Apply effects | `Some` without a deadline: create a regular drain; on a node already drained (regular or deadline) a no-op that keeps the original record — a repeated plain drain never removes a deadline. `Some` with a deadline: set it (earlier or later), keeping the original `requested_at` and creating the record if absent. `None`: clear it (undrain), always allowed. Drain blocks new placements only: running work continues, and existing accruing allocations keep funding (revoking them is the scheduler's call, via `CommitPlacements`). This is the **operator's drain record**, one of the two flags behind `NodeRecord::is_draining()` (ADR 0041, ADR 0044 §5); the other is the agent's own `draining`, which no actor-carrying command writes. No events. |
| Rejections | `UnknownNode`, `PermissionDenied`, `DrainDeadlineTooSoon`, `DrainNoticeStarted` |

#### `SetNodeDraining`

| | |
| --- | --- |
| Proposer | Leader ingestion, when an agent's `Heartbeat` report carries a `draining` or an `interruption_deadline_us` that differs from the replicated record (ADR 0041, ADR 0044 §5). A `Register` carries the same fact on `RegisterNode` instead, so this command never competes with a registration. Machine-proposed: no actor, like `DeclareNodeLost` |
| Payload | `node: NodeId`, `draining: bool`, `interruption_deadline_us: optional int64` (agent wall-clock, display-only; absent clears it), `at_us` |
| Validation | Node exists |
| Apply effects | Set `NodeRecord.draining` and `NodeRecord.interruption_deadline` (shown on the node view; nothing plans against it). Gates placements through `is_draining()` and nothing else: running work continues and existing accruing allocations keep funding, exactly as under an operator drain. `Node.drain` is **not** touched — the drain record is the admin's flag and this one is the agent's. No events. |
| Rejections | `UnknownNode` |

### Housekeeping

#### `EvictTerminalJobs`

| | |
| --- | --- |
| Proposer | Leader housekeeping loop — **only after the job-history-store write for every listed job is durable** (ADR 0012). That ordering is a proposal-side obligation; the apply itself just deletes. Timestamps ride in the command; apply never consults a clock to decide "72 h have passed" — the proposer decided that, measuring from each job's `terminal_at_us` (never from submission; a terminal job without the stamp is exempt). One command names at most 512 jobs, longest-overdue first, and one housekeeping pass proposes at most 16 of them sequentially — the bound on the raft entry, the apply, and the derived event batch ([coordinator-runtime.md](coordinator-runtime.md), "Housekeeping"); the rest of a backlog waits for the next tick. |
| Payload | `jobs: JobId[]`, `evicted_at_us` |
| Validation | Every listed job that exists must be terminal. Missing ids are skipped silently — duplicate eviction proposals across leader changes must be idempotent. A *non-terminal* listed job is a proposer bug and rejects the whole command. |
| Apply effects | Remove each listed job, its attempts, and their (already `Released`) allocations from state. Quota usage is untouched — charges and true-ups have long since settled. |
| Rejections | `InvalidBatch` wrapping `JobNotTerminal` |

#### `EvictNodes`

| | |
| --- | --- |
| Proposer | Two, applying identically (ADR 0041). **Leader housekeeping retention GC**: every node that does not accept placements, holds no live allocation, and has been silent for at least `policy.node_retention` (24 h default) according to the leader-local liveness marks of ADR 0040 — proposed with no actor, and the clock is the proposer's, never apply's. **Admin API `node remove`** (`coppice node remove`): one node, with the request's actor. The GC proposes in capped batches like `EvictTerminalJobs` — at most 512 nodes a command, longest-silent first, at most 16 commands a pass — which also keeps one ineligible node from sinking the whole backlog. |
| Payload | `nodes: NodeId[]`, `actor: Actor`, `evicted_at_us` |
| Validation | Every listed node that exists must be **draining by either flag** (a `drain` record or the agent's `draining`) and must hold **no non-`Released` allocation**. Missing ids are skipped silently — duplicate proposals across leader changes must be idempotent. Either failure is a proposer bug and rejects the whole command, with per-item diagnostics. Actor (when present) holds unscoped `operator` or `admin` — removal is the same cluster verb as drain. Validation precedes the authorization check, as it does for `SetNodeDrain`. |
| Apply effects | Remove each listed node record, and any accrual-queue entries keyed by it (an evictable node has none — the range is cleared so no key can outlive the record it describes). **No events**: nothing downstream watches a node record disappear, and an empty node has no work whose fate an event would describe. A removed node whose agent is still alive re-registers as a genuinely new record — `epoch = 1`, not draining — which is the honest outcome of removing a node that was not gone; `revoke-identity` is how you stop that. |
| Rejections | `InvalidBatch` wrapping `NodeNotDraining` / `NodeNotEmpty`; `PermissionDenied` |

#### `RenewIntervalCharges`

| | |
| --- | --- |
| Proposer | Leader housekeeping loop, fourth pass on the 60 s tick (after terminal-job retention), no actor (ADR 0046). Lists every `Running` attempt whose charge record has an interval and for which `intervals_due(now − started_at) > paid`, where `intervals_due(elapsed) = ⌊elapsed_s / seconds⌋ + 1`; most-overdue first, in capped commands (`MAX_RENEWALS_PER_COMMAND` 512, at most `MAX_RENEWAL_BATCHES_PER_PASS` 16 per tick). Not reachable through the API. |
| Payload | `renewals: [IntervalRenewal { attempt: AttemptId, paid: u32 }]`, `proposed_at_us` |
| Validation | A listed attempt that exists but whose charge has no interval (a bounded job) is a proposer bug and rejects the whole command. Everything else is skipped silently, per item: attempt missing; not `Running` (before start — `Accruing`/`Ready`/`Dispatching` — or after exit — `Finalizing`/`Terminal`); the recorded `paid` ≠ `item.paid` (compare-and-set, so duplicate proposals across a leader change are no-ops); or `target = intervals_due(proposed_at − started_at, seconds) ≤ paid` (not due, e.g. clock skew). |
| Apply effects | Per surviving item: charge `rate × (target − paid) × seconds × recorded m'` to every ancestor of the job's entity at `proposed_at_us`; `amount += it`; `prior_charged_at = charged_at` (the old value); `last_tranche = it`; `charged_at = proposed_at_us`; `paid = target`. Catch-up after a leader outage pays every missed interval plus the current one in a single item. **No events**: charge bookkeeping is invisible to job-event subscribers (ADR 0043 streams are unaffected). |
| Rejections | `InvalidBatch` wrapping `AttemptNotIntervalCharged` |

### Admin / policy

#### `ConfigureQuotaEntity`

| | |
| --- | --- |
| Proposer | Admin API / `coppice-cli policy` (bootstrap tree included — ADR 0020: the node config file never seeds policy) |
| Payload | `entity: QuotaEntityId`, `parent: optional QuotaEntityId`, `name: string`, `quota: CostUnits` (a *stock* in µCU; the CLI converts human rates, per ADR 0019), `preemptible: optional bool` (the subtree's preemption switch — ADR 0044 §1), `actor: Actor`, `updated_at_us` |
| Validation | **Update** (the id exists): actor holds `admin` whose scope covers the entity's position (ADR 0023); then `name` and `parent` must equal the stored ones — both are fixed at creation, so there is no rename and no move (ADR 0045). **Create** (a fresh id): `name` meets the path-segment grammar (1–63 characters from `[A-Za-z0-9._-]`, first alphanumeric, and not itself a `quota-<uuid>` id — ADR 0045); parent (if any) already exists, so the parent graph is acyclic by construction; the new entity sits within the depth cap (32 levels, counting itself); actor holds `admin` whose scope covers the parent — the tree root lies inside no subtree, so a new root takes unscoped `admin`; then no sibling under that parent (including another root, when the parent is `None`) already carries `name` |
| Apply effects | Create (usage accumulator initialized zero at `updated_at_us`; `preemptible` as given, else `true`) or update (quota replaced; `preemptible` replaced when given, left as it is when absent; **usage and `created_at` are preserved** — reconfiguring an entity is not an amnesty). No delete command in v1: entities with historical charges stay; removal is a future decision. |
| Rejections | `UnknownQuotaEntity` (parent), `QuotaEntityTooDeep`, `InvalidQuotaEntityName` (bad segment grammar), `QuotaEntityNameTaken` (naming the sibling that already holds the name), `QuotaEntityImmutable` (an update whose `name` or `parent` differs from the stored ones), `PermissionDenied` |

#### `UpdatePolicy`

| | |
| --- | --- |
| Proposer | Admin API / CLI. The CLI converts human-facing forms (half-life → Q0.64 λ, rates → stocks) so no transcendental math ever runs in a replica (ADR 0019/0020). |
| Payload | `policy: PolicyConfig` — full replacement: `cost_weights: CostWeights` (Q32.32 per dimension), `decay: DecayPolicy { tick_us, decay_per_tick }`, `penalty_exponent_milli: u32`, `priority_multipliers` (`PriorityClass` → `PriorityMultiplier`; on the wire, repeated key-sorted entries — proto maps are banned in replicated payloads, see [schema-style](schema-style.md)), `accrual_limit: u32` (K, default 4), `unbounded_charge_interval_s: u64` (default 1800 — ADR 0046), `unbounded_runtime_multiplier: u64` (Q32.32, default 2.0 — ADR 0029), `refund_fraction_milli: u32` (default 750 — ADR 0029), `terminal_retention_us: i64` (72 h default), `node_retention_us: i64` (24 h default — ADR 0041), `abort_grace_us: i64` (30 s default), `groups_claim: string` (`"groups"` default — ADR 0023), `preemptible_multiplier: u64` (Q32.32, default 0.75), `preemption_notice_floor_us: i64` (60 s default) and `preemption_notice_cap_us: i64` (5 min default) — ADR 0044 §1; plus `actor: Actor`, `updated_at_us` |
| Validation | `decay.validate()` (positive tick, λ within the iteration bound); `unbounded_runtime_multiplier ≥ 2³²` (≥ 1.0); `refund_fraction_milli ≤ 1000`; `unbounded_charge_interval_s > 0`; `preemptible_multiplier ≤ 2³²` (≤ 1.0); `0 ≤ preemption_notice_floor ≤ preemption_notice_cap`; actor holds unscoped `admin`; a full-replacement payload is otherwise self-consistent by construction |
| Apply effects | Replace the replicated policy. In-flight charge records keep their recorded rate/multiplier/refund fraction/renewal interval (no retroactive repricing); decay re-times from each entity's next touch; quota-stock rescaling on half-life change is owned by the tooling that authored the command. |
| Rejections | `InvalidPolicy`, `PermissionDenied` |

A fresh cluster boots with an **empty** `priority_multipliers` table, so
every `SubmitJobs` fails synchronous validation until the first
`UpdatePolicy` commits. That is deliberate, not a gap: multipliers are a
pricing decision the operator must make explicitly, and per ADR 0020 no
node config file may seed replicated policy. Production bootstrap therefore
seeds nothing; only `coppice dev` proposes a development table (priorities
`-2..=2`) and a well-known `"dev"` quota entity at startup, using these
same commands.

#### `UpdateAuthorization`

| | |
| --- | --- |
| Proposer | Admin API / `coppice-cli policy` — full replacement of the role-binding list, mirroring `UpdatePolicy` (concurrent edits resolve last-writer-wins in log order) |
| Payload | `bindings: Binding[]` where `Binding = { subject: oneof { Group { name: string }, Principal { sub: string } }, role: Role (submitter \| operator \| admin), scope: optional QuotaEntityId }` — a rich enum, so a oneof of per-variant messages per [schema-style](schema-style.md); `groups_claim: optional string` (absent leaves `PolicyConfig.groups_claim` unchanged); plus `actor: Actor`, `updated_at_us` |
| Validation | Actor holds unscoped `admin`; every role is from the closed set and every subject non-empty; every `scope` references an existing quota entity; the new list retains at least one unscoped `admin` binding (lockout prevention — operator certs make lockout recoverable, but an empty admin list is almost always an accident, per ADR 0023); a present `groups_claim` is not empty or whitespace-only |
| Apply effects | Replace the replicated bindings **and**, when `groups_claim` is present, set `PolicyConfig.groups_claim` — both in this one apply, at this one log position. Carrying the claim name here rather than in a follow-up `UpdatePolicy` is what makes a rename-plus-admin-swap safe: a second command would be authorized at *its* log position against the *new* bindings, with the actor's groups still read under the *old* claim name, locking out the admin who made the change. `UpdatePolicy` remains the other writer of `groups_claim` (as a full replacement of the whole policy document), and the two resolve last-writer-wins in log order like every other policy edit. Takes effect for every command ordered after this one — in-flight commands proposed under the old bindings re-validate against the new ones at their own log position. Operator certificates (`actor.operator_cert`) are an implicit unscoped `admin` outside this list and cannot be revoked through it. |
| Rejections | `PermissionDenied`, `UnknownQuotaEntity` (scope), `InvalidAuthorization`, `AuthorizationLockout` |

#### `BumpClusterVersion`

| | |
| --- | --- |
| Proposer | Admin, via the leader. The leader **refuses to propose** a bump past the minimum version supported by current voting members (ADR 0003) — a proposal-side gate, since apply cannot see binaries. Each bump documents its downgrade limit. |
| Payload | `to: u32`, `actor: Actor`, `bumped_at_us` |
| Validation | `to` strictly greater than the current `ClusterVersion`; actor holds unscoped `admin` |
| Apply effects | Set `ClusterVersion`. Version-gated command forms become writable; all commands in this catalog are version 1. |
| Rejections | `ClusterVersionNotMonotonic`, `PermissionDenied` |

### Cluster PKI / identity

The five ADR 0037 fact groups these commands write — the CA certificate, the
machine-identity bindings, the enrollment tokens, the revoked identities, and
the key-possession confirmations — live in **`StateMachine`, not
`PolicyConfig`**. `PolicyConfig` is pure scheduler/accounting policy that would
diverge scheduling if replicas disagreed (ADR 0020); cluster identity is a
different concern with a different lifecycle, so the placement is deliberate.
These are administrative identity facts with no event subscribers in v1 — the
consuming flows read the replicated state directly — so, like
`SetNodeDrain`, an accepted apply emits **no events**. The CA *private
key* never appears in any of these payloads or in replicated state (ADR 0037
§4): only the *fact* of key possession is replicated.

#### `RecordCaCertificate`

| | |
| --- | --- |
| Proposer | Formation (chunk 03) at cluster birth; re-root runbook (ADR 0037 §4) thereafter |
| Payload | `bundle: CaCertBundle` (a validated PEM bundle of **public** certificate material — a chain is allowed for re-root; on the wire, `cert_pem: string`), `staged_root_serial: optional string`, `recorded_at_us` |
| Validation | Bundle validity is enforced *before proposal*, at the wire→domain conversion boundary: the `CaCertBundle` newtype base64-decodes and DER-parses every PEM block as a real X.509 certificate and requires the CA basic constraint, so a private key — alone, appended to a certificate, or relabeled as one — and non-CA leaves can never enter the Raft log (ADR 0037 §4; apply-time validation would be too late). `staged_root_serial`, when present, must name a certificate of this bundle at a position **other than 0** — a staged root is never the active signing root, which is the whole rotation invariant. |
| Apply effects | Set or replace `ca`. Replacement **is** re-rooting: the new bundle wholly supersedes the old (ADR 0037 §4 re-root runbook). This command is also the **sole** writer of `staged_root`, which is therefore a property of the recorded bundle and never independently mutable. `Some(serial)` stages that root: `staged_root` is set, carrying over accumulated `holders`/`intents` when the serial is unchanged (an idempotent restage) and starting empty when it is not (a **replacement** pending root — the superseded one leaves the bundle in the same commit, so its key is no longer the private half of any anchor). `None` clears it, and when the cleared staged serial is the *new* bundle's position 0 the clearing is an **activation**: `holders` merge into `key_confirmations` and `intents` into `key_transfer_intents`, because those disks now hold the active root's key and custody accounting must say so. |
| Rejections | `UnknownStagedRoot` |

#### `BindMachineIdentity`

| | |
| --- | --- |
| Proposer | Formation / self-join (chunk 03) when a coordinator installation takes a raft seat (ADR 0037 §7) |
| Payload | `machine: MachineId`, `raft_node_id: u64` (the openraft node id — distinct from a compute `NodeId`), `address: string`, `bound_at_us` |
| Validation | One machine identity ↔ at most one raft node id, ever (ADR 0037 §7): reject if this machine is already bound to a *different* node id, or this node id already carries a *different* machine. The same `(machine, raft_node_id)` pair at the same address is an accepted no-op (exact replay); the same pair at a *different* address is refused and surfaced — address changes go through the operator-only set-address path (§7), never re-admission. |
| Apply effects | Insert the binding; an exact same-pair, same-address replay changes nothing (`bound_at` keeps the first-binding instant). |
| Rejections | `MachineIdentityConflict`, `MachineAddressConflict` |

#### `MintEnrollToken`

| | |
| --- | --- |
| Proposer | Enrollment administration (chunk 04) — `coppice-cli` mints a token (ADR 0037 §5) |
| Payload | `token: EnrollTokenId`, `hash: string` (the opaque PHC string from `coppice-tls::pki::token`; the secret is never replicated), `role: EnrollRole` (`Coordinator` \| `Agent` — never both), `label: string`, `expires_at_us: optional int64`, `minted_at_us` |
| Validation | Fresh token id; `hash` non-empty (ADR 0037 §5) |
| Apply effects | Insert the token record with `revoked = false`. |
| Rejections | `DuplicateEnrollToken`, `InvalidCommand` (empty hash) |

#### `RevokeEnrollToken`

| | |
| --- | --- |
| Proposer | Enrollment administration (chunk 04) |
| Payload | `token: EnrollTokenId`, `revoked_at_us` |
| Validation | Token exists (ADR 0037 §5) |
| Apply effects | Set `revoked = true`. An already-revoked token is an accepted no-op (first revocation wins, mirroring an abort). |
| Rejections | `UnknownEnrollToken` |

#### `RevokeIdentity`

| | |
| --- | --- |
| Proposer | Eviction / administration (chunk 04) — renewal-refusal input for the §5 eviction path |
| Payload | `identity: RevokedIdentity` (`Machine(MachineId)` \| `Node(NodeId)`), `revoked_at_us` |
| Validation | None — a set insert (ADR 0037 §5) |
| Apply effects | Insert the identity into the revoked set. An already-present identity is an accepted no-op. |
| Rejections | — |

#### `ConfirmKeyPossession`

| | |
| --- | --- |
| Proposer | Key transfer (chunk 06): the leader records a learner's acknowledged, durable receipt of the CA key (ADR 0037 §4) |
| Payload | `raft_node_id: u64`, `confirmed_at_us` |
| Validation | None (ADR 0037 §4) |
| Apply effects | Insert / overwrite `key_confirmations[raft_node_id] = confirmed_at`. The replicated **fact** of possession; the key itself is never replicated. Re-confirmation overwrites the timestamp. |
| Rejections | — |

#### `RecordEnrolledIdentity`

| | |
| --- | --- |
| Proposer | Enrollment (chunk 04): the leader records that a coordinator machine identity enrolled and received a leaf (ADR 0037 §4) |
| Payload | `machine: MachineId`, `recorded_at_us` |
| Validation | None (ADR 0037 §4) |
| Apply effects | Insert `enrolled_identities[machine] = recorded_at` if absent. First write wins — unlike `ConfirmKeyPossession`, the fact recorded is *that* the identity enrolled, so the useful instant is its first admission; a re-enrollment or a replay is an accepted no-op that keeps the earlier stamp. Enrollment alone claims no raft seat — that is `BindMachineIdentity`. |
| Rejections | — |

#### `RetireMachineBinding`

| | |
| --- | --- |
| Proposer | The leader's learner-GC task (chunk 06), proposed for a learner's bound machine identity before that learner's raft seat is removed (ADR 0037 §7) |
| Payload | `machine: MachineId`, `retired_at_us` |
| Validation | The machine carries an existing binding (ADR 0037 §7) — this verb marks an existing binding, it never creates one |
| Apply effects | Set `machine_bindings[machine].retired_at = retired_at`. A mark, never a delete: the binding invariant extends past retirement, so `BindMachineIdentity` and `RebindMachineAddress` both refuse a retired binding forever (one-seat-ever). An already-retired binding is an accepted no-op. |
| Rejections | `UnknownMachineIdentity` |

#### `RecordKeyTransferIntent`

| | |
| --- | --- |
| Proposer | Key transfer (chunk 06): the leader commits its intent to transfer the CA key to a node *before the key ever leaves the leader's disk* (ADR 0037 §4) |
| Payload | `raft_node_id: u64`, `intended_at_us` |
| Validation | None — never a rejection (ADR 0037 §4) |
| Apply effects | Insert `key_transfer_intents[raft_node_id] = intended_at` if absent. First write wins — unlike `ConfirmKeyPossession`, the fact recorded is the earliest moment the key could have left the leader's disk, so a repeat proposal (e.g. a retried transfer) is an accepted no-op that keeps the earlier stamp. Closes the crash window between a candidate's durable key receipt and the leader's `ConfirmKeyPossession` proposal: with the intent committed first, a leader crash mid-transfer still leaves a replicated record that the disk may hold a root-equivalent key. An entry with no matching `key_confirmations` entry is UNRESOLVED — custody accounting must treat that disk as a possible key holder (the §4 conservative stance). `ConfirmKeyPossession` removes the matching entry when the transfer resolves. |
| Rejections | — |

#### `RecordStagedKeyTransferIntent`

| | |
| --- | --- |
| Proposer | Re-root staging (`rotate.rs`): the leader commits its intent to transfer the **staged** root's key to a voter, before the key leaves its disk (ADR 0037 §4) |
| Payload | `raft_node_id: u64`, `root_serial: string`, `intended_at_us` |
| Validation | A rotation must be staged and `root_serial` must equal `staged_root.serial`. Scoping is the point: a resume on a new leader may have replaced the pending root, and an intent for a superseded one must be refused rather than miscounted against the activation gate. |
| Apply effects | Insert `staged_root.intents[raft_node_id] = intended_at` if absent. First write wins, and a node already in `holders` is an accepted no-op (confirmation dominates) — the same shape as `RecordKeyTransferIntent`, for the same reason: an unresolved intent keeps a possibly-keyed disk visible to custody accounting across exactly the crashes it exists for. A staged root is a trust anchor from the moment it is staged, so that disk's authority is not hypothetical. |
| Rejections | `StagedRootMismatch` |

#### `ConfirmStagedKeyPossession`

| | |
| --- | --- |
| Proposer | Re-root staging (`rotate.rs`), and `admin.rs`'s promotion key-transfer gate: the leader records a voter's acknowledged, durable receipt of the **staged** root's key (ADR 0037 §4) |
| Payload | `raft_node_id: u64`, `root_serial: string`, `confirmed_at_us` |
| Validation | As `RecordStagedKeyTransferIntent`: staged, and the serial must match. |
| Apply effects | Insert / overwrite `staged_root.holders[raft_node_id] = confirmed_at` and resolve any matching intent. This map **is** the rotation's activation gate: `begin` promotes the staged root to bundle position 0 only when every current voter appears here, which is what makes a crash between the activation commit and any daemon's local key swap self-healing — every voter already holds the key that just became active. |
| Rejections | `StagedRootMismatch` |

---

## RejectionReason taxonomy

| Reason | Meaning |
| --- | --- |
| `UnknownJob` / `UnknownNode` / `UnknownAttempt` / `UnknownAllocation` / `UnknownQuotaEntity` | Referenced entity not in state |
| `DuplicateAttempt` / `DuplicateAllocation` | Proposer-minted id already exists |
| `SubmitSpecMismatch` | Client-minted job id reused with a different spec, or with the same spec by a different submitter (an identical spec from the original submitter is an accepted no-op, ADR 0026) |
| `DuplicateJobInSubmission` | The same job id appears more than once in one `SubmitJobs` (ADR 0048); refuses every occurrence after the first |
| `InvalidJobId` | A fresh submission's client-minted id is not a UUIDv7 within the admission window around its `submitted_at` (ADR 0026 amendment) |
| `JobTerminal` | Job already reached a terminal state |
| `InvalidAbortReason` | An abort's reason is over `MAX_ABORT_REASON_BYTES` (ADR 0049) |
| `DuplicateJobInAbort` | The same job id appears more than once in one `AbortJobs` (ADR 0049); refuses every occurrence after the first |
| `JobNotQueued` | Placement target isn't `Queued` |
| `JobNotTerminal` | Eviction listed a live job |
| `AttemptNotIntervalCharged` | `RenewIntervalCharges` named an attempt whose charge record has no interval (a bounded job) — a proposer bug (ADR 0046) |
| `StaleAttemptState` | Monotonicity dedupe: the attempt already passed this transition |
| `AttemptNotOnNode` | Reconciliation verdict references an attempt on a different node |
| `AllocationNotAccruing` | Revocation of a funded/active/released allocation |
| `NodeDraining` | Placement onto a node draining by its agent's announcement, or by its drain record when the job is not bounded backfill that fits now and completes by the node's cutoff (its horizon, or a deadline drain's `T_notice`) |
| `NodeNotDraining` | `EvictNodes` of a node that is not draining by either flag |
| `DrainDeadlineTooSoon` | `SetNodeDrain` with a deadline less than `preemption_notice_cap + abort_grace + drain_cleanup_margin` after the command's receipt stamp (ADR 0044 §5) |
| `DrainNoticeStarted` | `SetNodeDrain` replacing a recorded deadline once that deadline's `T_notice` has passed (ADR 0044 §5); undrain and drain again to start over |
| `NodeRequiresPreemptible` | Placement of a job that is not effectively preemptible onto a `preemptible_only` node (ADR 0044 §4) |
| `InvalidPreemption` | A preempting placement's victim or eviction group failed re-validation (ADR 0044 §4): `refusal` names the rule — duplicate, wrong node, not active, not running, already terminating, not preemptible, node draining, not outranked, not relocatable, guarded, does not fit. A proposer bug |
| `StaleNodeEpoch` | ObservedSet predates a re-registration |
| `RequestExceedsNodeCapacity` | Request can never fit the node's total capacity |
| `AccrualLimitExceeded` | Batch would leave more than K jobs accruing |
| `PerNodeAccrualExceeded` | Batch would leave one node accruing for more than one job |
| `UnsupportedPlacementShape` | Not one-allocation-singleton-group (v1 gate) |
| `QuotaEntityTooDeep` | Creating the entity under its parent would exceed the depth cap |
| `QuotaEntityImmutable` | An update's `name` or `parent` differs from the stored ones (fixed at creation, ADR 0045) |
| `InvalidQuotaEntityName` | `name` fails the path-segment grammar (ADR 0045) |
| `QuotaEntityNameTaken` | A sibling — including another root — already carries `name`, naming the holder |
| `InvalidPolicy` | Policy payload failed validation |
| `PermissionDenied` | Actor lacks the role/scope (or ownership) the command requires (ADR 0023) |
| `InvalidAuthorization` | Bindings payload failed validation (empty subject). An unknown *role* never reaches apply: `Role` is a closed proto enum, so an unknown value is a decode failure at the conversion boundary (a deterministic `InvalidCommand`) |
| `AuthorizationLockout` | Bindings replacement would leave no unscoped admin |
| `ClusterVersionNotMonotonic` | Bump not strictly increasing |
| `MachineIdentityConflict` | Machine↔raft-node binding would break the one-machine-one-seat invariant (ADR 0037 §7) |
| `MachineAddressConflict` | Same (machine, raft node) pair re-admitted at a different address (ADR 0037 §7) |
| `UnknownMachineBinding` | `RebindMachineAddress` named a raft node id with no binding to repoint (ADR 0037 §6) |
| `UnknownMachineIdentity` | `RetireMachineBinding` named a machine with no binding to mark (ADR 0037 §7) |
| `MachineIdentityRetired` | Admission or rebind targets a binding learner GC already retired — never re-admitted, ever (ADR 0037 §7 one-seat-ever) |
| `DuplicateEnrollToken` | Enrollment token id already exists |
| `UnknownEnrollToken` | Revocation of a token not in state |
| `UnknownStagedRoot` | A `RecordCaCertificate` named a staged root serial that no certificate of its bundle carries at a non-zero position (ADR 0037 §4 — a staged root is never the active signing root) |
| `StagedRootMismatch` | A staged-custody command named a root this cluster does not currently stage — a stale ack from before a resumed rotation replaced the pending root |
| `InvalidCommand` | Shape violation (e.g. outcome `Revoked` outside `CommitPlacements` and a refused drain-backfill launch, empty CA bundle, empty token hash) |
| `InvalidBatch[(index, reason)]` | All-or-nothing batch rejection with per-item diagnostics |

Rejections are terminal for the command, invisible in state (beyond the
`version` bump), and surfaced to the proposer through the leader's apply
result. Proposers classify them: the API maps user-facing ones to errors,
the scheduler treats batch rejections as "recompute", ingestion ignores
stale-report rejections.
