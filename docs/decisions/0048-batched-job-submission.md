# 48. Batched job submission

- **Status:** Accepted
- **Date:** 2026-12-10
- **Amends:** [ADR 0026](0026-client-minted-job-ids-idempotent-submission.md)
  (the unit of submission becomes a list; idempotency stays per job),
  [ADR 0031](0031-http-api-surface.md) (`POST /api/v1/jobs` takes a list),
  and [ADR 0038](0038-internal-forwarding-of-follower-received-writes.md)
  (`ForwardSubmitJob` becomes `ForwardSubmitJobs`)
- **Builds on:** the command catalog's all-or-nothing batch rule and the
  `CommitPlacements` `InvalidBatch` precedent
  ([command-catalog.md](../architecture/command-catalog.md)), and the
  capped multi-item commands of issue #155

## Context

Coppice is built for deep queues, and deep queues are usually filled by
generated submissions: parameter sweeps, per-shard pipelines, retries of a
whole experiment. Each job is still submitted on its own, so N jobs cost:

- **N HTTP requests.** `coppice-client` limits itself to 10 requests a
  second by default, so a 10,000-job sweep spends about 17 minutes just
  being submitted.
- **N Raft entries and N applies.** `propose` calls openraft's
  `client_write` once per command, and nothing coalesces separate client
  writes into one entry. Each entry is appended, replicated, fsynced and
  applied on every replica, and bumps `version` once.
- **N SSE frames.** ADR 0043 delivers one frame per log index to every
  matching subscriber.

The API already does a lot of per-request work that does not depend on the
job. It screens leadership, resolves the priority multiplier and the quota
entity from the published view, and pre-checks submit authority for the
entity. A batch of jobs for the same entity and class needs that work once.

The options considered:

1. **API shape.** A separate batch endpoint beside the single-job one; one
   endpoint that takes a list; or a streaming upload (newline-delimited
   JSON or a client-streaming RPC).
2. **Replication shape.** One HTTP request that fans out into N
   `SubmitJob` commands; one `SubmitJobs` command that commits all or
   nothing; one `SubmitJobs` command with independent per-job outcomes; or
   leader-side coalescing of many clients' submissions into shared entries.

The project has no users yet (README status line), so the existing
single-job surface can be replaced outright rather than kept beside a new
one.

## Decision

### 1. One submission endpoint, and its body is a list

`POST /api/v1/jobs` takes a list of jobs. A single job is a list of one.
There is no second endpoint, and the single-object body is removed.

```json
{ "jobs": [ { "job": "job-0193…", "image": "…", "command": ["…"], … }, … ] }
```

Each item has exactly the fields a `SubmitJobRequest` has today, including
the client-minted `job` id (ADR 0026). The response lists the ids in
request order, with the one log index the whole submission committed at:

```json
{ "jobs": ["job-0193…", …], "log_index": 81234 }
```

Admission runs today's per-job shape checks on every item and adds three
checks on the list as a whole:

- the list is not empty;
- it holds at most `MAX_JOBS_PER_SUBMISSION` items (§4);
- no job id appears twice.

Admission reports **every** failing item, not only the first (§3).
Leadership screening, the read barrier, and the multiplier and entity
lookups run once per submission. The barrier still runs only when a lookup
misses. Lookups are memoized per distinct priority class and per distinct
entity reference within the request. The submit-authority pre-check runs
once per distinct quota entity.

A streaming upload was rejected. Client-side chunking under the limits in
§4 gives the same throughput without a second protocol.

### 2. One command: `SubmitJobs` replaces `SubmitJob`

`SubmitJob` is removed: its `Command` variant, its proto message, its apply
arm and its forwarding RPC. In its place:

```
SubmitJobs {
    jobs: Vec<JobSubmission>,    // payload order = request order
    actor: Actor,
    submitted_at_us: i64,
}
JobSubmission { job: Job, multiplier: PriorityMultiplier }
```

The command carries one actor and one `submitted_at` for the whole
submission. Each job carries its own resolved multiplier, because classes
may differ within a batch.

Apply keeps the catalog's two-phase shape:

- **Validation phase (read-only).** For every item, run today's
  `SubmitJob` checks against state as it stood before the command:
  - abort flag unset, `env` and metadata limits, preemption notice bounds;
  - idempotent repeat or `SubmitSpecMismatch`, with the submitter part of
    identity (ADR 0026 amendment);
  - the UUIDv7 admission window against the command's `submitted_at`, for
    fresh ids only;
  - `UnknownQuotaEntity` and `PermissionDenied`.

  It also rejects a job id repeated within the payload, and a payload that
  is empty or over the count limit. Authority lookups may be memoized per
  entity in a handler-scoped map. Nothing is added to `StateMachine`.
- **Plan phase (infallible).** Insert every fresh job in payload order.
  Items that resolved as idempotent repeats change nothing.

Each fresh job emits the same three events it does today: `JobSubmitted`,
then `JobStateChanged` Submitted → Accepted, then Accepted → Queued. These
stay separate. They are the seams for admission stages that do not exist
yet. A repeat emits nothing. All of a command's events form its one
`EventBatch`, in payload order.

### 3. All or nothing, with per-item diagnostics

If any item fails validation, the whole command rejects with
`InvalidBatch`, listing `(item index, reason)` for every failing item. The
reasons are the same rejection taxonomy as before. This is the catalog rule
("a rejected command has zero effects, including inside batches") and the
`CommitPlacements` precedent, applied to submission.

Why all or nothing rather than per-item outcomes:

- **A bad item is usually a bug in the generator.** A sweep with one
  malformed or mis-authorized job is better refused whole than committed
  with a hole the caller may not notice.
- **Retry stays trivial.** Idempotency is per job id (ADR 0026), so a
  submission resent after an unknown outcome is accepted as a no-op. A
  resend that overlaps jobs that already committed, for example after
  re-chunking, commits the fresh items and no-ops the rest. Neither case
  needs to know what happened to the first attempt.
- **Future job relationships need it.** FF-7's dependent graphs can only
  be submitted safely if a graph commits atomically.
- **It keeps the catalog invariant.** Per-item outcomes would make
  `SubmitJobs` the first command that partly applies.

The HTTP error body keeps its `{ "code", "message" }` shape and gains an
optional `items` array when the failure belongs to specific jobs:

```json
{
  "code": "INVALID_ARGUMENT",
  "message": "2 of 500 jobs were refused; no job was submitted",
  "items": [
    { "index": 17,  "job": "job-…", "code": "INVALID_ARGUMENT",  "message": "…" },
    { "index": 203, "job": "job-…", "code": "PERMISSION_DENIED", "message": "…" }
  ]
}
```

The top-level `code` is the code of the lowest-indexed failing item. That
gives an existing status-code mapping one deterministic answer. Callers that
care read `items`. Admission failures and apply-time `InvalidBatch`
rejections use the same shape, so a caller cannot tell, and does not need
to know, which stage refused the job.

### 4. Limits

- **At most 1,000 jobs per submission** (`MAX_JOBS_PER_SUBMISSION`, a
  constant in `coppice-core`). Admission checks it, and apply checks it
  again as a deterministic constant, as with the job-id window.
- **At most 4 MiB of request body** on `POST /api/v1/jobs`, set explicitly
  with axum's `DefaultBodyLimit` rather than inherited from axum's 2 MiB
  default. An oversized body is refused as `INVALID_ARGUMENT` with a
  message naming the limit, as `/enroll` does.
- **The leader also checks the encoded command's size** before proposing,
  against a byte budget in `limits.rs` sized to fit a full 4 MiB
  submission. This covers forwarded requests, and keeps the Raft entry
  bounded whatever the proposer was sent.

Both limits are constants, not replicated policy. They are starting values
until a submission benchmark exists: 1,000 is about twice the 512 cap of
the other multi-item commands, and 4 MiB bounds a single Raft entry. A full
batch is one entry of up to about 4 MiB, one apply of 1,000 inserts, and
one `EventBatch` of up to 3,000 events. That is the same order as
`EvictTerminalJobs` at its cap.

### 5. The Raft transport must carry an entry of that size

Today no gRPC message-size limit is configured on the Raft transport or
the admin service, so tonic's 4 MiB default decode limit applies. openraft
also sends up to `max_payload_entries` (300 by default) entries per
AppendEntries, with no byte bound. One full submission plus any other
entries in the same AppendEntries would exceed the follower's decode limit.
Every retry would send the same request, so replication to that follower
would stall. This change therefore also does two things:

- **Sets explicit message-size limits** on the `RaftTransport` and
  `RaftAdminService` servers and their clients, named in `limits.rs` and
  comfortably above the submission byte budget.
- **Bounds AppendEntries by bytes.** The transport client sends the
  longest prefix of the entries that fits a byte budget, always at least
  one entry. It reports `PartialSuccess` up to the last entry sent, which
  openraft 0.9 treats as progress and continues from.

### 6. Forwarding

`ForwardSubmitJob` becomes `ForwardSubmitJobs`. It still carries the
DTO-shaped request, never a pre-built command (ADR 0038), so the leader
re-runs admission over the whole list with the actor the follower
resolved. It is still a single hop. Rejections relay byte-identical,
including the `items` list.

### 7. Client and CLI

- `coppice-client` gets `submit_jobs`, which sends one atomic submission
  and is refused locally if it exceeds either limit. `submit_job` stays as
  a convenience that sends a list of one.
- A chunking helper splits a larger list into chunks under both limits and
  submits them in order. It reports which chunks committed when one fails.
  Atomicity holds within a chunk only, and the helper's docs say so.
- The client's default rate limit is unchanged. With batching it no longer
  bounds submission throughput in practice.
- `coppice job submit` accepts several spec files and submits them as one
  submission, printing the ids in order. `--job` remains valid only with a
  single spec.

## Consequences

- Up to 1,000 jobs cost one HTTP request, one Raft entry, one apply, one
  `version` bump and one SSE frame, instead of 1,000 of each. The leader
  resolves leadership, lookups and authority once per distinct value, not
  once per job.
- A submission of up to 1,000 jobs is atomic. Larger submissions are atomic
  per chunk only. Callers that need more than that must structure their
  submission, or wait for FF-7.
- One bad item blocks its whole submission. Per-item diagnostics make the
  fix cheap, and per-job idempotency makes the resend safe.
- Raft entries get larger. A full submission replicates as one entry of up
  to about 4 MiB, and applies as one serial run of up to 1,000 inserts.
  The transport changes in §5 are required for this. They are not optional
  hardening.
- One SSE frame can carry up to 3,000 events, because ADR 0043 never splits
  a log index across frames. Making the cursor `(index, ordinal)` so a
  command's events can span frames is tracked in issue #199.
- Every submission is still N full job records on the wire and in
  replicated state. Shared defaults with per-job overrides, as wire
  compression only, are tracked in issue #198. Compressing replicated state
  itself is FF-8 (array jobs) and is untouched here.
- Leader-side coalescing of independent clients' small requests is not
  done. It does not need to change `SubmitJobs`. A wrapper command whose
  inner commands apply as if consecutive, each with its own outcome, would
  keep the catalog rule per command. It is worth revisiting only if a
  benchmark shows the cost of each log entry dominates. If the concern is
  SSE frame count, merging consecutive log indexes into one frame is a
  narrower fix. Both are tracked in issue #201.
- Removed outright, with no shims: the `SubmitJob` command, its proto
  message and apply arm, `ForwardSubmitJob`, and the single-object body of
  `POST /api/v1/jobs`.
