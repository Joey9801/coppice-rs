# 48. Batched job submission

- **Status:** Accepted
- **Date:** 2026-12-10
- **Amends:** [ADR 0026](0026-client-minted-job-ids-idempotent-submission.md)
  (the unit of submission becomes a list; idempotency stays per job),
  [ADR 0031](0031-http-api-surface.md) (`POST /api/v1/jobs` takes a list and
  answers per job), and
  [ADR 0038](0038-internal-forwarding-of-follower-received-writes.md)
  (`ForwardSubmitJob` becomes `ForwardSubmitJobs`)
- **Builds on:** the command catalog's validate-then-apply rule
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
entity from the published view, and checks submit authority for the entity.
A batch of jobs for the same entity and class needs that work once.

Two constraints shape how a batch can be replicated:

- **Raft entries must stay small.** openraft 0.9 times each AppendEntries
  out after `heartbeat_interval` (300 ms by default; `replication/mod.rs`).
  An entry large enough to miss that window on a follower's link is resent
  in full on every retry, and replication to that follower stalls. A batch
  cannot simply become one entry of arbitrary size.
- **The Raft transport had no size limits.** No gRPC message limit was set
  on the Raft transport or the admin service, so tonic's 4 MiB default
  applied, and AppendEntries had no byte bound.

The options considered:

1. **API shape.** A separate batch endpoint beside the single-job one; one
   endpoint that takes a list; or a streaming upload (newline-delimited
   JSON or a client-streaming RPC).
2. **Failure semantics.** A batch that commits all or nothing; or each job
   judged on its own, with an outcome per job.
3. **Replication shape.** One HTTP request fanned out into one command per
   job; one command for the whole batch; or a batch split by the server into
   a few small commands.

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

Each item has exactly the fields a single job's submission had, including
the client-minted `job` id (ADR 0026).

A streaming upload was rejected. Client-side chunking under the limits in
§4 gives the same throughput without a second protocol.

### 2. Each job is judged on its own

A submission is **not** atomic. Each job is accepted or refused on its own:
the jobs that pass are submitted, and a refused job has zero effects. A
submission that was understood is answered `200` with one outcome per job,
in request order:

```json
{
  "log_index": 81234,
  "jobs": [
    { "job": "job-…", "status": "submitted" },
    { "job": "job-…", "status": "already_submitted" },
    { "job": "job-…", "status": "refused", "code": "PERMISSION_DENIED", "message": "…" },
    { "job": "job-…", "status": "unknown", "code": "UNAVAILABLE", "message": "…" }
  ]
}
```

- **`submitted`**: newly submitted and queued.
- **`already_submitted`**: an identical earlier submission of this id, from
  the same submitter, already committed (ADR 0026). Nothing changed.
- **`refused`**: nothing changed for this job. `code` is the error code a
  whole request refused for the same reason would carry: `INVALID_ARGUMENT`
  for a malformed job, `PERMISSION_DENIED` for one the caller may not
  charge, `REJECTED` for one refused at apply (an unknown quota entity, an id
  reused with a different spec).
- **`unknown`**: the submission stopped before this job's outcome was known
  (§3). It may or may not have committed.

`log_index` is at or after every job the submission committed, so it is a
read-your-writes cursor for all of them (ADR 0007). When nothing was
committed it is the index the leader judged the submission at.

**Whole-request errors shrink to what is not about any one job:** a body
that does not parse, an empty list, one over the limits in §4, no leader
(`421`), or the write unavailable (`503`). Everything about a particular job
is that job's outcome:

- **Malformed jobs** — an empty command, a non-positive runtime, oversized
  metadata or environment, a malformed preemption table, a non-UUIDv7 id —
  are refused one by one at admission; the valid jobs still go through.
- **A job id repeated within one submission** is refused after its first
  occurrence, as `INVALID_ARGUMENT` at admission (a malformed request). Apply
  refuses the same thing as `DuplicateJobInSubmission`, the backstop for a
  proposer that skipped the check.
- **Unknown entities, priority classes without a multiplier, ids outside
  their admission window, notices outside the policy bounds** are refused per
  job, judged only behind a read barrier as before (ADR 0038): one barrier
  for the whole submission, however many jobs missed on the latest view.
- **Submit authority is checked per job.** The leader's write path evaluates
  each job's entity against its view's bindings (ADR 0023); a job the caller
  may not charge is refused as that job's outcome, not a whole-request 403.
  A denial, like any other miss, is only rendered behind the barrier, and
  apply re-checks the same decision at the command's log position. The HTTP
  edge no longer pre-checks submissions.

**Retries stay safe.** Every job's id is its idempotency key (ADR 0026).
Resending a whole submission — after a timeout, a lost connection, a leader
change, or an `unknown` outcome — returns the jobs that committed as
`already_submitted`, refuses a refused job again deterministically, and
submits the rest.

Why not all or nothing: a submission of thousands of jobs that one bad job
(or one permission gap) refuses outright forces the caller to find and fix
it before anything runs, and an all-or-nothing batch has to fit in one Raft
entry or be staged across several (below). Per-job outcomes keep the common
case — most jobs fine — fast, and leave the caller to decide what to do about
the rest. An opt-in atomic mode is tracked in issue #204.

### 3. The server splits a submission into small commands

The leader admits the whole submission once, then proposes the accepted
jobs, in request order, as a sequence of `SubmitJobs` commands of at most
**128 jobs** (`MAX_JOBS_PER_COMMAND`, in `coppice-core`) **or 1 MiB encoded**
(`MAX_SUBMISSION_COMMAND_BYTES`, in the coordinator's `limits.rs`) each. A
single job that encodes to more than 1 MiB on its own is refused. The
response merges the commands' per-job outcomes.

The internal cap is sized so a submission entry crosses well inside one
AppendEntries timeout: about 30 Mbit/s carries 1 MiB in 300 ms. It is
independent of the API limits in §4, which bound the request, not any entry.

```
SubmitJobs {
    jobs: Vec<JobSubmission>,    // payload order = request order; ≤ 128
    actor: Actor,
    submitted_at_us: i64,
}
JobSubmission { job: Job, multiplier: PriorityMultiplier }
```

`SubmitJob` is removed: its `Command` variant, its proto message, its apply
arm and its forwarding RPC.

Apply keeps the catalog's validate-then-apply shape **per job**:

- **Whole command.** An empty command, or one over `MAX_JOBS_PER_COMMAND`,
  is rejected as a whole (`InvalidCommand`). Nothing else is.
- **Per job.** Each job is validated as a single submission was —
  idempotent repeat, `SubmitSpecMismatch`, the UUIDv7 window against the
  command's `submitted_at`, `UnknownQuotaEntity`, `PermissionDenied`, and the
  metadata, environment and notice checks — plus `DuplicateJobInSubmission`
  for an id seen earlier in the same command. A job that passes is inserted;
  a job that fails has zero effects. The catalog rule for this command is
  therefore "a refused job has zero effects", not "a rejected command has
  zero effects".
- **Result.** `Applied` carries a `JobOutcome` per job (`Submitted`,
  `AlreadySubmitted`, or `Refused(reason)`), in payload order. Only
  submitted jobs emit events: the same three per job as before
  (`JobSubmitted`, Submitted → Accepted, Accepted → Queued), kept separate as
  the seams for admission stages that do not exist yet. All of a command's
  events form its one `EventBatch`.

**A failure partway through.** Commands are proposed one after another. If
the first fails, nothing committed and the request fails as a whole
(`NotLeader` forwards or redirects; anything else is `Unavailable`). If a
later one fails — a leader change, a timeout — the jobs already committed are
reported with their outcomes, and the failed command's jobs and every later
one's are reported `unknown`. Resending the whole submission resolves them.

### 4. Limits

The API limits are product limits on the request, separate from the
per-command cap:

- **At most 4,096 jobs per submission** (`MAX_JOBS_PER_SUBMISSION`, in
  `coppice-core`), checked at admission.
- **At most 16 MiB of request body** on `POST /api/v1/jobs`, set explicitly
  with axum's `DefaultBodyLimit` rather than inherited from axum's 2 MiB
  default. An oversized body is refused as `INVALID_ARGUMENT` with a message
  naming the limit, as `/enroll` does.

The rest follows from them:

- **Raft transport.** Explicit message-size limits are set on the Raft
  transport (16 MiB) and the admin service (32 MiB, because it carries whole
  forwarded submissions), on servers and clients alike, so tonic's implicit
  4 MiB default never applies. AppendEntries is bounded by bytes: the
  transport client sends the longest prefix of the entries that fits a 1 MiB
  budget (`APPEND_ENTRIES_BYTE_BUDGET`), always at least one entry, and
  reports `PartialSuccess` up to the last entry sent, which openraft 0.9
  treats as progress. With the 1 MiB per-command cap, no request is more than
  about 2 MiB.
- **Timeouts.** A full submission is forwarded once (ADR 0038, 10 s) and
  becomes at most 32 commands of 128 jobs, proposed in sequence; on a
  healthy cluster that is well under a second. A forward that does time out
  is `Unavailable`, and resending is safe. The client's 30 s default timeout
  sits above the forward timeout.

### 5. Forwarding

`ForwardSubmitJob` becomes `ForwardSubmitJobs`. It still carries the
DTO-shaped request, never a pre-built command (ADR 0038), so the leader runs
admission over the whole list with the actor the follower resolved. It is
still a single hop. The leader's answer carries the request-level outcome
and, when the request was understood, the per-job outcomes. A follower
refuses locally only what is not about any one job (an empty or oversized
list); a malformed job is forwarded with the rest and refused by the leader
as that job's outcome, so the forward carries each job's maps as the client
wrote them rather than validating them on the way.

### 6. Client and CLI

- `coppice-client` gets `submit_jobs`, which sends one submission, and
  `submit_job` as a one-job convenience. Both return the per-job outcomes,
  with helpers to find refused and unknown jobs and a strict helper that
  turns any refusal into an error. Requests over either API limit are
  refused before they are sent.
- `submit_jobs_in_chunks` splits more jobs than one submission may carry
  into consecutive submissions under both limits, and reports which chunks
  were answered when a request fails as a whole.
- The client's default rate limit is unchanged. With batching it no longer
  bounds submission throughput in practice.
- `coppice job submit` accepts several spec files and submits them
  together. It prints every job's outcome and id against its file and exits
  non-zero if any job was refused or its outcome is unknown. `--job` is
  repeatable — none, or one per spec in order — because a retry is only safe
  with the same ids; when an outcome is unknown the CLI prints the exact
  re-run line, ids included.

## Consequences

- Up to 4,096 jobs cost one HTTP request and at most 32 small Raft entries,
  instead of 4,096 of each. The leader resolves leadership, lookups and
  authority once per distinct value, and takes at most one read barrier per
  submission.
- A submission is never atomic. A caller that needs all or nothing has to
  build it from per-job outcomes today; an opt-in atomic mode, with staging
  for batches above the per-command cap, is issue #204.
- A refused job never blocks the others. Callers must read the per-job
  outcomes: a `200` does not mean every job was submitted.
- No submission makes a Raft entry over 1 MiB, so the AppendEntries timeout
  is not a concern at the API limits. The transport's explicit limits and
  byte budget protect every other command too.
- One SSE frame carries up to 384 events per command (128 jobs × 3), because
  ADR 0043 never splits a log index across frames. Making the cursor
  `(index, ordinal)` so a command's events can span frames is tracked in
  issue #199.
- Every submission is still N full job records on the wire and in
  replicated state. Shared defaults with per-job overrides, as wire
  compression only, are tracked in issue #198. Compressing replicated state
  itself is FF-8 (array jobs) and is untouched here.
- Leader-side coalescing of independent clients' small requests is not done.
  It does not need to change `SubmitJobs`: a wrapper command whose inner
  commands apply as if consecutive, each with its own outcome, would keep the
  catalog rule per command. It is worth revisiting only if a benchmark shows
  the cost of each log entry dominates. If the concern is SSE frame count,
  merging consecutive log indexes into one frame is a narrower fix. Both are
  tracked in issue #201.
- Removed outright, with no shims: the `SubmitJob` command, its proto
  message and apply arm, `ForwardSubmitJob`, the single-object body of
  `POST /api/v1/jobs`, and the edge's authorization pre-check for
  submissions.
