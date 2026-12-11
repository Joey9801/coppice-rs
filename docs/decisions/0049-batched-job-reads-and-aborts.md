# 49. Batched job reads and aborts

- **Status:** Accepted
- **Date:** 2026-12-11
- **Amends:** [ADR 0031](0031-http-api-surface.md) (two new job routes; the
  single-job abort answers an unknown job `404`), and
  [ADR 0038](0038-internal-forwarding-of-follower-received-writes.md)
  (`ForwardAbortJob` becomes `ForwardAbortJobs`)
- **Builds on:** [ADR 0048](0048-batched-job-submission.md) (the per-item
  outcome shape, the server-side split into small commands, and the
  failure-partway rule)

## Context

ADR 0048 made submitting a burst of jobs cheap: up to 4,096 jobs in one
request. A client that runs many short jobs still makes one request per job
in two other places:

- **Reading jobs.** A client that follows the ADR 0043 event subscription
  learns *which* jobs changed and then reads them.
  - The rows come from `GET /api/v1/jobs` with an `id in [...]` filter.
    The filter rides the query string, which caps it at about 100 ids per
    request.
  - The attempt lineage is only on `GET /api/v1/jobs/{job}`, one request
    per job. A client needs it when it first sees a job, when the attempt
    changes, during preemption, and when the job ends.
- **Aborting jobs.** `POST /api/v1/jobs/{job}/abort` takes one job.

Against `coppice-client`'s default limit of 10 requests a second:

| Case | Requests | Time spent in the limiter |
|---|---|---|
| Reading 450 newly submitted jobs | ~450 detail reads | ~45 s |
| Re-reading 42,000 open jobs after a feed gap | 420+ list pages | ~42 s+ |
| Aborting 1,000 running jobs | 1,000 aborts | ~100 s |

The single-job abort also answers two different situations the same way.
Aborting a job that does not exist and aborting one that has already ended
are both `409 REJECTED`, and only the message text tells them apart. A
client therefore reads the job after every refused abort.

## Decision

### 1. `POST /api/v1/jobs/query`: read many jobs by id

```json
{ "jobs": ["job-0193…", "job-0194…", …] }
```

- **A read, not a write.** `POST` only because the ids do not fit in a query
  string. It is served by any replica, like every other read, and never
  forwarded.
- **Read options are query parameters**, exactly as on every other read:
  `?consistency=` and `?min_index=` (ADR 0007). The default class is
  `bounded`, as for the list and detail reads. The response carries the
  usual staleness headers.
- **Limits.** At most **4,096 ids** (`MAX_JOBS_PER_QUERY`, in
  `coppice-core`) and **1 MiB** of body. An empty list, a longer one, or a
  larger body is `INVALID_ARGUMENT`.
- **One entry per requested id, in request order**, up to the response
  budget below. An id that appears twice is answered twice.

```json
{
  "applied_index": 81234,
  "jobs": [
    { "job": "job-…", "status": "found", "summary": { … }, "attempts": [ … ] },
    { "job": "job-…", "status": "not_found" }
  ],
  "omitted": ["job-…", "job-…"]
}
```

- **`found`**: `summary` is the job's row exactly as `GET /api/v1/jobs`
  gives it, and `attempts` is its attempt list exactly as `JobDetail` gives
  it. Every entry comes from the one view whose index is `applied_index`.
- **`not_found`**: the view has no job with this id. The job was never
  submitted, retention has evicted it, or (on a `bounded` or `eventual`
  read) its submission has not applied on this replica yet. A caller that
  needs to tell the last case apart passes its submission's `log_index` as
  `?min_index=`.

**The answer is bounded.** A found entry carries the job's whole metadata
map and every attempt, so 4,096 heavy jobs could make an answer of hundreds
of MiB. Each replica therefore caps the bytes of entries in one answer at
`[api] max_query_response_bytes`, a node-local setting (ADR 0020) that
defaults to **64 MiB**. Entries are added in request order until the next one
would not fit; that id and every later one are listed in **`omitted`**,
meaning "not read, for space", never "missing". The caller asks for them
again. The first id is always answered, so every read makes progress, and
`omitted` is empty whenever the whole answer fits — which, at 64 MiB, is
every read of ordinary jobs. The projection and encoding run on a blocking
thread, off the async workers.

The read is gated like the other job reads: any authenticated caller may
make it. It does not carry the rest of `JobDetail` (the queue explainer,
the accrual view, the cost report, the entity chain): those are computed
per request and are what makes a detail read expensive. A client that needs
them for a particular job still reads `GET /api/v1/jobs/{job}`.

### 2. `POST /api/v1/jobs/abort`: abort many jobs

```json
{ "jobs": [ { "job": "job-…", "reason": "…" }, … ] }
```

`reason` is optional per job. As in ADR 0048, the request is **not**
atomic: each job is judged on its own, and the answer is `200` with one
outcome per job, in request order.

```json
{
  "log_index": 81240,
  "jobs": [
    { "job": "job-…", "status": "accepted" },
    { "job": "job-…", "status": "already_terminal" },
    { "job": "job-…", "status": "not_found" },
    { "job": "job-…", "status": "refused", "code": "PERMISSION_DENIED", "message": "…" },
    { "job": "job-…", "status": "unknown", "code": "UNAVAILABLE", "message": "…" }
  ]
}
```

- **`accepted`**: the job has a committed abort request. This includes a
  job whose abort was already requested and is still pending — one that is
  running down its stop grace, say: aborting it again changes nothing (the
  first request and its reason stand).
- **`already_terminal`**: the job had already ended — succeeded, failed or
  aborted — before this abort's log position. Nothing changed.
- **`not_found`**: there is no job with this id: it was never submitted, or
  retention has evicted it. Nothing changed.
- **`refused`**: nothing changed. `code` is what a whole request refused for
  the same reason would carry: `INVALID_ARGUMENT` for a reason over the
  limit, `PERMISSION_DENIED` for a job the caller may not abort, and
  `REJECTED` for any other refusal at apply (in practice only a whole command
  refused for its shape, which this write path never proposes).
- **`unknown`**: the request stopped before this job's outcome was known.
  It may or may not have committed.

**Resending is safe, but not answered identically.** Every abort is
idempotent in effect: a job's first abort request stands, and nothing a
resend does changes it. The *outcome* of a resend can differ, though. A job
whose first abort is still pending answers `accepted` again, but a job the
first abort ended at once (it was queued, or its attempt had not started)
now answers `already_terminal`. Both mean the job will not keep running.

`log_index` is at or after every abort the request committed, so it is a
read-your-writes cursor for all of them. When nothing was committed it is
the index the leader judged the request at.

**Whole-request errors** are only what is not about any one job: a body
that does not parse, an empty list, more than **4,096 jobs**
(`MAX_JOBS_PER_ABORT`, in `coppice-core`), a body over **1 MiB**, **a job
named more than once**, no leader (`421`), or the write unavailable (`503`).

A repeated id is a malformed request, not a per-job outcome: aborting a job
twice in one request has no meaning a caller could want, and a request that
names a job once has exactly one answer for it. The HTTP edge refuses it
before anything else runs, and the leader's write path checks again, so a
forwarded request is held to the same rule.

**Reason length.** A reason is at most **1,024 bytes**
(`MAX_ABORT_REASON_BYTES`, in `coppice-core`), the same bound as a metadata
value. A longer one is refused as that job's outcome. Apply re-checks it, so
replicated state stays within the bound whatever the proposer did. Before
this ADR a reason had no bound at all.

### 3. The leader judges, then proposes small `AbortJobs` commands

`AbortJob` is replaced by `AbortJobs`; the command, its proto message, its
apply arm and its forwarding RPC are removed.

```
AbortJobs {
    jobs: Vec<JobAbort>,        // payload order = request order; ≤ 128
    actor: Actor,
    requested_at: Timestamp,
}
JobAbort { job: JobId, reason: Option<String> }
```

**The leader screens first.** It judges each job against its latest view:
the job exists, has not ended, and the actor may abort it (ADR 0023). A job
that passes is proposed. A job that misses — not found, ended, or denied —
is not refused on that view, which may be stale. As in ADR 0048, every miss
is re-judged behind **one** read barrier for the whole request, and only a
job that still misses there is refused without being proposed. Screening
keeps doomed aborts out of the log. It is not the authority.

**Apply is the authority, per job.** The accepted jobs are proposed in
request order as `AbortJobs` commands of at most **128 jobs**
(`MAX_ABORTS_PER_COMMAND`, in `coppice-core`). With the reason bound, that
is well inside the 1 MiB per-entry budget of ADR 0048, so aborts need no
byte-based split. Apply judges each job as `AbortJob` did, with the same
effects:

- **Whole command.** Empty, or over `MAX_ABORTS_PER_COMMAND`: rejected as a
  whole (`InvalidCommand`). Nothing else is.
- **Per job.** A reason over the limit is `InvalidAbortReason`; an unknown
  job is `UnknownJob`; a job that has ended is `JobTerminal`; then authority
  is re-checked (`PermissionDenied`). A job that passes gets its abort
  request (first request wins) and the abort's usual effects. A job that
  fails has zero effects. Every occurrence of a job after its first in the
  same command is refused `DuplicateJobInAbort`, whatever the first
  occurrence came to. The API never proposes one; this is the deterministic
  backstop, so that apply never reports a verdict for a repeat that belongs
  to neither occurrence (an accepted abort for a job its first occurrence
  was refused on, or `JobTerminal` for one the first occurrence just ended).
- **Cost.** Aborting a job whose attempt is `Accruing` or `Ready` releases
  its allocation and re-runs the node's funding pass, which reads the node's
  free capacity. One command keeps one per-node funded-hold memo for all its
  jobs, built on the first abort that needs it, as `CommitPlacements` does —
  so a command costs one allocation scan, not one per job. The memo lives
  only for the apply; nothing is added to the state machine.
- **Result.** `Applied` carries a `JobOutcome` per job, in payload order:
  `AbortAccepted`, or `Refused(reason)`. The API maps `UnknownJob` to
  `not_found` and `JobTerminal` to `already_terminal`; every other reason is
  `refused`. All of a command's events form its one `EventBatch`.

**A failure partway through** follows ADR 0048 §3. If the first command
fails, nothing is known to have committed and the request fails as a whole
(`NotLeader` forwards or redirects; anything else is `Unavailable`). A
timeout may still have committed that command; resending is safe either
way. If a later one fails, the committed jobs keep their outcomes and the
failed command's jobs and every later one's are `unknown`. Should apply ever
answer a command with fewer outcomes than jobs, the jobs it left out are
`unknown` too, never a guess.

**A request of only malformed jobs** — every reason over the limit — is
answered from the request alone, on whichever replica received it. Its
answer does not depend on any replicated state, so it needs no leader, and a
caller gets its `400`s mid-election rather than a `421`.

### 4. The single-job abort is a batch of one

`POST /api/v1/jobs/{job}/abort` stays, with the same body and the same empty
`200` answer. It runs the batch path with one job and turns that job's
outcome into a status:

| Outcome | Answer |
|---|---|
| `accepted` | `200 {}` |
| `not_found` | `404 NOT_FOUND` |
| `already_terminal` | `409 REJECTED` |
| `refused` | the outcome's own code (`400`, `403`) |
| `unknown` | `503 UNAVAILABLE` |

The edge no longer pre-checks abort authority; the leader's screen and apply
judge it, as for submissions under ADR 0048. A denial is still a `403`.

### 5. Forwarding

`ForwardAbortJob` becomes `ForwardAbortJobs`. It carries the request's items
as the client wrote them and the actor the follower resolved, so the leader
runs the whole write path on it (ADR 0038). It is a single hop. The answer
carries the request-level outcome and, when the request was understood, the
per-job outcomes. A follower refuses locally only what is not about any one
job (an empty or oversized list, or a repeated id) and a request whose every
job is malformed.

### 6. Client and CLI

- `coppice-client` gets `query_jobs` (one request) and
  `query_jobs_in_chunks` (any number of ids, split under the limits, with
  every `omitted` id asked for again until each id is answered once), and
  `abort_jobs` and `abort_jobs_in_chunks` with the same shape as the
  submission helpers of ADR 0048. The client refuses an empty, oversized or
  repeated-id abort before sending it. `abort_job` keeps calling the
  single-job route; its error now tells an unknown job (`404`) from an ended
  one.
- `coppice job abort` takes several job ids, sends each once (an id repeated
  on the command line is sent once) as one request, in chunks if needed,
  prints each job's outcome and exits non-zero if any abort was refused or
  its outcome is unknown. `already_terminal` and `not_found` are reported
  but are not failures: the job is not running either way. A mistyped id
  therefore prints `not found` and still exits `0`; a script that must
  distinguish it reads the per-job lines.

## Consequences

- Reading any number of jobs, rows and attempts together, costs one request
  per 4,096 jobs. Re-reading 42,000 open jobs after a feed gap is 11
  requests instead of 420+ pages, and reading 450 new jobs is one request
  instead of 450.
- Aborting up to 4,096 jobs costs one request and at most 32 small Raft
  entries, instead of 4,096 of each.
- With batched submit, read and abort, the client's default of 10 requests a
  second no longer bounds a client running large bursts of jobs.
- A batched read's answer is bounded by a node-local byte budget rather than
  by its id count, so reads of small jobs come back whole and heavy reads
  split themselves over as many requests as their size needs. A caller must
  read `omitted`; `query_jobs_in_chunks` does.
- A caller of the batched abort must read the per-job outcomes: a `200`
  does not mean every job was aborted. `already_terminal` and `not_found`
  are separate outcomes, so a caller no longer needs a follow-up read to
  tell them apart.
- `not_found` and `already_terminal` are judged before authority, in the
  order apply has always used, so a caller with no authority over a job
  still learns whether it exists and has ended. That was already visible in
  the single-job abort's `409` message; it is now a status.
- An abort reason is now bounded, at 1,024 bytes. A longer reason was legal
  before and is now refused.
- The single-job abort answers an unknown job `404` instead of `409`.
- Removed outright, with no shims: the `AbortJob` command, its proto message
  and apply arm, `ForwardAbortJob`, and the edge's authorization pre-check
  for aborts.
