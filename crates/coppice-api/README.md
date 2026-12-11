# coppice-api

The external API layer — the user-facing entry point for job submission,
abort, status queries, event subscriptions, and administrative actions. The web
UI and CLI are both built on this same surface.

> **Status: early stub.** Today the crate defines only the boundary types — the
> [`ApiError`](src/lib.rs) taxonomy and the [`ControlPlane`](src/lib.rs) trait
> with `submit_jobs` / `abort_jobs`. There is no transport, no read path, no
> subscription fanout, and no authn/z yet. This README describes the intended
> role so the shape those additions grow into is on record; the design docs
> linked throughout are authoritative.

## Intended role

The API runs on **every coordinator replica**, not only the leader. It sits in
front of consensus and state and translates client requests into durable state
transitions — endpoints are modelled as state machines, never as imperative
control of workers (aborting a job commits a desired transition; agents observe
and enforce it). See
[../../docs/architecture/components.md](../../docs/architecture/components.md)
(External API Layer).

### Writes route to the leader

Mutating requests (`SubmitJobs`, `AbortJobs`, admin/policy commands) resolve to a
Raft command; a follower forwards internally to the current leader. A call
returns only once its command is **committed and applied** — never merely queued
or committed — matching `Consensus::propose`'s contract. The error taxonomy
mirrors that seam:

- `NotLeader { leader_hint }` — retry against the named leader.
- `Invalid` — failed synchronous validation; the request is wrong, retrying
  as-is will not help.
- `Rejected` — the command committed and apply refused it *deterministically*
  (a racing proposer, e.g. `SubmitSpecMismatch`, `JobTerminal`): normal control
  flow, not a server fault. The rejection taxonomy and which command produces
  which is in
  [../../docs/architecture/command-catalog.md](../../docs/architecture/command-catalog.md).
- `Unavailable` — the write never resolved to a replicated decision (timeout,
  overload, seam shutting down); safe to retry.

Submission is **idempotent across an unknown outcome**
([ADR 0026](../../docs/decisions/0026-client-minted-job-ids-idempotent-submission.md)):
the client mints each `JobId` and it is that job's idempotency identity, so a
retry re-sends the identical request and resolves to the original jobs —
`Unavailable` and `NotLeader` are safe to retry blindly. `POST /api/v1/jobs`
takes a list of up to 4,096 jobs (16 MiB of body) and judges each on its own
([ADR 0048](../../docs/decisions/0048-batched-job-submission.md)): it answers
`200` with one outcome per job — `submitted`, `already_submitted`, `refused`
(with the code a whole request refused the same way would carry), or
`unknown` if the submission stopped partway. A resend commits only what had
not committed, and refuses a refused job again.

`POST /api/v1/jobs/abort` aborts up to 4,096 jobs (1 MiB of body) and answers
one outcome per job — `accepted` (aborting a job whose abort is already
pending is accepted and changes nothing), `already_terminal`, `not_found`,
`refused`, or `unknown` — plus a `log_index`. A request naming a job twice is
`INVALID_ARGUMENT` as a whole. `POST /api/v1/jobs/{job}/abort` is an abort of one whose outcome
picks the status: `200`, `404` for an unknown job, `409` for one that has
already ended. Abort reasons are at most 1,024 bytes (ADR 0049).

`POST /api/v1/jobs/query` reads up to 4,096 jobs by id in one request
([ADR 0049](../../docs/decisions/0049-batched-job-reads-and-aborts.md)). It is
a read like any other (bounded by default, `?consistency=` and `?min_index=`
in the query string), and answers one entry per id: the job's summary row and
attempts, or `not_found`. Entries stop at the replica's response byte budget
(`[api] max_query_response_bytes`, 64 MiB by default); the ids past it come back
in `omitted` for the caller to re-ask, and the first id is always answered.

A **new** submission's id must be a `job-<uuidv7>` whose timestamp is at most
24 h old and at most 5 min in the future when it reaches the leader; anything
else is `INVALID_ARGUMENT`. A retry of an already-committed submission is
exempt, however old its id. An identical payload resent under someone else's
job id is `REJECTED`, not a retry: the submitter is part of the identity.

The API is the proposer for the `SubmitJobs`, `AbortJobs`, and admin commands
(`SetNodeDrain`, `ConfigureQuotaEntity`, `UpdatePolicy`,
`BumpClusterVersion`) in the catalog, and pre-validates them so apply-time
rejections stay a backstop for races.

### Reads have a per-endpoint consistency class

Each read endpoint carries a **default consistency class**, and callers may
override with `consistency=strong|bounded|eventual`
([ADR 0007](../../docs/decisions/0007-per-endpoint-read-consistency.md)):

- **Strong** (leader read-index) for read-after-write and decision-feeding
  reads. A write response carries its commit index so the client can pair it
  with a bounded read for read-your-writes.
- **Bounded-stale** follower reads (default for list/detail/quota-usage views):
  responses carry `applied_index` and last-known leader commit so staleness is
  explicit; a follower that cannot bound its lag redirects to the leader.
- **Eventual** for UI aggregates and history served from derived stores.

### Event subscriptions: cursor, order, gap-and-resync

Clients subscribe to scoped update streams (job / queue / quota entity / node).
Events are **derived from committed state**, tagged with the Raft apply index as
a global sequence number, delivered per-scope in commit order, at-least-once
(dedupe by sequence). A subscription resumes from a cursor while it is inside the
bounded reconnection buffer; if it has fallen out, the server sends a **gap
indication** and the client re-queries authoritative state and resubscribes.
Streaming is never a substitute for the query path. Because every replica derives
an identical stream, followers can serve subscriptions and keep fanout off the
leader. Full guarantees in
[ADR 0008](../../docs/decisions/0008-event-delivery-guarantees.md).

### Authn / authz

User-facing access authenticates via SSO. Authorization is enforced **at the API
layer and again at command validation** where appropriate, covering submit /
view / abort / retry, log and artifact access, queue and quota administration,
node drain, and policy changes. See
[../../docs/operations/security.md](../../docs/operations/security.md). (The
authn/z ADRs are settled but not yet written; the enforcement code is pending.)

## Boundaries

- The API proposes and reads; it owns no state. Consensus and state-machine
  application live in the coordinator
  ([../../docs/architecture/coordinator-runtime.md](../../docs/architecture/coordinator-runtime.md)).
- Deterministic apply-time rejection is the coordinator's; the API's job is to
  pre-validate, route, and map rejections to client-facing errors.
- Event derivation and the bounded reconnection buffer belong to the coordinator
  runtime; this crate exposes the subscription surface over them.
