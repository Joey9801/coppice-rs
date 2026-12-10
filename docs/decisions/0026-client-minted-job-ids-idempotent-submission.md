# 26. Client-minted job ids make submission idempotent

> **Amended by [ADR 0048](0048-batched-job-submission.md).** A submission is
> now a list of jobs committed as one all-or-nothing `SubmitJobs` command.
> Idempotency is unchanged and still per job id: each item resolves as a
> fresh insert, an accepted no-op, or a mismatch exactly as below, and any
> refused item refuses the whole submission. The text below is as accepted.

- **Status:** Accepted
- **Date:** 2026-07-10
- **Resolves:** [KOI-2](../roadmap/known-open-issues.md#koi-2-job-submission-is-not-idempotent-across-an-unknown-outcome)

## Context

`SubmitJobRequest` carried no idempotency identity: the API minted a fresh
random `JobId` per invocation. The `DuplicateJob` rejection therefore only
protected *re-proposal of the same command* (a leader-change replay); a
client retry at the request boundary was a brand-new command with a fresh
id. If the first request committed but its response was lost — timeout,
connection drop, leader change — an ordinary retry created a second job:
duplicate execution, duplicate charges, and no safe retry policy for
clients (KOI-2).

Fixing this needs a stable identity that survives the unknown-outcome
window, and deduplication state that every future leader answers
identically. Two shapes were considered:

1. a separate idempotency-key table in the replicated state machine, keyed
   by a client token, with its own retention and eviction; or
2. making the `JobId` itself client-minted, so the retry *is* the same
   submission and the existing `jobs` map *is* the deduplication state.

## Decision

The **client mints the `JobId`** (`job-<uuidv7>`, ADR 0024) and sends it in
`SubmitJobRequest.job`; the field is required and the id is the
submission's idempotency identity. The API no longer mints ids. Retrying an
unknown outcome means re-sending the identical request, byte for byte.

Apply resolves a `SubmitJob` whose id already exists in state by comparing
the client-supplied spec fields (image, command, entrypoint, `env`,
requests, priority, `max_runtime_us`, quota entity, retry policy) against
the committed record:

- **Identical spec** → an **accepted no-op**: no state change beyond the
  `version` bump, no events, and the proposer observes success. The API
  returns the original `JobId` plus the repeat's own apply `log_index`
  (which is ≥ the original commit, so it remains a valid ADR 0007
  read-your-writes cursor).
- **Different spec** → the deterministic rejection `SubmitSpecMismatch`
  (replacing `DuplicateJob`): reusing an id for a different payload is a
  client bug, never silently resolved to either job.

`abort_requested`, the command's `multiplier`, and `submitted_at_us` are
**not** identity: the first is apply-owned after commit (an abort may have
landed between the attempts), and the latter two are re-stamped by the
proposer on every send — the original commit's values stay authoritative.

**Scope and retention window.** Deduplication holds exactly as long as the
job resides in replicated state: from the original commit until
`EvictTerminalJobs` removes the terminal record per the ADR 0012 retention
policy (72 h post-terminal by default). A retry arriving after eviction is
indistinguishable from a new submission and will create a new job with the
same id; retries operate on the scale of seconds to minutes, so the window
is comfortably sufficient, but it is a documented bound, not infinity.

`SubmitJobResponse` also gains `log_index`, closing the "future proto
revision" note on the `ControlPlane` contract.

## Consequences

- Clients can apply ordinary retry policies to every transient submission
  failure — timeout, `NotLeader` redirect, connection loss — with at most
  one durable job per logical submission, satisfying KOI-2's closure
  criteria.
- No new replicated state, snapshot field, or eviction coupling: the jobs
  map is the dedup table, and its retention is already governed by
  ADR 0012.
- The API loses the ability to guarantee id uniqueness; a colliding or
  probing client is answered by `SubmitSpecMismatch` (or, for an identical
  spec, the existing job). Ids are unguessable UUIDs, and per-caller
  submission authorization arrives with the authn/z ADRs.
- Server-side minting is gone: every client (CLI, UI, curl) must generate
  `job-<uuid>` before submitting. This is the standard cost of
  client-supplied idempotency keys.

### Amendment (2026-12-03): admissible ids, and the submitter is identity

The decision above *declared* `job-<uuidv7>` but enforced only
`job-<uuid>`, and the Consequences' "ids are unguessable" was an
assumption about clients, not a property the server checked. A hand-rolled
client minting some other form — a v4, a counter, a hash of the job name —
was accepted, with three costs:

- **The job list is ordered by id.** `GET /api/v1/jobs` walks the jobs map
  in descending `JobId` order as its newest-first order (ADR 0024's v7
  prefix). Nearly every v4 id — and any id with a future timestamp — sorts
  above every honestly minted v7 id, so one such client's jobs head the
  list for everyone and filtered scans spend their budget walking past
  them before reaching anyone else's.
- **Predictable ids can be squatted.** Another principal who can predict
  an id can commit a different spec under it first, turning the owner's
  real submission into `SubmitSpecMismatch`. And because identity did not
  include the submitter, that principal resending the owner's *identical*
  payload was told it succeeded.
- **Deterministic ids silently merge distinct submissions** that happen to
  share a spec.

So, for a **fresh** submission (an id the state does not hold):

1. **The id must be an RFC 9562 UUIDv7.** Checked as pure request shape at
   admission (`INVALID_ARGUMENT`) and re-checked at apply.
2. **Its timestamp must lie inside an admission window around the
   command's `submitted_at`:** at most `JOB_ID_MAX_AGE` (24 h) behind, at
   most `JOB_ID_MAX_AHEAD` (5 min) ahead. The window is asymmetric on
   purpose. A future timestamp is what pins a job to the top of the list,
   so it stays tight — clock skew only. An old timestamp only sorts the
   job lower and harms nobody, and the id is the idempotency key, so a
   client may legitimately keep retrying one submission for hours (a
   network partition, a long outage) before a request gets through.
   Admission rejects an id outside the window as `INVALID_ARGUMENT`.

   Apply re-checks the window against the command's own `submitted_at`,
   never a clock, so the verdict is deterministic; a violation that reaches
   apply rejects as `InvalidJobId`. The proposer re-stamps `submitted_at`
   on every send, so the window measures how long the *submission* took to
   arrive, not how long ago the client first tried.

A **retry of a committed submission is exempt from both checks.** It is
resolved by identity exactly as above, however old its id: the dedup
window remains "until eviction" (ADR 0012), not the admission window.
Admission judges the window only for an id its view does not hold, and
renders a terminal refusal only behind the read barrier (ADR 0038), so a
retry whose original commit this replica has not yet applied is found
there rather than refused.

**The submitter is part of identity.** An identical spec from a principal
other than the original `submitted_by` is `SubmitSpecMismatch`, not an
accepted no-op. Submit authority is checked first, so a principal with no
authority over the entity is refused as `PERMISSION_DENIED` and learns
nothing about whose job the id names. Actor-less internal proposals are
unaffected.

The window bounds are constants in `coppice_core::id`, not replicated
policy: apply must judge them identically on every replica, and a future
need to tune them per cluster would move them into `PolicyConfig`.
