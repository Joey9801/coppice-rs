/**
 * UI-facing domain types.
 *
 * These mirror the Rust model (crates/coppice-core, coppice-state,
 * coppice-scheduler, coppice-consensus) by name and semantics so that
 * swapping the mock client for the real HTTP client is a pure transport
 * change. Conventions:
 *
 * - Ids are typed `<prefix>-<uuidv7>` strings (ADR 0024): `job-…`,
 *   `node-…`, `alloc-…`, `attempt-…`, `quota-…`. Coordinators are Raft
 *   ids (plain small integers), not uuid-typed ids.
 * - Instants are `Date`, never a bare number: a `Date` carries its epoch and
 *   its unit, where a number carries neither and silently invites the
 *   thousand-fold mistake (reading µs as ms). This mirrors the Rust side,
 *   whose internal type is a `Timestamp` wrapping `chrono::DateTime<Utc>`.
 *   The wire carries ISO 8601 / RFC 3339 strings
 *   (`"2026-07-16T09:30:00.000000Z"`, always UTC, µs precision); parsing
 *   them into `Date` is the client's job at its boundary, like every other
 *   transport mapping below.
 * - Durations are whole seconds as a plain `number`, suffixed `Seconds` —
 *   a duration has no epoch or timezone to lose, which is what motivates
 *   `Date` for instants, and arithmetic on it needs no parser.
 * - Costs are µCU (micro cost units, `CostUnits` in Rust), suffixed `Ucu`.
 *   1 CU = 1_000_000 µCU (see lib/format.ts).
 * - All other numbers are plain `number`. The future real client owns the
 *   wire mapping (ISO strings, i64-as-string etc.) at its boundary; these
 *   types never change for that.
 */

export type JobId = string
export type NodeId = string
export type AttemptId = string
export type AllocationId = string
export type QuotaEntityId = string

/**
 * Anywhere a client *names* a quota entity (ADR 0045): either a
 * `quota-<uuid>` id or a slash path (`acme/eng/platform`). A string that
 * parses as an id is an id; anything else is a path.
 */
export type QuotaEntityRef = string
/**
 * Raft identity of a coordinator replica (`CoordinatorId = u64` in Rust).
 * Carried as a decimal string across the JSON boundary: these ids are random
 * 64-bit values, and a JS `number` silently loses precision above 2^53
 * (`Number.MAX_SAFE_INTEGER`) — 7234980239847293847 would round to …294000,
 * corrupting the label, tooltip and copy affordance alike.
 */
export type CoordinatorId = string

// ---------------------------------------------------------------------------
// Job metadata (ADR 0042)
// ---------------------------------------------------------------------------

/**
 * A job's user-owned annotations, mirroring `coppice_core::job::Job`'s
 * `BTreeMap<String, String>`: string keys → UTF-8 string values, always
 * present (`{}` when empty). There is no value type — any structure a
 * caller wants is theirs to encode in the string. Descriptive only — the
 * scheduler, admission, quota arithmetic and the executor never read it.
 * Limits (key charset/length, value size, key count) live in
 * `src/lib/job-metadata.ts`.
 *
 * Well-known keys: `name` titles the job wherever a title is shown and
 * `description` is shown under it (a blank one of either is ignored); every
 * other value is rendered by shape (URLs and the ids of jobs, nodes and quota
 * entities become links, the rest is text).
 */
export type JobMetadata = Record<string, string>

// ---------------------------------------------------------------------------
// Resources
// ---------------------------------------------------------------------------

/** Mirrors `coppice_core::Resources { cpu_millis, memory_bytes, disk_bytes }`. */
export interface Resources {
  cpuMillis: number
  memoryBytes: number
  diskBytes: number
}

// ---------------------------------------------------------------------------
// Job lifecycle (mirrors coppice-core job.rs / attempt.rs / allocation.rs)
// ---------------------------------------------------------------------------

/**
 * `JobState`: Submitted → Accepted → Queued → Attempting(attempt) →
 * {Succeeded, Failed, Aborted}, with `Attempting → Queued` on retry (ADR
 * 0030). `Attempting` structurally carries the in-flight attempt id — there
 * is no separate `currentAttempt` field anywhere in this file;
 * `jobAttemptId` is the derived accessor and can never disagree with the
 * state. The job enum no longer distinguishes preparing/running/finalizing:
 * that detail comes only from joining `Attempting` with its attempt's
 * `AttemptState` (see `JobPhase`/`derivePhase` below).
 */
export type JobState =
  | { kind: 'Submitted' }
  | { kind: 'Accepted' }
  | { kind: 'Queued' }
  | { kind: 'Attempting'; attempt: AttemptId }
  | { kind: 'Succeeded' }
  | { kind: 'Failed' }
  | { kind: 'Aborted' }

export type JobStateKind = JobState['kind']

export const JOB_STATE_KINDS: readonly JobStateKind[] = [
  'Submitted',
  'Accepted',
  'Queued',
  'Attempting',
  'Succeeded',
  'Failed',
  'Aborted',
]

export const TERMINAL_JOB_STATE_KINDS: readonly JobStateKind[] = ['Succeeded', 'Failed', 'Aborted']

export function isTerminalJobState(state: JobState): boolean {
  return (TERMINAL_JOB_STATE_KINDS as readonly JobStateKind[]).includes(state.kind)
}

/** Derived accessor mirroring the Rust `JobState::attempt()` — cannot disagree with the state. */
export function jobAttemptId(state: JobState): AttemptId | null {
  return state.kind === 'Attempting' ? state.attempt : null
}

/** Human label for a `JobState`, e.g. for timelines; `Attempting` includes the attempt id. */
export function jobStateLabel(state: JobState): string {
  return state.kind === 'Attempting' ? `Attempting(${state.attempt})` : state.kind
}

/**
 * `AttemptState`: one execution of a job (retries mint a new attempt).
 *
 * `Preempting` is derived (ADR 0044 §3): a `Running` attempt with a
 * termination record. Display-only, so never on a timeline event.
 */
export type AttemptState =
  'Accruing' | 'Ready' | 'Dispatching' | 'Running' | 'Preempting' | 'Finalizing' | 'Terminal'

/**
 * Flat display "phase" for a job (ADR 0030 observability note): a read-time
 * join of `Attempting(id)` with that attempt's `AttemptState`, never
 * replicated or stored. Every UI surface that shows a single job status —
 * state pills, list filters, timelines, the overview breakdown — renders
 * this instead of the raw `JobState`, so the flat vocabulary users already
 * see (queued/preparing/running/finalizing/…) is unchanged even though the
 * job machine that produces it collapsed.
 */
export type JobPhase =
  | 'Submitted'
  | 'Accepted'
  | 'Queued'
  | 'Accruing'
  | 'Preparing'
  | 'Running'
  | 'Finalizing'
  | 'Succeeded'
  | 'Failed'
  | 'Aborted'

export const JOB_PHASES: readonly JobPhase[] = [
  'Submitted',
  'Accepted',
  'Queued',
  'Accruing',
  'Preparing',
  'Running',
  'Finalizing',
  'Succeeded',
  'Failed',
  'Aborted',
]

export const TERMINAL_JOB_PHASES: readonly JobPhase[] = ['Succeeded', 'Failed', 'Aborted']

/**
 * Join a job state with its current attempt's state (null when the job
 * carries no attempt, e.g. `Queued`) into the flat phase the UI shows.
 *
 * This is the ONE canonical phase derivation — every surface that colors,
 * filters, or counts a job by phase renders its output, so no two surfaces
 * can disagree about what an `Attempting` job is called. The lifecycle
 * vocabulary, in order:
 *
 * - `Queued` — waiting, unpinned; no attempt exists yet.
 * - `Accruing` — the attempt holds a partially funded allocation: it has a
 *   node but has not started. A subset of queue depth (`queueStats.depth`
 *   counts `Queued + Accruing`, and `queueStats.accruing` equals
 *   `byState.Accruing`).
 * - `Preparing` — the attempt is `Ready`/`Dispatching`: placed and fully
 *   funded, awaiting the agent's start report. Kept separate from `Accruing`
 *   so "where is my job" never folds two different waits into one label.
 * - `Running`, `Finalizing` (the attempt is winding down or already
 *   `Terminal` — resolution completes in the same apply), and the
 *   pre-admission/terminal job states, all as named.
 */
export function derivePhase(state: JobState, attemptState: AttemptState | null): JobPhase {
  if (state.kind !== 'Attempting') return state.kind
  switch (attemptState) {
    case 'Accruing':
      return 'Accruing'
    case 'Ready':
    case 'Dispatching':
      return 'Preparing'
    case 'Running':
    case 'Preempting':
      return 'Running'
    case 'Finalizing':
    case 'Terminal':
    case null:
      return 'Finalizing'
  }
}

/** `AttemptOutcome` — why an attempt reached `Terminal`. */
export type AttemptOutcomeKind =
  | 'Exited'
  | 'MemoryLimitExceeded'
  | 'RuntimeLimitExceeded'
  | 'DiskLimitExceeded'
  | 'Aborted'
  | 'Revoked'
  | 'PullFailed'
  | 'StartFailed'
  | 'NodeLost'
  | 'AgentError'
  | 'Preempted'

/** `PreemptReason` — why the platform terminated a running attempt (ADR 0044 §2). */
export type PreemptReason = 'Priority' | 'Relocation' | 'Drain' | 'Interruption'

/** `OutcomeClass` — who "owns" the outcome (drives retry policy). */
export type OutcomeClass = 'Success' | 'UserError' | 'UserRequest' | 'Platform'

export interface AttemptOutcome {
  kind: AttemptOutcomeKind
  /** Present when kind is `Exited`. */
  exitCode?: number
  class: OutcomeClass
  /** Present when kind is `Preempted`. */
  reason?: PreemptReason
  /** The job a `Priority` or `Relocation` preemption made room for. */
  forJob?: JobId
}

/** An attempt's termination record (ADR 0044 §3); it stays on the attempt after it ends. */
export interface AttemptPreemption {
  reason: PreemptReason
  /** The job a `Priority` or `Relocation` preemption made room for. */
  forJob: JobId | null
  /** When the coordinator committed to, or learned of, the termination. */
  requestedAt: Date
  /** When the agent's notice mark was recorded; null until the notice was delivered. */
  notifiedAt: Date | null
  /** The stop time the coordinator plans against; only ever moves earlier. Null until acknowledged. */
  deadline: Date | null
  /** Declared notice minus notice given, rounded up; null until acknowledged. */
  noticeShortfallSeconds: number | null
}

/**
 * `AllocationState`: an attempt's claim on one node. `funded` grows toward
 * `requested` (in commit order) as capacity frees; `Funded` means fully
 * funded but not yet active on the agent.
 */
export type AllocationState = 'Accruing' | 'Funded' | 'Active' | 'Released'

export interface AllocationView {
  id: AllocationId
  job: JobId
  attempt: AttemptId
  node: NodeId
  requested: Resources
  funded: Resources
  state: AllocationState
  /** Commit order — drives funding priority within a node. */
  seq: number
}

/** The adjustment a charge settled with when its attempt ended (ADR 0019/0029). */
export interface TrueUp {
  kind: 'Refund' | 'Surcharge'
  amountUcu: number
}

export interface AttemptView {
  id: AttemptId
  job: JobId
  node: NodeId
  allocation: AllocationId
  state: AttemptState
  /** Present iff state is `Terminal`. */
  outcome: AttemptOutcome | null
  startedAt: Date | null
  endedAt: Date | null
  /** µCU per second while running (from cost weights × requested resources). */
  rateUcuPerSecond: number
  /** Gross charge for this attempt (placement plus renewals), before the true-up. */
  chargedUcu: number
  /**
   * What the charge settled to: `chargedUcu` less the refund, or plus the
   * surcharge. Null until the attempt ends, and null on an ended attempt whose
   * settlement was not retained: unknown, not the gross charge.
   */
  settledUcu: number | null
  /** The adjustment from `chargedUcu` to `settledUcu`; null when unsettled or zero. */
  trueUp: TrueUp | null
  /**
   * Effective preemptibility recorded at placement (ADR 0044 §1): the job
   * opted in and no quota entity on its path switched preemption off. When
   * true the charge carries the preemptible discount.
   */
  preemptible: boolean
  /** Termination record (ADR 0044 §3); a running attempt with one shows `state: 'Preempting'`. */
  preemption: AttemptPreemption | null
}

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

/**
 * Mirrors `coppice_core::Job` (the immutable submitted spec).
 */
export interface JobSpec {
  image: string
  /**
   * The container command line, pre-tokenized (argv semantics, no shell).
   * Required and never empty. May be large — render lazily.
   */
  command: string[]
  /** Entrypoint override; null runs the image's own entrypoint. */
  entrypoint: string[] | null
  /**
   * Mirrors `coppice_core::Job.env`: an immutable environment-variable map
   * set at submission, never editable afterward. Not secret — visible to
   * anyone who can read the job. Always present (`{}` when the job declared
   * none). Limits: at most 64 variables; names 1–128 bytes matching
   * `[A-Za-z_][A-Za-z0-9_]*`; values at most 4096 bytes; 32 KiB total. May
   * be large — render lazily.
   */
  env: Record<string, string>
  requests: Resources
  /** Small integer priority class, mapped to a multiplier by policy. */
  priority: number
  maxRuntimeSeconds: number | null
  quotaEntity: QuotaEntityId
  /**
   * The owning entity's path (`acme/eng/platform`, ADR 0045), resolved at
   * read time. Name and parent never change, so it is stable.
   */
  quotaEntityPath: string
  retry: {
    maxRetries: number
    retryUserErrors: boolean
  }
  /** The job's `[preemption]` declarations (ADR 0044 §1); always present. */
  preemption: JobPreemption
}

/** The signals a preemption notice can be delivered as. */
export type NoticeSignal = 'SIGHUP' | 'SIGINT' | 'SIGUSR1' | 'SIGUSR2' | 'SIGTERM'

/**
 * A job's stored preemption declarations. `preemptible` is what the job
 * asked for; whether an attempt actually was is `AttemptView.preemptible`,
 * which also folds in the quota entities' switches.
 */
export interface JobPreemption {
  preemptible: boolean
  /** Notice given to the job before it is preempted, in whole seconds. */
  noticeSeconds: number
  noticeSignal: NoticeSignal
}

export interface JobSummary {
  id: JobId
  state: JobState
  image: string
  quotaEntity: QuotaEntityId
  /** The owning entity's path (ADR 0045), resolved at read time. */
  quotaEntityPath: string
  priority: number
  submittedAt: Date
  terminalAt: Date | null
  /** Node of the current attempt, when one exists. */
  node: NodeId | null
  /**
   * State of the attempt `state` points at, when one exists — lets list
   * rows derive a phase (`derivePhase`) without a second fetch.
   */
  attemptState: AttemptState | null
  /** Min funded/requested fraction across dims; only while accruing. */
  fundingFraction: number | null
  /**
   * What the job's charges come to now: ended attempts at their settled cost,
   * a live one at its charge so far. Provisional until the job is terminal,
   * when it equals `JobDetail.cost.actualUcu`. Null when an ended attempt's
   * settlement was not retained: unknown, not the gross charge.
   */
  costUcu: number | null
  /** Outcome of the last attempt, when terminal. */
  outcome: AttemptOutcome | null
  /** User-owned annotations (ADR 0042); `{}` when the job carries none. */
  metadata: JobMetadata
}

/**
 * Queue-ranking explainer for a `Queued` job — the terms of the scheduler's
 * effective score the server can answer truthfully from replicated state:
 * the priority multiplier, the per-ancestor quota penalty chain and its
 * product, and the job's age.
 *
 * A literal queue position is **deliberately absent, not zero**: ranking the
 * queued set would mean either an O(queue) scan per read or duplicating
 * scheduler-owned scoring inputs (`w_age`, per-class `age_weights`, the age
 * horizon) that would drift from what the scheduler actually applies. The
 * scheduler also adds a per-class age credit to the multiplier before dividing
 * by `penaltyProduct` (ADR 0047), so even this quotient is a ranking *term*,
 * not a total the UI may present as final. If a true
 * position ever ships, it must come from a scheduler-published ranking
 * snapshot, never be recomputed per request.
 */
export interface QueuePositionExplainer {
  /**
   * Priority multiplier m(j) from the job's priority class. Usually ≥ 1; a
   * backfill class may sit below the default (ADR 0047).
   */
  multiplier: number
  /** One entry per quota entity from leaf to root. */
  penaltyChain: Array<{
    entity: QuotaEntityId
    /** This entity's own segment. */
    name: string
    /** Full path, root first (ADR 0045). */
    path: string
    usageUcu: number
    quotaUcu: number
    /** usage/quota above 1.0 counts against you. */
    overQuotaRatio: number
    /** This entity's multiplicative penalty, in [1, 10⁶] (ADR 0047). */
    penalty: number
  }>
  /** Product of the chain penalties, P(j), capped at 10⁶ (ADR 0047). */
  penaltyProduct: number
  /** Seconds since submission (the input to the scheduler's age credit). */
  ageSeconds: number
}

/** Funding progress of an accruing allocation (ADR 0027). */
export interface AccrualView {
  allocation: AllocationView
  /** Fraction funded per dimension, 0..1. */
  fundedFraction: {
    cpu: number
    memory: number
    disk: number
  }
  /**
   * Earliest guaranteed full-funding time from committed capacity
   * releases; null means unbounded (no guaranteed release covers it).
   */
  projectedStart: Date | null
}

export interface CostReport {
  /**
   * Base µCU/second from policy cost weights × requested resources, before any
   * multiplier. `rateBreakdown` sums to this.
   */
  rateUcuPerSecond: number
  /** Per-dimension split of the base rate (µCU/second), summing to `rateUcuPerSecond`. */
  rateBreakdown: { cpu: number; memory: number; disk: number }
  /** Priority-class multiplier (≥1) mapped from `spec.priority` by policy (ADR 0021). */
  priorityMultiplier: number
  /**
   * Runtime penalty folded in because the job declared no `max_runtime`
   * (ADR 0029, default 2×); 1 when the job is bounded.
   */
  unboundedMultiplier: number
  /**
   * Discount folded in for an effectively preemptible job (ADR 0044 §1,
   * default policy 0.5); 1 when the job is not.
   */
  preemptibleMultiplier: number
  /** The µCU/second actually priced: `rateUcuPerSecond × priority × unbounded × preemptible`. */
  effectiveRateUcuPerSecond: number
  /**
   * Duration the upfront placement charge covers: the job's `max_runtime`. For
   * an unbounded job it is the renewal interval (captured on the latest
   * attempt's charge, else the current policy's `unbounded_charge_interval_s`;
   * ADR 0046).
   */
  chargeWindowSeconds: number
  /**
   * True iff the job is unbounded, i.e. `chargeWindowSeconds` is the policy
   * renewal interval rather than the job's own `max_runtime`.
   */
  chargeWindowIsDefault: boolean
  /**
   * Upfront charge for one placement: `effectiveRate × chargeWindow`. For an
   * unbounded job this is the cost of one interval; later intervals are charged
   * as the attempt keeps running (ADR 0046).
   */
  estimatedUcu: number
  /** Total charged across attempts so far; 0 before the job is placed. */
  chargedUcu: number
  /**
   * Fraction (0..1) of the unused charge a true-up refunds (ADR 0029): the
   * policy default for a declared bound, or 1 (full) for unbounded jobs and
   * platform-attributable outcomes.
   */
  refundFraction: number
  /**
   * Final settled cost — `chargedUcu` less the net refund (or plus the net
   * surcharge) across attempts. Null until the job is terminal, and null on
   * a terminal job whose settlement was not retained (it finished before
   * the server recorded one): unknown, not the gross charge.
   */
  actualUcu: number | null
  /**
   * Net refund or surcharge across the job's attempts, read from each
   * attempt's retained settlement. Null whenever `actualUcu` is, and null on
   * a settled job whose adjustments net to nothing (ran to its limit, never
   * placed, or retries that cancelled exactly).
   */
  trueUp: TrueUp | null
}

export interface JobDetail {
  id: JobId
  state: JobState
  spec: JobSpec
  submittedAt: Date
  /**
   * When the job entered its current state. Server-derived from the
   * event history; drives "in this state for …" displays.
   */
  stateSince: Date
  terminalAt: Date | null
  retriesUsed: number
  abortRequested: { reason: string | null; requestedAt: Date } | null
  /** Quota-entity ancestry, root first, leaf (the owning entity) last. */
  entityChain: QuotaEntityView[]
  attempts: AttemptView[]
  /** Present iff state is `Queued`. */
  queue: QueuePositionExplainer | null
  /** Present iff the current attempt is accruing. */
  accrual: AccrualView | null
  cost: CostReport
  /** User-owned annotations (ADR 0042); `{}` when the job carries none. */
  metadata: JobMetadata
}

/** The `AttemptView` `job.state` currently points at, if any (derived, ADR 0030). */
export function jobCurrentAttempt(job: Pick<JobDetail, 'state' | 'attempts'>): AttemptView | null {
  const id = jobAttemptId(job.state)
  return id ? (job.attempts.find((a) => a.id === id) ?? null) : null
}

/**
 * Recursive job-filter AST for `listJobs`, mirroring the server's
 * externally-tagged JSON filter (ListJobs v1 wire contract). Every node is a
 * one-key object; the client maps this camelCase/PascalCase shape to the
 * snake_case wire form at its boundary. Absent filter ⇒ match every job.
 *
 * Leaves:
 * - `phase`: matches the displayed phase (`derivePhase`), not the raw
 *   `JobState`; `in` is non-empty (empty is invalid).
 * - `entity`: matches jobs owned by a quota entity, named by `ref` — a
 *   `QuotaEntityRef` (ADR 0045): a `quota-<uuid>` id or a slash path.
 *   `scope` defaults to `'subtree'` (the entity plus all descendants);
 *   `'exact'` matches only the named entity. An unknown *id* matches nothing
 *   (not an error); an unresolvable *path* is invalid (a typo must not
 *   quietly return an empty list).
 * - `node`: the current attempt's node. Unknown ⇒ matches nothing.
 * - `image`: exactly one of `contains` / `equals` (both or neither invalid).
 * - `id`: `in` is a non-empty set of job ids (empty is invalid).
 * - `search`: case-insensitive substring over the job id string OR the image
 *   string.
 * - `submitted`: at least one bound; `after` is inclusive (≥), `before` is
 *   exclusive (<); `after > before` is invalid.
 * - `requests`: a resource dimension with at least one of `min`/`max`, both
 *   inclusive; `min > max` is invalid.
 * - `metadata` (ADR 0042): `key` alone is **presence** — the job has that
 *   key, whatever the value. `equals` is **exact string equality**, byte for
 *   byte and case-sensitive. The key is validated under the stored-key
 *   rules, so a key that could never be stored is invalid rather than
 *   silently matching nothing.
 *
 * Caps (violation is invalid): max nesting depth 8, max 64 total nodes
 * (combinators + leaves). Empty `all`/`any`/`in` arrays are invalid.
 */
export type JobFilter =
  | { all: JobFilter[] }
  | { any: JobFilter[] }
  | { not: JobFilter }
  | { phase: { in: JobPhase[] } }
  | { entity: { ref: QuotaEntityRef; scope?: 'subtree' | 'exact' } }
  | { node: NodeId }
  | { image: { contains: string } | { equals: string } }
  | { id: { in: JobId[] } }
  | { search: string }
  | { submitted: { after?: Date; before?: Date } }
  | {
      requests: { resource: 'cpuMillis' | 'memoryBytes' | 'diskBytes'; min?: number; max?: number }
    }
  | { metadata: { key: string; equals?: string } }

/**
 * A single `listJobs` page request. `cursor` is the opaque token from a prior
 * response's `nextCursor` (continue from where that page left off); `limit` is
 * the page size (server default 100, valid range 1..=1000).
 */
export interface ListJobsRequest {
  filter?: JobFilter
  cursor?: string
  limit?: number
}

export interface JobList {
  jobs: JobSummary[]
  /**
   * Keyset cursor to continue from (feed back as `cursor`); `null` iff the
   * listing is exhausted. A short page with a NON-null cursor legitimately
   * means "continue" — the server may stop early on a scan budget, so never
   * treat a short page as "done" (only `nextCursor === null` means done).
   */
  nextCursor: string | null
}

// ---------------------------------------------------------------------------
// Timeline events (ADR 0032's one shared wire shape: identity + advisory
// stamp + a body mirroring the `Event` enum in coppice-state arm for arm)
// ---------------------------------------------------------------------------

/**
 * The event payload: kind plus the scope keys apply stamped while the
 * association was authoritative. `from`/`to` are state *kinds* — the wire
 * flattens `Attempting`'s attempt id away (it travels on attempt-scoped
 * events instead).
 */
export type TimelineEventBody =
  | { kind: 'JobSubmitted'; job: JobId }
  | { kind: 'JobStateChanged'; job: JobId; from: JobStateKind; to: JobStateKind }
  | {
      kind: 'AttemptStateChanged'
      attempt: AttemptId
      job: JobId
      node: NodeId
      state: AttemptState
    }
  | { kind: 'AllocationFunded'; allocation: AllocationId; job: JobId; node: NodeId }
  | { kind: 'StopRequested'; node: NodeId; allocation: AllocationId; job: JobId }
  /** The scheduler chose a running attempt as a victim (ADR 0044 §4); scoped to the victim's job. */
  | {
      kind: 'PreemptRequested'
      attempt: AttemptId
      allocation: AllocationId
      job: JobId
      node: NodeId
      reason: PreemptReason
      forJob: JobId | null
    }
  /** A termination record was created or its deadline moved earlier (ADR 0044 §3); re-read the attempt. */
  | { kind: 'AttemptNotified'; attempt: AttemptId; job: JobId; node: NodeId }
  | { kind: 'NodeEpochBumped'; node: NodeId; epoch: number }
  | { kind: 'JobEvicted'; job: JobId }
  | { kind: 'JobMetadataUpdated'; job: JobId }
  | { kind: 'QuotaEntityConfigured'; entity: QuotaEntityId }
  | { kind: 'PolicyUpdated' }
  | { kind: 'AuthorizationUpdated' }
  | { kind: 'ClusterVersionBumped'; to: number }

export type TimelineEvent = {
  /** The producing command's Raft log index. */
  index: number
  /**
   * The event's position within that command's full batch, assigned before
   * any filtering. `(index, ordinal)` is the event's identity — the only
   * valid ordering and deduplication key. Scoped streams may show ordinal
   * gaps within an index; they never renumber.
   */
  ordinal: number
  /**
   * Advisory proposer stamp ("when the proposer asserted this fact").
   * Stamps come from different replicas' clocks, so this may run backwards
   * as `index` advances: render it, never sort or deduplicate by it.
   */
  at: Date
} & TimelineEventBody

// ---------------------------------------------------------------------------
// Usage / utilization series
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Job usage metrics — the real GET /api/v1/jobs/{job}/usage contract
// ---------------------------------------------------------------------------
// Mirrors the Rust DTOs in crates/coppice-api/src/http/dto.rs
// (GetJobUsageResponse / UsagePoint / UsageSourceRecord / UsageAvailability),
// the metrics twin of the job-logs pipeline. This is now the ONLY job-usage
// shape — it superseded an earlier invented `JobUsage`/`UsageSample`
// proposal (instantaneous per-dimension samples plus a `requested` echo);
// both the mock world and the real client return this wire-shaped contract,
// and callers get the job's `requested` resources from `JobDetail.spec`
// instead. Cursor-paged over the job's attempts with a per-attempt
// availability accounting; `order` defaults to `asc` (chart order).
//
// Counters are cumulative — a client differences consecutive samples to derive
// rates. CPU totals are integer microseconds (`...Us`), not whole seconds: a
// deliberate divergence from the `_seconds` duration convention so sub-second
// deltas between adjacent samples survive.

/**
 * Why a node deleted an attempt's logs or samples: they reached the end of
 * their retention, or went early to free disk space.
 */
export type ReclaimCause = 'age' | 'disk_space'

export type UsageAvailability = 'available' | 'expired' | 'unreachable' | 'not_started'

export interface UsagePoint {
  attempt: AttemptId
  at: Date
  cpuUsageTotalUs: number
  cpuThrottledTotalUs: number
  memoryUsedBytes: number
  memoryPeakBytes: number
  diskWritableBytes: number
  diskImageBytes: number
  netRxBytesTotal: number
  netTxBytesTotal: number
  blkioReadBytesTotal: number
  blkioWriteBytesTotal: number
}

export interface UsageSourceRecord {
  attempt: AttemptId
  /** Null only when the attempt record is missing from replicated state. */
  node: NodeId | null
  availability: UsageAvailability
  /** True when older samples the client asked for had been pruned. */
  truncated: boolean
  earliestAvailableAt: Date | null
  /** Null unless expired, and then null when the node has no record of deleting any. */
  reclaimed: ReclaimCause | null
  /** Detail for an expired/unreachable/not_started verdict; null when available. */
  reason: string | null
}

export interface GetJobUsageResponse {
  samples: UsagePoint[]
  sources: UsageSourceRecord[]
  /** Pass back to continue; null when the walk is complete. */
  nextCursor: string | null
}

export interface UtilizationSample {
  t: Date
  /**
   * Actually consumed, as last reported. `null` means not measured at this
   * instant — the serving replica had no sampler coverage, or the sample
   * aged out — never a fabricated zero.
   */
  used: Resources | null
  /** Funded/reserved by allocations at that instant. */
  allocated: Resources
}

export interface NodeUtilization {
  capacity: Resources
  samples: UtilizationSample[]
}

// ---------------------------------------------------------------------------
// Nodes
// ---------------------------------------------------------------------------

/**
 * Liveness, derived at read time from the leader's heartbeat marks
 * (ADR 0009) — heard from within the liveness deadline is `Healthy`,
 * silent past it is `Lost`. `Unknown` is the honest "no marks to judge
 * by": a follower serving the read (the marks are leader-local, like
 * `used`), or a leader that has not heard from the node — never a
 * fabricated `Healthy`.
 */
export type NodeHealth = 'Unknown' | 'Healthy' | 'Lost'

/**
 * An operator's drain record on a node (ADR 0044 §5). Derived status:
 * `complete` means the node holds no live work (`horizon` is null);
 * `!complete` with a `horizon` means the node will be empty by then and
 * until then admits only bounded backfill guaranteed to finish by it;
 * `!complete` with `horizon: null` means some live work has no enforced
 * bound, so the emptying time is unbounded and nothing new is admitted.
 */
export interface NodeDrain {
  requestedAt: Date
  horizon: Date | null
  complete: boolean
  /**
   * A deadline drain (ADR 0044 §7): the operator's deadline D. `null` is a
   * regular drain, which waits for the horizon.
   */
  deadline: Date | null
  /**
   * Deadline drains: when preemption notices go out (T_notice), which is also
   * the backfill cutoff. `null` for a regular drain.
   */
  noticeAt: Date | null
  /**
   * The effective emptying time: the horizon for a regular drain,
   * `max(deadline, outstanding notices' ends)` for a deadline drain. `null`
   * when unbounded or complete.
   */
  emptyBy: Date | null
  /**
   * The largest notice shortfall (seconds) among the node's live attempts
   * being preempted — how much less notice than they declared they get.
   * `null` when none is short.
   */
  maxNoticeShortfallSeconds: number | null
}

export interface NodeSummary {
  id: NodeId
  capacity: Resources
  /** Sum of funded resources of non-Released allocations. */
  allocated: Resources
  /**
   * Measured job-attributable consumption, as last reported. `null` means
   * not reporting — the replica serving the read has no sampler for this
   * node, or its last sample aged out — never a zero standing in for
   * absence.
   */
  used: Resources | null
  labels: Record<string, string>
  /**
   * The operator's drain record (ADR 0044 §5): set by `coppice node drain`
   * or by declaring the node lost, cleared by `node undrain`. `null` means
   * no drain is in force. Independent of `agentDraining`.
   */
  drain: NodeDrain | null
  /**
   * The agent's own shutdown announcement (its SIGTERM drain, or a
   * provider interruption notice — see `interruptionDeadline`), cleared when
   * it re-registers. An announced node admits nothing.
   */
  agentDraining: boolean
  /**
   * Spot capacity (ADR 0044 §4): the node accepts only effectively
   * preemptible work.
   */
  preemptibleOnly: boolean
  /** Provider interruption deadline (ADR 0044 §5), from the agent's wall clock: display only. */
  interruptionDeadline: Date | null
  health: NodeHealth
  /** Bumps on (re)registration or loss; fences stale agent commands. */
  epoch: number
  lastHeartbeat: Date | null
  runningCount: number
  accruingCount: number
}

export interface NodeDetail {
  summary: NodeSummary
  /**
   * What the node's machine is, as its agent reported at registration.
   * Detail-only — the list view renders dozens of summaries and does not need
   * it. `null` when the agent reported no facts.
   */
  host: HostFacts | null
  /**
   * What capacity detection read on that host *before* the agent's
   * `[capacity]` overrides. Differs from `summary.capacity` exactly when an
   * operator overrode a dimension or the system reservation withheld room;
   * `null` when the agent detected nothing.
   */
  detectedCapacity: Resources | null
  /** Attempts currently running/dispatching/finalizing on this node. */
  activeAttempts: AttemptView[]
  /** Accruing allocations queued against this node, in funding order. */
  accrualQueue: AccrualView[]
}

/**
 * Static description of a node's machine, collected once at agent startup and
 * refreshed only by re-registration.
 *
 * Every field is best-effort: an empty string or a zero count means "the agent
 * could not read this", never a claim about the hardware — render those as
 * unknown rather than as `0`. Nothing here is authoritative;
 * `NodeSummary.capacity` is what the node advertises and these facts only
 * explain where that number came from.
 */
export interface HostFacts {
  /** Operating system family, e.g. `linux`, `macos`. */
  os: string
  /** Human-readable OS release; Linux preserves its useful PRETTY_NAME. */
  osVersion: string
  /** Human-readable kernel release, including a family label in API responses. */
  kernelVersion: string
  /** CPU architecture, e.g. `x86_64`, `aarch64`. */
  arch: string
  /** Marketing name of the CPU. */
  cpuModel: string
  /** Physical cores, ignoring SMT siblings. Zero = not determined. */
  physicalCores: number
  /** Hardware threads the OS schedules on. Zero = not determined. */
  logicalCores: number
  /** Total installed RAM in bytes. Zero = not determined. */
  totalMemoryBytes: number
  /** Total size of the filesystem holding the agent data dir. Zero = unknown. */
  totalDiskBytes: number
  /** The version of the agent binary running on the node. */
  agentVersion: string
}

// ---------------------------------------------------------------------------
// Quota entities
// ---------------------------------------------------------------------------

export interface QuotaEntityView {
  id: QuotaEntityId
  /** This entity's own segment (see `QuotaEntityNode.name`). */
  name: string
  /** Full path, root first (see `QuotaEntityNode.path`). */
  path: string
  parent: QuotaEntityId | null
  quotaUcu: number
  /** Decayed usage as of "now" (24h half-life by default). */
  usageUcu: number
  overQuotaRatio: number
  /** Multiplicative scheduling penalty ≥ 1 derived from the ratio. */
  penalty: number
}

/**
 * How an entity came to exist. `sso` marks the auto-populated user tree
 * (ADR 0022): the coordinator mints an entity under the reserved `users`
 * root the first time it sees an OIDC principal, named after the `sub`
 * claim. Auto-minted entities stay editable (quota, child sub-queues) but
 * their name and position are owned by the identity, not the admin.
 */
export type QuotaEntityOrigin = 'configured' | 'sso'

/** One node of the quota-entity tree, as listed by the explorer. */
export interface QuotaEntityNode {
  id: QuotaEntityId
  /**
   * This entity's own path segment (ADR 0045): 1–63 chars of
   * `[A-Za-z0-9._-]`, first alphanumeric, never itself a `quota-<uuid>`,
   * unique (case-sensitively) among its siblings. See `isValidEntitySegment`.
   */
  name: string
  /**
   * Ancestors' names root first, joined by `/` (`acme/eng/platform`) — no
   * leading or trailing slash. Derived at read time from the parent chain,
   * never stored. Name and parent are fixed at creation (ADR 0045), so it
   * names the same entity for the life of the cluster.
   */
  path: string
  parent: QuotaEntityId | null
  origin: QuotaEntityOrigin
  /** OIDC `sub` the entity was auto-minted for; only on `sso` entities. */
  principal: string | null
  quotaUcu: number
  /** Decayed usage as of "now". */
  usageUcu: number
  overQuotaRatio: number
  penalty: number
  createdAt: Date
  updatedAt: Date
  /**
   * The entity's own preemption switch (ADR 0044 §1), default true. False
   * switches preemption off for the whole subtree.
   */
  preemptible: boolean
  /** Live job counts over this entity's subtree (itself + descendants). */
  queuedCount: number
  runningCount: number
}

/** Subtree-inclusive stats for one quota entity. */
export interface QuotaEntityStats {
  /** Tallied by displayed phase (`derivePhase`), not the raw `JobState`. */
  byState: Record<JobPhase, number>
  oldestQueuedAgeSeconds: number | null
  /** Σ µCU/s of currently running attempts in the subtree. */
  burnRateUcuPerSecond: number
  /** µCU charged to this entity in the trailing 24h (pre-decay). */
  chargedUcu24h: number
  /** Recent decayed-usage samples for sparklines, oldest first. */
  usageHistory: Array<{ t: Date; usageUcu: number }>
}

export interface QuotaEntityDetail {
  entity: QuotaEntityNode
  /** Ancestry, root first, this entity last. */
  chain: QuotaEntityView[]
  children: QuotaEntityNode[]
  stats: QuotaEntityStats
}

/**
 * Mirrors the `ConfigureQuotaEntity` command: a create-or-update upsert,
 * no delete in v1 (entities with historical charges stay). Updates
 * preserve accumulated usage — reconfiguration is not an amnesty.
 */
export interface ConfigureQuotaEntityInput {
  /** Null proposes a create; the client mints the id. */
  entity: QuotaEntityId | null
  /** The parent, by id. The wire also accepts a path here (ADR 0045). */
  parent: QuotaEntityId | null
  /** One path segment — see `QuotaEntityNode.name`. */
  name: string
  quotaUcu: number
  /** The entity's preemption switch; omitted leaves an existing entity's as is (new: on). */
  preemptible?: boolean
}

// ---------------------------------------------------------------------------
// Cluster overview / queue stats
// ---------------------------------------------------------------------------

export interface QueueStats {
  /**
   * Jobs currently in `Queued` PLUS jobs whose current attempt is
   * `Accruing`: a job is counted once here even though `accruing` below is
   * a subset breakdown of it, never a second, additive figure.
   */
  depth: number
  /**
   * The subset of `depth` whose current attempt is `Accruing` — exactly
   * `byState.Accruing`, carried as a separate field so the depth figure's
   * composition is self-describing. Note
   * `drainRatePerMinute`/`arrivalRatePerMinute` are defined only on
   * `Queued` transitions (a job entering/leaving `Queued`), NOT on
   * `depth` itself — so a job opening an accrual (`Queued` → `Attempting`)
   * counts as a drain without lowering `depth`, since it is still counted
   * via `accruing`. Known wart: don't expect `drainRatePerMinute` to
   * reconcile against the delta of `depth` across samples.
   */
  accruing: number
  /**
   * Jobs leaving the queue (placed) per minute, recent window. `null` means
   * the serving replica has no windowed coverage yet (fresh restart or a
   * lost event stream) — a gap, never "nothing is draining" (ADR 0032).
   */
  drainRatePerMinute: number | null
  /** Jobs entering the queue per minute, recent window; `null` as above. */
  arrivalRatePerMinute: number | null
  oldestQueuedAgeSeconds: number | null
  /** Tallied by displayed phase (`derivePhase`), not the raw `JobState`. */
  byState: Record<JobPhase, number>
  /** Recent history for sparklines, oldest first. */
  history: Array<{
    t: Date
    depth: number
    drainedPerMinute: number
    arrivedPerMinute: number
  }>
}

/** One point of the cluster-wide capacity/allocated/used history (oldest first). */
export interface CapacitySample {
  t: Date
  capacity: Resources
  allocated: Resources
  /** `null` when no node contributing to this sample was reporting usage. */
  used: Resources | null
  /** Nodes that contributed a measured `used` figure to this sample. */
  reportingNodes: number
  totalNodes: number
}

export interface ClusterCapacity {
  /** `open`: nodes not draining by either flag and not lost. */
  nodes: { total: number; open: number; lost: number }
  capacity: Resources
  allocated: Resources
  /**
   * Aggregate measured consumption, as last reported. `null` when no node
   * is currently reporting usage — never a fabricated zero. `used` is a sum
   * over `reportingNodes` of `totalNodes`: a PARTIAL figure whenever
   * `reportingNodes < totalNodes`, never a fabricated cluster-wide total —
   * always pair it with a coverage indicator when they differ.
   */
  used: Resources | null
  /** Nodes that currently have a fresh usage sample (see `used`). */
  reportingNodes: number
  /** Nodes in replicated state (see `used`). */
  totalNodes: number
  /** Recent history for the capacity chart, oldest first. */
  history: CapacitySample[]
}

export interface ClusterOverview {
  clusterId: string
  queue: QueueStats
  capacity: ClusterCapacity
}

// ---------------------------------------------------------------------------
// Coordinators (mirrors ConsensusStatus / ClusterSummary in coppice-consensus)
// ---------------------------------------------------------------------------

export type CoordinatorRole = 'Leader' | 'Follower' | 'Learner'

export interface CoordinatorMember {
  id: CoordinatorId
  /** Dial address peers use (host:port). */
  addr: string
  role: CoordinatorRole
  voter: boolean
  /** Highest applied Raft log index on this member. */
  lastApplied: number
  /** Entries behind the leader's committed index. */
  replicationLagEntries: number
  /** Host resource use of the coordinator process's machine, 0..1. */
  host: { cpuFraction: number; memoryFraction: number; diskFraction: number }
  lastSeen: Date
}

/**
 * The serving replica's last snapshot. A replica that has taken no snapshot
 * yet reports `null` for the whole object, and individual fields may be
 * `null` when the backend cannot report them (the Raft snapshot metadata
 * carries neither size nor timestamp).
 */
export interface CoordinatorSnapshot {
  /** Snapshot size on disk in bytes, or null when not reported. */
  sizeBytes: number | null
  /** Log index the last snapshot covers. */
  lastIncludedIndex: number
  /** When the snapshot was taken, or null when not reported. */
  takenAt: Date | null
  /** Applied entries since the snapshot (`lastApplied − lastIncludedIndex`). */
  entriesSinceSnapshot: number
}

export interface CoordinatorStatus {
  clusterId: string
  leader: CoordinatorId | null
  term: number
  /** Highest committed log index known cluster-wide. */
  knownCommitted: number
  /** Highest applied log index on the serving replica. */
  lastApplied: number
  /** State-machine command count (distinct from the Raft log index). */
  stateVersion: number
  /** The replica's last snapshot, or null when none has been taken yet. */
  snapshot: CoordinatorSnapshot | null
  /** Object counts in the replicated state machine. */
  stateCounts: {
    jobs: number
    attempts: number
    allocations: number
    nodes: number
    quotaEntities: number
  }
  members: CoordinatorMember[]
}

// ---------------------------------------------------------------------------
// Logs
// ---------------------------------------------------------------------------
/** Inclusive severity thresholds: warn includes error; info adds info; debug adds debug. */
export type LogLevel = 'trace' | 'debug' | 'info' | 'warn' | 'error'

export interface LogEntry {
  id: string
  /** RFC3339 timestamp retaining microsecond precision. */
  at: string
  level?: LogLevel
  target: string
  message: string
  /** Structured infrastructure logs have no job attempt or stdout/stderr stream. */
  attempt: AttemptId | null
  stream: 'stdout' | 'stderr' | null
  truncated: boolean
}

export interface LogRequest {
  order: 'asc' | 'desc'
  limit: number
  /** Inclusive lower bound; retained across all continuation requests. */
  from?: string
}

export interface LogSource {
  attempt: AttemptId
  node: NodeId | null
  availability: 'available' | 'expired' | 'unreachable' | 'not_started'
  truncated: boolean
  earliestAvailableAt: Date | null
  /** Null unless expired, and then null when the node has no record of deleting any. */
  reclaimed: ReclaimCause | null
  reason: string | null
}

export type LogChunk = { unsupported: true } | LogPage

export interface LogPage {
  unsupported?: false
  resumeCursor: string | null
  /** Always chronological; cursor direction is selected by the request. */
  entries: LogEntry[]
  nextCursor: string | null
  sources: LogSource[]
  live: boolean
}

// ---------------------------------------------------------------------------
// Session (ADRs 0022/0023)
// ---------------------------------------------------------------------------

/**
 * The resolved identity behind the current credential, flattened for
 * display and for the one authorization question the UI asks
 * (`canConfigureEntities`). The server's richer answer — matching bindings
 * with their subtree scopes, the groups claim, the auth mechanism — is
 * summarized by `real-client.ts`; widen this type when a UI actually needs
 * more of it.
 */
export interface Session {
  /** The OIDC `sub`, `cert:<CN>`, or `anonymous`. Opaque. */
  subject: string
  /** Presentation only: the `name` claim, else email, else the subject. */
  name: string
  email: string | null
  /** Roles held through matching role bindings, at any scope. */
  roles: string[]
  /**
   * Unscoped admin held outside the bindings list and not removable through
   * it: an operator certificate, or an open (unauthenticated) deployment.
   */
  implicitAdmin: boolean
}
