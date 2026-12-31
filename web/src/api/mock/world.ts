/**
 * MockWorld — one deterministic, seeded simulation of a Coppice cluster.
 *
 * It holds rich internal records (jobs, attempts, allocations, nodes, a quota
 * tree, coordinators) and projects them into the read-only view types in
 * `../types.ts`. The client (`mock-client.ts`) owns a singleton and advances
 * it lazily via `advanceTo(nowUs)`; nothing here reads the wall clock, so
 * construction is fully reproducible from `{ seed, nowUs }`.
 *
 * Coherence invariants (asserted by world.test.ts) are maintained at
 * construction and preserved by every `tick`:
 *  - every attempt/allocation references an existing job and node
 *  - funded ≤ requested per dimension
 *  - Σ funded over non-Released allocations on a node ≤ node capacity
 *  - a Running job has one current attempt Running + an Active allocation
 *  - Queued jobs hold no allocation; terminal jobs have an outcome + time
 *  - admission picks the highest effective-score queued job (mock tickAdmissions)
 */

import type {
  AccrualView,
  AllocationState,
  AllocationView,
  AttemptOutcome,
  AttemptOutcomeKind,
  AttemptState,
  AttemptView,
  ClusterOverview,
  CoordinatorId,
  CoordinatorMember,
  CoordinatorStatus,
  CostReport,
  GetJobUsageResponse,
  JobDetail,
  JobFilter,
  JobList,
  JobMetadata,
  JobPreemption,
  NoticeSignal,
  PreemptReason,
  JobPhase,
  JobState,
  JobStateKind,
  JobSummary,
  ListJobsRequest,
  LogPage,
  LogRequest,
  LogEntry,
  LogLevel,
  HostFacts,
  NodeDetail,
  NodeHealth,
  NodeDrain,
  NodeSummary,
  NodeUtilization,
  OutcomeClass,
  ConfigureQuotaEntityInput,
  QueuePositionExplainer,
  QueueStats,
  QuotaEntityDetail,
  QuotaEntityNode,
  QuotaEntityOrigin,
  QuotaEntityStats,
  QuotaEntityView,
  Resources,
  TimelineEvent,
  TimelineEventBody,
  UsageAvailability,
  UsagePoint,
  UsageSourceRecord,
  UtilizationSample,
  TrueUp,
} from '../types'
import { derivePhase, isTerminalJobState, jobAttemptId, JOB_PHASES } from '../types'
import { validateMetadataKey, validateMetadataMap } from '../../lib/job-metadata'
import { entitySegmentError, isQuotaEntityId } from '../../lib/quota-entity'
import {
  GIB,
  hashSeed,
  mintCommand,
  mintEnv,
  mintImage,
  ORG_NAME,
  Rng,
  TEAMS,
  TIB,
} from './generate'

type MockLogLine = Pick<LogEntry, 'level' | 'target' | 'message'> & {
  t: Date
  stream?: 'stdout' | 'stderr'
  attempt?: string | null
}

// ---------------------------------------------------------------------------
// Constants: time, policy, cost weights
// ---------------------------------------------------------------------------

const SECOND_US = 1_000_000
const MINUTE_US = 60 * SECOND_US
const HOUR_US = 60 * MINUTE_US

const TICK_US = SECOND_US
/** Cap on ticks processed in one advanceTo, so a long-idle tab can't hang. */
const MAX_TICKS_PER_ADVANCE = 4000

/** The mock world's Raft log starts here (its history predates the session). */
const RAFT_LOG_ORIGIN_INDEX = 42_000
/** Entries past the log origin before the first snapshot is taken (~1 min of ticks). */
const FIRST_SNAPSHOT_ENTRIES = 150

// The simulation clock is microseconds throughout — it is a pinned pseudo-clock
// (`advanceTo(nowUs)`), never a wall clock, and integer µs keeps every tick
// reproducible. The *view* types are `Date`/seconds (see ../types.ts), so these
// two convert at the projection boundary and nowhere else.

/** Simulation µs → the `Date` a view type carries. */
const at = (us: number): Date => new Date(us / 1000)

/** The deadline-drain fields of a regular (horizon-only) drain. */
const REGULAR_DRAIN = {
  deadline: null,
  noticeAt: null,
  emptyBy: null,
  maxNoticeShortfallSeconds: null,
} as const

/** A simulation µs span → the whole seconds a view type carries. */
const secondsOf = (us: number): number => Math.trunc(us / SECOND_US)

/**
 * Priority class → scheduling multiplier m(j) (ADR 0021). Class -1 is a
 * backfill class (ADR 0047): half the default multiplier, and it never ages.
 */
const PRIORITY_MULTIPLIER: Record<number, number> = { [-1]: 0.5, 0: 1, 1: 2, 2: 4 }
/** Default age weight `w_age`, for every class without an override. */
const W_AGE = 0.5
/** Per-class age weights (ADR 0047's `[scheduler.age_weights]`). */
const AGE_WEIGHTS: Record<number, number> = { [-1]: 0 }
const AGE_HORIZON_US = 24 * HOUR_US
/** Ceiling on each penalty factor and on the product (ADR 0047's `MAX_PENALTY`). */
const MAX_PENALTY = 1e6
/**
 * Charge policy (ADR 0029/0046), mirroring `coppice_state::PolicyConfig` defaults:
 * - a bounded job's upfront charge covers its `max_runtime`; a job with no
 *   bound is charged in intervals (`unbounded_charge_interval_s: 1800` = 30
 *   min), one up front at placement and one more each time its runtime reaches
 *   the end of what it has paid for;
 * - unbounded jobs price at an elevated multiplier to encourage real bounds;
 * - a true-up refunds this fraction of the unused charge for bounded jobs
 *   (unbounded / platform outcomes refund in full).
 */
const UNBOUNDED_CHARGE_INTERVAL_US = 30 * MINUTE_US
const UNBOUNDED_RUNTIME_MULTIPLIER = 2
/** Discount for an effectively preemptible job (ADR 0044 default policy). */
const PREEMPTIBLE_MULTIPLIER = 0.75
const REFUND_FRACTION = 0.75

/**
 * Cost weights, configured the way an operator reasons about them: as
 * reciprocals — "how much of a resource one CU buys per hour" — anchored on
 * CPU and scaled off a typical 8 GiB/core node shape (so a node's cores and
 * its memory cost the same). Chosen so a 4-core / 16 GiB job still costs ~3
 * CU/hour, and so each dimension reciprocates to a clean whole number the cost
 * breakdown can surface (2 core-hours, 16 GiB-hours, 128 TiB-hours per CU).
 * rate = cpuMillis*W_CPU + (mem/GiB)*W_MEM + (disk/TiB)*W_DISK  (µCU/second).
 */
const cuPerHourToUcuPerSecond = (cuPerHour: number): number => (cuPerHour * 1_000_000) / 3600
/** 2 core-hours per CU → 0.5 CU/hour/core, per millicore-second. */
const W_CPU = cuPerHourToUcuPerSecond(1 / 2) / 1000
/** 16 GiB-hours per CU, per GiB-second. */
const W_MEM = cuPerHourToUcuPerSecond(1 / 16)
/** 128 TiB-hours per CU (disk priced far cheaper), per TiB-second. */
const W_DISK = cuPerHourToUcuPerSecond(1 / 128)

// Kept low so admission is visibly gated: with a big accrual pool the queue
// would drain into Preparing the moment jobs arrive (mirrors policy
// `accrual_limit`, ADR 0014).
const ACCRUAL_LIMIT_PER_NODE = 2

/** Per-node utilization history ring: 30s buckets covering ~1h. */
const UTIL_BUCKET_US = 30 * SECOND_US
const UTIL_BUCKETS = 120
const USAGE_RING = 120
const QUEUE_BUCKET_US = 30 * SECOND_US
const QUEUE_HISTORY_BUCKETS = 60
const EVENTS_RING = 200

// ---------------------------------------------------------------------------
// ListJobs filter/pagination (ListJobs v1 wire contract)
// ---------------------------------------------------------------------------

/** Max nesting depth of a `JobFilter` AST (root = depth 1). */
const FILTER_MAX_DEPTH = 8
/** Max total nodes (combinators + leaves) in a `JobFilter` AST. */
const FILTER_MAX_NODES = 64
/** Default page size when the request omits `limit`. */
const LIST_JOBS_DEFAULT_LIMIT = 100
/** Opaque keyset cursor prefix; the token is `v1:<job-id>`. */
const CURSOR_PREFIX = 'v1:'
/**
 * Canonical typed job id (`job-<uuid>`, ADR 0024) — the only form the system
 * ever mints, and what the Rust endpoint's `JobId` parser accepts. Matching
 * it here keeps mock validation aligned with production: `job-garbage` must
 * be rejected in both.
 */
const JOB_ID_RE = /^job-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

// ---------------------------------------------------------------------------
// Quota tree: decay, history, users
// ---------------------------------------------------------------------------

/** Usage decays exponentially with a 24h half-life (policy default). */
const QUOTA_HALF_LIFE_US = 24 * HOUR_US
/** Per-tick decay multiplier (applied once per 1s tick to every entity). */
const QUOTA_DECAY_PER_TICK = 0.5 ** (TICK_US / QUOTA_HALF_LIFE_US)
/** Usage-history ring shares the node util cadence: 30s buckets over ~1h. */
const QUOTA_BUCKET_US = UTIL_BUCKET_US
const QUOTA_HISTORY_BUCKETS = UTIL_BUCKETS
/** Trailing window for `chargedUcu24h` and the charge log. */
const CHARGE_WINDOW_US = 24 * HOUR_US
/** Ancestor-walk / tree-depth cap, matching `charge_ancestors` in the Rust. */
const MAX_QUOTA_DEPTH = 32
/** 1 CU = 1e6 µCU (see buildQuotaTree quota seeds). */
const CU_UCU = 1_000_000

/** Reserved root the coordinator auto-populates from OIDC principals. */
const USERS_ROOT_NAME = 'users'
const USERS_ROOT_QUOTA_UCU = 2_000 * CU_UCU
const USER_DEFAULT_QUOTA_UCU = 50 * CU_UCU
/** Hard cap on auto-minted identities (seeded + live). */
const MAX_USERS = 15
/** Deterministic pool of OIDC `sub` claims for the auto-populated user tree. */
const USER_SUBS = [
  'alice.chen@acme.dev',
  'bo.svensson@acme.dev',
  'carlos.mendez@acme.dev',
  'dmitry.volkov@acme.dev',
  'emma.johansson@acme.dev',
  'fatima.al-rashid@acme.dev',
  'grace.kim@acme.dev',
  'hiro.tanaka@acme.dev',
  'ingrid.larsen@acme.dev',
  'julia.rossi@acme.dev',
  'kwame.osei@acme.dev',
  'liang.wei@acme.dev',
  'maria.silva@acme.dev',
  'noah.goldberg@acme.dev',
  'olga.petrova@acme.dev',
] as const

// ---------------------------------------------------------------------------
// Resource helpers
// ---------------------------------------------------------------------------

function res(cpuMillis: number, memoryBytes: number, diskBytes: number): Resources {
  return { cpuMillis, memoryBytes, diskBytes }
}

function zeroRes(): Resources {
  return res(0, 0, 0)
}

function addRes(a: Resources, b: Resources): Resources {
  return res(a.cpuMillis + b.cpuMillis, a.memoryBytes + b.memoryBytes, a.diskBytes + b.diskBytes)
}

function subRes(a: Resources, b: Resources): Resources {
  return res(a.cpuMillis - b.cpuMillis, a.memoryBytes - b.memoryBytes, a.diskBytes - b.diskBytes)
}

function scaleRes(a: Resources, f: number): Resources {
  return res(
    Math.round(a.cpuMillis * f),
    Math.round(a.memoryBytes * f),
    Math.round(a.diskBytes * f),
  )
}

function fitsRes(need: Resources, free: Resources): boolean {
  return (
    need.cpuMillis <= free.cpuMillis &&
    need.memoryBytes <= free.memoryBytes &&
    need.diskBytes <= free.diskBytes
  )
}

function minFraction(part: Resources, whole: Resources): number {
  const f = (a: number, b: number) => (b > 0 ? a / b : 1)
  return Math.min(
    f(part.cpuMillis, whole.cpuMillis),
    f(part.memoryBytes, whole.memoryBytes),
    f(part.diskBytes, whole.diskBytes),
  )
}

/** Per-dimension cost rate (µCU/second), the weighted terms of `computeRate`. */
function rateTerms(r: Resources): { cpu: number; memory: number; disk: number } {
  return {
    cpu: r.cpuMillis * W_CPU,
    memory: (r.memoryBytes / GIB) * W_MEM,
    disk: (r.diskBytes / TIB) * W_DISK,
  }
}

function computeRate(r: Resources): number {
  const t = rateTerms(r)
  return Math.round(t.cpu + t.memory + t.disk)
}

// ---------------------------------------------------------------------------
// Internal records (richer than the view types; never handed out directly)
// ---------------------------------------------------------------------------

interface QEntity {
  id: string
  /** One path segment (ADR 0045); the path is derived, never stored. */
  name: string
  parent: string | null
  quotaUcu: number
  /** Decayed usage as of `nowUs`; a float internally (rounded at the edge). */
  usageUcu: number
  depth: number
  origin: QuotaEntityOrigin
  /** OIDC `sub` for auto-minted `sso` entities; null otherwise. */
  principal: string | null
  createdAtUs: number
  updatedAtUs: number
  /** The entity's own preemption switch (ADR 0044 §1); false switches off its subtree. */
  preemptible: boolean
  /**
   * Stored decayed-usage ring (oldest first), appended every QUOTA_BUCKET_US
   * and seeded at construction — a stable recording, never regenerated.
   */
  usageHistory: Array<{ tUs: number; usageUcu: number }>
  /** Charge log (full cost charged to this entity), pruned to trailing 24h. */
  charges: Array<{ tUs: number; amountUcu: number }>
}

interface MNode {
  id: string
  capacity: Resources
  labels: Record<string, string>
  /** Operator drain record (ADR 0044 §5); null when none. */
  drain: NodeDrain | null
  /** The agent's own shutdown announcement. */
  agentDraining: boolean
  /** Spot capacity (ADR 0044 §4): hosts only effectively preemptible attempts. */
  preemptibleOnly: boolean
  /** Provider interruption deadline (ADR 0044 §5); an interrupted node takes no new work. */
  interruptionDeadlineUs: number | null
  health: NodeHealth
  epoch: number
  lastHeartbeatUs: number | null
  /**
   * Whether this node has a usage sampler at all. `false` models a node with
   * no sampler wired up (never reports `used`) — the mock's counterpart to
   * the real coordinator's "not measured" case. Most nodes report.
   */
  reportsUsage: boolean
  /**
   * Stored utilization ring (oldest first), appended every UTIL_BUCKET_US
   * tick and seeded at construction — history must be a stable recording,
   * never regenerated per request.
   */
  utilHistory: UtilizationSample[]
  /** Static host description, as an agent would have reported it. */
  host: HostFacts
  /**
   * What detection read before the operator's `[capacity]` overrides. Equal to
   * `capacity` on most nodes; a couple of simulated nodes are overridden so
   * the detail view's advertised-vs-detected split has something to show.
   */
  detectedCapacity: Resources
}

interface MAlloc {
  id: string
  job: string
  attempt: string
  node: string
  requested: Resources
  funded: Resources
  state: AllocationState
  seq: number
}

/**
 * One instantaneous internal usage reading (the simulation's own format —
 * NOT the wire `UsagePoint` shape, which is cumulative counters).
 * `buildJobUsage` converts a ring of these into `UsagePoint`s at the API
 * boundary, integrating `cpuMillis` over time into a cumulative CPU-time
 * total the same way a real cgroup counter would report it.
 */
interface MockUsageSample {
  t: Date
  cpuMillis: number
  memoryBytes: number
  diskBytes: number
}

interface MAttempt {
  id: string
  job: string
  node: string
  allocation: string
  state: AttemptState
  outcome: AttemptOutcome | null
  startedAtUs: number | null
  endedAtUs: number | null
  rateUcuPerSecond: number
  /** Gross charge; what it settled to follows from `trueUp` once the attempt ends. */
  chargedUcu: number
  trueUp: TrueUp | null
  /** Effective preemptibility recorded at placement (ADR 0044 §1). */
  preemptible: boolean
  /** Termination record (ADR 0044 §3); a Running attempt with one is shown as Preempting. */
  preemption: MPreemption | null
  /** Usage samples recorded while this attempt ran (bounded ring). */
  usage: MockUsageSample[]
}

/** `AttemptPreemption` in simulation µs (acknowledged fields null until notified). */
interface MPreemption {
  reason: PreemptReason
  forJob: string | null
  requestedAtUs: number
  notifiedAtUs: number | null
  deadlineUs: number | null
  noticeShortfallSeconds: number | null
}

interface JobSpecInternal {
  image: string
  entrypoint: string[] | null
  command: string[]
  env: Record<string, string>
  requests: Resources
  priority: number
  maxRuntimeUs: number | null
  quotaEntity: string
  retry: { maxRetries: number; retryUserErrors: boolean }
  preemption: JobPreemption
}

interface MJob {
  id: string
  spec: JobSpecInternal
  /** The current attempt id, when there is one, lives inside `Attempting` (ADR 0030). */
  state: JobState
  submittedAtUs: number
  terminalAtUs: number | null
  retriesUsed: number
  abortRequested: { reason: string | null; requestedAtUs: number } | null
  attempts: string[]
  projectedStartUs: number | null
  /** Simulation clock at last state promotion (drives Submitted→Queued flow). */
  lastTransitionUs: number
  /** User-owned annotations (ADR 0042); mutable, so it lives on the job record, not the spec. */
  metadata: JobMetadata
}

interface MCoordinator {
  /**
   * Minted allocate-once Raft identity (random 64-bit, like the real
   * backend), carried as a decimal string exactly as the wire does — ids
   * above 2^53 would lose precision as JS numbers.
   */
  id: CoordinatorId
  addr: string
  role: 'Leader' | 'Follower' | 'Learner'
  voter: boolean
  lagEntries: number
  host: { cpuFraction: number; memoryFraction: number; diskFraction: number }
  lastSeenUs: number
}

/** One recorded point of the cluster-wide capacity history ring. */
interface CapacityBucket {
  tUs: number
  capacity: Resources
  allocated: Resources
  used: Resources | null
  reportingNodes: number
  totalNodes: number
}

interface QueueBucket {
  tUs: number
  depth: number
  drainedPerMinute: number
  arrivedPerMinute: number
}

// ---------------------------------------------------------------------------
// Job shape pool
// ---------------------------------------------------------------------------

interface Shape {
  cpuMillis: number
  memGiB: number
  diskGiB: number
}

// Weighted mean ≈ 7 cores/job: sized against the ~520-core fleet so the
// steady-state running set (~75–85 jobs, see tickArrivals/tickRunningJobs
// rates) saturates CPU and queueing/accrual behavior stays observable.
const SHAPES: ReadonlyArray<readonly [Shape, number]> = [
  [{ cpuMillis: 1000, memGiB: 4, diskGiB: 20 }, 3],
  [{ cpuMillis: 2000, memGiB: 8, diskGiB: 40 }, 3],
  [{ cpuMillis: 4000, memGiB: 16, diskGiB: 100 }, 4],
  [{ cpuMillis: 8000, memGiB: 32, diskGiB: 200 }, 3],
  [{ cpuMillis: 16000, memGiB: 64, diskGiB: 400 }, 2],
  [{ cpuMillis: 4000, memGiB: 64, diskGiB: 100 }, 1],
  [{ cpuMillis: 32000, memGiB: 128, diskGiB: 800 }, 1],
]

function shapeToResources(s: Shape): Resources {
  return res(s.cpuMillis, s.memGiB * GIB, s.diskGiB * GIB)
}

/** Failure outcomes for Failed jobs: [kind, class, weight]. */
const FAILURE_POOL: ReadonlyArray<readonly [AttemptOutcomeKind, OutcomeClass, number]> = [
  ['MemoryLimitExceeded', 'UserError', 3],
  ['Exited', 'UserError', 3],
  ['RuntimeLimitExceeded', 'UserError', 2],
  ['DiskLimitExceeded', 'UserError', 1],
  ['PullFailed', 'Platform', 1],
  ['StartFailed', 'Platform', 1],
  ['NodeLost', 'Platform', 1],
]

/** Platform-class transient outcomes used for earlier (retried) attempts. */
const PLATFORM_POOL: ReadonlyArray<readonly [AttemptOutcomeKind, number]> = [
  ['NodeLost', 2],
  ['PullFailed', 2],
  ['StartFailed', 1],
  ['AgentError', 1],
]

// ---------------------------------------------------------------------------
// MockWorld
// ---------------------------------------------------------------------------

const DEFAULT_SEED = 0x00c0ff1c

export class MockWorld {
  private rng: Rng
  private nowUs: number
  private lastTickUs: number

  private entities = new Map<string, QEntity>()
  /** Childless entities — the leaf set (maintained across creates). */
  private leafIds: string[] = []
  /**
   * The pool jobs are actually submitted under, weighted so the org tree
   * keeps most traffic. Seeded at construction and extended by auto-minted
   * SSO identities; admin-configured entities do NOT auto-receive traffic.
   */
  private jobLeaves: Array<readonly [string, number]> = []
  private usersRootId = ''
  private usedSubs = new Set<string>()
  private lastQuotaBucketUs = 0
  private nodes = new Map<string, MNode>()
  private jobs = new Map<string, MJob>()
  private attempts = new Map<string, MAttempt>()
  private allocs = new Map<string, MAlloc>()
  private coordinators: MCoordinator[] = []

  private events: TimelineEvent[] = []
  private jobEvents = new Map<string, TimelineEvent[]>()
  /**
   * Stand-in for the Raft log index that stamps every real event's
   * identity (ADR 0032). The mock emits one event per "command", so
   * ordinals are always 0.
   */
  private nextEventIndex = 1
  private queueHistory: QueueBucket[] = []
  private capacityHistory: CapacityBucket[] = []

  private seqCounter = 0
  private lastBucketUs = 0
  private lastUtilBucketUs = 0
  private arrivalsThisBucket = 0
  private drainsThisBucket = 0

  private clusterId = 'coppice-prod-1'
  private raftIndex = 0
  private stateVersion = 0
  /** Log index the last snapshot covers, or null while none has been taken. */
  private lastSnapshotIndex: number | null = null
  private snapshotTakenAtUs = 0

  private readonly logEpochUs: number

  constructor(nowUs: number, seed: number = DEFAULT_SEED) {
    this.rng = new Rng(seed)
    this.nowUs = nowUs
    this.logEpochUs = nowUs
    this.lastTickUs = nowUs
    this.raftIndex = RAFT_LOG_ORIGIN_INDEX
    this.stateVersion = 61000
    this.build()
  }

  // ---- construction --------------------------------------------------------

  private build(): void {
    this.buildQuotaTree()
    this.buildNodes()
    this.buildCoordinators()
    this.buildJobs()
    this.seedPreemptions()
    this.seedQueueHistory()
    this.seedCapacityHistory()
    this.seedUtilHistories()
    this.seedQuotaHistories()
  }

  /**
   * Backfill each node's utilization ring so charts are full on first load.
   * Walk backward from the node's REAL current allocation, occasionally
   * stepping by a job-sized chunk (placements/releases), with `used`
   * wobbling smoothly beneath `allocated` — so the allocated line is
   * piecewise-constant over time instead of flat, and the most recent
   * sample agrees with live state. A node with no sampler
   * (`reportsUsage: false`) gets `used: null` throughout; reporting nodes
   * occasionally get a null point too, modeling a sample that aged out —
   * both exercise the chart's gap rendering (`connectNulls={false}`).
   */
  private seedUtilHistories(): void {
    for (const node of this.nodes.values()) {
      const rng = new Rng(hashSeed(node.id + 'util-seed'))
      let alloc = this.nodeAllocated(node.id)
      let factor = rng.range(0.55, 0.8)
      const backward: UtilizationSample[] = []
      for (let i = 0; i < UTIL_BUCKETS; i += 1) {
        const tUs = this.nowUs - i * UTIL_BUCKET_US
        factor = Math.min(0.9, Math.max(0.4, factor + rng.range(-0.04, 0.04)))
        const used =
          node.reportsUsage && !rng.bool(0.03)
            ? res(
                Math.round(alloc.cpuMillis * factor),
                Math.round(alloc.memoryBytes * Math.min(1, factor + 0.1)),
                Math.round(alloc.diskBytes * Math.min(1, factor + 0.15)),
              )
            : null
        backward.push({ t: at(tUs), used, allocated: { ...alloc } })
        if (rng.bool(0.12)) {
          // A placement or release happened at this point (walking backward).
          const sign = rng.bool() ? 1 : -1
          const chunk = res(
            rng.int(1, 8) * 1000,
            rng.int(4, 32) * GIB,
            Math.round(rng.range(0.05, 0.5) * TIB),
          )
          const step = (a: number, c: number, cap: number) =>
            Math.min(cap, Math.max(0, a + sign * c))
          alloc = res(
            step(alloc.cpuMillis, chunk.cpuMillis, node.capacity.cpuMillis),
            step(alloc.memoryBytes, chunk.memoryBytes, node.capacity.memoryBytes),
            step(alloc.diskBytes, chunk.diskBytes, node.capacity.diskBytes),
          )
        }
      }
      node.utilHistory = backward.reverse()
    }
    this.lastUtilBucketUs = this.nowUs
  }

  /**
   * Backfill each entity's decayed-usage ring and a few synthetic charge-log
   * entries so the trailing-24h charge total isn't zero at boot. The ring
   * wobbles around the current usage (reverse-decay drift) so sparklines are
   * full and the newest sample agrees with live `usageUcu`.
   */
  private seedQuotaHistories(): void {
    // Reverse of one bucket's decay: older samples were marginally higher.
    const reverseStep = 2 ** (QUOTA_BUCKET_US / QUOTA_HALF_LIFE_US)
    for (const ent of this.entities.values()) {
      const rng = new Rng(hashSeed(ent.id + 'quota-seed'))
      const backward: Array<{ tUs: number; usageUcu: number }> = []
      let val = ent.usageUcu
      for (let i = 0; i < QUOTA_HISTORY_BUCKETS; i += 1) {
        const tUs = this.nowUs - i * QUOTA_BUCKET_US
        backward.push({ tUs, usageUcu: Math.max(0, Math.round(val)) })
        val = val * reverseStep * (1 + rng.range(-0.03, 0.03))
      }
      ent.usageHistory = backward.reverse()

      // A handful of synthetic charges spread across the trailing 24h,
      // summing to roughly a quarter of current usage.
      if (ent.usageUcu > 0) {
        const n = rng.int(3, 6)
        for (let i = 0; i < n; i += 1) {
          const tUs = this.nowUs - Math.round(rng.range(0, CHARGE_WINDOW_US))
          const amountUcu = Math.round((ent.usageUcu / n) * rng.range(0.1, 0.4))
          ent.charges.push({ tUs, amountUcu })
        }
        ent.charges.sort((a, b) => a.tUs - b.tUs)
      }
    }
    this.lastQuotaBucketUs = this.nowUs
  }

  /** Allocate a bare QEntity record with the shared defaults filled in. */
  private newEntity(fields: {
    name: string
    parent: string | null
    quotaUcu: number
    usageUcu: number
    depth: number
    origin: QuotaEntityOrigin
    principal?: string | null
    id?: string
  }): QEntity {
    const ent: QEntity = {
      id: fields.id ?? this.rng.mintId('quota'),
      name: fields.name,
      parent: fields.parent,
      quotaUcu: fields.quotaUcu,
      usageUcu: fields.usageUcu,
      depth: fields.depth,
      origin: fields.origin,
      principal: fields.principal ?? null,
      createdAtUs: this.nowUs,
      updatedAtUs: this.nowUs,
      preemptible: true,
      usageHistory: [],
      charges: [],
    }
    this.entities.set(ent.id, ent)
    return ent
  }

  private buildQuotaTree(): void {
    const root = this.newEntity({
      name: ORG_NAME,
      parent: null,
      quotaUcu: 0,
      usageUcu: 0,
      depth: 0,
      origin: 'configured',
    })

    // Pre-pick which leaves are meaningfully over quota (2–3 of them).
    const leafSpecs: Array<{ division: string; team: string }> = []
    for (const division of Object.keys(TEAMS)) {
      for (const team of TEAMS[division] ?? []) leafSpecs.push({ division, team })
    }
    const overIdx = new Set(
      this.rng.shuffle(leafSpecs.map((_, i) => i)).slice(0, this.rng.int(2, 3)),
    )

    const divisionEntities = new Map<string, QEntity>()
    for (const division of Object.keys(TEAMS)) {
      const ent = this.newEntity({
        name: division,
        parent: root.id,
        quotaUcu: 0,
        usageUcu: 0,
        depth: 1,
        origin: 'configured',
      })
      divisionEntities.set(division, ent)
      // One division switches preemption off for its whole subtree, so the
      // mock has jobs that opted in yet were never effectively preemptible.
      if (division === Object.keys(TEAMS)[0]) ent.preemptible = false
    }

    leafSpecs.forEach((spec, i) => {
      const parent = divisionEntities.get(spec.division)
      if (!parent) return
      const quotaUcu = this.rng.int(300, 1500) * CU_UCU
      const overQuota = overIdx.has(i)
      const ratio = overQuota ? this.rng.range(1.3, 2.4) : this.rng.range(0.2, 0.9)
      const leaf = this.newEntity({
        name: spec.team,
        parent: parent.id,
        quotaUcu,
        usageUcu: Math.round(quotaUcu * ratio),
        depth: 2,
        origin: 'configured',
      })
      this.leafIds.push(leaf.id)
      // Org leaves carry the bulk of steady-state traffic.
      this.jobLeaves.push([leaf.id, 8])
    })

    // Roll usage/quota up: ancestor usage ≈ sum of descendants (ADR 0021 tree).
    for (const division of divisionEntities.values()) {
      const children = [...this.entities.values()].filter((e) => e.parent === division.id)
      division.quotaUcu = children.reduce((s, c) => s + c.quotaUcu, 0)
      division.usageUcu = children.reduce((s, c) => s + c.usageUcu, 0)
    }
    root.quotaUcu = [...divisionEntities.values()].reduce((s, c) => s + c.quotaUcu, 0)
    root.usageUcu = [...divisionEntities.values()].reduce((s, c) => s + c.usageUcu, 0)

    this.buildUsersTree()
  }

  /**
   * The reserved `users` root and its auto-populated SSO identities (ADR
   * 0022): the coordinator mints an entity per OIDC principal the first time
   * it sees one. Two users get admin-configured child sub-queues.
   */
  private buildUsersTree(): void {
    const usersRoot = this.newEntity({
      name: USERS_ROOT_NAME,
      parent: null,
      quotaUcu: USERS_ROOT_QUOTA_UCU,
      usageUcu: 0,
      depth: 0,
      origin: 'sso',
    })
    this.usersRootId = usersRoot.id

    const seeded = 7
    // Two of the seeded users get sub-queues (and thus are not leaves).
    const withSubqueues = new Set(this.rng.shuffle([0, 1, 2, 3, 4, 5, 6]).slice(0, 2))
    const overIdx = new Set(this.rng.shuffle([0, 1, 2, 3, 4, 5, 6]).slice(0, 2))

    for (let i = 0; i < seeded; i += 1) {
      const sub = USER_SUBS[i]!
      const quotaUcu = this.rng.int(30, 80) * CU_UCU
      const ratio = overIdx.has(i) ? this.rng.range(1.1, 1.8) : this.rng.range(0.1, 0.7)
      const user = this.mintUserEntity(sub, quotaUcu, Math.round(quotaUcu * ratio))

      if (withSubqueues.has(i)) {
        for (const leaf of ['batch', 'experiments']) {
          const subQuota = this.rng.int(10, 25) * CU_UCU
          const subRatio = this.rng.range(0.2, 1.1)
          const sq = this.newEntity({
            name: leaf,
            parent: user.id,
            quotaUcu: subQuota,
            usageUcu: Math.round(subQuota * subRatio),
            depth: 2,
            origin: 'configured',
          })
          this.leafIds.push(sq.id)
          this.jobLeaves.push([sq.id, 1])
        }
      } else {
        // A childless user is itself a leaf and receives modest traffic.
        this.leafIds.push(user.id)
        this.jobLeaves.push([user.id, 2])
      }
    }

    // Roll the seeded user usage up into the users root.
    usersRoot.usageUcu = [...this.entities.values()]
      .filter((e) => e.parent === usersRoot.id)
      .reduce((s, c) => s + c.usageUcu, 0)
  }

  /** Mint one SSO user entity under the users root and record its `sub`. */
  private mintUserEntity(sub: string, quotaUcu: number, usageUcu: number): QEntity {
    this.usedSubs.add(sub)
    return this.newEntity({
      name: userSegment(sub),
      parent: this.usersRootId,
      quotaUcu,
      usageUcu,
      depth: 1,
      origin: 'sso',
      principal: sub,
    })
  }

  private buildNodes(): void {
    const zones = ['a', 'b', 'c']
    const pools = ['general', 'highmem', 'compute'] as const
    const coreOptions = [8, 16, 32, 48, 64, 96]
    const count = 16
    for (let i = 0; i < count; i += 1) {
      const cores = this.rng.pick(coreOptions)
      const pool = this.rng.pick(pools)
      const memPerCore = pool === 'highmem' ? 12 : pool === 'compute' ? 2 : 4
      const memGiB = cores * memPerCore
      const diskTiB = this.rng.range(0.5, 8)
      // Operator drains: i=3 bounded by a horizon (admits backfill only), i=8
      // unbounded (live work with no enforced bound), i=14 complete (empty).
      // i=1 is a deadline drain with a notice shortfall. i=11 is the agent's own
      // shutdown announcement; i=14 has both.
      const drain: NodeDrain | null =
        i === 3
          ? {
              requestedAt: at(this.nowUs - 20 * MINUTE_US),
              horizon: at(this.nowUs + 2 * HOUR_US),
              complete: false,
              ...REGULAR_DRAIN,
              emptyBy: at(this.nowUs + 2 * HOUR_US),
            }
          : i === 8
            ? {
                requestedAt: at(this.nowUs - HOUR_US),
                horizon: null,
                complete: false,
                ...REGULAR_DRAIN,
              }
            : i === 14
              ? {
                  requestedAt: at(this.nowUs - 3 * HOUR_US),
                  horizon: null,
                  complete: true,
                  ...REGULAR_DRAIN,
                }
              : i === 1
                ? // Deadline drain (ADR 0044 §7): D in 30m, notices at D - 10m; a
                  // live attempt declared more notice than is left, hence a shortfall.
                  {
                    requestedAt: at(this.nowUs - 5 * MINUTE_US),
                    horizon: at(this.nowUs + 6 * HOUR_US),
                    complete: false,
                    deadline: at(this.nowUs + 30 * MINUTE_US),
                    noticeAt: at(this.nowUs + 20 * MINUTE_US),
                    emptyBy: at(this.nowUs + 30 * MINUTE_US),
                    maxNoticeShortfallSeconds: 180,
                  }
                : null
      const agentDraining = i === 11 || i === 14
      const lost = i === 7 // one node Lost (stale heartbeat)
      const noSampler = i === 10 // one node with no usage sampler wired up
      const spot = i === 5 || i === 12 // two spot-only nodes (preemptible work only)
      // Two nodes advertise less than they detect, the way an operator's
      // `[capacity]` override or a system reservation does on a real cluster —
      // the case the detail view's detected column exists to explain.
      const overridden = i === 2 || i === 9
      const detected = res(cores * 1000, memGiB * GIB, Math.round(diskTiB * TIB))
      const linux = i % 3 !== 0
      const node: MNode = {
        id: this.rng.mintId('node'),
        capacity: overridden
          ? res(Math.round(cores * 1000 * 0.75), memGiB * GIB, Math.round(diskTiB * TIB))
          : detected,
        detectedCapacity: detected,
        host: {
          os: linux ? 'linux' : 'macos',
          osVersion: linux ? 'Debian GNU/Linux 12 (bookworm)' : '15.5',
          kernelVersion: linux ? '6.1.0-21-amd64' : '24.5.0',
          arch: linux ? 'x86_64' : 'aarch64',
          cpuModel: linux ? 'AMD EPYC 7763 64-Core Processor' : 'Apple M2 Pro',
          // Hyperthreaded on x86; one thread per core on the Apple parts.
          physicalCores: linux ? cores / 2 : cores,
          logicalCores: cores,
          totalMemoryBytes: memGiB * GIB,
          totalDiskBytes: Math.round(diskTiB * TIB),
          agentVersion: '0.0.1',
        },
        labels: { zone: this.rng.pick(zones), pool },
        drain,
        agentDraining,
        preemptibleOnly: spot,
        interruptionDeadlineUs: null,
        health: lost ? 'Lost' : 'Healthy',
        epoch: lost ? this.rng.int(4, 9) : this.rng.int(1, 3),
        lastHeartbeatUs: lost
          ? this.nowUs - this.rng.range(18 * MINUTE_US, 22 * MINUTE_US)
          : this.nowUs - this.rng.range(SECOND_US, 15 * SECOND_US),
        reportsUsage: !noSampler,
        utilHistory: [],
      }
      this.nodes.set(node.id, node)
    }
  }

  private buildCoordinators(): void {
    // Raft identities are minted random 64-bit integers (ADR 0025); like the
    // real wire, they are decimal strings (kept 16 digits so the value below
    // is still representative). Addresses come from member config and are
    // independent of the minted identity.
    for (let i = 1; i <= 3; i += 1) {
      const id = String(Math.floor(this.rng.range(1e15, 8.9e15)))
      this.coordinators.push({
        id,
        addr: `coord-${i}.internal:7071`,
        role: i === 1 ? 'Leader' : 'Follower',
        voter: true,
        lagEntries: i === 1 ? 0 : this.rng.int(0, 2),
        host: {
          cpuFraction: this.rng.range(0.1, 0.6),
          memoryFraction: this.rng.range(0.2, 0.7),
          diskFraction: this.rng.range(0.05, 0.4),
        },
        lastSeenUs: this.nowUs - this.rng.range(SECOND_US, 4 * SECOND_US),
      })
    }
    // A young cluster has taken no snapshot yet; the first one appears once
    // enough entries have accrued since the log origin (see tickCoordinators).
  }

  /**
   * Placeable nodes = healthy and not interrupted (an interrupted agent
   * drains and admits nothing, ADR 0044 §5). The mock is looser than the
   * server for the other drain facts: a drained or agent-draining node is
   * still placed on, which keeps the seeded job mix stable.
   */
  private placeableNodes(): MNode[] {
    return [...this.nodes.values()].filter(
      (n) => n.health === 'Healthy' && n.interruptionDeadlineUs === null,
    )
  }

  private nodeFreeCapacity(): Map<string, Resources> {
    const free = new Map<string, Resources>()
    for (const node of this.nodes.values()) free.set(node.id, { ...node.capacity })
    for (const alloc of this.allocs.values()) {
      if (alloc.state === 'Released') continue
      const cur = free.get(alloc.node)
      if (cur) free.set(alloc.node, subRes(cur, alloc.funded))
    }
    return free
  }

  private makeSpec(): Omit<JobSpecInternal, 'preemption'> {
    const shape = this.rng.weighted(SHAPES)
    const priority = this.rng.weighted([
      [-1, 2],
      [0, 6],
      [1, 3],
      [2, 1],
    ] as const)
    const hasMaxRuntime = this.rng.bool(0.6)
    const command = mintCommand(this.rng)
    return {
      image: mintImage(this.rng),
      entrypoint: command.entrypoint,
      command: command.command,
      env: mintEnv(this.rng),
      requests: shapeToResources(shape),
      priority,
      maxRuntimeUs: hasMaxRuntime ? this.rng.int(1, 8) * HOUR_US : null,
      quotaEntity: this.rng.weighted(this.jobLeaves),
      retry: { maxRetries: this.rng.int(0, 3), retryUserErrors: this.rng.bool(0.3) },
    }
  }

  private buildJobs(): void {
    // Order matters: capacity-consuming states first so free capacity is real.
    // The running count starts the cluster near CPU saturation (~65 × ~7
    // cores against the ~520-core fleet) so the seeded queue doesn't
    // instantly drain into the free capacity of a half-idle cluster.
    this.buildRunningJobs(65)
    this.buildFinalizingJobs(4)
    this.buildPreparingJobs(16)
    this.buildQueuedJobs(25)
    this.buildPipelineJobs({ kind: 'Accepted' }, 4)
    this.buildPipelineJobs({ kind: 'Submitted' }, 3)
    this.buildTerminalJobs(150)
  }

  private newJob(state: JobState, submittedAtUs: number): MJob {
    const id = this.rng.mintId('job')
    const job: MJob = {
      id,
      spec: { ...this.makeSpec(), preemption: this.makePreemption(id) },
      state,
      submittedAtUs,
      terminalAtUs: null,
      retriesUsed: 0,
      abortRequested: null,
      attempts: [],
      projectedStartUs: null,
      lastTransitionUs: submittedAtUs,
      metadata: this.makeMetadata(id),
    }
    this.jobs.set(job.id, job)
    return job
  }

  /**
   * Draw a plausible metadata map (ADR 0042) for a newly minted job. Uses a
   * child `Rng` seeded from the job's own (already-deterministic) id rather
   * than drawing further from `this.rng` directly, so adding metadata never
   * perturbs the shared draw sequence every other generator depends on —
   * the whole world still stays byte-for-byte reproducible from a seed, and
   * unrelated generators are untouched by this addition. Roughly 40% of
   * jobs carry none at all; the rest mix a `name`, a `ticket` URL, a
   * `retry_of`/`pinned_node` reference to an already-minted job/node, a
   * plain-text `owner`, a `description` and, now and then, a pipeline's worth
   * of extra keys — enough shapes to exercise every rendering rule (whole
   * and embedded links, long and multi-line text, overflowing chips).
   */
  private makeMetadata(jobId: string): JobMetadata {
    const rng = new Rng(hashSeed(jobId + 'metadata'))
    if (!rng.bool(0.6)) return {}
    const metadata: JobMetadata = {}
    if (rng.bool(0.7)) {
      const prefix = rng.pick([
        'nightly-train',
        'etl-backfill',
        'eval-sweep',
        'batch-ingest',
        'sweep-agent',
      ])
      metadata.name = `${prefix}-${rng.int(1, 99)}`
    }
    if (rng.bool(0.35)) {
      metadata.ticket = `https://tickets.example.com/INC-${rng.int(1000, 9999)}`
    }
    if (rng.bool(0.2) && this.jobs.size > 0) {
      metadata.retry_of = rng.pick([...this.jobs.keys()])
    }
    if (rng.bool(0.2) && this.nodes.size > 0) {
      metadata.pinned_node = rng.pick([...this.nodes.keys()])
    }
    if (rng.bool(0.3)) {
      metadata.owner = rng.pick(['data-platform', 'ml-infra', 'search-relevance', 'billing'])
    }
    if (rng.bool(0.3)) {
      metadata.description = rng.pick([
        () => 'Nightly refresh of the ranking model on the last 30 days of clicks.',
        () =>
          `Checks the fix for the out-of-memory failure in ${rng.pick([...this.jobs.keys(), jobId])}. ` +
          'Background: https://wiki.example.com/runbooks/oom-triage.',
        () =>
          'Backfills the events table after the schema change.\n\n' +
          'Safe to abort: each partition is written once and skipped if present.\n' +
          'Partitions are taken newest first, so dashboards recover before the archive does.\n' +
          'Ask in #data-platform before you raise the priority.',
      ])()
    }
    if (rng.bool(0.15)) {
      metadata.dataset = 's3://example-datasets/clickstream/v7/region=eu-west-1/date=2026-01-02'
      metadata.experiment = `exp-${rng.int(100, 999)}`
      metadata['git.branch'] = rng.pick(['main', 'fix/oom-on-restore', 'feat/wider-context'])
      metadata['git.commit'] = `https://git.example.com/ml/pipelines/commit/${hashSeed(jobId)
        .toString(16)
        .padStart(8, '0')
        .repeat(5)}`
      metadata['pipeline.run'] = `run-${rng.int(1000, 9999)}`
      metadata['pipeline.stage'] = rng.pick(['extract', 'train', 'evaluate'])
      metadata.notes =
        'Loss diverged twice above a learning rate of 3e-4, so this run warms up over 2000 steps ' +
        'and clips gradients at 1.0. Compare the validation curve at step 40k before promoting it.'
    }
    return metadata
  }

  /**
   * A job's `[preemption]` declarations. Drawn from a per-job seed rather
   * than `this.rng`, so adding them never shifts the rest of the seeded world.
   */
  private makePreemption(jobId: string): JobPreemption {
    const rng = new Rng(hashSeed(jobId + 'preemption'))
    const preemptible = rng.bool(0.5)
    return {
      preemptible,
      noticeSeconds: preemptible ? rng.pick([30, 60, 60, 120, 300]) : 60,
      noticeSignal: rng.pick<NoticeSignal>(['SIGUSR1', 'SIGUSR1', 'SIGUSR1', 'SIGTERM', 'SIGHUP']),
    }
  }

  /** The entity and every ancestor have preemption switched on. */
  private entityChainPreemptible(entityId: string): boolean {
    for (
      let cur = this.entities.get(entityId);
      cur;
      cur = cur.parent ? this.entities.get(cur.parent) : undefined
    ) {
      if (!cur.preemptible) return false
    }
    return true
  }

  /** What an attempt placed now would record: the job opted in and no entity switched it off. */
  private effectivelyPreemptible(job: MJob): boolean {
    return job.spec.preemption.preemptible && this.entityChainPreemptible(job.spec.quotaEntity)
  }

  /** Nodes that may host the job: spot-only nodes take effectively preemptible work only. */
  private hostableNodes(job: MJob, nodes: MNode[]): MNode[] {
    const ok = this.effectivelyPreemptible(job)
    return nodes.filter((n) => ok || !n.preemptibleOnly)
  }

  private newAttempt(job: MJob, node: string, state: AttemptState): MAttempt {
    const rate = computeRate(job.spec.requests)
    const attempt: MAttempt = {
      id: this.rng.mintId('attempt'),
      job: job.id,
      node,
      allocation: '',
      state,
      outcome: null,
      startedAtUs: null,
      endedAtUs: null,
      rateUcuPerSecond: rate,
      chargedUcu: 0,
      trueUp: null,
      preemptible: this.effectivelyPreemptible(job),
      preemption: null,
      usage: [],
    }
    this.attempts.set(attempt.id, attempt)
    job.attempts.push(attempt.id)
    return attempt
  }

  private newAlloc(
    job: MJob,
    attempt: MAttempt,
    node: string,
    funded: Resources,
    state: AllocationState,
  ): MAlloc {
    this.seqCounter += 1
    const alloc: MAlloc = {
      id: this.rng.mintId('alloc'),
      job: job.id,
      attempt: attempt.id,
      node,
      requested: { ...job.spec.requests },
      funded,
      state,
      seq: this.seqCounter,
    }
    this.allocs.set(alloc.id, alloc)
    attempt.allocation = alloc.id
    return alloc
  }

  /** The attempt `job.state` points at, if any (ADR 0030: no separate link field). */
  private currentAttempt(job: MJob): MAttempt | undefined {
    const id = jobAttemptId(job.state)
    return id ? this.attempts.get(id) : undefined
  }

  /** The flat display phase for a job, joining `Attempting` with its attempt's state. */
  private jobPhase(job: MJob): JobPhase {
    return derivePhase(job.state, this.currentAttempt(job)?.state ?? null)
  }

  private buildRunningJobs(target: number): void {
    const free = this.nodeFreeCapacity()
    const allPlaceable = this.placeableNodes()
    let made = 0
    let attempts = 0
    while (made < target && attempts < target * 6) {
      attempts += 1
      const submittedAtUs = this.nowUs - this.rng.range(5 * MINUTE_US, 20 * HOUR_US)
      const job = this.newJob({ kind: 'Queued' }, submittedAtUs)
      const placeable = this.hostableNodes(job, allPlaceable)
      const nodeId = this.findFit(job.spec.requests, free, placeable)
      if (!nodeId) {
        this.jobs.delete(job.id)
        job.attempts = []
        continue
      }
      const runningForUs = this.rng.range(2 * MINUTE_US, 6 * HOUR_US)
      const startedAtUs = Math.max(submittedAtUs + 2 * SECOND_US, this.nowUs - runningForUs)
      // Optionally give this job a prior retried attempt (transient failure).
      this.maybeAddRetries(job, startedAtUs)
      const attempt = this.newAttempt(job, nodeId, 'Running')
      attempt.startedAtUs = startedAtUs
      attempt.chargedUcu = this.jobChargeModel(job).upfrontUcu
      const alloc = this.newAlloc(job, attempt, nodeId, { ...job.spec.requests }, 'Active')
      job.state = { kind: 'Attempting', attempt: attempt.id }
      const cur = free.get(nodeId)
      if (cur) free.set(nodeId, subRes(cur, alloc.funded))
      this.seedUsage(attempt, job.spec.requests, startedAtUs, this.nowUs)
      made += 1
    }
  }

  private buildFinalizingJobs(target: number): void {
    const free = this.nodeFreeCapacity()
    const allPlaceable = this.placeableNodes()
    let made = 0
    let tries = 0
    while (made < target && tries < target * 6) {
      tries += 1
      const submittedAtUs = this.nowUs - this.rng.range(20 * MINUTE_US, 8 * HOUR_US)
      const job = this.newJob({ kind: 'Queued' }, submittedAtUs)
      const placeable = this.hostableNodes(job, allPlaceable)
      const nodeId = this.findFit(job.spec.requests, free, placeable)
      if (!nodeId) {
        this.jobs.delete(job.id)
        continue
      }
      const runningForUs = this.rng.range(10 * MINUTE_US, 4 * HOUR_US)
      const startedAtUs = Math.max(submittedAtUs + 2 * SECOND_US, this.nowUs - runningForUs)
      const attempt = this.newAttempt(job, nodeId, 'Finalizing')
      attempt.startedAtUs = startedAtUs
      attempt.chargedUcu = this.jobChargeModel(job).upfrontUcu
      const alloc = this.newAlloc(job, attempt, nodeId, { ...job.spec.requests }, 'Active')
      job.state = { kind: 'Attempting', attempt: attempt.id }
      const cur = free.get(nodeId)
      if (cur) free.set(nodeId, subRes(cur, alloc.funded))
      this.seedUsage(attempt, job.spec.requests, startedAtUs, this.nowUs)
      made += 1
    }
  }

  private buildPreparingJobs(target: number): void {
    const free = this.nodeFreeCapacity()
    const allPlaceable = this.placeableNodes()
    for (let i = 0; i < target; i += 1) {
      const submittedAtUs = this.nowUs - this.rng.range(30 * SECOND_US, 15 * MINUTE_US)
      const job = this.newJob({ kind: 'Queued' }, submittedAtUs)
      const placeable = this.hostableNodes(job, allPlaceable)
      // A job with free capacity lands `Ready` (fully funded, not started);
      // one that must wait accrues against the node with the most headroom
      // (partial funding) — both are pre-start, but they are different waits.
      const nodeId = this.rng.bool(0.3)
        ? this.findFit(job.spec.requests, free, placeable)
        : this.pickAccrualNode(placeable, free)
      if (!nodeId) {
        // Fall back to Queued if nothing can host it (already set).
        continue
      }
      const ready = fitsRes(job.spec.requests, free.get(nodeId) ?? zeroRes())
      const attempt = this.newAttempt(job, nodeId, ready ? 'Ready' : 'Accruing')
      attempt.startedAtUs = null
      // Charged in full at placement, even while still accruing capacity.
      attempt.chargedUcu = this.jobChargeModel(job).upfrontUcu
      const funded = ready
        ? { ...job.spec.requests }
        : this.clampFunded(scaleRes(job.spec.requests, this.rng.range(0.2, 0.8)), free.get(nodeId))
      const alloc = this.newAlloc(job, attempt, nodeId, funded, ready ? 'Funded' : 'Accruing')
      job.state = { kind: 'Attempting', attempt: attempt.id }
      job.projectedStartUs = ready
        ? this.nowUs + this.rng.range(5 * SECOND_US, 2 * MINUTE_US)
        : this.rng.bool(0.75)
          ? this.nowUs + this.rng.range(1 * MINUTE_US, 25 * MINUTE_US)
          : null
      const cur = free.get(nodeId)
      if (cur) free.set(nodeId, subRes(cur, alloc.funded))
    }
  }

  private buildQueuedJobs(target: number): void {
    for (let i = 0; i < target; i += 1) {
      const submittedAtUs = this.nowUs - this.rng.range(10 * SECOND_US, 40 * MINUTE_US)
      this.newJob({ kind: 'Queued' }, submittedAtUs)
    }
  }

  private buildPipelineJobs(state: JobState, target: number): void {
    for (let i = 0; i < target; i += 1) {
      const submittedAtUs = this.nowUs - this.rng.range(1 * SECOND_US, 20 * SECOND_US)
      this.newJob(state, submittedAtUs)
    }
  }

  private buildTerminalJobs(target: number): void {
    for (let i = 0; i < target; i += 1) {
      // Spread submissions across the last ~72h of history.
      const submittedAtUs = this.nowUs - this.rng.range(30 * MINUTE_US, 72 * HOUR_US)
      const outcomeRoll = this.rng.float()
      let state: JobState
      if (outcomeRoll < 0.1) state = { kind: 'Failed' }
      else if (outcomeRoll < 0.14) state = { kind: 'Aborted' }
      else state = { kind: 'Succeeded' }
      const job = this.newJob(state, submittedAtUs)

      // Aborted jobs split across the three abort stories so each is
      // inspectable in the UI: aborted while queued (never had an attempt),
      // aborted while accruing (an attempt that ended without starting), and
      // aborted after start (a ran-then-stopped attempt).
      // Index-round-robin, not random: the seeded mix is small, so a random
      // split could leave one of the three stories empty for a given seed.
      const abortStory = state.kind === 'Aborted' ? i % 3 : 2
      if (abortStory === 0) {
        // Aborted while still queued: no attempt exists, so there is no
        // attempt outcome to show — the abort request and the terminal time
        // carry the whole story.
        const abortedAtUs = submittedAtUs + this.rng.range(5 * SECOND_US, 10 * MINUTE_US)
        job.terminalAtUs = abortedAtUs
        job.abortRequested = {
          reason: this.rng.pick(['user requested', 'superseded', 'cost cap', null]),
          requestedAtUs: abortedAtUs,
        }
        continue
      }

      const runForUs = this.rng.range(1 * MINUTE_US, 5 * HOUR_US)
      const startedAtUs = submittedAtUs + this.rng.range(2 * SECOND_US, 3 * MINUTE_US)
      const endedAtUs = Math.min(this.nowUs - MINUTE_US, startedAtUs + runForUs)
      job.terminalAtUs = endedAtUs

      if (abortStory !== 0) this.maybeAddRetries(job, startedAtUs)

      const node = this.rng.pick(this.hostableNodes(job, [...this.nodes.values()]))
      const attempt = this.newAttempt(job, node.id, 'Terminal')
      attempt.outcome = this.finalOutcome(state, job)
      if (abortStory === 1) {
        // Aborted while accruing: the attempt never started, so it ends
        // without a start stamp and with a zero net charge (the real apply
        // refunds an unstarted attempt's upfront charge in full).
        attempt.startedAtUs = null
        attempt.endedAtUs = endedAtUs
        attempt.outcome = { kind: 'Aborted', class: 'UserRequest' }
        job.abortRequested = {
          reason: this.rng.pick(['user requested', 'superseded', 'cost cap', null]),
          requestedAtUs: endedAtUs - this.rng.range(SECOND_US, 30 * SECOND_US),
        }
      } else {
        attempt.startedAtUs = startedAtUs
        attempt.endedAtUs = endedAtUs
        this.seedUsage(attempt, job.spec.requests, startedAtUs, endedAtUs)
        if (state.kind === 'Aborted') {
          job.abortRequested = {
            reason: this.rng.pick(['user requested', 'superseded', 'cost cap', null]),
            requestedAtUs: endedAtUs - this.rng.range(SECOND_US, 30 * SECOND_US),
          }
        }
      }
      this.settleAttempt(job, attempt)
      // Released allocation: recorded for history, excluded from capacity.
      this.newAlloc(job, attempt, node.id, { ...job.spec.requests }, 'Released')
    }
  }

  /**
   * Prepend earlier retried attempts (each with a transient Platform
   * outcome), never exceeding the job's retry budget — total attempts must
   * stay ≤ maxRetries + 1 or views like "attempts 2 of 1" turn nonsensical.
   */
  private maybeAddRetries(job: MJob, currentStartUs: number): void {
    if (job.spec.retry.maxRetries === 0 || !this.rng.bool(0.15)) return
    const retries = this.rng.int(1, job.spec.retry.maxRetries)
    const node = this.rng.pick(this.hostableNodes(job, [...this.nodes.values()]))
    // Each earlier attempt gets its own slice of the wait between submission
    // and the current start, so attempts neither overlap nor precede the job.
    const sliceUs = (currentStartUs - job.submittedAtUs) / (retries + 1)
    for (let r = 0; r < retries; r += 1) {
      const startedAtUs = job.submittedAtUs + (r + this.rng.range(0.3, 0.5)) * sliceUs
      const endedAtUs = startedAtUs + this.rng.range(0.2, 0.45) * sliceUs
      const attempt = this.newAttempt(job, node.id, 'Terminal')
      attempt.startedAtUs = startedAtUs
      attempt.endedAtUs = endedAtUs
      const kind = this.rng.weighted(PLATFORM_POOL)
      attempt.outcome = { kind, class: 'Platform' }
      this.settleAttempt(job, attempt)
      // Pull/start failures never ran a container, so they record no usage.
      if (kind !== 'PullFailed' && kind !== 'StartFailed') {
        this.seedUsage(attempt, job.spec.requests, startedAtUs, endedAtUs)
      }
      this.newAlloc(job, attempt, node.id, { ...job.spec.requests }, 'Released')
      job.retriesUsed += 1
    }
  }

  /**
   * Layers platform terminations (ADR 0044 §2–§3) over the built world. Draws
   * from its own seed so the rest of the world is unchanged.
   */
  private seedPreemptions(): void {
    const rng = new Rng(hashSeed('preemptions'))
    const running: Array<{ job: MJob; attempt: MAttempt }> = []
    for (const job of this.jobs.values()) {
      const attempt = this.currentAttempt(job)
      if (attempt?.state === 'Running' && attempt.preemptible) running.push({ job, attempt })
    }
    const taken = new Set<string>()

    // A provider interruption on one spot node: the agent noticed it 20 s
    // ago and every running attempt there is winding down against it.
    const spot = [...this.nodes.values()].filter((n) => n.preemptibleOnly && n.health === 'Healthy')
    const interrupted = spot.find((n) => running.some((r) => r.attempt.node === n.id)) ?? spot[0]
    if (interrupted) {
      const deadlineUs = this.nowUs + 2 * MINUTE_US
      interrupted.interruptionDeadlineUs = deadlineUs
      // The agent drains as it reports the interruption (ADR 0044 §5).
      interrupted.agentDraining = true
      const noticedUs = this.nowUs - 20 * SECOND_US
      for (const { job, attempt } of running) {
        if (attempt.node !== interrupted.id) continue
        const noticeUs = job.spec.preemption.noticeSeconds * SECOND_US
        const attemptDeadlineUs = Math.min(deadlineUs, noticedUs + noticeUs)
        attempt.preemption = {
          reason: 'Interruption',
          forJob: null,
          // The agent initiated it, so the record arrives acknowledged.
          requestedAtUs: noticedUs,
          notifiedAtUs: noticedUs,
          deadlineUs: attemptDeadlineUs,
          noticeShortfallSeconds: Math.max(
            0,
            Math.ceil((noticeUs - (attemptDeadlineUs - noticedUs)) / SECOND_US),
          ),
        }
        this.pushEvent({
          atUs: noticedUs,
          kind: 'AttemptNotified',
          attempt: attempt.id,
          job: job.id,
          node: attempt.node,
        })
        taken.add(job.id)
      }
    }

    const pool = rng.shuffle(running.filter((r) => !taken.has(r.job.id)))
    const others = [...this.jobs.values()].filter((j) => this.jobPhase(j) === 'Running')
    const beneficiary = (self: MJob): string | null => {
      const candidates = others.filter((j) => j.id !== self.id)
      return candidates.length > 0 ? rng.pick(candidates).id : null
    }

    // A priority preemption just committed: the notice is on its way, so
    // the record carries no deadline yet.
    const priority = pool.shift()
    if (priority) {
      priority.attempt.preemption = {
        reason: 'Priority',
        forJob: beneficiary(priority.job),
        requestedAtUs: this.nowUs - 3 * SECOND_US,
        notifiedAtUs: null,
        deadlineUs: null,
        noticeShortfallSeconds: null,
      }
      this.pushEvent({
        atUs: this.nowUs - 3 * SECOND_US,
        kind: 'PreemptRequested',
        attempt: priority.attempt.id,
        allocation: priority.attempt.allocation,
        job: priority.job.id,
        node: priority.attempt.node,
        reason: 'Priority',
        forJob: priority.attempt.preemption.forJob,
      })
    }

    // An acknowledged relocation, given its full notice.
    const relocation = pool.shift()
    if (relocation) {
      const notifiedUs = this.nowUs - 10 * SECOND_US
      relocation.attempt.preemption = {
        reason: 'Relocation',
        forJob: beneficiary(relocation.job),
        requestedAtUs: notifiedUs - SECOND_US,
        notifiedAtUs: notifiedUs,
        deadlineUs: notifiedUs + relocation.job.spec.preemption.noticeSeconds * SECOND_US,
        noticeShortfallSeconds: 0,
      }
      this.pushEvent({
        atUs: notifiedUs,
        kind: 'AttemptNotified',
        attempt: relocation.attempt.id,
        job: relocation.job.id,
        node: relocation.attempt.node,
      })
    }

    // Earlier attempts that ended Preempted, then requeued for free.
    const reasons: PreemptReason[] = ['Priority', 'Drain', 'Interruption']
    for (const reason of reasons) {
      const next = pool.shift()
      if (!next || next.attempt.startedAtUs === null) continue
      const { job } = next
      const currentStartUs = next.attempt.startedAtUs
      // Both stay inside the wait between submission and the current start.
      const waitUs = currentStartUs - job.submittedAtUs
      const endedAtUs =
        currentStartUs - Math.min(rng.range(10 * SECOND_US, 2 * MINUTE_US), waitUs * 0.2)
      const startedAtUs =
        endedAtUs - Math.min(rng.range(10 * MINUTE_US, 60 * MINUTE_US), waitUs * 0.6)
      const noticeUs = job.spec.preemption.noticeSeconds * SECOND_US
      // A provider interruption may give less notice than the job declared.
      const givenUs = reason === 'Interruption' ? Math.min(noticeUs, 30 * SECOND_US) : noticeUs
      const notifiedAtUs = Math.max(startedAtUs, endedAtUs - givenUs)
      const node = rng.pick(this.hostableNodes(job, [...this.nodes.values()]))
      const forJob = reason === 'Priority' ? beneficiary(job) : null
      const attempt: MAttempt = {
        id: rng.mintId('attempt'),
        job: job.id,
        node: node.id,
        allocation: '',
        state: 'Terminal',
        outcome: {
          kind: 'Preempted',
          class: 'Platform',
          reason,
          ...(forJob !== null ? { forJob } : {}),
        },
        startedAtUs,
        endedAtUs,
        rateUcuPerSecond: next.attempt.rateUcuPerSecond,
        chargedUcu: 0,
        trueUp: null,
        preemptible: true,
        preemption: {
          reason,
          forJob,
          requestedAtUs: reason === 'Interruption' ? notifiedAtUs : notifiedAtUs - SECOND_US,
          notifiedAtUs,
          deadlineUs: endedAtUs,
          noticeShortfallSeconds: Math.ceil((noticeUs - givenUs) / SECOND_US),
        },
        usage: [],
      }
      this.settleAttempt(job, attempt)
      this.attempts.set(attempt.id, attempt)
      // Chronological: before the current attempt.
      job.attempts.splice(job.attempts.length - 1, 0, attempt.id)
      this.seqCounter += 1
      const alloc: MAlloc = {
        id: rng.mintId('alloc'),
        job: job.id,
        attempt: attempt.id,
        node: node.id,
        requested: { ...job.spec.requests },
        funded: { ...job.spec.requests },
        state: 'Released',
        seq: this.seqCounter,
      }
      this.allocs.set(alloc.id, alloc)
      attempt.allocation = alloc.id
      this.seedUsage(attempt, job.spec.requests, startedAtUs, endedAtUs)
    }
  }

  private finalOutcome(state: JobState, job: MJob): AttemptOutcome {
    if (state.kind === 'Succeeded') return { kind: 'Exited', exitCode: 0, class: 'Success' }
    if (state.kind === 'Aborted') return { kind: 'Aborted', class: 'UserRequest' }
    // A job with no runtime bound can never time out on it.
    const pool = FAILURE_POOL.filter(
      (f) => f[0] !== 'RuntimeLimitExceeded' || job.spec.maxRuntimeUs !== null,
    )
    const [kind, cls] = this.rng.weighted(pool.map((f) => [[f[0], f[1]] as const, f[2]] as const))
    if (kind === 'Exited') return { kind, exitCode: this.rng.pick([1, 2, 127, 137]), class: cls }
    return { kind, class: cls }
  }

  /**
   * Record an ended attempt's gross charge and the true-up it settled with,
   * by the server's rule (ADR 0019/0029). The charge covered the whole paid
   * window at the effective rate; the tail the attempt never used is refunded,
   * partly for a declared bound and fully for an unbounded job or a platform
   * fault. A platform fault still pays for the time it ran. An attempt that
   * never ran a container costs nothing, so it is refunded in full.
   */
  private settleAttempt(job: MJob, attempt: MAttempt): void {
    const model = this.jobChargeModel(job)
    const kind = attempt.outcome?.kind
    const ran = attempt.startedAtUs !== null && kind !== 'PullFailed' && kind !== 'StartFailed'
    const ranUs = ran
      ? Math.max(0, (attempt.endedAtUs ?? this.nowUs) - (attempt.startedAtUs ?? this.nowUs))
      : 0
    // An unbounded job paid for every interval it began (ADR 0046): the
    // renewals the leader charged while it ran are folded in here, so the
    // attempt's charge is the cumulative amount the real record carries.
    const intervals = model.bounded ? 1 : Math.floor(ranUs / model.chargeWindowUs) + 1
    attempt.chargedUcu = Math.round(model.upfrontUcu * intervals)
    const unusedUs = Math.max(0, intervals * model.chargeWindowUs - ranUs)
    const fraction = !ran || attempt.outcome?.class === 'Platform' ? 1 : model.refundFraction
    const refund = Math.min(
      attempt.chargedUcu,
      Math.round(model.effectiveRate * (unusedUs / SECOND_US) * fraction),
    )
    attempt.trueUp = refund > 0 ? { kind: 'Refund', amountUcu: refund } : null
  }

  private findFit(
    need: Resources,
    free: Map<string, Resources>,
    placeable: MNode[],
  ): string | null {
    const order = this.rng.shuffle([...placeable])
    for (const node of order) {
      const f = free.get(node.id)
      if (f && fitsRes(need, f)) return node.id
    }
    return null
  }

  private pickAccrualNode(placeable: MNode[], free: Map<string, Resources>): string | null {
    // Prefer nodes under the accrual limit; pick the one with most cpu headroom.
    const counts = this.accrualCounts()
    let best: string | null = null
    let bestCpu = -1
    for (const node of placeable) {
      if ((counts.get(node.id) ?? 0) >= ACCRUAL_LIMIT_PER_NODE) continue
      const f = free.get(node.id)
      const cpu = f ? f.cpuMillis : 0
      if (cpu > bestCpu) {
        bestCpu = cpu
        best = node.id
      }
    }
    return best
  }

  private accrualCounts(): Map<string, number> {
    const counts = new Map<string, number>()
    for (const alloc of this.allocs.values()) {
      if (alloc.state === 'Accruing') counts.set(alloc.node, (counts.get(alloc.node) ?? 0) + 1)
    }
    return counts
  }

  private clampFunded(funded: Resources, free: Resources | undefined): Resources {
    if (!free) return funded
    return res(
      Math.min(funded.cpuMillis, Math.max(0, free.cpuMillis)),
      Math.min(funded.memoryBytes, Math.max(0, free.memoryBytes)),
      Math.min(funded.diskBytes, Math.max(0, free.diskBytes)),
    )
  }

  /** Backfill an attempt's usage ring over its [start, end] run window. */
  private seedUsage(attempt: MAttempt, requested: Resources, startUs: number, endUs: number): void {
    const span = Math.max(0, endUs - startUs)
    const step = Math.max(SECOND_US, Math.floor(span / USAGE_RING))
    const samples: MockUsageSample[] = []
    const seedRng = new Rng(hashSeed(attempt.id))
    for (let t = startUs; t <= endUs && samples.length < USAGE_RING; t += step) {
      samples.push(this.usageSample(t, requested, seedRng))
    }
    attempt.usage = samples
  }

  private usageSample(tUs: number, requested: Resources, rng: Rng): MockUsageSample {
    // Usage wobbles under requested; memory occasionally near the ceiling.
    const cpuFrac = rng.range(0.35, 0.95)
    const memFrac = rng.bool(0.15) ? rng.range(0.9, 0.99) : rng.range(0.4, 0.85)
    const diskFrac = rng.range(0.2, 0.7)
    return {
      t: at(tUs),
      cpuMillis: Math.round(requested.cpuMillis * cpuFrac),
      memoryBytes: Math.round(requested.memoryBytes * memFrac),
      diskBytes: Math.round(requested.diskBytes * diskFrac),
    }
  }

  private seedQueueHistory(): void {
    // Pre-fill the ~30-minute sparkline window so it is full on first load.
    const start = this.nowUs - QUEUE_HISTORY_BUCKETS * QUEUE_BUCKET_US
    const depth = this.countByState('Queued')
    const histRng = new Rng(hashSeed(this.clusterId))
    for (let i = 0; i < QUEUE_HISTORY_BUCKETS; i += 1) {
      const tUs = start + i * QUEUE_BUCKET_US
      const wobble = histRng.int(-4, 4)
      this.queueHistory.push({
        tUs,
        depth: Math.max(0, depth + wobble),
        // Roughly the live steady-state rates (see tickArrivals) so the
        // sparklines don't jump when real ticks take over from the seed.
        drainedPerMinute: histRng.int(7, 13),
        arrivedPerMinute: histRng.int(7, 14),
      })
    }
    this.lastBucketUs = this.nowUs
  }

  /**
   * Pre-fill the same ~30-minute window as `seedQueueHistory`, at the same
   * cadence, so the capacity chart is full on first load and doesn't jump
   * when live ticks take over from the seed.
   */
  private seedCapacityHistory(): void {
    const start = this.nowUs - QUEUE_HISTORY_BUCKETS * QUEUE_BUCKET_US
    const histRng = new Rng(hashSeed(this.clusterId + 'capacity-seed'))
    const snapshot = this.capacitySnapshot()
    for (let i = 0; i < QUEUE_HISTORY_BUCKETS; i += 1) {
      const tUs = start + i * QUEUE_BUCKET_US
      const wobble = histRng.range(0.85, 1.05)
      this.capacityHistory.push({
        tUs,
        capacity: snapshot.capacity,
        allocated: scaleRes(snapshot.allocated, wobble),
        used: snapshot.used ? scaleRes(snapshot.used, wobble) : null,
        reportingNodes: snapshot.reportingNodes,
        totalNodes: snapshot.totalNodes,
      })
    }
  }

  // ---- simulation ----------------------------------------------------------

  /** Process elapsed 1s ticks up to `nowUs`, then pin the clock to `nowUs`. */
  advanceTo(nowUs: number): void {
    if (nowUs <= this.nowUs) {
      this.nowUs = Math.max(this.nowUs, nowUs)
      return
    }
    let steps = 0
    while (this.lastTickUs + TICK_US <= nowUs && steps < MAX_TICKS_PER_ADVANCE) {
      this.lastTickUs += TICK_US
      this.nowUs = this.lastTickUs
      this.tick()
      steps += 1
    }
    this.lastTickUs = nowUs
    this.nowUs = nowUs
  }

  private tick(): void {
    this.raftIndex += this.rng.int(1, 4)
    this.stateVersion += this.rng.int(1, 3)
    this.tickQuotaDecay()
    this.tickRunningJobs()
    this.tickAccruals()
    this.tickAdmissions()
    this.tickPipeline()
    this.tickArrivals()
    this.tickAutoMintUsers()
    this.tickCoordinators()
    this.tickUtilHistory()
    this.tickQuotaHistory()
    this.rollQueueBucket()
  }

  /** Decay every entity's usage once per tick with the 24h half-life. */
  private tickQuotaDecay(): void {
    for (const ent of this.entities.values()) {
      ent.usageUcu *= QUOTA_DECAY_PER_TICK
    }
  }

  /**
   * Charge `amountUcu` (the FULL cost) to every ancestor of `entityId`,
   * leaf→root, depth-capped like `charge_ancestors`. Grows live usage and
   * appends to each entity's 30s-bucketed charge log.
   */
  private chargeAncestors(entityId: string, amountUcu: number): void {
    if (amountUcu <= 0) return
    let cur: QEntity | undefined = this.entities.get(entityId)
    let depth = 0
    while (cur && depth < MAX_QUOTA_DEPTH) {
      cur.usageUcu += amountUcu
      const last = cur.charges[cur.charges.length - 1]
      if (last && this.nowUs - last.tUs < QUOTA_BUCKET_US) {
        last.amountUcu += amountUcu
      } else {
        cur.charges.push({ tUs: this.nowUs, amountUcu })
        const cutoff = this.nowUs - CHARGE_WINDOW_US
        while (cur.charges.length > 0 && cur.charges[0]!.tUs < cutoff) cur.charges.shift()
      }
      cur = cur.parent ? this.entities.get(cur.parent) : undefined
      depth += 1
    }
  }

  /** Apply a terminal true-up to the job's ancestor chain (saturating ≥ 0). */
  /**
   * Simulate a previously-unseen OIDC principal submitting its first job:
   * with a small per-tick probability, auto-mint a new SSO user under the
   * users root (until the cap) and add it to the traffic pool.
   */
  private tickAutoMintUsers(): void {
    if (this.usedSubs.size >= MAX_USERS) return
    // ~one new identity per 5–10 minutes of sim time.
    if (!this.rng.bool(0.0025)) return
    const sub = USER_SUBS.find((s) => !this.usedSubs.has(s))
    if (!sub) return
    const user = this.mintUserEntity(sub, USER_DEFAULT_QUOTA_UCU, 0)
    this.leafIds.push(user.id)
    this.jobLeaves.push([user.id, 2])
  }

  /** Append a decayed-usage sample to every entity's ring on bucket cadence. */
  private tickQuotaHistory(): void {
    if (this.nowUs - this.lastQuotaBucketUs < QUOTA_BUCKET_US) return
    for (const ent of this.entities.values()) {
      ent.usageHistory.push({ tUs: this.nowUs, usageUcu: Math.max(0, Math.round(ent.usageUcu)) })
      if (ent.usageHistory.length > QUOTA_HISTORY_BUCKETS) ent.usageHistory.shift()
    }
    this.lastQuotaBucketUs = this.nowUs
  }

  private tickRunningJobs(): void {
    for (const job of this.jobs.values()) {
      const attempt = this.currentAttempt(job)
      if (!attempt || (attempt.state !== 'Running' && attempt.state !== 'Finalizing')) continue
      // Append a bounded usage sample. The job's own charge was taken upfront
      // at placement (see tickAdmissions); the per-tick charge to ancestors is
      // the entity-usage simulation that drives quota sparklines and penalties.
      const seedRng = new Rng(hashSeed(attempt.id + this.nowUs))
      attempt.usage.push(this.usageSample(this.nowUs, job.spec.requests, seedRng))
      if (attempt.usage.length > USAGE_RING) attempt.usage.shift()
      const delta = Math.round(attempt.rateUcuPerSecond * (TICK_US / SECOND_US))
      this.chargeAncestors(job.spec.quotaEntity, delta)

      if (attempt.state === 'Running' && attempt.preemption) {
        this.tickPreempting(job, attempt, attempt.preemption)
      } else if (attempt.state === 'Running') {
        const overRuntime =
          job.spec.maxRuntimeUs !== null &&
          attempt.startedAtUs !== null &&
          this.nowUs - attempt.startedAtUs > job.spec.maxRuntimeUs
        // p ≈ 0.0035/s → mean runtime ~5min. Tuned together with the arrival
        // rate in tickArrivals so demand roughly matches effective service
        // at saturation and a visible queue + accruals persist at steady
        // state without growing unboundedly. No job-level transition here —
        // the job stays `Attempting(attempt)`; only the attempt's state
        // moves, which is what the timeline now shows (ADR 0030).
        if (overRuntime || this.rng.bool(0.0035)) {
          attempt.state = 'Finalizing'
          this.pushEvent({
            atUs: this.nowUs,
            kind: 'AttemptStateChanged',
            attempt: attempt.id,
            job: job.id,
            node: attempt.node,
            state: 'Finalizing',
          })
        }
      } else if (this.rng.bool(0.25)) {
        this.finishJob(job, attempt)
      }
    }
  }

  /** Advances a preempting attempt: acknowledge the notice, then end `Preempted` at the deadline. */
  private tickPreempting(job: MJob, attempt: MAttempt, p: MPreemption): void {
    if (p.deadlineUs === null) {
      if (!this.rng.bool(0.3)) return
      p.notifiedAtUs = this.nowUs
      p.deadlineUs = this.nowUs + job.spec.preemption.noticeSeconds * SECOND_US
      p.noticeShortfallSeconds = 0
      this.pushEvent({
        atUs: this.nowUs,
        kind: 'AttemptNotified',
        attempt: attempt.id,
        job: job.id,
        node: attempt.node,
      })
      return
    }
    if (this.nowUs < p.deadlineUs) return
    attempt.state = 'Terminal'
    attempt.endedAtUs = this.nowUs
    attempt.outcome = {
      kind: 'Preempted',
      class: 'Platform',
      reason: p.reason,
      ...(p.forJob !== null ? { forJob: p.forJob } : {}),
    }
    this.settleAttempt(job, attempt)
    const alloc = this.allocs.get(attempt.allocation)
    if (alloc) alloc.state = 'Released'
    this.pushEvent({
      atUs: this.nowUs,
      kind: 'AttemptStateChanged',
      attempt: attempt.id,
      job: job.id,
      node: attempt.node,
      state: 'Terminal',
    })
    this.transition(job, { kind: 'Queued' })
  }

  private finishJob(job: MJob, attempt: MAttempt): void {
    const failed = this.rng.bool(0.08)
    const state: JobState = failed ? { kind: 'Failed' } : { kind: 'Succeeded' }
    attempt.state = 'Terminal'
    attempt.endedAtUs = this.nowUs
    attempt.outcome = this.finalOutcome(state, job)
    job.terminalAtUs = this.nowUs
    this.settleAttempt(job, attempt)
    // Entity usage is charged pay-as-you-go per running tick (see
    // tickRunningJobs) and already tracks actual consumption, so the job's
    // upfront-model refund is not replayed onto ancestors — doing so would
    // double-count and could zero out an entity's usage on a big finish.
    // Release the allocation, freeing node capacity.
    const alloc = this.allocs.get(attempt.allocation)
    if (alloc) alloc.state = 'Released'
    this.transition(job, state)
    this.pushEvent({
      atUs: this.nowUs,
      kind: 'AttemptStateChanged',
      attempt: attempt.id,
      job: job.id,
      node: attempt.node,
      state: 'Terminal',
    })
    this.drainsThisBucket += 0 // finishing running work isn't a queue drain
  }

  private tickAccruals(): void {
    const free = this.nodeFreeCapacity()
    for (const job of this.jobs.values()) {
      const attempt = this.currentAttempt(job)
      if (!attempt || (attempt.state !== 'Accruing' && attempt.state !== 'Ready')) continue
      const alloc = this.allocs.get(attempt.allocation)
      if (!alloc || (alloc.state !== 'Accruing' && alloc.state !== 'Funded')) continue
      // A `Ready` attempt is fully funded and waiting only for the agent
      // roundtrip (dispatch → start report). A short dwell, then it runs.
      if (attempt.state === 'Ready') {
        if (this.rng.bool(0.15)) {
          alloc.state = 'Active'
          attempt.state = 'Running'
          attempt.startedAtUs = this.nowUs
          this.seedUsage(attempt, job.spec.requests, this.nowUs - SECOND_US, this.nowUs)
          this.pushEvent({
            atUs: this.nowUs,
            kind: 'AttemptStateChanged',
            attempt: attempt.id,
            job: job.id,
            node: alloc.node,
            state: 'Running',
          })
        }
        continue
      }
      // A projection that has come and gone without funding was optimistic;
      // re-project the way a scheduler pass would recompute the bound.
      if (job.projectedStartUs !== null && job.projectedStartUs <= this.nowUs) {
        job.projectedStartUs = this.nowUs + this.rng.range(1 * MINUTE_US, 15 * MINUTE_US)
      }
      const nodeFree = free.get(alloc.node) ?? zeroRes()
      // Fund up toward requested, bounded by remaining node headroom.
      const gain = this.rng.range(0.05, 0.3)
      const target = scaleRes(alloc.requested, minFraction(alloc.funded, alloc.requested) + gain)
      const grow = this.clampFunded(
        res(
          Math.min(target.cpuMillis, alloc.requested.cpuMillis),
          Math.min(target.memoryBytes, alloc.requested.memoryBytes),
          Math.min(target.diskBytes, alloc.requested.diskBytes),
        ),
        addRes(alloc.funded, nodeFree),
      )
      const delta = subRes(grow, alloc.funded)
      if (delta.cpuMillis > 0 || delta.memoryBytes > 0 || delta.diskBytes > 0) {
        alloc.funded = grow
        free.set(alloc.node, subRes(nodeFree, delta))
      }
      if (fitsRes(alloc.requested, alloc.funded)) {
        // Fully funded → Active → Running. No job-level transition — the
        // job stays `Attempting(attempt)`; only the attempt moves (ADR 0030).
        alloc.funded = { ...alloc.requested }
        alloc.state = 'Active'
        attempt.state = 'Running'
        attempt.startedAtUs = this.nowUs
        this.seedUsage(attempt, job.spec.requests, this.nowUs - SECOND_US, this.nowUs)
        this.pushEvent({
          atUs: this.nowUs,
          kind: 'AttemptStateChanged',
          attempt: attempt.id,
          job: job.id,
          node: alloc.node,
          state: 'Running',
        })
        this.pushEvent({
          atUs: this.nowUs,
          kind: 'AllocationFunded',
          allocation: alloc.id,
          job: job.id,
          node: alloc.node,
        })
      }
    }
  }

  private tickAdmissions(): void {
    const free = this.nodeFreeCapacity()
    const counts = this.accrualCounts()
    const placeable = this.placeableNodes()
    const queued = [...this.jobs.values()].filter((j) => j.state.kind === 'Queued')
    // Admit the best-ranked queued jobs first, at most one per tick
    // (mirrors `max_placements_per_cycle`) — jobs must visibly dwell in the
    // queue instead of being whisked into Preparing on arrival.
    queued.sort((a, b) => this.score(b) - this.score(a))
    let placements = 0
    for (const job of queued) {
      if (placements >= 1) break
      if (!this.rng.bool(0.4)) continue

      // Free-fit first (mirrors the real scheduler's try_free_fit): seat the
      // job fully funded on the node with the tightest fit. Only when no
      // node can hold it outright does it open a partially-funded accrual —
      // otherwise accrual slots pin big jobs to one node while free capacity
      // idles elsewhere and the whole cluster wedges.
      let fitNode: string | null = null
      let fitCpu = Number.MAX_SAFE_INTEGER
      let accrualNode: string | null = null
      let accrualCpu = -1
      for (const node of this.hostableNodes(job, placeable)) {
        const f = free.get(node.id)
        if (!f) continue
        if (fitsRes(job.spec.requests, f) && f.cpuMillis < fitCpu) {
          fitCpu = f.cpuMillis
          fitNode = node.id
        }
        if ((counts.get(node.id) ?? 0) < ACCRUAL_LIMIT_PER_NODE && f.cpuMillis > accrualCpu) {
          accrualCpu = f.cpuMillis
          accrualNode = node.id
        }
      }
      const placedNode = fitNode ?? accrualNode
      if (!placedNode) break
      // Mirrors the real apply: with capacity immediately available the
      // accrual is skipped and the attempt lands `Ready`/`Funded` (the
      // start report flips it to `Running`); only a tight fit accrues.
      const ready = fitNode !== null
      const attempt = this.newAttempt(job, placedNode, ready ? 'Ready' : 'Accruing')
      // Placement charges the full window upfront (trued up at finalization).
      attempt.chargedUcu = this.jobChargeModel(job).upfrontUcu
      const funded = ready
        ? { ...job.spec.requests }
        : this.clampFunded(
            scaleRes(job.spec.requests, this.rng.range(0.15, 0.5)),
            free.get(placedNode),
          )
      const alloc = this.newAlloc(job, attempt, placedNode, funded, ready ? 'Funded' : 'Accruing')
      job.projectedStartUs = this.nowUs + this.rng.range(1 * MINUTE_US, 20 * MINUTE_US)
      this.transition(job, { kind: 'Attempting', attempt: attempt.id })
      counts.set(placedNode, (counts.get(placedNode) ?? 0) + 1)
      const f = free.get(placedNode)
      if (f) free.set(placedNode, subRes(f, alloc.funded))
      this.drainsThisBucket += 1
      placements += 1
    }
  }

  private tickPipeline(): void {
    for (const job of this.jobs.values()) {
      if (job.state.kind === 'Submitted' && this.nowUs - job.lastTransitionUs > 2 * SECOND_US) {
        this.transition(job, { kind: 'Accepted' })
      } else if (
        job.state.kind === 'Accepted' &&
        this.nowUs - job.lastTransitionUs > 3 * SECOND_US
      ) {
        this.transition(job, { kind: 'Queued' })
        this.arrivalsThisBucket += 1
      }
    }
  }

  private tickArrivals(): void {
    // Demand is elastic around a target queue depth (~30): pressure eases
    // as the backlog grows and swells when it shrinks, so the cluster
    // hovers near saturation with a persistent, bounded queue instead of
    // either draining to zero or growing forever. The ±30% sinusoid (~18min
    // cycle) gives the drain/arrival sparklines visible shape.
    const depth = this.countByState('Queued')
    const pressure = Math.min(1.5, Math.max(0.4, 1.5 - depth / 40))
    const swell = 1 + 0.3 * Math.sin((2 * Math.PI * this.nowUs) / (18 * MINUTE_US))
    if (!this.rng.bool(0.2 * pressure * swell)) return
    const job = this.newJob({ kind: 'Submitted' }, this.nowUs)
    this.pushEvent({ atUs: this.nowUs, kind: 'JobSubmitted', job: job.id })
  }

  private tickCoordinators(): void {
    for (const c of this.coordinators) {
      const wob = (v: number) => Math.min(0.95, Math.max(0.03, v + this.rng.range(-0.03, 0.03)))
      c.host = {
        cpuFraction: wob(c.host.cpuFraction),
        memoryFraction: wob(c.host.memoryFraction),
        diskFraction: wob(c.host.diskFraction),
      }
      c.lastSeenUs = this.nowUs - this.rng.range(SECOND_US, 3 * SECOND_US)
      if (c.role !== 'Leader') c.lagEntries = this.rng.int(0, 2)
    }
    // Snapshots: none until enough entries accrue since the log origin,
    // then re-taken once `raftIndex` outgrows the last one by 3000.
    if (
      this.lastSnapshotIndex === null
        ? this.raftIndex - RAFT_LOG_ORIGIN_INDEX >= FIRST_SNAPSHOT_ENTRIES
        : this.raftIndex - this.lastSnapshotIndex > 3000
    ) {
      this.lastSnapshotIndex = this.raftIndex - this.rng.int(50, 150)
      this.snapshotTakenAtUs = this.nowUs
    }
  }

  /**
   * Append a real (allocated, used) sample to every node's ring. `used` is
   * `null` for a node with no sampler wired up (`reportsUsage: false`), and
   * — for reporting nodes — occasionally null anyway to model a sample that
   * aged out, so gap rendering (`connectNulls={false}`) is exercised beyond
   * the one always-absent node.
   */
  private tickUtilHistory(): void {
    if (this.nowUs - this.lastUtilBucketUs < UTIL_BUCKET_US) return
    for (const node of this.nodes.values()) {
      const agedOut = node.reportsUsage && this.rng.bool(0.03)
      node.utilHistory.push({
        t: at(this.nowUs),
        used: agedOut ? null : this.nodeUsedOrNull(node.id),
        allocated: this.nodeAllocated(node.id),
      })
      if (node.utilHistory.length > UTIL_BUCKETS) node.utilHistory.shift()
    }
    this.lastUtilBucketUs = this.nowUs
  }

  private rollQueueBucket(): void {
    if (this.nowUs - this.lastBucketUs < QUEUE_BUCKET_US) return
    const windowMin = QUEUE_BUCKET_US / MINUTE_US
    this.queueHistory.push({
      tUs: this.nowUs,
      depth: this.countByState('Queued'),
      drainedPerMinute: Math.round(this.drainsThisBucket / windowMin),
      arrivedPerMinute: Math.round(this.arrivalsThisBucket / windowMin),
    })
    if (this.queueHistory.length > QUEUE_HISTORY_BUCKETS) this.queueHistory.shift()
    const snapshot = this.capacitySnapshot()
    this.capacityHistory.push({ tUs: this.nowUs, ...snapshot })
    if (this.capacityHistory.length > QUEUE_HISTORY_BUCKETS) this.capacityHistory.shift()
    this.lastBucketUs = this.nowUs
    this.arrivalsThisBucket = 0
    this.drainsThisBucket = 0
  }

  private transition(job: MJob, to: JobState): void {
    const from = job.state
    if (from.kind === to.kind && jobAttemptId(from) === jobAttemptId(to)) return
    job.state = to
    job.lastTransitionUs = this.nowUs
    if (isTerminalJobState(to)) job.terminalAtUs = job.terminalAtUs ?? this.nowUs
    // The wire event carries state *kinds*: `Attempting`'s attempt id is
    // flattened away, exactly like `coppice_state::Event` on the wire.
    this.pushEvent({
      atUs: this.nowUs,
      kind: 'JobStateChanged',
      job: job.id,
      from: from.kind,
      to: to.kind,
    })
  }

  /// Callers pass the simulation clock (`atUs`); the view's `at` is stamped
  /// here, with identity, so every caller stays in simulation µs.
  private pushEvent({ atUs, ...body }: { atUs: number } & TimelineEventBody): void {
    // Identity is stamped here, once, like the real apply loop: the mock
    // emits one event per simulated command, so ordinals are always 0.
    const ev: TimelineEvent = {
      index: this.nextEventIndex++,
      ordinal: 0,
      at: at(atUs),
      ...body,
    }
    this.events.push(ev)
    if (this.events.length > EVENTS_RING) this.events.shift()
    const jobId = 'job' in ev ? (ev.job as string) : null
    if (jobId) {
      const list = this.jobEvents.get(jobId) ?? []
      list.push(ev)
      this.jobEvents.set(jobId, list)
    }
  }

  // ---- scoring -------------------------------------------------------------

  private multiplier(priority: number): number {
    return PRIORITY_MULTIPLIER[priority] ?? 1
  }

  private ageWeight(priority: number): number {
    return AGE_WEIGHTS[priority] ?? W_AGE
  }

  /**
   * Mirrors the server's `over_quota_ratio` (dto.rs `QuotaEntityNode`):
   * `usage / quota`. `configureQuotaEntity` refuses a zero quota, as the
   * server does (ADR 0047), so the `Infinity` branch is unreachable; it stays
   * total like the Rust function, and `penalty` caps it anyway.
   */
  private overQuotaRatio(usageUcu: number, quotaUcu: number): number {
    if (quotaUcu > 0) return usageUcu / quotaUcu
    return usageUcu > 0 ? Number.POSITIVE_INFINITY : 0
  }

  /** Leaf → root. Hot (scored per queued job per tick), so no paths here. */
  private penaltyChain(entityId: string): Array<{
    entity: string
    name: string
    usageUcu: number
    quotaUcu: number
    overQuotaRatio: number
    penalty: number
  }> {
    const chain = []
    let cur: QEntity | undefined = this.entities.get(entityId)
    while (cur) {
      const ratio = this.overQuotaRatio(cur.usageUcu, cur.quotaUcu)
      chain.push({
        entity: cur.id,
        name: cur.name,
        usageUcu: cur.usageUcu,
        quotaUcu: cur.quotaUcu,
        overQuotaRatio: ratio,
        penalty: Math.min(MAX_PENALTY, Math.max(1, ratio * ratio)),
      })
      cur = cur.parent ? this.entities.get(cur.parent) : undefined
    }
    return chain
  }

  /** P(j): the chain's product, capped like each factor (ADR 0047). */
  private penaltyProduct(entityId: string): number {
    const product = this.penaltyChain(entityId).reduce((p, c) => p * c.penalty, 1)
    return Math.min(MAX_PENALTY, product)
  }

  /**
   * ADR 0047's effective score, `(m + w(class) · age / H) / P`: the penalty
   * divides the age credit too, and a zero-weight (backfill) class never ages.
   */
  private score(job: MJob): number {
    const ageUs = Math.max(0, this.nowUs - job.submittedAtUs)
    const credit = (this.ageWeight(job.spec.priority) * ageUs) / AGE_HORIZON_US
    return (this.multiplier(job.spec.priority) + credit) / this.penaltyProduct(job.spec.quotaEntity)
  }

  // ---- lookups -------------------------------------------------------------

  private countByState(kind: JobStateKind): number {
    let n = 0
    for (const job of this.jobs.values()) if (job.state.kind === kind) n += 1
    return n
  }

  /**
   * The entity's path (ADR 0045): ancestors' segments root first, joined by
   * `/`. Derived on every read from the parent chain (depth-capped), never
   * stored, so it always agrees with the parent chain.
   */
  private entityPath(id: string): string {
    const segments: string[] = []
    let cur: QEntity | undefined = this.entities.get(id)
    while (cur && segments.length <= MAX_QUOTA_DEPTH) {
      segments.push(cur.name)
      cur = cur.parent ? this.entities.get(cur.parent) : undefined
    }
    return segments.reverse().join('/')
  }

  /**
   * Resolve a `QuotaEntityRef` (ADR 0045) to an entity id: a string that
   * parses as an id is an id (returned as-is, known or not — callers decide
   * what an unknown id means); anything else is a path, walked segment by
   * segment from the roots. Returns `null` for a path that does not resolve;
   * throws `MockInvalid` for a path with a malformed segment.
   */
  private resolveEntityRef(ref: string): string | null {
    if (isQuotaEntityId(ref)) return ref
    const segments = ref.split('/')
    for (const seg of segments) {
      const reason = entitySegmentError(seg)
      if (reason) throw new MockInvalid(`InvalidQuotaEntityRef: "${ref}": ${reason}`)
    }
    let parent: string | null = null
    for (const seg of segments) {
      const next = this.childNamed(parent, seg)
      if (!next) return null
      parent = next.id
    }
    return parent
  }

  /** The child of `parent` (or the root, for `null`) named `name`, if any. */
  private childNamed(parent: string | null, name: string): QEntity | undefined {
    for (const ent of this.entities.values()) {
      if (ent.parent === parent && ent.name === name) return ent
    }
    return undefined
  }

  private childrenOf(id: string): QEntity[] {
    return [...this.entities.values()].filter((e) => e.parent === id)
  }

  /** The entity itself plus all descendants (BFS, depth-capped). */
  private subtreeEntityIds(id: string): Set<string> {
    const out = new Set<string>()
    if (!this.entities.has(id)) return out
    const queue = [id]
    while (queue.length > 0) {
      const cur = queue.shift()!
      if (out.has(cur)) continue
      out.add(cur)
      for (const child of this.childrenOf(cur)) queue.push(child.id)
    }
    return out
  }

  /** Rebuild the leaf set after a create. */
  private recomputeLeaves(): void {
    const hasChild = new Set<string>()
    for (const ent of this.entities.values()) {
      if (ent.parent) hasChild.add(ent.parent)
    }
    this.leafIds = [...this.entities.values()].filter((e) => !hasChild.has(e.id)).map((e) => e.id)
  }

  private jobOrThrow(id: string): MJob {
    const job = this.jobs.get(id)
    if (!job) throw new NotFound(`job ${id}`)
    return job
  }

  private nodeOrThrow(id: string): MNode {
    const node = this.nodes.get(id)
    if (!node) throw new NotFound(`node ${id}`)
    return node
  }

  // ---- node aggregates -----------------------------------------------------

  private nodeAllocated(nodeId: string): Resources {
    let total = zeroRes()
    for (const alloc of this.allocs.values()) {
      if (alloc.node === nodeId && alloc.state !== 'Released') total = addRes(total, alloc.funded)
    }
    return total
  }

  private nodeUsed(nodeId: string): Resources {
    let total = zeroRes()
    for (const job of this.jobs.values()) {
      const attempt = this.currentAttempt(job)
      if (!attempt || (attempt.state !== 'Running' && attempt.state !== 'Finalizing')) continue
      if (attempt.node !== nodeId) continue
      const last = attempt.usage[attempt.usage.length - 1]
      if (last) total = addRes(total, res(last.cpuMillis, last.memoryBytes, last.diskBytes))
    }
    return total
  }

  /** `nodeUsed`, but `null` when the node has no usage sampler wired up (ADR-mirroring absence). */
  private nodeUsedOrNull(nodeId: string): Resources | null {
    const node = this.nodes.get(nodeId)
    if (!node || !node.reportsUsage) return null
    return this.nodeUsed(nodeId)
  }

  private nodeCounts(nodeId: string): { running: number; accruing: number } {
    let running = 0
    let accruing = 0
    for (const alloc of this.allocs.values()) {
      if (alloc.node !== nodeId) continue
      if (alloc.state === 'Active') running += 1
      else if (alloc.state === 'Accruing') accruing += 1
    }
    return { running, accruing }
  }

  // ===========================================================================
  // View builders (public API surface). All return freshly built objects.
  // ===========================================================================

  /**
   * Aggregate capacity/allocated/used across all nodes for one instant.
   * `capacity` excludes Lost nodes (they contribute no open
   * capacity); `allocated` and `used` sum across every node, mirroring
   * `nodeSummary`'s per-node fields. `used` is `null` only when no node is
   * currently reporting usage — never a fabricated zero — and
   * `reportingNodes` records how many nodes contributed to it.
   */
  private capacitySnapshot(): {
    capacity: Resources
    allocated: Resources
    used: Resources | null
    reportingNodes: number
    totalNodes: number
  } {
    let capacity = zeroRes()
    let allocated = zeroRes()
    let used = zeroRes()
    let reportingNodes = 0
    for (const node of this.nodes.values()) {
      if (node.health !== 'Lost') capacity = addRes(capacity, node.capacity)
      allocated = addRes(allocated, this.nodeAllocated(node.id))
      const nodeUsed = this.nodeUsedOrNull(node.id)
      if (nodeUsed !== null) {
        used = addRes(used, nodeUsed)
        reportingNodes += 1
      }
    }
    return {
      capacity,
      allocated,
      used: reportingNodes > 0 ? used : null,
      reportingNodes,
      totalNodes: this.nodes.size,
    }
  }

  buildClusterOverview(): ClusterOverview {
    let open = 0
    let lost = 0
    for (const node of this.nodes.values()) {
      if (node.health === 'Lost') lost += 1
      else if (node.drain === null && !node.agentDraining) open += 1
    }
    const snapshot = this.capacitySnapshot()
    return {
      clusterId: this.clusterId,
      queue: this.buildQueueStats(),
      capacity: {
        nodes: { total: this.nodes.size, open, lost },
        capacity: snapshot.capacity,
        allocated: snapshot.allocated,
        used: snapshot.used,
        reportingNodes: snapshot.reportingNodes,
        totalNodes: snapshot.totalNodes,
        history: this.capacityHistory.map((b) => ({
          t: at(b.tUs),
          capacity: b.capacity,
          allocated: b.allocated,
          used: b.used,
          reportingNodes: b.reportingNodes,
          totalNodes: b.totalNodes,
        })),
      },
    }
  }

  buildQueueStats(): QueueStats {
    const byState = {} as Record<JobPhase, number>
    for (const s of JOB_PHASES) byState[s] = 0
    let oldestQueuedAgeUs: number | null = null
    let accruing = 0
    for (const job of this.jobs.values()) {
      byState[this.jobPhase(job)] += 1
      if (job.state.kind === 'Queued') {
        const age = this.nowUs - job.submittedAtUs
        if (oldestQueuedAgeUs === null || age > oldestQueuedAgeUs) oldestQueuedAgeUs = age
      }
      if (this.currentAttempt(job)?.state === 'Accruing') accruing += 1
    }
    const recent = this.queueHistory.slice(-6)
    const avg = (pick: (b: QueueBucket) => number) =>
      recent.length ? recent.reduce((s, b) => s + pick(b), 0) / recent.length : 0
    return {
      depth: byState.Queued + accruing,
      accruing,
      drainRatePerMinute: Math.round(avg((b) => b.drainedPerMinute)),
      arrivalRatePerMinute: Math.round(avg((b) => b.arrivedPerMinute)),
      oldestQueuedAgeSeconds: oldestQueuedAgeUs === null ? null : secondsOf(oldestQueuedAgeUs),
      byState,
      history: this.queueHistory.map((b) => ({
        t: at(b.tUs),
        depth: b.depth,
        drainedPerMinute: b.drainedPerMinute,
        arrivedPerMinute: b.arrivedPerMinute,
      })),
    }
  }

  /**
   * List jobs with the SAME semantics the real server implements, so a future
   * HTTP client is a behavior-preserving drop-in (ListJobs v1 wire contract):
   * validate the request, evaluate the filter AST per job, order by job id
   * DESCENDING (UUIDv7 ⇒ ≈ newest-submitted first, an immutable position), and
   * keyset-paginate from strictly below the cursor's id.
   *
   * Unlike the server, the mock has NO scan budget — it always scans to the
   * low end of the map, so a short page always means "exhausted" here. The
   * real server may stop early on its budget and return a short page WITH a
   * cursor; callers must treat `nextCursor === null` (never a short page) as
   * the only "done" signal.
   */
  listJobs(request: ListJobsRequest): JobList {
    const limit = request.limit ?? LIST_JOBS_DEFAULT_LIMIT
    if (!Number.isInteger(limit) || limit < 1 || limit > 1000) {
      throw new MockInvalid(`limit must be an integer in 1..=1000, got ${limit}`)
    }
    const cursorId = this.parseCursor(request.cursor)
    const matches = request.filter ? this.compileFilter(this.validatedFilter(request.filter)) : null

    // Canonical order: job id descending. Same-prefix UUIDv7 strings compare
    // lexicographically in mint (⇒ time) order, so a plain string compare works.
    const ordered = [...this.jobs.values()].sort((a, b) => (a.id < b.id ? 1 : a.id > b.id ? -1 : 0))

    const jobs: JobSummary[] = []
    let lastExaminedId: string | null = null
    let exhausted = true
    for (const job of ordered) {
      // Keyset: begin strictly below the cursor id (skip everything at/above).
      if (cursorId !== null && job.id >= cursorId) continue
      // Full page AND a further record exists — the server structures its
      // scan the same way, so a page that fills exactly at the low end still
      // reports null ("null iff exhausted", never a trailing empty page).
      if (jobs.length >= limit) {
        exhausted = false
        break
      }
      lastExaminedId = job.id
      if (!matches || matches(job)) {
        jobs.push(this.jobSummary(job))
      }
    }
    // nextCursor = the last examined id (matched or not), or null once the scan
    // reached the low end of the map (the only "exhausted" signal).
    return { jobs, nextCursor: exhausted ? null : `${CURSOR_PREFIX}${lastExaminedId}` }
  }

  /** Validate a cursor token (`v1:<job-id>`) into its id, or throw on garbage. */
  private parseCursor(cursor: string | undefined): string | null {
    if (cursor === undefined) return null
    if (!cursor.startsWith(CURSOR_PREFIX)) throw new MockInvalid(`malformed cursor: ${cursor}`)
    const id = cursor.slice(CURSOR_PREFIX.length)
    if (!JOB_ID_RE.test(id)) {
      throw new MockInvalid(`malformed cursor: ${cursor}`)
    }
    return id
  }

  /** Validate a filter AST (throws `MockInvalid`) and return it for compiling. */
  private validatedFilter(filter: JobFilter): JobFilter {
    this.validateFilter(filter, 1, { count: 0 })
    return filter
  }

  /**
   * Walk the AST enforcing the contract's caps and per-node rules, throwing
   * `MockInvalid` on any violation (empty combinator/`in` arrays, depth > 8,
   * > 64 nodes, image not-exactly-one-op, submitted/requests bound rules,
   * unknown phase/resource, malformed job id, unknown/duplicate keys).
   */
  private validateFilter(filter: JobFilter, depth: number, counter: { count: number }): void {
    if (depth > FILTER_MAX_DEPTH) {
      throw new MockInvalid(`filter nesting exceeds depth ${FILTER_MAX_DEPTH}`)
    }
    counter.count += 1
    if (counter.count > FILTER_MAX_NODES) {
      throw new MockInvalid(`filter exceeds ${FILTER_MAX_NODES} nodes`)
    }
    const keys = Object.keys(filter)
    if (keys.length !== 1) {
      throw new MockInvalid('each filter node must have exactly one key')
    }
    const key = keys[0]
    switch (key) {
      case 'all':
      case 'any': {
        const arr = (filter as { all?: JobFilter[]; any?: JobFilter[] })[key]
        if (!Array.isArray(arr) || arr.length === 0) {
          throw new MockInvalid(`"${key}" must be a non-empty array`)
        }
        for (const child of arr) this.validateFilter(child, depth + 1, counter)
        break
      }
      case 'not':
        this.validateFilter((filter as { not: JobFilter }).not, depth + 1, counter)
        break
      case 'phase': {
        const list = (filter as { phase: { in: JobPhase[] } }).phase.in
        if (!Array.isArray(list) || list.length === 0) {
          throw new MockInvalid('"phase.in" must be a non-empty array')
        }
        for (const p of list) {
          if (!(JOB_PHASES as readonly string[]).includes(p)) {
            throw new MockInvalid(`unknown phase: ${p}`)
          }
        }
        break
      }
      case 'entity': {
        const e = (filter as { entity: { ref: string; scope?: string } }).entity
        if (typeof e.ref !== 'string' || e.ref.length === 0) {
          throw new MockInvalid('"entity.ref" is required')
        }
        // ADR 0045's deliberate asymmetry: an unknown *id* matches nothing
        // (ids are client-minted and may not be visible yet), but a path is
        // a human-typed lookup, so one that does not resolve is invalid.
        if (this.resolveEntityRef(e.ref) === null) {
          throw new MockInvalid(`UnknownQuotaEntity: no entity at path "${e.ref}"`)
        }
        if (e.scope !== undefined && e.scope !== 'subtree' && e.scope !== 'exact') {
          throw new MockInvalid('"entity.scope" must be "subtree" or "exact"')
        }
        break
      }
      case 'node': {
        const node = (filter as { node: string }).node
        if (typeof node !== 'string' || node.length === 0) {
          throw new MockInvalid('"node" is required')
        }
        break
      }
      case 'image': {
        const img = (filter as { image: { contains?: string; equals?: string } }).image
        if ('contains' in img === 'equals' in img) {
          throw new MockInvalid('"image" needs exactly one of contains/equals')
        }
        break
      }
      case 'id': {
        const list = (filter as { id: { in: string[] } }).id.in
        if (!Array.isArray(list) || list.length === 0) {
          throw new MockInvalid('"id.in" must be a non-empty array')
        }
        for (const id of list) {
          if (typeof id !== 'string' || !JOB_ID_RE.test(id)) {
            throw new MockInvalid(`malformed job id: ${id}`)
          }
        }
        break
      }
      case 'search':
        if (typeof (filter as { search: string }).search !== 'string') {
          throw new MockInvalid('"search" must be a string')
        }
        break
      case 'submitted': {
        const s = (filter as { submitted: { after?: Date; before?: Date } }).submitted
        const after = s.after ?? null
        const before = s.before ?? null
        if (after === null && before === null) {
          throw new MockInvalid('"submitted" needs at least one of after/before')
        }
        if (after !== null && before !== null && after.getTime() > before.getTime()) {
          throw new MockInvalid('"submitted.after" must be ≤ "submitted.before"')
        }
        break
      }
      case 'requests': {
        const r = (
          filter as {
            requests: { resource: string; min?: number; max?: number }
          }
        ).requests
        if (
          r.resource !== 'cpuMillis' &&
          r.resource !== 'memoryBytes' &&
          r.resource !== 'diskBytes'
        ) {
          throw new MockInvalid(`unknown resource: ${r.resource}`)
        }
        if (r.min === undefined && r.max === undefined) {
          throw new MockInvalid('"requests" needs at least one of min/max')
        }
        if (r.min !== undefined && r.max !== undefined && r.min > r.max) {
          throw new MockInvalid('"requests.min" must be ≤ "requests.max"')
        }
        break
      }
      case 'metadata': {
        const m = (filter as { metadata: { key: string; equals?: string } }).metadata
        if (typeof m.key !== 'string' || validateMetadataKey(m.key) !== null) {
          throw new MockInvalid(`"metadata.key" is invalid: ${m.key}`)
        }
        if (m.equals !== undefined && typeof m.equals !== 'string') {
          throw new MockInvalid('"metadata.equals" must be a string')
        }
        break
      }
      default:
        throw new MockInvalid(`unknown filter node: ${key}`)
    }
  }

  /**
   * Compile a validated AST into an O(1)-per-job predicate, precomputing the
   * per-request setup each leaf needs (subtree descendant sets, lowercased
   * search needles). NEVER call on an unvalidated filter.
   */
  private compileFilter(filter: JobFilter): (job: MJob) => boolean {
    if ('all' in filter) {
      const preds = filter.all.map((f) => this.compileFilter(f))
      return (job) => preds.every((p) => p(job))
    }
    if ('any' in filter) {
      const preds = filter.any.map((f) => this.compileFilter(f))
      return (job) => preds.some((p) => p(job))
    }
    if ('not' in filter) {
      const pred = this.compileFilter(filter.not)
      return (job) => !pred(job)
    }
    if ('phase' in filter) {
      const wanted = new Set(filter.phase.in)
      return (job) => wanted.has(this.jobPhase(job))
    }
    if ('entity' in filter) {
      // Validation already rejected an unresolvable path.
      const id = this.resolveEntityRef(filter.entity.ref) ?? filter.entity.ref
      const ids =
        (filter.entity.scope ?? 'subtree') === 'exact' ? new Set([id]) : this.subtreeEntityIds(id)
      return (job) => ids.has(job.spec.quotaEntity)
    }
    if ('node' in filter) {
      const node = filter.node
      return (job) => this.currentAttempt(job)?.node === node
    }
    if ('image' in filter) {
      if ('contains' in filter.image) {
        const needle = filter.image.contains
        return (job) => job.spec.image.includes(needle)
      }
      const exact = filter.image.equals
      return (job) => job.spec.image === exact
    }
    if ('id' in filter) {
      const ids = new Set(filter.id.in)
      return (job) => ids.has(job.id)
    }
    if ('search' in filter) {
      const needle = filter.search.toLowerCase()
      return (job) => `${job.id} ${job.spec.image}`.toLowerCase().includes(needle)
    }
    if ('submitted' in filter) {
      const afterUs = filter.submitted.after ? filter.submitted.after.getTime() * 1000 : null
      const beforeUs = filter.submitted.before ? filter.submitted.before.getTime() * 1000 : null
      return (job) => {
        if (afterUs !== null && job.submittedAtUs < afterUs) return false
        if (beforeUs !== null && job.submittedAtUs >= beforeUs) return false
        return true
      }
    }
    if ('requests' in filter) {
      const { resource, min, max } = filter.requests
      return (job) => {
        const value = job.spec.requests[resource]
        if (min !== undefined && value < min) return false
        if (max !== undefined && value > max) return false
        return true
      }
    }
    // metadata: `key` alone is presence, `equals` is exact string equality.
    const { key, equals } = filter.metadata
    if (equals !== undefined) {
      return (job) => job.metadata[key] === equals
    }
    return (job) => key in job.metadata
  }

  private isTerminal(job: MJob): boolean {
    return isTerminalJobState(job.state)
  }

  private jobSummary(job: MJob): JobSummary {
    const attempt = this.currentAttempt(job)
    const alloc = attempt ? this.allocs.get(attempt.allocation) : undefined
    const fundingFraction =
      attempt?.state === 'Accruing' && alloc ? minFraction(alloc.funded, alloc.requested) : null
    return {
      id: job.id,
      state: job.state,
      image: job.spec.image,
      quotaEntity: job.spec.quotaEntity,
      quotaEntityPath: this.entityPath(job.spec.quotaEntity),
      priority: job.spec.priority,
      submittedAt: at(job.submittedAtUs),
      terminalAt: job.terminalAtUs === null ? null : at(job.terminalAtUs),
      node: attempt ? attempt.node : null,
      attemptState: attempt ? attempt.state : null,
      fundingFraction,
      costUcu: this.jobCost(job),
      outcome: this.isTerminal(job) ? this.lastOutcome(job) : null,
      metadata: { ...job.metadata },
    }
  }

  private totalCharged(job: MJob): number {
    return job.attempts.reduce((s, id) => {
      const a = this.attempts.get(id)
      return a ? s + this.grossCharge(a) : s
    }, 0)
  }

  /**
   * An attempt's gross charge. A live unbounded attempt has paid for every
   * interval it has begun (ADR 0046), so its charge grows as it runs.
   */
  private grossCharge(a: MAttempt): number {
    const job = this.jobs.get(a.job)
    if (!job || a.state === 'Terminal' || a.startedAtUs === null) return a.chargedUcu
    const model = this.jobChargeModel(job)
    if (model.bounded) return a.chargedUcu
    const ranUs = Math.max(0, this.nowUs - a.startedAtUs)
    return Math.round(model.upfrontUcu * (Math.floor(ranUs / model.chargeWindowUs) + 1))
  }

  /** What an ended attempt's charge settled to; null while it is live. */
  private settledUcu(a: MAttempt): number | null {
    if (a.state !== 'Terminal') return null
    if (!a.trueUp) return a.chargedUcu
    return a.trueUp.kind === 'Refund'
      ? a.chargedUcu - a.trueUp.amountUcu
      : a.chargedUcu + a.trueUp.amountUcu
  }

  /** Ended attempts at their settled cost, a live one at its charge so far. */
  private jobCost(job: MJob): number {
    return job.attempts.reduce((s, id) => {
      const a = this.attempts.get(id)
      return a ? s + (this.settledUcu(a) ?? this.grossCharge(a)) : s
    }, 0)
  }

  private lastOutcome(job: MJob): AttemptOutcome | null {
    const last = job.attempts[job.attempts.length - 1]
    return last ? (this.attempts.get(last)?.outcome ?? null) : null
  }

  buildJobDetail(id: string): JobDetail {
    const job = this.jobOrThrow(id)
    const attempt = this.currentAttempt(job)
    return {
      id: job.id,
      state: job.state,
      spec: {
        image: job.spec.image,
        entrypoint: job.spec.entrypoint ? [...job.spec.entrypoint] : null,
        command: [...job.spec.command],
        env: { ...job.spec.env },
        requests: { ...job.spec.requests },
        priority: job.spec.priority,
        maxRuntimeSeconds: job.spec.maxRuntimeUs === null ? null : secondsOf(job.spec.maxRuntimeUs),
        quotaEntity: job.spec.quotaEntity,
        quotaEntityPath: this.entityPath(job.spec.quotaEntity),
        retry: { ...job.spec.retry },
        preemption: { ...job.spec.preemption },
      },
      submittedAt: at(job.submittedAtUs),
      stateSince: at(this.stateSince(job, attempt)),
      terminalAt: job.terminalAtUs === null ? null : at(job.terminalAtUs),
      retriesUsed: job.retriesUsed,
      abortRequested: job.abortRequested
        ? {
            reason: job.abortRequested.reason,
            requestedAt: at(job.abortRequested.requestedAtUs),
          }
        : null,
      entityChain: this.entityChain(job.spec.quotaEntity),
      attempts: job.attempts.map((aid) => this.attemptView(aid)),
      queue: job.state.kind === 'Queued' ? this.queueExplainer(job) : null,
      accrual: attempt && attempt.state === 'Accruing' ? this.accrualView(attempt) : null,
      cost: this.costReport(job),
      metadata: { ...job.metadata },
    }
  }

  // ---- job metadata (ADR 0042) ---------------------------------------------

  /**
   * Proposes a full-replacement `UpdateJobMetadata`: the whole map is
   * replaced, validated against the limits in `src/lib/job-metadata.ts`.
   * Unknown job -> `NotFound`; a map breaking a limit -> `MockInvalid`.
   * Terminal jobs accept updates like any other (ADR 0042).
   */
  replaceJobMetadata(id: string, metadata: JobMetadata): JobDetail {
    const job = this.jobOrThrow(id)
    const invalidReason = validateMetadataMap(metadata)
    if (invalidReason) throw new MockInvalid(invalidReason)
    job.metadata = { ...metadata }
    return this.buildJobDetail(id)
  }

  /**
   * Proposes a patch `UpdateJobMetadata`: `set` merges over the current map,
   * then `unset` keys are removed. A key in both `set` and `unset` is
   * `MockInvalid`; unsetting an absent key is a no-op, not an error. The
   * resulting map is re-validated against the limits before it is stored.
   */
  updateJobMetadata(id: string, patch: { set?: JobMetadata; unset?: string[] }): JobDetail {
    const job = this.jobOrThrow(id)
    const set = patch.set ?? {}
    const unset = patch.unset ?? []
    const unsetKeys = new Set(unset)
    for (const key of Object.keys(set)) {
      if (unsetKeys.has(key)) {
        throw new MockInvalid(`metadata key "${key}" is both set and unset`)
      }
    }
    const merged: JobMetadata = { ...job.metadata, ...set }
    for (const key of unsetKeys) delete merged[key]
    const invalidReason = validateMetadataMap(merged)
    if (invalidReason) throw new MockInvalid(invalidReason)
    job.metadata = merged
    return this.buildJobDetail(id)
  }

  /** Project one entity to the read-only view (usage rounded at the edge). */
  private entityView(ent: QEntity): QuotaEntityView {
    const ratio = this.overQuotaRatio(ent.usageUcu, ent.quotaUcu)
    return {
      id: ent.id,
      name: ent.name,
      path: this.entityPath(ent.id),
      parent: ent.parent,
      quotaUcu: ent.quotaUcu,
      usageUcu: Math.round(ent.usageUcu),
      overQuotaRatio: ratio,
      penalty: Math.max(1, ratio * ratio),
    }
  }

  /**
   * When the job entered its current state. Seeded jobs are built directly
   * into a state (no event history), so fall back to the best per-state
   * anchor: attempt start for Running, terminal time for terminal states,
   * last recorded transition otherwise.
   */
  private stateSince(job: MJob, attempt: MAttempt | undefined): number {
    if (this.isTerminal(job) && job.terminalAtUs !== null) return job.terminalAtUs
    if (attempt?.state === 'Running' && attempt.startedAtUs != null) return attempt.startedAtUs
    return job.lastTransitionUs
  }

  private entityChain(leafId: string): JobDetail['entityChain'] {
    // Build leaf→root then reverse to root→leaf per the contract.
    const chain: QuotaEntityView[] = []
    let cur: QEntity | undefined = this.entities.get(leafId)
    let depth = 0
    while (cur && depth < MAX_QUOTA_DEPTH) {
      chain.push(this.entityView(cur))
      cur = cur.parent ? this.entities.get(cur.parent) : undefined
      depth += 1
    }
    return chain.reverse()
  }

  private attemptView(id: string): AttemptView {
    const a = this.attempts.get(id)
    if (!a) throw new NotFound(`attempt ${id}`)
    return {
      id: a.id,
      job: a.job,
      node: a.node,
      allocation: a.allocation,
      // Derived at read time, like the real projection (ADR 0044 §3).
      state: a.state === 'Running' && a.preemption ? 'Preempting' : a.state,
      outcome: a.outcome ? { ...a.outcome } : null,
      startedAt: a.startedAtUs === null ? null : at(a.startedAtUs),
      endedAt: a.endedAtUs === null ? null : at(a.endedAtUs),
      rateUcuPerSecond: a.rateUcuPerSecond,
      chargedUcu: this.grossCharge(a),
      settledUcu: this.settledUcu(a),
      trueUp: a.trueUp ? { ...a.trueUp } : null,
      preemptible: a.preemptible,
      preemption: a.preemption
        ? {
            reason: a.preemption.reason,
            forJob: a.preemption.forJob,
            requestedAt: at(a.preemption.requestedAtUs),
            notifiedAt: a.preemption.notifiedAtUs === null ? null : at(a.preemption.notifiedAtUs),
            deadline: a.preemption.deadlineUs === null ? null : at(a.preemption.deadlineUs),
            noticeShortfallSeconds: a.preemption.noticeShortfallSeconds,
          }
        : null,
    }
  }

  private allocView(id: string): AllocationView {
    const a = this.allocs.get(id)
    if (!a) throw new NotFound(`allocation ${id}`)
    return {
      id: a.id,
      job: a.job,
      attempt: a.attempt,
      node: a.node,
      requested: { ...a.requested },
      funded: { ...a.funded },
      state: a.state,
      seq: a.seq,
    }
  }

  private queueExplainer(job: MJob): QueuePositionExplainer {
    const chain = this.penaltyChain(job.spec.quotaEntity)
    const penaltyProduct = this.penaltyProduct(job.spec.quotaEntity)
    const multiplier = this.multiplier(job.spec.priority)
    const ageUs = this.nowUs - job.submittedAtUs
    // Same terms the server serves: the ranking inputs only — no literal
    // queue position, and no age-term total (the scheduler composes that
    // with its own per-class age weights and horizon; see types.ts).
    return {
      multiplier,
      penaltyChain: chain.map((link) => ({ ...link, path: this.entityPath(link.entity) })),
      penaltyProduct,
      ageSeconds: secondsOf(ageUs),
    }
  }

  private accrualView(attempt: MAttempt): AccrualView {
    const alloc = this.allocs.get(attempt.allocation)
    if (!alloc) throw new NotFound(`allocation ${attempt.allocation}`)
    const job = this.jobs.get(attempt.job)
    const frac = (a: number, b: number) => (b > 0 ? Math.min(1, a / b) : 1)
    return {
      allocation: this.allocView(alloc.id),
      fundedFraction: {
        cpu: frac(alloc.funded.cpuMillis, alloc.requested.cpuMillis),
        memory: frac(alloc.funded.memoryBytes, alloc.requested.memoryBytes),
        disk: frac(alloc.funded.diskBytes, alloc.requested.diskBytes),
      },
      projectedStart: job && job.projectedStartUs !== null ? at(job.projectedStartUs) : null,
    }
  }

  /**
   * The upfront-charge model for a job (ADR 0005/0029/0046) — the single
   * source of every cost number shown. The `max_runtime` window (or, when the
   * job declared no bound, one renewal interval) is priced in full at the
   * effective rate at placement; the unused tail is (partly) refunded at
   * true-up.
   */
  private jobChargeModel(job: MJob) {
    const terms = rateTerms(job.spec.requests)
    const base = computeRate(job.spec.requests)
    const bounded = job.spec.maxRuntimeUs !== null
    const priorityMultiplier = this.multiplier(job.spec.priority)
    const unboundedMultiplier = bounded ? 1 : UNBOUNDED_RUNTIME_MULTIPLIER
    const preemptibleMultiplier = this.effectivelyPreemptible(job) ? PREEMPTIBLE_MULTIPLIER : 1
    const effectiveRate = base * priorityMultiplier * unboundedMultiplier * preemptibleMultiplier
    const chargeWindowUs = job.spec.maxRuntimeUs ?? UNBOUNDED_CHARGE_INTERVAL_US
    const upfrontUcu = Math.round(effectiveRate * (chargeWindowUs / SECOND_US))
    const refundFraction = bounded ? REFUND_FRACTION : 1
    return {
      base,
      terms,
      bounded,
      priorityMultiplier,
      unboundedMultiplier,
      preemptibleMultiplier,
      effectiveRate,
      chargeWindowUs,
      upfrontUcu,
      refundFraction,
    }
  }

  private costReport(job: MJob): CostReport {
    const m = this.jobChargeModel(job)
    const chargedUcu = this.totalCharged(job)
    // Settled figures exist only once the job is terminal, and net the
    // attempts' own settlements.
    const actualUcu = this.isTerminal(job) ? this.jobCost(job) : null
    const net = actualUcu === null ? 0 : actualUcu - chargedUcu
    return {
      rateUcuPerSecond: m.base,
      // Unrounded per-dimension µCU/s: disk weights are sub-µCU/s per GiB, so
      // rounding here would zero out the disk term and its derived per-unit rate.
      rateBreakdown: { cpu: m.terms.cpu, memory: m.terms.memory, disk: m.terms.disk },
      priorityMultiplier: m.priorityMultiplier,
      unboundedMultiplier: m.unboundedMultiplier,
      preemptibleMultiplier: m.preemptibleMultiplier,
      effectiveRateUcuPerSecond: m.effectiveRate,
      chargeWindowSeconds: secondsOf(m.chargeWindowUs),
      chargeWindowIsDefault: job.spec.maxRuntimeUs === null,
      estimatedUcu: m.upfrontUcu,
      chargedUcu,
      refundFraction: m.refundFraction,
      actualUcu,
      trueUp:
        net === 0 ? null : { kind: net < 0 ? 'Refund' : 'Surcharge', amountUcu: Math.abs(net) },
    }
  }

  buildJobTimeline(id: string): TimelineEvent[] {
    this.jobOrThrow(id)
    const list = this.jobEvents.get(id) ?? []
    // Always include the synthetic submission at the head. Index 0 sits
    // below every real index, so identity ordering keeps it first.
    const submit: TimelineEvent = {
      index: 0,
      ordinal: 0,
      at: at(this.jobs.get(id)!.submittedAtUs),
      kind: 'JobSubmitted',
      job: id,
    }
    const merged = [
      submit,
      ...this.seededHistory(id),
      ...list.filter((e) => e.kind !== 'JobSubmitted'),
    ]
    // Order by identity `(index, ordinal)`, never by `atUs` (ADR 0032: the
    // stamp is advisory and may run backwards across proposers).
    return merged.sort((a, b) => a.index - b.index || a.ordinal - b.ordinal).map((e) => ({ ...e }))
  }

  /**
   * The events a seeded job would have emitted before the world began. Seeding
   * builds jobs straight into a state, so the ring holds none of them. They
   * share index 0 with the submission, below every real index. The oldest
   * finished jobs get none: their events have aged out, as on a real replica.
   */
  private seededHistory(id: string): TimelineEvent[] {
    const job = this.jobs.get(id)!
    const begun = this.logEpochUs
    if (job.submittedAtUs >= begun) return []
    if (job.terminalAtUs !== null && begun - job.terminalAtUs > 24 * 60 * MINUTE_US) return []
    const rng = new Rng(hashSeed(id + 'timeline'))
    const events: TimelineEvent[] = []
    const push = (atUs: number, body: TimelineEventBody) => {
      if (atUs < begun) events.push({ index: 0, ordinal: events.length + 1, at: at(atUs), ...body })
    }
    const moved = (atUs: number, from: JobState['kind'], to: JobState['kind']) =>
      push(atUs, { kind: 'JobStateChanged', job: id, from, to })

    moved(job.submittedAtUs, 'Submitted', 'Accepted')
    moved(job.submittedAtUs, 'Accepted', 'Queued')
    let queuedAtUs = job.submittedAtUs
    for (const attemptId of job.attempts) {
      const attempt = this.attempts.get(attemptId)
      if (!attempt || attempt.startedAtUs === null) continue
      const scope = { attempt: attempt.id, job: id, node: attempt.node }
      const state = (atUs: number, to: AttemptState) =>
        push(atUs, { kind: 'AttemptStateChanged', ...scope, state: to })
      const waitUs = Math.max(0, attempt.startedAtUs - queuedAtUs)
      const placedAtUs = attempt.startedAtUs - Math.min(waitUs / 2, rng.range(4, 40) * SECOND_US)
      moved(placedAtUs, 'Queued', 'Attempting')
      state(placedAtUs, 'Ready')
      state(placedAtUs, 'Dispatching')
      state(attempt.startedAtUs, 'Running')
      if (attempt.endedAtUs === null) continue
      const last = attemptId === job.attempts[job.attempts.length - 1]
      state(attempt.endedAtUs, 'Terminal')
      moved(attempt.endedAtUs, 'Attempting', last ? job.state.kind : 'Queued')
      queuedAtUs = attempt.endedAtUs
    }
    return events
  }

  /**
   * Usage for one attempt; null = the current (else latest) attempt. Returns
   * the real wire shape (`GetJobUsageResponse`), converting the internal
   * instantaneous ring into cumulative `UsagePoint`s the same way the real
   * server's cgroup-backed counters would report them, so mock and real
   * callers see one contract (see the "Job usage metrics" note in types.ts).
   */
  buildJobUsage(id: string, attemptId: string | null = null): GetJobUsageResponse {
    const job = this.jobOrThrow(id)
    const chosen =
      attemptId ?? jobAttemptId(job.state) ?? job.attempts[job.attempts.length - 1] ?? null
    if (chosen === null) {
      // No attempt to walk — mirrors the server's zero-attempt-job response.
      return { samples: [], sources: [], nextCursor: null }
    }
    const attempt = this.attempts.get(chosen)
    if (!attempt || attempt.job !== id) throw new NotFound(`attempt ${chosen} of job ${id}`)

    if (attempt.usage.length === 0) {
      const availability: UsageAvailability =
        attempt.startedAtUs === null ? 'not_started' : 'available'
      const source: UsageSourceRecord = {
        attempt: attempt.id,
        node: attempt.node,
        availability,
        truncated: false,
        earliestAvailableAt: null,
        reclaimed: null,
        reason: availability === 'not_started' ? 'attempt never reached Running' : null,
      }
      return { samples: [], sources: [source], nextCursor: null }
    }

    // A few finished attempts have had their telemetry deleted, some of them
    // early because the node ran short of disk.
    const fate = hashSeed(attempt.id + 'retention') % 16
    if (attempt.endedAtUs !== null && fate % 8 === 0) {
      const aged = fate === 0
      const source: UsageSourceRecord = {
        attempt: attempt.id,
        node: attempt.node,
        availability: 'expired',
        truncated: false,
        earliestAvailableAt: null,
        reclaimed: aged ? 'age' : 'disk_space',
        reason: aged
          ? `node ${attempt.node} deleted this attempt's metrics at the end of their retention`
          : `node ${attempt.node} deleted this attempt's metrics early, to free disk space`,
      }
      return { samples: [], sources: [source], nextCursor: null }
    }

    const samples = usagePointsFromRing(attempt.id, attempt.usage)
    const source: UsageSourceRecord = {
      attempt: attempt.id,
      node: attempt.node,
      availability: 'available',
      truncated: false,
      earliestAvailableAt: attempt.usage[0]!.t,
      reclaimed: null,
      reason: null,
    }
    return { samples, sources: [source], nextCursor: null }
  }

  // ---- quota entities ------------------------------------------------------

  /** Subtree-inclusive Queued/Running job counts for every entity, one pass. */
  private subtreeJobCounts(): { queued: Map<string, number>; running: Map<string, number> } {
    const queued = new Map<string, number>()
    const running = new Map<string, number>()
    for (const id of this.entities.keys()) {
      queued.set(id, 0)
      running.set(id, 0)
    }
    for (const job of this.jobs.values()) {
      const phase = this.jobPhase(job)
      if (phase !== 'Queued' && phase !== 'Running') continue
      const map = phase === 'Queued' ? queued : running
      let cur: QEntity | undefined = this.entities.get(job.spec.quotaEntity)
      let depth = 0
      while (cur && depth < MAX_QUOTA_DEPTH) {
        map.set(cur.id, (map.get(cur.id) ?? 0) + 1)
        cur = cur.parent ? this.entities.get(cur.parent) : undefined
        depth += 1
      }
    }
    return { queued, running }
  }

  private buildQuotaEntityNode(
    ent: QEntity,
    queuedCount: number,
    runningCount: number,
  ): QuotaEntityNode {
    const ratio = this.overQuotaRatio(ent.usageUcu, ent.quotaUcu)
    return {
      id: ent.id,
      name: ent.name,
      path: this.entityPath(ent.id),
      parent: ent.parent,
      origin: ent.origin,
      principal: ent.principal,
      quotaUcu: ent.quotaUcu,
      usageUcu: Math.max(0, Math.round(ent.usageUcu)),
      overQuotaRatio: ratio,
      penalty: Math.max(1, ratio * ratio),
      createdAt: at(ent.createdAtUs),
      updatedAt: at(ent.updatedAtUs),
      preemptible: ent.preemptible,
      queuedCount,
      runningCount,
    }
  }

  private buildQuotaEntityNodeFor(id: string): QuotaEntityNode {
    const { queued, running } = this.subtreeJobCounts()
    return this.buildQuotaEntityNode(
      this.entities.get(id)!,
      queued.get(id) ?? 0,
      running.get(id) ?? 0,
    )
  }

  listQuotaEntities(): QuotaEntityNode[] {
    const { queued, running } = this.subtreeJobCounts()
    return [...this.entities.values()]
      .map((e) => this.buildQuotaEntityNode(e, queued.get(e.id) ?? 0, running.get(e.id) ?? 0))
      .sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0))
  }

  /** `GET /quota-entities/{ref}`: the ref is an id or a path (ADR 0045). */
  buildQuotaEntityDetail(ref: string): QuotaEntityDetail {
    const id = this.resolveEntityRef(ref)
    const ent = id === null ? undefined : this.entities.get(id)
    if (!ent || id === null) throw new NotFound(`quota entity ${ref}`)
    const { queued, running } = this.subtreeJobCounts()
    const entity = this.buildQuotaEntityNode(ent, queued.get(id) ?? 0, running.get(id) ?? 0)
    const children = this.childrenOf(id)
      .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
      .map((c) => this.buildQuotaEntityNode(c, queued.get(c.id) ?? 0, running.get(c.id) ?? 0))
    return {
      entity,
      chain: this.entityChain(id),
      children,
      stats: this.buildQuotaStats(ent),
    }
  }

  private buildQuotaStats(ent: QEntity): QuotaEntityStats {
    const subtree = this.subtreeEntityIds(ent.id)
    const byState = {} as Record<JobPhase, number>
    for (const s of JOB_PHASES) byState[s] = 0
    let oldestQueuedAgeUs: number | null = null
    let burnRateUcuPerSecond = 0
    for (const job of this.jobs.values()) {
      if (!subtree.has(job.spec.quotaEntity)) continue
      const phase = this.jobPhase(job)
      byState[phase] += 1
      if (phase === 'Queued') {
        const age = this.nowUs - job.submittedAtUs
        if (oldestQueuedAgeUs === null || age > oldestQueuedAgeUs) oldestQueuedAgeUs = age
      } else if (phase === 'Running') {
        const a = this.currentAttempt(job)
        if (a && a.state === 'Running') burnRateUcuPerSecond += a.rateUcuPerSecond
      }
    }
    const cutoff = this.nowUs - CHARGE_WINDOW_US
    const chargedUcu24h = ent.charges
      .filter((c) => c.tUs >= cutoff)
      .reduce((s, c) => s + c.amountUcu, 0)
    return {
      byState,
      oldestQueuedAgeSeconds: oldestQueuedAgeUs === null ? null : secondsOf(oldestQueuedAgeUs),
      burnRateUcuPerSecond,
      chargedUcu24h,
      usageHistory: ent.usageHistory.map((h) => ({ t: at(h.tUs), usageUcu: h.usageUcu })),
    }
  }

  /**
   * Create-or-update upsert mirroring the `ConfigureQuotaEntity` command
   * (ADR 0005/0019/0045): no delete in v1, an update changes the quota only
   * (name and parent are immutable) and preserves accumulated usage; depth
   * is validated on create.
   */
  configureQuotaEntity(input: ConfigureQuotaEntityInput): QuotaEntityNode {
    // The segment grammar is pre-checked like the HTTP handler does (400,
    // before anything is resolved); no trimming — the server takes the name
    // byte for byte.
    const name = input.name
    const nameError = entitySegmentError(name)
    if (nameError) throw new MockInvalid(`InvalidQuotaEntityName: ${nameError}`)
    if (
      !Number.isFinite(input.quotaUcu) ||
      !Number.isInteger(input.quotaUcu) ||
      input.quotaUcu < 1
    ) {
      // A zero quota is refused like the HTTP handler does (ADR 0047).
      throw new MockInvalid('quotaUcu must be a positive integer')
    }
    // `parent` is a ref on the wire (id or path); either way, one that names
    // nothing is a 409 `UnknownQuotaEntity`, naming what was sent.
    const parentId = input.parent === null ? null : this.resolveEntityRef(input.parent)
    if (input.parent !== null && (parentId === null || !this.entities.has(parentId))) {
      throw new MockRejected(`UnknownQuotaEntity: ${input.parent}`)
    }

    if (input.entity !== null) {
      // ---- update ----
      const ent = this.entities.get(input.entity)
      if (!ent) throw new NotFound(`quota entity ${input.entity}`)
      // Name and parent are fixed at creation (ADR 0045): only the quota may
      // change, and a differing name or parent is a 409.
      if (name !== ent.name || parentId !== ent.parent) {
        throw new MockRejected(
          `QuotaEntityImmutable: "${this.entityPath(ent.id)}" (${ent.id}) has a fixed name and parent; only its quota can change`,
        )
      }
      ent.quotaUcu = input.quotaUcu
      if (input.preemptible !== undefined) ent.preemptible = input.preemptible
      ent.updatedAtUs = this.nowUs
      // usageUcu deliberately preserved — reconfiguration is not an amnesty.
      return this.buildQuotaEntityNodeFor(ent.id)
    }

    // ---- create ----
    const depth = parentId ? this.entities.get(parentId)!.depth + 1 : 0
    if (depth > MAX_QUOTA_DEPTH) {
      throw new MockInvalid(`quota entity depth exceeds cap ${MAX_QUOTA_DEPTH}`)
    }
    this.assertNameFree(parentId, name)
    const ent = this.newEntity({
      name,
      parent: parentId,
      quotaUcu: input.quotaUcu,
      usageUcu: 0,
      depth,
      origin: 'configured',
    })
    if (input.preemptible !== undefined) ent.preemptible = input.preemptible
    this.seedEmptyQuotaHistory(ent)
    this.recomputeLeaves()
    return this.buildQuotaEntityNodeFor(ent.id)
  }

  /**
   * Sibling uniqueness (ADR 0045): no two entities with the same parent —
   * roots included — share a name, compared case-sensitively.
   */
  private assertNameFree(parent: string | null, name: string): void {
    const holder = this.childNamed(parent, name)
    if (holder) {
      throw new MockRejected(
        `QuotaEntityNameTaken: "${this.entityPath(holder.id)}" is already held by ${holder.id}`,
      )
    }
  }

  private seedEmptyQuotaHistory(ent: QEntity): void {
    const hist: Array<{ tUs: number; usageUcu: number }> = []
    for (let i = QUOTA_HISTORY_BUCKETS - 1; i >= 0; i -= 1) {
      hist.push({ tUs: this.nowUs - i * QUOTA_BUCKET_US, usageUcu: 0 })
    }
    ent.usageHistory = hist
    ent.charges = []
  }

  buildNodeSummaries(): NodeSummary[] {
    return [...this.nodes.values()].map((n) => this.nodeSummary(n))
  }

  private nodeSummary(node: MNode): NodeSummary {
    const counts = this.nodeCounts(node.id)
    return {
      id: node.id,
      capacity: { ...node.capacity },
      allocated: this.nodeAllocated(node.id),
      used: this.nodeUsedOrNull(node.id),
      labels: { ...node.labels },
      drain: node.drain === null ? null : { ...node.drain },
      agentDraining: node.agentDraining,
      preemptibleOnly: node.preemptibleOnly,
      interruptionDeadline:
        node.interruptionDeadlineUs === null ? null : at(node.interruptionDeadlineUs),
      health: node.health,
      epoch: node.epoch,
      lastHeartbeat: node.lastHeartbeatUs === null ? null : at(node.lastHeartbeatUs),
      runningCount: counts.running,
      accruingCount: counts.accruing,
    }
  }

  buildNodeDetail(id: string): NodeDetail {
    const node = this.nodeOrThrow(id)
    const activeAttempts: AttemptView[] = []
    const accrualQueue: AccrualView[] = []
    for (const attempt of this.attempts.values()) {
      if (attempt.node !== node.id) continue
      if (
        attempt.state === 'Running' ||
        attempt.state === 'Dispatching' ||
        attempt.state === 'Finalizing'
      ) {
        activeAttempts.push(this.attemptView(attempt.id))
      } else if (attempt.state === 'Accruing') {
        accrualQueue.push(this.accrualView(attempt))
      }
    }
    accrualQueue.sort((a, b) => a.allocation.seq - b.allocation.seq)
    return {
      summary: this.nodeSummary(node),
      host: { ...node.host },
      detectedCapacity: { ...node.detectedCapacity },
      activeAttempts,
      accrualQueue,
    }
  }

  buildNodeUtilization(id: string): NodeUtilization {
    const node = this.nodeOrThrow(id)
    return {
      capacity: { ...node.capacity },
      samples: node.utilHistory.map((s) => ({
        t: s.t,
        used: s.used ? { ...s.used } : null,
        allocated: { ...s.allocated },
      })),
    }
  }

  buildCoordinatorStatus(): CoordinatorStatus {
    const leader = this.coordinators.find((c) => c.role === 'Leader') ?? null
    const members: CoordinatorMember[] = this.coordinators.map((c) => ({
      id: c.id,
      addr: c.addr,
      role: c.role,
      voter: c.voter,
      lastApplied: this.raftIndex - c.lagEntries,
      replicationLagEntries: c.lagEntries,
      host: { ...c.host },
      lastSeen: at(c.lastSeenUs),
    }))
    return {
      clusterId: this.clusterId,
      leader: leader ? leader.id : null,
      term: 7,
      knownCommitted: this.raftIndex,
      lastApplied: this.raftIndex - (leader ? leader.lagEntries : 0),
      stateVersion: this.stateVersion,
      // A freshly formed cluster has no snapshot yet — null, not a zeroed
      // stand-in (the page says so instead of showing epoch-relative ages).
      snapshot:
        this.lastSnapshotIndex === null
          ? null
          : {
              sizeBytes: 40 * 1024 * 1024,
              lastIncludedIndex: this.lastSnapshotIndex,
              takenAt: at(this.snapshotTakenAtUs),
              entriesSinceSnapshot: this.raftIndex - this.lastSnapshotIndex,
            },
      stateCounts: {
        jobs: this.jobs.size,
        attempts: this.attempts.size,
        allocations: this.allocs.size,
        nodes: this.nodes.size,
        quotaEntities: this.entities.size,
      },
      members,
    }
  }

  // ---- logs ----------------------------------------------------------------

  buildJobLogs(id: string, cursor: string | null, request: LogRequest): LogPage {
    const job = this.jobOrThrow(id)
    return {
      ...pageLogs(
        this.jobLogLines(job).map(({ level: _level, ...line }) => ({
          ...line,
          stream: 'stdout' as const,
          attempt: this.loggedAttempt(job)?.id ?? null,
        })),
        cursor,
        request,
      ),
      live: !['Succeeded', 'Failed', 'Aborted'].includes(job.state.kind),
    }
  }

  buildNodeLogs(id: string, cursor: string | null, request: LogRequest): LogPage {
    const node = this.nodeOrThrow(id)
    return pageLogs(this.nodeLogLines(node), cursor, request)
  }

  buildCoordinatorLogs(id: CoordinatorId, cursor: string | null, request: LogRequest): LogPage {
    const c = this.coordinators.find((m) => m.id === id)
    if (!c) throw new NotFound(`coordinator ${id}`)
    return pageLogs(this.coordinatorLogLines(c), cursor, request)
  }

  /** The attempt whose output a job's log shows: the current one, or a finished job's last. */
  private loggedAttempt(job: MJob): MAttempt | undefined {
    if (!this.isTerminal(job)) return this.currentAttempt(job)
    const last = job.attempts[job.attempts.length - 1]
    return last === undefined ? undefined : this.attempts.get(last)
  }

  private jobLogLines(job: MJob): MockLogLine[] {
    const rng = new Rng(hashSeed(job.id + 'log'))
    const lines: MockLogLine[] = []
    const push = (tUs: number, level: LogLevel, target: string, message: string) =>
      lines.push({ t: at(tUs), level, target, message })

    // Every job at least acknowledges submission to the coordinator.
    push(job.submittedAtUs, 'info', 'coordinator.admission', 'job submitted, awaiting admission')

    // Container-runtime lines only exist once the current attempt has actually
    // started a container. Submitted/Accepted/Queued have no attempt at all,
    // and a Preparing job's attempt is still Accruing (startedAtUs === null) —
    // none of them have pulled an image or started an entrypoint yet.
    const attempt = this.loggedAttempt(job)
    if (!attempt || attempt.startedAtUs === null) return lines

    const start = attempt.startedAtUs
    const end = job.terminalAtUs ?? this.nowUs
    // Anchor the pull/start sequence to when the container actually started,
    // so it reflects the current attempt rather than the submission time.
    push(start - 9 * SECOND_US, 'info', 'agent.puller', `pulling image ${job.spec.image}`)
    push(start - 5 * SECOND_US, 'info', 'agent.puller', 'image present, extracting layers')
    push(start, 'info', 'agent.runtime', 'created container, starting entrypoint')
    const appLines = rng.int(40, 90)
    let t = start + 3 * SECOND_US
    for (let i = 0; i < appLines && t < end; i += 1) {
      t += rng.range(2 * SECOND_US, 90 * SECOND_US)
      if (t > end) break
      const level = rng.weighted([
        ['info', 8],
        ['debug', 3],
        ['warn', 1],
      ] as const) as LogLevel
      const message = APP_LINES[rng.int(0, APP_LINES.length - 1)] ?? 'working'
      push(t, level, 'app', terminalLine(at(t), level, message))
    }
    const outcome = this.lastOutcome(job)
    if (outcome) {
      if (outcome.kind === 'Exited' && outcome.exitCode === 0) {
        push(end, 'info', 'app', 'done; flushing outputs')
        push(end, 'info', 'agent.runtime', 'container exited code 0')
      } else if (outcome.kind === 'MemoryLimitExceeded') {
        push(end, 'error', 'agent.runtime', 'container OOM-killed (memory.max exceeded)')
      } else {
        push(end, 'error', 'agent.runtime', `container terminated: ${outcome.kind}`)
      }
    }
    return lines
  }

  private nodeLogLines(node: MNode): MockLogLine[] {
    const rng = new Rng(hashSeed(node.id + 'log'))
    const lines: MockLogLine[] = []
    const count = 100 + Math.floor((this.nowUs - this.logEpochUs) / (15 * SECOND_US))
    let t = this.logEpochUs - 100 * 15 * SECOND_US
    for (let i = 0; i < count; i += 1) {
      t += rng.range(8 * SECOND_US, 20 * SECOND_US)
      const roll = rng.float()
      if (roll < 0.55) {
        lines.push({
          t: at(t),
          level: 'debug',
          target: 'agent.heartbeat',
          message: 'heartbeat ack',
        })
      } else if (roll < 0.8) {
        lines.push({
          t: at(t),
          level: 'info',
          target: 'agent.reconcile',
          message: 'reconciled desired allocations',
        })
      } else if (roll < 0.95) {
        lines.push({
          t: at(t),
          level: 'info',
          target: 'agent.alloc',
          message: 'allocation funded → active',
        })
      } else {
        lines.push({
          t: at(t),
          level: 'warn',
          target: 'agent.reconcile',
          message: 'drift detected, resyncing',
        })
      }
    }
    if (node.health === 'Lost') {
      lines.push({
        t: at(this.logEpochUs),
        level: 'error',
        target: 'agent.heartbeat',
        message: 'heartbeat timeout; marking node Lost',
      })
    }
    return lines
  }

  private coordinatorLogLines(c: MCoordinator): MockLogLine[] {
    const rng = new Rng(hashSeed(String(c.id) + 'coordlog'))
    const lines: MockLogLine[] = []
    const count = 100 + Math.floor((this.nowUs - this.logEpochUs) / (10 * SECOND_US))
    let t = this.logEpochUs - 100 * 10 * SECOND_US
    let idx = RAFT_LOG_ORIGIN_INDEX - 100 * 3
    for (let i = 0; i < count; i += 1) {
      t += rng.range(4 * SECOND_US, 14 * SECOND_US)
      idx += rng.int(1, 5)
      const roll = rng.float()
      if (roll < 0.6) {
        lines.push({
          t: at(t),
          level: 'debug',
          target: 'raft.log',
          message: `appended entries up to index ${idx}`,
        })
      } else if (roll < 0.9) {
        lines.push({
          t: at(t),
          level: 'info',
          target: 'raft.commit',
          message: `committed index ${idx}`,
        })
      } else if (roll < 0.97) {
        lines.push({
          t: at(t),
          level: 'info',
          target: 'raft.snapshot',
          message: 'snapshot trigger: log size threshold',
        })
      } else {
        lines.push({
          t: at(t),
          level: 'warn',
          target: 'raft.election',
          message: `election tick; term ${7}`,
        })
      }
    }
    return lines
  }
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

class NotFound extends Error {
  readonly notFound = true
  constructor(what: string) {
    super(`not found: ${what}`)
    this.name = 'MockNotFound'
  }
}

export function isMockNotFound(e: unknown): boolean {
  return typeof e === 'object' && e !== null && 'notFound' in e
}

class MockInvalid extends Error {
  readonly invalid = true
  constructor(message: string) {
    super(message)
    this.name = 'MockInvalid'
  }
}

export function isMockInvalid(e: unknown): boolean {
  return typeof e === 'object' && e !== null && 'invalid' in e
}

/** A well-formed request the state refused — the server's 409 `Rejected`. */
class MockRejected extends Error {
  readonly rejected = true
  constructor(message: string) {
    super(message)
    this.name = 'MockRejected'
  }
}

export function isMockRejected(e: unknown): boolean {
  return typeof e === 'object' && e !== null && 'rejected' in e
}

/**
 * The entity segment for an SSO user (ADR 0045 grammar): the `sub`'s local
 * part with anything outside `[A-Za-z0-9._-]` replaced by `-`. The full
 * `sub` stays on the entity as its `principal`.
 */
function userSegment(sub: string): string {
  const local = sub.split('@')[0] ?? sub
  return local.replace(/[^A-Za-z0-9._-]/g, '-').slice(0, 63)
}

/**
 * Convert one attempt's ring of instantaneous internal samples into the wire
 * `UsagePoint` cumulative-counter shape. CPU is integrated (millicores ×
 * elapsed seconds → cumulative microseconds, exactly what a real cgroup
 * `cpu.stat` counter accumulates); memory and disk are already
 * point-in-time quantities on the wire (`memory_used_bytes`,
 * `disk_writable_bytes`), so they pass through directly, with
 * `disk_image_bytes` fixed at 0 (the mock has no separate image-layer
 * notion). Network/block-IO counters are not simulated — reported as a
 * monotonically increasing but otherwise made-up total, deterministic per
 * attempt so a chart consuming them at least never goes backwards.
 */
function usagePointsFromRing(attempt: string, ring: MockUsageSample[]): UsagePoint[] {
  const points: UsagePoint[] = []
  let cpuUsageTotalUs = 0
  let prevTUs: number | null = null
  let ioTotal = 0
  for (const s of ring) {
    const tUs = s.t.getTime() * 1000
    if (prevTUs !== null) {
      const dtSeconds = Math.max(0, (tUs - prevTUs) / 1_000_000)
      // millicores * seconds = milli-core-seconds; /1000 => core-seconds;
      // *1e6 => microseconds of CPU time. Net multiplier: 1e6/1000 = 1000.
      cpuUsageTotalUs += Math.round(s.cpuMillis * dtSeconds * 1000)
    }
    prevTUs = tUs
    ioTotal += 4096
    points.push({
      attempt,
      at: s.t,
      cpuUsageTotalUs,
      cpuThrottledTotalUs: 0,
      memoryUsedBytes: s.memoryBytes,
      memoryPeakBytes: s.memoryBytes,
      diskWritableBytes: s.diskBytes,
      diskImageBytes: 0,
      netRxBytesTotal: ioTotal,
      netTxBytesTotal: ioTotal,
      blkioReadBytesTotal: ioTotal,
      blkioWriteBytesTotal: ioTotal,
    })
  }
  return points
}

/** Stable content coordinates, chronological output in either walk direction. */
function pageLogs(all: MockLogLine[], cursor: string | null, request: LogRequest): LogPage {
  const counts = new Map<string, number>()
  const ordered = [...all]
    .sort((a, b) => a.t.getTime() - b.t.getTime())
    .map((entry) => {
      const base = `${entry.t.toISOString()}:${entry.target}:${entry.message}`
      const occurrence = counts.get(base) ?? 0
      counts.set(base, occurrence + 1)
      return {
        id: `${base}:${occurrence}`,
        at: entry.t.toISOString(),
        level: entry.level,
        target: entry.target,
        message: entry.message,
        stream: entry.stream ?? null,
        attempt: entry.attempt ?? null,
        truncated: false,
      }
    })
    .filter((entry) => !request.from || entry.at >= request.from)
  const walk = request.order === 'asc' ? ordered : ordered.reverse()
  const position = cursor === null ? -1 : walk.findIndex((entry) => entry.id === cursor)
  if (cursor !== null && position === -1) throw new MockInvalid('unknown log cursor')
  const offset = position + 1
  const page = walk.slice(offset, offset + request.limit)
  return {
    entries: request.order === 'asc' ? page : [...page].reverse(),
    nextCursor: offset + page.length < walk.length ? page.at(-1)!.id : null,
    resumeCursor: page.at(-1)?.id ?? cursor,
    sources: [],
    live: true,
  }
}

/** A line as Rust's `tracing` writes it to a terminal, escape sequences and all. */
function terminalLine(t: Date, level: LogLevel, message: string): string {
  const color = { trace: 35, debug: 34, info: 32, warn: 33, error: 31 }[level]
  const name = level.toUpperCase().padStart(5)
  return `\x1b[2m${t.toISOString()}\x1b[0m \x1b[${color}m${name}\x1b[0m \x1b[1mapp\x1b[0m\x1b[2m:\x1b[0m ${message}`
}

const APP_LINES = [
  'loaded checkpoint from object store',
  'epoch 3 step 1200 loss=0.4821',
  'validation batch complete, acc=0.913',
  'flushing metrics to collector',
  'processed 10000 records',
  'cache hit ratio 0.87',
  'GC pause 12ms',
  'shard 4/8 rebalanced',
  'retrying upstream request (attempt 2)',
  'wrote 512 MiB to scratch volume',
  'step=1840 loss=0.4377 grad_norm=1.204 lr=2.91e-04 tokens_per_s=184223 data_wait_ms=3.1 forward_ms=41.7 backward_ms=88.2 optimizer_ms=12.4 checkpoint=s3://acme-ckpt/run-512/step-1840/model-00003-of-00008.safetensors',
]
