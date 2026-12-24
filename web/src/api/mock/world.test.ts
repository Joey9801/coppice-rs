import { describe, expect, it } from 'vitest'
import type { JobFilter, ListJobsRequest, Resources } from '../types'
import { isTerminalJobState, jobAttemptId, jobCurrentAttempt } from '../types'
import { validateMetadataMap } from '../../lib/job-metadata'
import { ORG_NAME } from './generate'
import { isMockInvalid, isMockNotFound, isMockRejected, MockWorld } from './world'

const NOW_US = 1_760_000_000_000_000 // pinned "now" so construction is reproducible

function addRes(a: Resources, b: Resources): Resources {
  return {
    cpuMillis: a.cpuMillis + b.cpuMillis,
    memoryBytes: a.memoryBytes + b.memoryBytes,
    diskBytes: a.diskBytes + b.diskBytes,
  }
}

function fits(part: Resources, whole: Resources): boolean {
  return (
    part.cpuMillis <= whole.cpuMillis &&
    part.memoryBytes <= whole.memoryBytes &&
    part.diskBytes <= whole.diskBytes
  )
}

/**
 * Walk every public view the API exposes and assert the coherence invariants
 * documented on MockWorld. Called against a fresh world and a ticked one.
 */
function assertInvariants(world: MockWorld, nowUs: number): void {
  const nodes = world.buildNodeSummaries()
  const nodeIds = new Set(nodes.map((n) => n.id))
  const spotNodes = new Set(nodes.filter((n) => n.preemptibleOnly).map((n) => n.id))
  const entitiesById = new Map(world.listQuotaEntities().map((e) => [e.id, e]))

  // Per-node: allocated (Σ funded of non-Released) ≤ capacity.
  for (const node of nodes) {
    expect(fits(node.allocated, node.capacity)).toBe(true)
  }

  // All jobs, via listJobs with a high limit (a single page, so exhausted).
  const page = world.listJobs({ limit: 1000 })
  const { jobs } = page
  expect(page.nextCursor).toBeNull()

  for (const summary of jobs) {
    const detail = world.buildJobDetail(summary.id)
    const terminal = isTerminalJobState(detail.state)

    // Terminal jobs: outcome + terminalAt ≥ submittedAt. The one honest
    // exception: a job aborted while still queued never had an attempt, so
    // there is no attempt outcome — only the abort request and terminal time.
    if (terminal) {
      expect(detail.terminalAt).not.toBeNull()
      expect(detail.terminalAt!.getTime()).toBeGreaterThanOrEqual(detail.submittedAt.getTime())
      if (detail.attempts.length > 0) expect(summary.outcome).not.toBeNull()
      else expect(detail.state.kind).toBe('Aborted')
    } else {
      expect(detail.terminalAt).toBeNull()
    }

    // Attempt stamps: every terminal attempt carries an authoritative end;
    // a start, when present, precedes it.
    for (const attempt of detail.attempts) {
      if (attempt.state === 'Terminal') {
        expect(attempt.endedAt).not.toBeNull()
        if (attempt.startedAt != null) {
          expect(attempt.startedAt.getTime()).toBeGreaterThanOrEqual(detail.submittedAt.getTime())
          expect(attempt.startedAt.getTime()).toBeLessThanOrEqual(attempt.endedAt!.getTime())
        }
      } else {
        expect(attempt.endedAt).toBeNull()
      }
    }

    // entityChain runs root → leaf, matches parent links, ends at the owner.
    const chain = detail.entityChain
    expect(chain.length).toBeGreaterThan(0)
    expect(chain[0]?.parent).toBeNull()
    const leaf = chain[chain.length - 1]
    expect(leaf?.id).toBe(detail.spec.quotaEntity)
    for (let i = 1; i < chain.length; i += 1) {
      expect(chain[i]?.parent).toBe(chain[i - 1]?.id)
    }

    // Attempts/allocations reference existing jobs and nodes; funded ≤ requested.
    for (const attempt of detail.attempts) {
      expect(attempt.job).toBe(detail.id)
      expect(nodeIds.has(attempt.node)).toBe(true)

      // ADR 0044: an attempt is preemptible only if the job opted in and no
      // entity on its path switched preemption off; spot-only nodes host
      // nothing else.
      if (attempt.preemptible) {
        expect(detail.spec.preemption.preemptible).toBe(true)
        for (const link of chain) expect(entitiesById.get(link.id)?.preemptible).toBe(true)
      }
      if (spotNodes.has(attempt.node)) expect(attempt.preemptible).toBe(true)
    }

    // The retry budget bounds total attempts (maxRetries + the first one).
    // A preempted attempt is a free requeue (ADR 0044 §2), outside the budget.
    const budgeted = detail.attempts.filter((a) => a.outcome?.kind !== 'Preempted')
    expect(budgeted.length).toBeLessThanOrEqual(detail.spec.retry.maxRetries + 1)

    // ADR 0044 §3: `Preempting` is exactly a running attempt with a record.
    for (const attempt of detail.attempts) {
      if (attempt.state === 'Preempting') expect(attempt.preemption).not.toBeNull()
      if (attempt.state === 'Running') expect(attempt.preemption).toBeNull()
      const p = attempt.preemption
      if (p) {
        expect(attempt.preemptible).toBe(true)
        if (p.forJob != null) expect(['Priority', 'Relocation']).toContain(p.reason)
        // Acknowledgement fills notifiedAt, deadline and shortfall together.
        const acked = [p.notifiedAt, p.deadline, p.noticeShortfallSeconds].map((v) => v != null)
        expect(new Set(acked).size).toBe(1)
        if (p.noticeShortfallSeconds != null) {
          expect(p.noticeShortfallSeconds).toBeGreaterThanOrEqual(0)
        }
        if (p.notifiedAt)
          expect(p.notifiedAt.getTime()).toBeGreaterThanOrEqual(p.requestedAt.getTime())
      }
      const o = attempt.outcome
      if (o?.kind === 'Preempted') {
        expect(o.class).toBe('Platform')
        expect(o.reason).toBeDefined()
        expect(p?.reason).toBe(o.reason)
        if (o.forJob !== undefined) expect(['Priority', 'Relocation']).toContain(o.reason)
      } else {
        expect(o?.reason).toBeUndefined()
      }
    }

    // Attempting + attempt Running: exactly one current attempt Running with
    // an Active, fully funded allocation.
    const cur = jobCurrentAttempt(detail)
    if (cur?.state === 'Running' || cur?.state === 'Preempting') {
      expect(jobAttemptId(detail.state)).not.toBeNull()
      const nodeDetail = world.buildNodeDetail(cur.node)
      const active = nodeDetail.activeAttempts.find((a) => a.id === cur.id)
      expect(active).toBeDefined()
    }

    // Queued job: no allocation, a truthful ranking explainer (terms only,
    // never a literal position), no accrual.
    if (detail.state.kind === 'Queued') {
      expect(detail.accrual).toBeNull()
      expect(detail.queue).not.toBeNull()
      const q = detail.queue!
      // A backfill class sits below the default multiplier (ADR 0047).
      expect(q.multiplier).toBeGreaterThan(0)
      expect(q.ageSeconds).toBeGreaterThanOrEqual(0)
      expect(q.penaltyChain.length).toBeGreaterThanOrEqual(1)
      // The penalty product is the product of the chain's links, capped at
      // 10⁶ like each link (ADR 0047), so the explainer is internally
      // consistent and always finite.
      const product = q.penaltyChain.reduce((p, c) => p * c.penalty, 1)
      expect(q.penaltyProduct).toBeCloseTo(Math.min(1e6, product), 9)
      expect(q.penaltyProduct).toBeGreaterThanOrEqual(1)
      expect(q.penaltyProduct).toBeLessThanOrEqual(1e6)
      for (const link of q.penaltyChain) expect(link.penalty).toBeLessThanOrEqual(1e6)
      // No attempt has a live (non-terminal) allocation for a queued job.
      for (const attempt of detail.attempts) {
        expect(attempt.state).toBe('Terminal')
      }
    }

    // Accrual: fundedFraction per dim = funded/requested; projectedStart null or ≥ now.
    if (detail.accrual) {
      const { allocation, fundedFraction, projectedStart } = detail.accrual
      expect(fundedFraction.cpu).toBeCloseTo(
        allocation.funded.cpuMillis / allocation.requested.cpuMillis,
        6,
      )
      expect(fundedFraction.memory).toBeCloseTo(
        allocation.funded.memoryBytes / allocation.requested.memoryBytes,
        6,
      )
      expect(fits(allocation.funded, allocation.requested)).toBe(true)
      // `nowUs` is the simulation clock; the view carries a `Date`.
      if (projectedStart !== null)
        expect(projectedStart.getTime()).toBeGreaterThanOrEqual(nowUs / 1000)
    }

    // An attempt settles exactly when it ends, at its charge less the refund.
    for (const a of detail.attempts) {
      if (a.state !== 'Terminal') {
        expect(a.settledUcu).toBeNull()
        expect(a.trueUp).toBeNull()
        continue
      }
      expect(a.chargedUcu).toBeGreaterThan(0)
      expect(a.settledUcu).toBe(a.chargedUcu - (a.trueUp?.amountUcu ?? 0))
      expect(a.settledUcu).toBeGreaterThanOrEqual(0)
    }
    const sum = (f: (a: (typeof detail.attempts)[number]) => number) =>
      detail.attempts.reduce((s, a) => s + f(a), 0)
    expect(detail.cost.chargedUcu).toBe(sum((a) => a.chargedUcu))
    // The list row, the attempts, and the cost report tell one story.
    expect(summary.costUcu).toBe(sum((a) => a.settledUcu ?? a.chargedUcu))
    if (terminal) {
      expect(detail.cost.actualUcu).toBe(summary.costUcu)
      expect(detail.cost.chargedUcu - (detail.cost.trueUp?.amountUcu ?? 0)).toBe(summary.costUcu)
    } else {
      // Non-terminal cost: no actual/trueUp yet.
      expect(detail.cost.actualUcu).toBeNull()
      expect(detail.cost.trueUp).toBeNull()
    }
  }

  // Every queued job's explainer carries the same truthful terms: the
  // product of its own chain, and no fabricated position fields.
  const queued = jobs.filter((j) => j.state.kind === 'Queued')
  for (const job of queued) {
    const q = world.buildJobDetail(job.id).queue!
    expect(Object.keys(q).sort()).toEqual([
      'ageSeconds',
      'multiplier',
      'penaltyChain',
      'penaltyProduct',
    ])
  }

  // Recompute per-node allocated independently from allocations exposed via
  // node details and compare to the summary (defense in depth on the Σ bound).
  for (const node of nodes) {
    const detail = world.buildNodeDetail(node.id)
    let allocated: Resources = { cpuMillis: 0, memoryBytes: 0, diskBytes: 0 }
    for (const acc of detail.accrualQueue) allocated = addRes(allocated, acc.allocation.funded)
    expect(fits(allocated, node.capacity)).toBe(true)
  }
}

describe('host facts', () => {
  it('describes every node, never advertising more than it detected', () => {
    const world = new MockWorld(NOW_US)
    const nodes = world.buildNodeSummaries()

    for (const node of nodes) {
      const detail = world.buildNodeDetail(node.id)
      const host = detail.host
      expect(host).not.toBeNull()
      expect(host!.os).toMatch(/^(linux|macos)$/)
      expect(host!.logicalCores).toBeGreaterThan(0)
      expect(host!.agentVersion).not.toBe('')

      // An override may withhold capacity; it may never invent it.
      const detected = detail.detectedCapacity!
      expect(fits(node.capacity, detected)).toBe(true)
      // The host's totals agree with what detection reported.
      expect(host!.totalMemoryBytes).toBe(detected.memoryBytes)
      expect(host!.totalDiskBytes).toBe(detected.diskBytes)
    }

    // At least one node advertises less than it detected, so the detail
    // view's advertised-vs-detected split is actually exercised offline.
    const overridden = nodes.filter((n) => {
      const detected = world.buildNodeDetail(n.id).detectedCapacity!
      return detected.cpuMillis !== n.capacity.cpuMillis
    })
    expect(overridden.length).toBeGreaterThan(0)
  })
})

describe('MockWorld construction', () => {
  it('holds all coherence invariants on a fresh world', () => {
    const world = new MockWorld(NOW_US)
    assertInvariants(world, NOW_US)
  })

  it('produces the required mix of job states', () => {
    const world = new MockWorld(NOW_US)
    const stats = world.buildQueueStats()
    expect(stats.byState.Running).toBeGreaterThan(10)
    expect(stats.byState.Queued).toBeGreaterThan(5)
    // Both pre-start phases are exercised: partially funded accruals and
    // fully funded attempts awaiting their start report.
    expect(stats.byState.Accruing).toBeGreaterThan(0)
    expect(stats.byState.Preparing).toBeGreaterThan(0)
    const terminal = stats.byState.Succeeded + stats.byState.Failed + stats.byState.Aborted
    expect(terminal).toBeGreaterThan(100)
    expect(stats.byState.Failed).toBeGreaterThan(0)
  })

  it('seeds a mix of preemption declarations, an off-switch entity, and spot nodes', () => {
    const world = new MockWorld(NOW_US)
    const details = world.listJobs({ limit: 1000 }).jobs.map((j) => world.buildJobDetail(j.id))
    expect(details.some((d) => d.spec.preemption.preemptible)).toBe(true)
    expect(details.some((d) => !d.spec.preemption.preemptible)).toBe(true)
    expect(details.some((d) => d.attempts.some((a) => a.preemptible))).toBe(true)
    // A job that opted in under a switched-off entity is never preemptible.
    const off = new Set(
      world
        .listQuotaEntities()
        .filter((e) => !e.preemptible)
        .map((e) => e.id),
    )
    expect(off.size).toBeGreaterThan(0)
    const underOff = details.filter(
      (d) => d.spec.preemption.preemptible && d.entityChain.some((link) => off.has(link.id)),
    )
    expect(underOff.length).toBeGreaterThan(0)
    for (const d of underOff) {
      for (const a of d.attempts) expect(a.preemptible).toBe(false)
      expect(d.cost.preemptibleMultiplier).toBe(1)
    }
    const spot = world.buildNodeSummaries().filter((n) => n.preemptibleOnly)
    expect(spot.length).toBeGreaterThanOrEqual(1)
  })

  it('seeds preempted and preempting attempts and an interrupted node (ADR 0044 §2–§5)', () => {
    const world = new MockWorld(NOW_US)
    const attempts = world
      .listJobs({ limit: 1000 })
      .jobs.flatMap((j) => world.buildJobDetail(j.id).attempts)

    const preempting = attempts.filter((a) => a.state === 'Preempting')
    expect(preempting.length).toBeGreaterThanOrEqual(1)
    // One notice still in flight, at least one acknowledged against a deadline.
    expect(preempting.some((a) => a.preemption?.notifiedAt == null)).toBe(true)
    expect(preempting.some((a) => a.preemption?.deadline != null)).toBe(true)
    expect(preempting.some((a) => a.preemption?.forJob != null)).toBe(true)

    // The scheduler's victim whose notice is in flight shows the request on
    // its timeline, naming the job it makes way for (ADR 0044 §4).
    const victim = world
      .listJobs({ limit: 1000 })
      .jobs.find((j) =>
        world
          .buildJobDetail(j.id)
          .attempts.some(
            (a) =>
              a.state === 'Preempting' &&
              a.preemption?.reason === 'Priority' &&
              a.preemption.notifiedAt == null,
          ),
      )
    expect(victim).toBeDefined()
    const requested = world.buildJobTimeline(victim!.id).find((e) => e.kind === 'PreemptRequested')
    expect(requested).toMatchObject({ kind: 'PreemptRequested', reason: 'Priority' })

    const preempted = attempts.filter((a) => a.outcome?.kind === 'Preempted')
    expect(preempted.length).toBeGreaterThanOrEqual(1)
    for (const a of preempted) {
      expect(a.state).toBe('Terminal')
      // Charged like any other attempt; the platform's fault, so everything
      // it did not use comes back.
      expect(a.chargedUcu).toBeGreaterThan(0)
      expect(a.trueUp?.kind).toBe('Refund')
      expect(a.settledUcu).toBeLessThan(a.chargedUcu)
    }
    expect(preempted.some((a) => (a.preemption?.noticeShortfallSeconds ?? 0) > 0)).toBe(true)

    // ADR 0044 §7: one deadline-drained node, with a notice shortfall.
    const deadlineDrained = world.buildNodeSummaries().filter((n) => n.drain?.deadline != null)
    expect(deadlineDrained).toHaveLength(1)
    const dd = deadlineDrained[0]!.drain!
    expect(dd.noticeAt!.getTime()).toBeLessThan(dd.deadline!.getTime())
    expect(dd.emptyBy!.getTime()).toBeGreaterThanOrEqual(dd.deadline!.getTime())
    expect(dd.maxNoticeShortfallSeconds).toBeGreaterThan(0)

    const interrupted = world.buildNodeSummaries().filter((n) => n.interruptionDeadline != null)
    expect(interrupted).toHaveLength(1)
    const node = interrupted[0]!
    expect(node.preemptibleOnly).toBe(true)
    // ADR 0044 §5: an interrupted agent announces its drain with the deadline.
    expect(node.agentDraining).toBe(true)
    expect(node.interruptionDeadline!.getTime()).toBeGreaterThan(NOW_US / 1000)
    // Every attempt still running there is preempting for the interruption.
    for (const a of world.buildNodeDetail(node.id).activeAttempts) {
      if (a.state === 'Preempting') expect(a.preemption?.reason).toBe('Interruption')
      expect(a.state).not.toBe('Running')
    }
  })

  it('ends a preempting attempt Preempted at its deadline and requeues the job', () => {
    const world = new MockWorld(NOW_US)
    const ids = world.listJobs({ limit: 1000 }).jobs.map((j) => j.id)
    const target = ids
      .map((id) => world.buildJobDetail(id))
      .find((d) => {
        const cur = jobCurrentAttempt(d)
        return cur?.state === 'Preempting' && cur.preemption?.deadline != null
      })
    expect(target).toBeDefined()
    const attemptId = jobCurrentAttempt(target!)!.id
    const deadlineUs = jobCurrentAttempt(target!)!.preemption!.deadline!.getTime() * 1000
    world.advanceTo(deadlineUs + 2_000_000)

    const after = world.buildJobDetail(target!.id)
    const ended = after.attempts.find((a) => a.id === attemptId)!
    expect(ended.state).toBe('Terminal')
    expect(ended.outcome?.kind).toBe('Preempted')
    expect(ended.preemption).not.toBeNull()
    expect(jobAttemptId(after.state)).not.toBe(attemptId)
    expect(world.buildJobTimeline(target!.id).some((e) => e.kind === 'AttemptNotified')).toBe(true)
  })

  it('reconciles the accruing breakdown with the phase counts', () => {
    const world = new MockWorld(NOW_US)
    const stats = world.buildQueueStats()
    // The separate accruing figure is exactly the Accruing phase's count —
    // one derivation, no subtracted slices that can contradict each other.
    expect(stats.accruing).toBe(stats.byState.Accruing)
    expect(stats.depth).toBe(stats.byState.Queued + stats.accruing)
  })

  it('exercises all three abort stories', () => {
    const world = new MockWorld(NOW_US)
    const aborted = world.listJobs({ limit: 1000 }).jobs.filter((j) => j.state.kind === 'Aborted')
    expect(aborted.length).toBeGreaterThan(0)

    let abortedQueued = 0
    let abortedBeforeStart = 0
    let abortedAfterStart = 0
    for (const summary of aborted) {
      const detail = world.buildJobDetail(summary.id)
      expect(detail.state.kind).toBe('Aborted')
      expect(detail.abortRequested).not.toBeNull()
      if (detail.attempts.length === 0) {
        // Aborted while queued: no attempt, so no attempt outcome.
        abortedQueued += 1
      } else {
        const attempt = detail.attempts[detail.attempts.length - 1]!
        expect(attempt.state).toBe('Terminal')
        expect(attempt.outcome?.kind).toBe('Aborted')
        expect(attempt.endedAt).not.toBeNull()
        if (attempt.startedAt == null) abortedBeforeStart += 1
        else abortedAfterStart += 1
      }
    }
    expect(abortedQueued).toBeGreaterThan(0)
    expect(abortedBeforeStart).toBeGreaterThan(0)
    expect(abortedAfterStart).toBeGreaterThan(0)
  })

  it('pre-seeds a full queue-stats history for sparklines', () => {
    const world = new MockWorld(NOW_US)
    const stats = world.buildQueueStats()
    expect(stats.history.length).toBeGreaterThanOrEqual(60)
    for (let i = 1; i < stats.history.length; i += 1) {
      expect(stats.history[i]!.t.getTime()).toBeGreaterThan(stats.history[i - 1]!.t.getTime())
    }
  })

  it('stamps every event with a unique, monotone (index, ordinal) identity', () => {
    const world = new MockWorld(NOW_US)
    // Advance far enough that ticks emit submissions and transitions.
    world.advanceTo(NOW_US + 120_000_000)

    // Per-job timelines share the same identity ordering, oldest first.
    const { jobs } = world.listJobs({ limit: 1000 })
    const withTimeline = jobs.find((j) => world.buildJobTimeline(j.id).length > 1)
    expect(withTimeline).toBeDefined()
    const timeline = world.buildJobTimeline(withTimeline!.id)
    for (let i = 1; i < timeline.length; i += 1) {
      const [prev, next] = [timeline[i - 1]!, timeline[i]!]
      expect(
        next.index > prev.index || (next.index === prev.index && next.ordinal > prev.ordinal),
      ).toBe(true)
    }
  })

  it('exposes partial usage coverage on cluster capacity (one node has no sampler)', () => {
    const world = new MockWorld(NOW_US)
    const { capacity } = world.buildClusterOverview()
    expect(capacity.totalNodes).toBe(16)
    expect(capacity.reportingNodes).toBeGreaterThan(0)
    expect(capacity.reportingNodes).toBeLessThan(capacity.totalNodes)
  })

  it('has coordinators with a single leader and no snapshot when young', () => {
    const world = new MockWorld(NOW_US)
    const status = world.buildCoordinatorStatus()
    expect(status.members.length).toBe(3)
    expect(status.members.filter((m) => m.role === 'Leader').length).toBe(1)
    // A freshly formed cluster has taken no snapshot yet — null, not zeroed.
    expect(status.snapshot).toBeNull()
    expect(status.stateCounts.nodes).toBe(16)
    // Ids are decimal strings end to end (u64 ids exceed 2^53 as numbers).
    const leader = status.members.find((m) => m.role === 'Leader')!
    expect(status.leader).toEqual(leader.id)
    expect(typeof leader.id).toBe('string')
  })

  it('takes a first snapshot once entries accrue past the log origin', () => {
    const world = new MockWorld(NOW_US)
    world.advanceTo(NOW_US + 120_000_000)
    const status = world.buildCoordinatorStatus()
    expect(status.snapshot).not.toBeNull()
    const { snapshot } = status
    expect(snapshot!.entriesSinceSnapshot).toBeGreaterThan(0)
    expect(snapshot!.lastIncludedIndex).toBeLessThan(status.knownCommitted)
    expect(snapshot!.takenAt!.getTime()).toBeGreaterThan(0) // not the epoch
  })
})

describe('MockWorld determinism', () => {
  it('two worlds from the same seed produce identical listJobs at construction', () => {
    const a = new MockWorld(NOW_US)
    const b = new MockWorld(NOW_US)
    expect(a.listJobs({ limit: 1000 })).toEqual(b.listJobs({ limit: 1000 }))
  })

  it('differs for a different seed', () => {
    const a = new MockWorld(NOW_US, 1)
    const b = new MockWorld(NOW_US, 2)
    expect(a.listJobs({ limit: 1000 })).not.toEqual(b.listJobs({ limit: 1000 }))
  })

  // Deep links (/jobs/:id, /nodes/:id) must survive a page reload, which
  // rebuilds the world at a later wall-clock "now": ids are minted from a
  // seed-driven virtual clock and must not depend on construction time.
  it('mints the same ids regardless of construction time', () => {
    const a = new MockWorld(NOW_US)
    const b = new MockWorld(NOW_US + 3_600_000_000) // one hour later
    const ids = (w: MockWorld) => w.listJobs({ limit: 1000 }).jobs.map((j) => j.id)
    expect(ids(a)).toEqual(ids(b))
    expect(a.buildNodeSummaries().map((n) => n.id)).toEqual(b.buildNodeSummaries().map((n) => n.id))
  })
})

describe('MockWorld simulation', () => {
  it('holds invariants after ~5 minutes of ticks', () => {
    const world = new MockWorld(NOW_US)
    let t = NOW_US
    for (let i = 0; i < 10; i += 1) {
      t += 30 * 1_000_000 // advance in 30s steps
      world.advanceTo(t)
    }
    assertInvariants(world, t)
  })

  // Regression: utilization history must be a stable recording that ticks
  // append to — not a series regenerated (and thus reshuffled) per request.
  it('records node utilization history instead of regenerating it', () => {
    const world = new MockWorld(NOW_US)
    const nodeId = world.buildNodeSummaries()[0]!.id
    const a = world.buildNodeUtilization(nodeId)
    expect(world.buildNodeUtilization(nodeId).samples).toEqual(a.samples)

    // The allocated line steps over the seeded window instead of being flat.
    const distinctAllocs = new Set(a.samples.map((s) => s.allocated.cpuMillis))
    expect(distinctAllocs.size).toBeGreaterThan(1)

    // 5 minutes of ticks → 10 new 30s buckets appended, oldest 10 dropped,
    // and every surviving prior sample preserved verbatim.
    world.advanceTo(NOW_US + 5 * 60_000_000)
    const b = world.buildNodeUtilization(nodeId)
    expect(b.samples.length).toBe(a.samples.length)
    expect(b.samples.slice(0, a.samples.length - 10)).toEqual(a.samples.slice(10))
  })

  // Regression: jobs must dwell in the queue long enough to inspect the
  // queueing UI — admissions are slot- and rate-gated, arrivals slightly
  // outpace service, so a nonempty queue with real wait times persists.
  it('keeps a visible queue with meaningful wait times after 15 minutes', () => {
    const world = new MockWorld(NOW_US)
    const t = NOW_US + 15 * 60_000_000
    world.advanceTo(t)
    const stats = world.buildQueueStats()
    expect(stats.byState.Queued).toBeGreaterThanOrEqual(5)
    expect(stats.oldestQueuedAgeSeconds ?? 0).toBeGreaterThanOrEqual(2 * 60)
  })

  it('advances raft/state version as it ticks', () => {
    const world = new MockWorld(NOW_US)
    const before = world.buildCoordinatorStatus()
    world.advanceTo(NOW_US + 300 * 1_000_000)
    const after = world.buildCoordinatorStatus()
    expect(after.knownCommitted).toBeGreaterThan(before.knownCommitted)
    expect(after.stateVersion).toBeGreaterThan(before.stateVersion)
  })
})

describe('MockWorld filters and lookups', () => {
  it('applies a phase filter and caps the page at the limit', () => {
    const world = new MockWorld(NOW_US)
    const running = world.listJobs({ filter: { phase: { in: ['Running'] } }, limit: 5 })
    expect(running.jobs.length).toBeLessThanOrEqual(5)
    for (const j of running.jobs) {
      expect(j.state.kind).toBe('Attempting')
      expect(j.attemptState).toBe('Running')
    }
    // A full page leaves a cursor to continue from.
    if (running.jobs.length === 5) expect(running.nextCursor).not.toBeNull()
  })

  it('throws a not-found marker for unknown ids', () => {
    const world = new MockWorld(NOW_US)
    expect(() => world.buildJobDetail('job-does-not-exist')).toThrow()
    expect(() => world.buildNodeDetail('node-does-not-exist')).toThrow()
  })

  it('pages logs with an opaque cursor until exhausted', () => {
    const world = new MockWorld(NOW_US)
    const node = world.buildNodeSummaries()[0]!
    let cursor: string | null = null
    let pages = 0
    do {
      const chunk: { nextCursor: string | null } = world.buildNodeLogs(node.id, cursor, {
        order: 'desc',
        limit: 40,
      })
      cursor = chunk.nextCursor
      pages += 1
    } while (cursor && pages < 20)
    expect(pages).toBeGreaterThan(1)
    expect(cursor).toBeNull()
  })
})

describe('MockWorld quota entities', () => {
  it('forms an acyclic tree within depth 32 where every parent exists', () => {
    const world = new MockWorld(NOW_US)
    const entities = world.listQuotaEntities()
    const byId = new Map(entities.map((e) => [e.id, e]))
    for (const ent of entities) {
      if (ent.parent === null) continue
      expect(byId.has(ent.parent)).toBe(true)
      // Walk to a root within the depth cap without revisiting a node.
      const seen = new Set<string>([ent.id])
      let cur = byId.get(ent.parent)
      let depth = 0
      while (cur) {
        expect(seen.has(cur.id)).toBe(false)
        seen.add(cur.id)
        depth += 1
        expect(depth).toBeLessThanOrEqual(32)
        cur = cur.parent ? byId.get(cur.parent) : undefined
      }
    }
  })

  it('auto-populates a users tree with SSO principals and sub-queues', () => {
    const world = new MockWorld(NOW_US)
    const entities = world.listQuotaEntities()
    const usersRoot = entities.find((e) => e.name === 'users')
    expect(usersRoot).toBeDefined()
    expect(usersRoot!.parent).toBeNull()
    expect(usersRoot!.origin).toBe('sso')

    const users = entities.filter((e) => e.parent === usersRoot!.id)
    expect(users.length).toBeGreaterThanOrEqual(5)
    for (const user of users) {
      expect(user.origin).toBe('sso')
      expect(user.principal).not.toBeNull()
      expect(user.name.includes('/')).toBe(false)
      expect(user.path.startsWith('users/')).toBe(true)
      expect(user.path).toBe(`users/${user.name}`)
    }

    // At least one admin-configured sub-queue under an SSO user.
    const subQueues = entities.filter(
      (e) => e.origin === 'configured' && e.parent !== null && users.some((u) => u.id === e.parent),
    )
    expect(subQueues.length).toBeGreaterThanOrEqual(1)
    for (const sq of subQueues) expect(sq.principal).toBeNull()
  })

  it('reports subtree-inclusive counts that agree with listJobs', () => {
    const world = new MockWorld(NOW_US)
    world.advanceTo(NOW_US + 3 * 60_000_000) // some live jobs across the tree
    const entities = world.listQuotaEntities()

    const check = (id: string) => {
      const node = entities.find((e) => e.id === id)!
      const { jobs } = world.listJobs({ filter: { entity: { ref: id } }, limit: 1000 })
      const queued = jobs.filter((j) => j.state.kind === 'Queued').length
      const running = jobs.filter(
        (j) => j.state.kind === 'Attempting' && j.attemptState === 'Running',
      ).length
      expect(node.queuedCount).toBe(queued)
      expect(node.runningCount).toBe(running)
    }

    const root = entities.find((e) => e.name === ORG_NAME)!
    check(root.id) // whole org subtree
    const division = entities.find((e) => e.parent === root.id)!
    check(division.id) // a mid-tree entity
  })

  it('leaves a job-free created entity at zero usage as the world advances', () => {
    const world = new MockWorld(NOW_US)
    const created = world.configureQuotaEntity({
      entity: null,
      parent: null,
      name: 'sandbox',
      quotaUcu: 10_000_000,
    })
    expect(created.usageUcu).toBe(0)
    world.advanceTo(NOW_US + 20 * 60_000_000)
    const after = world.listQuotaEntities().find((e) => e.id === created.id)!
    expect(after.usageUcu).toBe(0)
    expect(after.queuedCount).toBe(0)
    expect(after.runningCount).toBe(0)
  })

  it('round-trips create then update, preserving usage on reconfigure', () => {
    const world = new MockWorld(NOW_US)
    const created = world.configureQuotaEntity({
      entity: null,
      parent: null,
      name: 'team-x',
      quotaUcu: 5_000_000,
    })
    expect(created.origin).toBe('configured')
    expect(world.listQuotaEntities().some((e) => e.id === created.id)).toBe(true)

    const detail = world.buildQuotaEntityDetail(created.id)
    expect(detail.entity.id).toBe(created.id)
    expect(detail.chain[0]?.id).toBe(created.id)

    const updated = world.configureQuotaEntity({
      entity: created.id,
      parent: null,
      name: 'team-x',
      quotaUcu: 9_000_000,
    })
    expect(updated.quotaUcu).toBe(9_000_000)
    expect(updated.createdAt).toEqual(created.createdAt)
  })

  it('rejects invalid configure inputs (name, quota, parent, immutable name/parent)', () => {
    const world = new MockWorld(NOW_US)

    expect(() =>
      world.configureQuotaEntity({ entity: null, parent: null, name: '  ', quotaUcu: 1 }),
    ).toThrow()
    expect(() =>
      world.configureQuotaEntity({ entity: null, parent: null, name: 'ok', quotaUcu: -5 }),
    ).toThrow()

    // Unknown parent → MockRejected (409: a well-formed ref naming nothing).
    try {
      world.configureQuotaEntity({ entity: null, parent: 'quota-nope', name: 'ok', quotaUcu: 1 })
      expect.unreachable('unknown parent should throw')
    } catch (e) {
      expect(isMockRejected(e)).toBe(true)
    }

    // An SSO identity's rename → QuotaEntityImmutable; quota-only change allowed.
    const user = world.listQuotaEntities().find((e) => e.origin === 'sso' && e.principal !== null)!
    try {
      world.configureQuotaEntity({
        entity: user.id,
        parent: user.parent,
        name: 'renamed',
        quotaUcu: user.quotaUcu,
      })
      expect.unreachable('sso rename should throw')
    } catch (e) {
      expect(isMockRejected(e)).toBe(true)
      expect((e as Error).message).toMatch(/^QuotaEntityImmutable/)
    }
    const bumped = world.configureQuotaEntity({
      entity: user.id,
      parent: user.parent,
      name: user.name,
      quotaUcu: user.quotaUcu + 1_000_000,
    })
    expect(bumped.quotaUcu).toBe(user.quotaUcu + 1_000_000)
  })

  it('throws a not-found marker for an unknown entity detail', () => {
    const world = new MockWorld(NOW_US)
    try {
      world.buildQuotaEntityDetail('quota-does-not-exist')
      expect.unreachable('unknown entity should throw')
    } catch (e) {
      expect(isMockNotFound(e)).toBe(true)
    }
  })

  // Simulates a long stretch of world time; comfortably exceeds the 5s
  // default on slow CI runners, so it gets an explicit budget.
  it('auto-mints new users over time but never past the cap', { timeout: 30_000 }, () => {
    const world = new MockWorld(NOW_US)
    const usersRoot = world.listQuotaEntities().find((e) => e.name === 'users')!
    const before = world.listQuotaEntities().filter((e) => e.parent === usersRoot.id).length

    let t = NOW_US
    for (let i = 0; i < 30; i += 1) {
      t += 10 * 60_000_000 // 10 minutes per step
      world.advanceTo(t)
    }
    const after = world.listQuotaEntities().filter((e) => e.parent === usersRoot.id).length
    expect(after).toBeGreaterThan(before)
    expect(after).toBeLessThanOrEqual(15)
  })

  it('keeps every usage-history ring bounded and time-ordered', () => {
    const world = new MockWorld(NOW_US)
    world.advanceTo(NOW_US + 10 * 60_000_000)
    for (const ent of world.listQuotaEntities()) {
      const hist = world.buildQuotaEntityDetail(ent.id).stats.usageHistory
      expect(hist.length).toBeGreaterThan(0)
      expect(hist.length).toBeLessThanOrEqual(120)
      for (let i = 1; i < hist.length; i += 1) {
        expect(hist[i]!.t.getTime()).toBeGreaterThan(hist[i - 1]!.t.getTime())
      }
    }
  })
})

describe('MockWorld listJobs semantics', () => {
  const allJobs = (w: MockWorld) => w.listJobs({ limit: 1000 }).jobs

  it('orders jobs by id descending (UUIDv7 ⇒ newest first) and exhausts at null', () => {
    const world = new MockWorld(NOW_US)
    const ids = allJobs(world).map((j) => j.id)
    const sorted = [...ids].sort((a, b) => (a < b ? 1 : a > b ? -1 : 0))
    expect(ids).toEqual(sorted)
    expect(world.listJobs({ limit: 1000 }).nextCursor).toBeNull()
  })

  it('reports null cursor when the page fills exactly at the low end', () => {
    const world = new MockWorld(NOW_US)
    const total = allJobs(world).length
    // Null iff exhausted: an exact fill is exhausted, never a trailing empty
    // page behind a dangling cursor.
    const page = world.listJobs({ limit: total })
    expect(page.jobs).toHaveLength(total)
    expect(page.nextCursor).toBeNull()
  })

  it('pages by keyset with no skip or duplicate until exhausted', () => {
    const world = new MockWorld(NOW_US)
    const seen: string[] = []
    let cursor: string | undefined
    let pages = 0
    for (;;) {
      const page = world.listJobs({ limit: 40, cursor })
      seen.push(...page.jobs.map((j) => j.id))
      pages += 1
      if (page.nextCursor === null) break
      cursor = page.nextCursor
      if (pages > 1000) throw new Error('pagination did not terminate')
    }
    expect(pages).toBeGreaterThan(1)
    expect(new Set(seen).size).toBe(seen.length) // no duplicates
    expect(seen).toEqual(allJobs(world).map((j) => j.id)) // no skips, same order
  })

  it('continues from a cursor with no skip/dup when a job is inserted at the head', () => {
    const world = new MockWorld(NOW_US)
    const page1 = world.listJobs({ limit: 10 })
    expect(page1.nextCursor).not.toBeNull()
    const p1 = page1.jobs.map((j) => j.id)

    // Advance until a newer job (larger id) lands at the head of the ordering.
    let t = NOW_US
    do {
      t += 30 * 1_000_000
      world.advanceTo(t)
    } while (allJobs(world)[0]!.id <= p1[0]! && t < NOW_US + 30 * 60_000_000)
    expect(allJobs(world)[0]!.id > p1[0]!).toBe(true)

    const page2 = world.listJobs({ limit: 10, cursor: page1.nextCursor! })
    const p2 = page2.jobs.map((j) => j.id)
    const cursorId = page1.nextCursor!.slice('v1:'.length)
    for (const id of p2) expect(id < cursorId).toBe(true) // strictly below cursor
    expect(p1.some((id) => p2.includes(id))).toBe(false) // disjoint (no dup)

    // The head-inserted jobs sort above p1[0]; from p1[0] down the region is
    // unchanged, so the two pages sit contiguously (no skip across the seam).
    const full = allJobs(world).map((j) => j.id)
    const start = full.indexOf(p1[0]!)
    expect(start).toBeGreaterThanOrEqual(0)
    expect(full.slice(start, start + p1.length + p2.length)).toEqual([...p1, ...p2])
  })

  it('matches each leaf filter', () => {
    const world = new MockWorld(NOW_US)
    const jobs = allJobs(world)
    const big = 1000

    // phase
    for (const j of world.listJobs({ filter: { phase: { in: ['Running'] } }, limit: big }).jobs) {
      expect(j.attemptState).toBe('Running')
    }

    // node = the current attempt's node
    const running = jobs.find((j) => j.attemptState === 'Running')!
    const byNode = world.listJobs({ filter: { node: running.node! }, limit: big }).jobs
    expect(byNode.length).toBeGreaterThan(0)
    for (const j of byNode) expect(j.node).toBe(running.node)

    // image contains / equals
    const img = jobs[0]!.image
    const contains = world.listJobs({
      filter: { image: { contains: img.slice(0, 4) } },
      limit: big,
    })
    expect(contains.jobs.some((j) => j.id === jobs[0]!.id)).toBe(true)
    for (const j of world.listJobs({ filter: { image: { equals: img } }, limit: big }).jobs) {
      expect(j.image).toBe(img)
    }

    // id in
    const wantIds = jobs.slice(0, 3).map((j) => j.id)
    const byId = world.listJobs({ filter: { id: { in: wantIds } }, limit: big }).jobs
    expect(byId.map((j) => j.id).sort()).toEqual([...wantIds].sort())

    // search over id OR image
    const needle = jobs[0]!.id.slice(-6)
    const bySearch = world.listJobs({ filter: { search: needle }, limit: big }).jobs
    expect(bySearch.some((j) => j.id === jobs[0]!.id)).toBe(true)

    // submitted: after inclusive (≥), before exclusive (<)
    const mid = jobs[Math.floor(jobs.length / 2)]!.submittedAt
    for (const j of world.listJobs({ filter: { submitted: { after: mid } }, limit: big }).jobs) {
      expect(j.submittedAt.getTime()).toBeGreaterThanOrEqual(mid.getTime())
    }
    for (const j of world.listJobs({ filter: { submitted: { before: mid } }, limit: big }).jobs) {
      expect(j.submittedAt.getTime()).toBeLessThan(mid.getTime())
    }

    // requests bound (inclusive)
    const heavy = world.listJobs({
      filter: { requests: { resource: 'cpuMillis', min: 8000 } },
      limit: big,
    }).jobs
    for (const j of heavy) {
      expect(world.buildJobDetail(j.id).spec.requests.cpuMillis).toBeGreaterThanOrEqual(8000)
    }
  })

  it('evaluates nested any-of-all combinators (and not)', () => {
    const world = new MockWorld(NOW_US)
    const filter: JobFilter = {
      any: [
        {
          all: [
            { phase: { in: ['Running'] } },
            { not: { requests: { resource: 'cpuMillis', max: 999 } } },
          ],
        },
        { phase: { in: ['Succeeded'] } },
      ],
    }
    const rows = world.listJobs({ filter, limit: 1000 }).jobs
    for (const j of rows) {
      const cpu = world.buildJobDetail(j.id).spec.requests.cpuMillis
      const armA = j.attemptState === 'Running' && cpu > 999
      const armB = j.state.kind === 'Succeeded'
      expect(armA || armB).toBe(true)
    }
    expect(rows.some((j) => j.state.kind === 'Succeeded')).toBe(true)
  })

  it('scopes entity filters subtree vs exact', () => {
    const world = new MockWorld(NOW_US)
    const entities = world.listQuotaEntities()
    const root = entities.find((e) => e.name === ORG_NAME)!

    const subtree = world.listJobs({ filter: { entity: { ref: root.id } }, limit: 1000 }).jobs
    const exact = world.listJobs({
      filter: { entity: { ref: root.id, scope: 'exact' } },
      limit: 1000,
    }).jobs
    expect(subtree.length).toBeGreaterThan(0)
    expect(exact.length).toBe(0) // the root owns no jobs directly

    // A job's own (leaf) entity: exact === subtree (a leaf has no descendants).
    const leafId = world.buildJobDetail(subtree[0]!.id).spec.quotaEntity
    const leafExact = world.listJobs({
      filter: { entity: { ref: leafId, scope: 'exact' } },
      limit: 1000,
    }).jobs
    const leafSub = world.listJobs({ filter: { entity: { ref: leafId } }, limit: 1000 }).jobs
    expect(leafExact.length).toBeGreaterThan(0)
    expect(leafExact.map((j) => j.id).sort()).toEqual(leafSub.map((j) => j.id).sort())

    // An unknown but well-formed entity id matches nothing (not an error).
    const unknownId = 'quota-00000000-0000-0000-0000-000000000000'
    expect(world.listJobs({ filter: { entity: { ref: unknownId } } }).jobs).toEqual([])

    // An unresolvable path is invalid (a human-typed lookup, not a client id).
    expect(() => world.listJobs({ filter: { entity: { ref: 'no/such/path' } } })).toThrow()
  })

  it('rejects invalid filters, cursors, and limits with InvalidArgument', () => {
    const world = new MockWorld(NOW_US)
    const invalid = (req: unknown) => {
      try {
        world.listJobs(req as ListJobsRequest)
        expect.unreachable('expected an InvalidArgument')
      } catch (e) {
        expect(isMockInvalid(e)).toBe(true)
      }
    }

    // Nine-deep nesting exceeds the depth-8 cap; a 65-node tree exceeds the
    // 64-node cap.
    let deep: JobFilter = { phase: { in: ['Running'] } }
    for (let i = 0; i < 8; i += 1) deep = { not: deep }
    invalid({ filter: deep })
    invalid({
      filter: { all: Array.from({ length: 64 }, () => ({ phase: { in: ['Running'] } })) },
    })

    invalid({ filter: { any: [] } }) // empty combinator
    invalid({ filter: { all: [] } })
    invalid({ filter: { phase: { in: [] } } }) // empty in
    invalid({ filter: { phase: { in: ['Nope'] } } }) // unknown phase
    invalid({ filter: { id: { in: [] } } })
    invalid({ filter: { id: { in: ['not-a-job'] } } }) // malformed id
    invalid({ filter: { id: { in: ['job-garbage'] } } }) // prefix without a uuid
    invalid({ filter: { image: {} } }) // image needs exactly one op
    invalid({ filter: { image: { contains: 'x', equals: 'y' } } })
    invalid({ filter: { submitted: {} } }) // needs a bound
    invalid({ filter: { submitted: { after: new Date(2_000), before: new Date(1_000) } } })
    invalid({ filter: { requests: { resource: 'cpuMillis' } } }) // needs a bound
    invalid({ filter: { requests: { resource: 'nope', min: 1 } } }) // unknown resource
    invalid({ filter: { requests: { resource: 'cpuMillis', min: 10, max: 5 } } })
    invalid({ filter: { unknown: true } }) // unknown node key
    invalid({ filter: { phase: { in: ['Running'] }, node: 'node-x' } }) // two keys

    invalid({ cursor: 'nope' }) // not a v1: token
    invalid({ cursor: 'v1:not-a-job' }) // token payload is not a job id
    invalid({ cursor: 'v1:job-garbage' }) // prefixed but not uuid-backed
    invalid({ limit: 0 })
    invalid({ limit: 1001 })
  })
})

describe('MockWorld job metadata (ADR 0042)', () => {
  const allJobs = (w: MockWorld) => w.listJobs({ limit: 1000 }).jobs

  it('generates every job map within the ADR limits, with some jobs carrying metadata', () => {
    const world = new MockWorld(NOW_US)
    const jobs = allJobs(world)
    let withMetadata = 0
    for (const j of jobs) {
      expect(validateMetadataMap(j.metadata)).toBeNull()
      for (const v of Object.values(j.metadata)) expect(typeof v).toBe('string')
      if (Object.keys(j.metadata).length > 0) withMetadata += 1
      // JobDetail's projection must agree with the summary's.
      expect(world.buildJobDetail(j.id).metadata).toEqual(j.metadata)
    }
    expect(withMetadata).toBeGreaterThan(0)
    expect(withMetadata).toBeLessThan(jobs.length)
  })

  it('matches metadata presence', () => {
    const world = new MockWorld(NOW_US)
    const named = allJobs(world).filter((j) => 'name' in j.metadata)
    expect(named.length).toBeGreaterThan(0)
    const rows = world.listJobs({ filter: { metadata: { key: 'name' } }, limit: 1000 }).jobs
    expect(rows.map((j) => j.id).sort()).toEqual(named.map((j) => j.id).sort())
  })

  it('matches equals byte for byte, case-sensitively', () => {
    const world = new MockWorld(NOW_US)
    const named = allJobs(world).find((j) => j.metadata.name !== undefined)!
    const name = named.metadata.name!
    const rows = world.listJobs({
      filter: { metadata: { key: 'name', equals: name } },
      limit: 1000,
    }).jobs
    expect(rows.some((j) => j.id === named.id)).toBe(true)
    for (const j of rows) expect(j.metadata.name).toBe(name)

    // Case-sensitive: the upper-cased spelling is a different value.
    const upper = world.listJobs({
      filter: { metadata: { key: 'name', equals: name.toUpperCase() } },
      limit: 1000,
    }).jobs
    expect(upper).toEqual([])
  })

  it('rejects invalid metadata filter leaves with InvalidArgument', () => {
    const world = new MockWorld(NOW_US)
    const invalid = (leaf: unknown) => {
      try {
        world.listJobs({ filter: { metadata: leaf } as never, limit: 10 })
        expect.unreachable('expected an InvalidArgument')
      } catch (e) {
        expect(isMockInvalid(e)).toBe(true)
      }
    }
    invalid({ key: '' }) // empty key
    invalid({ key: 'has spaces' }) // bad charset
    invalid({ key: 'name', equals: 3 }) // non-string operand
  })

  it('replaces the whole map, and a no-op update succeeds', () => {
    const world = new MockWorld(NOW_US)
    const job = allJobs(world)[0]!
    const detail = world.replaceJobMetadata(job.id, { a: 'one', b: 'two' })
    expect(detail.metadata).toEqual({ a: 'one', b: 'two' })

    const replaced = world.replaceJobMetadata(job.id, { c: 'three' })
    expect(replaced.metadata).toEqual({ c: 'three' }) // whole map swapped, not merged

    const unchanged = world.updateJobMetadata(job.id, {})
    expect(unchanged.metadata).toEqual({ c: 'three' })
  })

  it('patches: set adds/overwrites, unset removes, absent unset is a no-op', () => {
    const world = new MockWorld(NOW_US)
    const job = allJobs(world)[0]!
    world.replaceJobMetadata(job.id, { keep: 'one', drop: 'two' })

    const patched = world.updateJobMetadata(job.id, {
      set: { keep: 'ninety-nine', added: 'x' },
      unset: ['drop', 'never-existed'],
    })
    expect(patched.metadata).toEqual({ keep: 'ninety-nine', added: 'x' })
  })

  it('accepts an empty value', () => {
    const world = new MockWorld(NOW_US)
    const job = allJobs(world)[0]!
    expect(world.replaceJobMetadata(job.id, { flag: '' }).metadata).toEqual({ flag: '' })
  })

  it('rejects a key present in both set and unset', () => {
    const world = new MockWorld(NOW_US)
    const job = allJobs(world)[0]!
    try {
      world.updateJobMetadata(job.id, { set: { dup: 'x' }, unset: ['dup'] })
      expect.unreachable('expected an InvalidArgument')
    } catch (e) {
      expect(isMockInvalid(e)).toBe(true)
    }
  })

  it('rejects an oversized/invalid key or value on set or replace', () => {
    const world = new MockWorld(NOW_US)
    const job = allJobs(world)[0]!
    const invalid = (fn: () => void) => {
      try {
        fn()
        expect.unreachable('expected an InvalidArgument')
      } catch (e) {
        expect(isMockInvalid(e)).toBe(true)
      }
    }
    invalid(() => world.updateJobMetadata(job.id, { set: { 'bad key!': 'x' } }))
    invalid(() => world.replaceJobMetadata(job.id, { [`k${'x'.repeat(64)}`]: 'x' }))
    invalid(() => world.replaceJobMetadata(job.id, { note: 'x'.repeat(1025) }))
  })

  it('surfaces an unknown job as not-found for both mutations', () => {
    const world = new MockWorld(NOW_US)
    try {
      world.replaceJobMetadata('job-does-not-exist', {})
      expect.unreachable('unknown job should throw')
    } catch (e) {
      expect(isMockNotFound(e)).toBe(true)
    }
    try {
      world.updateJobMetadata('job-does-not-exist', { set: { a: 'x' } })
      expect.unreachable('unknown job should throw')
    } catch (e) {
      expect(isMockNotFound(e)).toBe(true)
    }
  })

  it('accepts metadata updates on a terminal job', () => {
    const world = new MockWorld(NOW_US)
    const terminal = allJobs(world).find((j) =>
      ['Succeeded', 'Failed', 'Aborted'].includes(j.state.kind),
    )!
    const detail = world.replaceJobMetadata(terminal.id, { note: 'root cause: OOM' })
    expect(detail.metadata).toEqual({ note: 'root cause: OOM' })
  })
})

describe('mock directional logs', () => {
  it('rejects unknown and out-of-range cursors instead of replaying history', () => {
    const world = new MockWorld(NOW_US)
    const id = world.buildNodeSummaries()[0]!.id
    expect(() => world.buildNodeLogs(id, 'unknown', { order: 'desc', limit: 40 })).toThrow(
      'unknown log cursor',
    )
    const head = world.buildNodeLogs(id, null, { order: 'asc', limit: 1 })
    expect(() =>
      world.buildNodeLogs(id, head.resumeCursor, {
        order: 'asc',
        limit: 40,
        from: '2099-01-01T00:00:00Z',
      }),
    ).toThrow('unknown log cursor')
  })

  it('returns chronological head/tail windows with stable identities across overlaps', () => {
    const world = new MockWorld(NOW_US)
    const id = world.buildNodeSummaries()[0]!.id
    const head = world.buildNodeLogs(id, null, { order: 'asc', limit: 1000 })
    const tail = world.buildNodeLogs(id, null, { order: 'desc', limit: 5 })
    expect(tail.entries.map((e) => e.id)).toEqual(head.entries.slice(-5).map((e) => e.id))
    const older = world.buildNodeLogs(id, tail.nextCursor, { order: 'desc', limit: 5 })
    expect(Date.parse(older.entries.at(-1)!.at)).toBeLessThanOrEqual(
      Date.parse(tail.entries[0]!.at),
    )
    const newer = world.buildNodeLogs(id, null, {
      order: 'asc',
      limit: 200,
      from: tail.entries.at(-1)!.at,
    })
    expect(newer.entries[0]!.id).toBe(tail.entries.at(-1)!.id)
    expect(new Set(head.entries.map((e) => e.id)).size).toBe(head.entries.length)
    world.advanceTo(NOW_US + 30_000_000)
    const later = world.buildNodeLogs(id, null, { order: 'asc', limit: 1000 })
    expect(later.entries.slice(0, head.entries.length).map((e) => e.id)).toEqual(
      head.entries.map((e) => e.id),
    )
  })
})

describe('mock queue scoring (ADR 0047)', () => {
  // `score` and `penaltyProduct` are private: the mock ranks inside its own
  // tick, so reach in through a structural view rather than widening the API.
  interface ScoringJob {
    spec: { priority: number; quotaEntity: string }
    submittedAtUs: number
  }
  interface ScoringView {
    jobs: Map<string, ScoringJob>
    score(job: ScoringJob): number
    penaltyProduct(entityId: string): number
  }
  interface EntityUsage {
    parent: string | null
    usageUcu: number
    quotaUcu: number
  }
  const HOUR = 3_600_000_000
  const H = 24 * HOUR

  function setup() {
    const view = new MockWorld(NOW_US) as unknown as ScoringView
    const base = [...view.jobs.values()][0]!
    const job = (priority: number, ageUs: number): ScoringJob => ({
      ...base,
      spec: { ...base.spec, priority },
      submittedAtUs: NOW_US - ageUs,
    })
    return { view, job, p: view.penaltyProduct(base.spec.quotaEntity) }
  }

  it('divides the whole numerator, age credit included, by the penalty', () => {
    const { view, job, p } = setup()
    // Default class: m = 1, w_age = 0.5 per horizon.
    expect(view.score(job(0, 0))).toBeCloseTo(1 / p, 12)
    expect(view.score(job(0, 2 * H))).toBeCloseTo((1 + 0.5 * 2) / p, 12)
  })

  it('never ages a backfill class, so fresh default work stays ahead', () => {
    const { view, job } = setup()
    const weeksOldBackfill = view.score(job(-1, 30 * 24 * HOUR))
    expect(weeksOldBackfill).toBe(view.score(job(-1, 0)))
    expect(view.score(job(0, 0))).toBeGreaterThan(weeksOldBackfill)
  })

  it('caps the penalty product at 10⁶', () => {
    const { view, job } = setup()
    const entities = (view as unknown as { entities: Map<string, EntityUsage> }).entities
    const leaf = job(0, 0).spec.quotaEntity
    // 10⁴× over quota is a 10⁸ quadratic penalty, far past the ceiling.
    let cur = entities.get(leaf)
    while (cur) {
      cur.usageUcu = cur.quotaUcu * 10_000
      cur = cur.parent ? entities.get(cur.parent) : undefined
    }
    expect(view.penaltyProduct(leaf)).toBe(1e6)
    expect(view.score(job(0, 0))).toBe(1 / 1e6)
  })
})

describe('MockWorld interval charging', () => {
  it('charges a live unbounded attempt for every interval it has begun', () => {
    const world = new MockWorld(NOW_US)
    const jobs = world.listJobs({ limit: 1000 }).jobs.map((j) => world.buildJobDetail(j.id))
    const renewed = jobs.filter(
      (j) => j.cost.chargeWindowIsDefault && j.cost.chargedUcu > j.cost.estimatedUcu,
    )
    expect(renewed.some((j) => j.state.kind === 'Attempting')).toBe(true)
  })
})
