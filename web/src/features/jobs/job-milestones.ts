import type {
  AttemptId,
  AttemptOutcome,
  AttemptView,
  JobDetail,
  NodeId,
  PreemptReason,
  TimelineEvent,
} from '@/api/types'

/** One key moment in a job's life, for the timeline's default view. */
export type Milestone = {
  key: string
  /** Null only for an end whose instant was never recorded. */
  at: Date | null
  /** The phase between the previous milestone and this one. */
  phase: Phase | null
} & (
  | { kind: 'Submitted' }
  | { kind: 'Placed'; node: NodeId; attemptNumber: number }
  | { kind: 'Funded'; node: NodeId }
  /** `node` is null when the milestone before already named it. */
  | { kind: 'Started'; node: NodeId | null; attemptNumber: number }
  | { kind: 'PreemptionRequested'; reason: PreemptReason }
  | { kind: 'AbortRequested'; reason: string | null }
  | {
      kind: 'AttemptEnded'
      attemptNumber: number
      outcome: AttemptOutcome | null
      /** Whole run, given only when a milestone splits the run in two. */
      totalRunSeconds: number | null
    }
  | {
      kind: 'JobEnded'
      state: 'Succeeded' | 'Failed' | 'Aborted'
      outcome: AttemptOutcome | null
      totalRunSeconds: number | null
    }
)

export interface Phase {
  label: PhaseLabel
  seconds: number
}

export type PhaseLabel =
  | 'Queued'
  | 'Requeued'
  /** Submission (or requeue) to start, when the placement instant is unknown. */
  | 'Queued and starting'
  | 'Accruing capacity'
  | 'Starting'
  | 'Running'
  | 'Stopping'

export interface MilestoneTimeline {
  milestones: Milestone[]
  /** What the job is doing now; null once it is terminal. */
  current: Phase | null
}

type MilestoneBody = Milestone extends infer M
  ? M extends Milestone
    ? Omit<M, 'key' | 'phase'>
    : never
  : never

/**
 * A job's key moments and the time spent between them.
 *
 * Built from the job record (submission, attempt start/end stamps, abort and
 * preemption records), which every replica holds for as long as the job
 * exists. The event timeline is a partial window: events age out of the
 * replica's ring, so events only refine the picture (when an attempt was
 * placed, when its capacity was funded) and their absence never hides a
 * milestone.
 *
 * Milestones are in causal order, not sorted by stamp: stamps come from
 * different clocks and may run backwards slightly, in which case the phase
 * reads as zero.
 */
export function buildMilestones(
  job: Pick<JobDetail, 'state' | 'submittedAt' | 'terminalAt' | 'attempts' | 'abortRequested'>,
  events: readonly TimelineEvent[],
  now: Date,
): MilestoneTimeline {
  const milestones: Milestone[] = []
  let since: Date | null = null
  let label: PhaseLabel = 'Queued'

  /** Append a milestone, ending the phase in progress and starting `next`. */
  const push = (body: MilestoneBody, next: PhaseLabel) => {
    const at = body.at
    const phase =
      since !== null && at !== null ? { label, seconds: secondsBetween(since, at) } : null
    milestones.push({ ...body, key: `${milestones.length}:${body.kind}`, phase } as Milestone)
    since = at
    label = next
  }

  const jobEnd =
    job.state.kind === 'Succeeded' || job.state.kind === 'Failed' || job.state.kind === 'Aborted'
      ? job.state.kind
      : null
  const abort = job.abortRequested
  let abortShown = abort === null
  const pushAbort = () => {
    if (abortShown || abort === null) return
    abortShown = true
    push({ kind: 'AbortRequested', at: abort.requestedAt, reason: abort.reason }, 'Stopping')
  }

  push({ kind: 'Submitted', at: job.submittedAt }, 'Queued')

  job.attempts.forEach((attempt, i) => {
    const attemptNumber = i + 1
    const last = i === job.attempts.length - 1
    const { placed, accruing, funded } = placement(events, attempt)

    if (placed !== null) {
      push(
        { kind: 'Placed', at: placed, node: attempt.node, attemptNumber },
        accruing ? 'Accruing capacity' : 'Starting',
      )
      if (accruing && funded !== null) {
        push({ kind: 'Funded', at: funded, node: attempt.node }, 'Starting')
      }
    } else {
      label = 'Queued and starting'
    }

    if (last && abort && (attempt.startedAt === null || abort.requestedAt < attempt.startedAt)) {
      pushAbort()
    }

    let split = false
    if (attempt.startedAt !== null) {
      push(
        {
          kind: 'Started',
          at: attempt.startedAt,
          node: placed === null ? attempt.node : null,
          attemptNumber,
        },
        'Running',
      )
      const preemption = attempt.preemption
      const abortFirst = last && abort && preemption && abort.requestedAt < preemption.requestedAt
      if (abortFirst) pushAbort()
      if (preemption) {
        push(
          { kind: 'PreemptionRequested', at: preemption.requestedAt, reason: preemption.reason },
          'Stopping',
        )
      }
      if (last) pushAbort()
      split =
        preemption !== null || (last && abort !== null && abort.requestedAt >= attempt.startedAt)
    }

    if (attempt.state !== 'Terminal') {
      if (attempt.state === 'Finalizing') label = 'Stopping'
      return
    }
    const totalRunSeconds =
      split && attempt.startedAt !== null && attempt.endedAt !== null
        ? secondsBetween(attempt.startedAt, attempt.endedAt)
        : null
    if (last && jobEnd !== null) {
      push(
        {
          kind: 'JobEnded',
          at: attempt.endedAt ?? job.terminalAt,
          state: jobEnd,
          outcome: attempt.outcome,
          totalRunSeconds,
        },
        label,
      )
    } else {
      push(
        {
          kind: 'AttemptEnded',
          at: attempt.endedAt,
          attemptNumber,
          outcome: attempt.outcome,
          totalRunSeconds,
        },
        'Requeued',
      )
    }
  })

  pushAbort()

  // Ended without an attempt to end it: aborted while queued.
  if (jobEnd !== null && milestones[milestones.length - 1]?.kind !== 'JobEnded') {
    push(
      {
        kind: 'JobEnded',
        at: job.terminalAt,
        state: jobEnd,
        outcome: null,
        totalRunSeconds: null,
      },
      label,
    )
  }

  return {
    milestones,
    current:
      jobEnd === null && since !== null ? { label, seconds: secondsBetween(since, now) } : null,
  }
}

/** When (and how) events say an attempt was placed; nulls where they have aged out. */
function placement(
  events: readonly TimelineEvent[],
  attempt: AttemptView,
): { placed: Date | null; accruing: boolean; funded: Date | null } {
  const states = attemptStates(events, attempt.id)
  const first = states[0]
  const placed = first && (first.state === 'Accruing' || first.state === 'Ready') ? first.at : null
  const accruing = placed !== null && first?.state === 'Accruing'
  const funded = events.find(
    (e) => e.kind === 'AllocationFunded' && e.allocation === attempt.allocation,
  )
  return { placed, accruing, funded: funded?.at ?? null }
}

function attemptStates(events: readonly TimelineEvent[], attempt: AttemptId) {
  return events.flatMap((e) =>
    e.kind === 'AttemptStateChanged' && e.attempt === attempt ? [{ state: e.state, at: e.at }] : [],
  )
}

function secondsBetween(from: Date, to: Date): number {
  return Math.max(0, (to.getTime() - from.getTime()) / 1000)
}
