import { describe, expect, it } from 'vitest'
import type { AttemptView, JobDetail, TimelineEvent, TimelineEventBody } from '@/api/types'
import { buildMilestones } from './job-milestones'

const at = (seconds: number) => new Date(Date.UTC(2026, 0, 1) + seconds * 1000)

function attempt(n: number, extra: Partial<AttemptView> = {}): AttemptView {
  return {
    id: `attempt-${n}`,
    job: 'job-1',
    node: `node-${n}`,
    allocation: `alloc-${n}`,
    state: 'Running',
    outcome: null,
    startedAt: null,
    endedAt: null,
    preemption: null,
    ...extra,
  } as AttemptView
}
function job(extra: Partial<JobDetail>) {
  return {
    state: { kind: 'Queued' },
    submittedAt: at(0),
    terminalAt: null,
    attempts: [],
    abortRequested: null,
    ...extra,
  } as JobDetail
}
let index = 0
const event = (seconds: number, body: TimelineEventBody): TimelineEvent => ({
  index: (index += 1),
  ordinal: 0,
  at: at(seconds),
  ...body,
})
const attemptState = (seconds: number, n: number, state: 'Accruing' | 'Ready') =>
  event(seconds, {
    kind: 'AttemptStateChanged',
    attempt: `attempt-${n}`,
    job: 'job-1',
    node: `node-${n}`,
    state,
  })
const ok = { kind: 'Exited', exitCode: 0, class: 'Success' } as const

/** `kind` for the first milestone, `Phase seconds -> kind` after it. */
function outline(t: ReturnType<typeof buildMilestones>): string[] {
  return [
    ...t.milestones.map((m) =>
      m.phase ? `${m.phase.label} ${m.phase.seconds} -> ${m.kind}` : m.kind,
    ),
    ...(t.current ? [`${t.current.label} ${t.current.seconds}`] : []),
  ]
}

describe('buildMilestones', () => {
  it('times queueing, starting and running for a simple job', () => {
    const j = job({
      state: { kind: 'Succeeded' },
      terminalAt: at(100),
      attempts: [
        attempt(1, { state: 'Terminal', startedAt: at(40), endedAt: at(100), outcome: ok }),
      ],
    })
    expect(outline(buildMilestones(j, [attemptState(30, 1, 'Ready')], at(500)))).toEqual([
      'Submitted',
      'Queued 30 -> Placed',
      'Starting 10 -> Started',
      'Running 60 -> JobEnded',
    ])
  })

  it('keeps every durable milestone when the events have aged out', () => {
    const j = job({
      state: { kind: 'Succeeded' },
      terminalAt: at(100),
      attempts: [
        attempt(1, { state: 'Terminal', startedAt: at(40), endedAt: at(100), outcome: ok }),
      ],
    })
    expect(outline(buildMilestones(j, [], at(500)))).toEqual([
      'Submitted',
      'Queued and starting 40 -> Started',
      'Running 60 -> JobEnded',
    ])
  })

  it('separates accruing from starting, and shows the phase in progress', () => {
    const events = [
      attemptState(10, 1, 'Accruing'),
      event(50, { kind: 'AllocationFunded', allocation: 'alloc-1', job: 'job-1', node: 'node-1' }),
    ]
    const state = { kind: 'Attempting', attempt: 'attempt-1' } as const
    const accruing = job({ state, attempts: [attempt(1, { state: 'Accruing' })] })
    expect(outline(buildMilestones(accruing, events.slice(0, 1), at(30)))).toEqual([
      'Submitted',
      'Queued 10 -> Placed',
      'Accruing capacity 20',
    ])
    const running = job({ state, attempts: [attempt(1, { startedAt: at(55) })] })
    expect(outline(buildMilestones(running, events, at(75)))).toEqual([
      'Submitted',
      'Queued 10 -> Placed',
      'Accruing capacity 40 -> Funded',
      'Starting 5 -> Started',
      'Running 20',
    ])
  })

  it('walks a preempted attempt, its requeue and the next attempt', () => {
    const j = job({
      state: { kind: 'Attempting', attempt: 'attempt-2' },
      attempts: [
        attempt(1, {
          state: 'Terminal',
          startedAt: at(10),
          endedAt: at(100),
          outcome: { kind: 'Preempted', class: 'Platform' },
          preemption: { reason: 'Priority', requestedAt: at(70) } as AttemptView['preemption'],
        }),
        attempt(2, { startedAt: at(130) }),
      ],
    })
    const events = [attemptState(5, 1, 'Ready'), attemptState(120, 2, 'Ready')]
    const timeline = buildMilestones(j, events, at(200))
    expect(outline(timeline)).toEqual([
      'Submitted',
      'Queued 5 -> Placed',
      'Starting 5 -> Started',
      'Running 60 -> PreemptionRequested',
      'Stopping 30 -> AttemptEnded',
      'Requeued 20 -> Placed',
      'Starting 10 -> Started',
      'Running 70',
    ])
    expect(timeline.milestones[4]).toMatchObject({ totalRunSeconds: 90 })
  })

  it('places an abort before the end it caused, running or queued', () => {
    const abortRequested = { reason: 'superseded', requestedAt: at(50) }
    const running = job({
      state: { kind: 'Aborted' },
      terminalAt: at(60),
      abortRequested,
      attempts: [
        attempt(1, {
          state: 'Terminal',
          startedAt: at(20),
          endedAt: at(60),
          outcome: { kind: 'Aborted', class: 'UserRequest' },
        }),
      ],
    })
    expect(outline(buildMilestones(running, [], at(90)))).toEqual([
      'Submitted',
      'Queued and starting 20 -> Started',
      'Running 30 -> AbortRequested',
      'Stopping 10 -> JobEnded',
    ])
    const queued = job({ state: { kind: 'Aborted' }, terminalAt: at(50), abortRequested })
    expect(outline(buildMilestones(queued, [], at(90)))).toEqual([
      'Submitted',
      'Queued 50 -> AbortRequested',
      'Stopping 0 -> JobEnded',
    ])
  })

  it('reads a backwards stamp as zero and an unrecorded end as unknown', () => {
    const j = job({
      state: { kind: 'Failed' },
      submittedAt: at(5),
      attempts: [attempt(1, { state: 'Terminal', startedAt: at(4) })],
    })
    const { milestones } = buildMilestones(j, [], at(90))
    expect(milestones[1]).toMatchObject({ kind: 'Started', phase: { seconds: 0 } })
    expect(milestones[2]).toMatchObject({ kind: 'JobEnded', at: null, phase: null })
  })
})
