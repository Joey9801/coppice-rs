import { describe, expect, it } from 'vitest'
import type { AttemptView, JobState, ReclaimCause } from '@/api/types'
import { usagePlaceholder } from './usage-placeholder'

const at = (seconds: number) => new Date(Date.UTC(2026, 0, 1) + seconds * 1000)
const attempt = (extra: Partial<AttemptView>) =>
  ({ id: 'attempt-1', state: 'Running', startedAt: at(0), endedAt: null, ...extra }) as AttemptView
const running: { state: JobState; queue: null } = {
  state: { kind: 'Attempting', attempt: 'attempt-1' },
  queue: null,
}
const done: { state: JobState; queue: null } = { state: { kind: 'Succeeded' }, queue: null }
const source = (
  availability: 'available' | 'expired' | 'unreachable',
  reason: string | null = null,
  reclaimed: ReclaimCause | null = null,
) => ({
  availability,
  reclaimed,
  reason,
})

describe('usagePlaceholder', () => {
  it('says a container never ran only when it never started', () => {
    const ended = attempt({ state: 'Terminal', startedAt: null, endedAt: at(5) })
    expect(usagePlaceholder(done, ended, null).description).toMatch(/before its container started/)
  })

  it('waits for samples on a running attempt, even when the node answers expired', () => {
    // A node with nothing written yet answers exactly as one that deleted it.
    for (const s of [source('available'), source('expired'), null]) {
      expect(usagePlaceholder(running, attempt({}), s).title).toBe('No samples yet')
    }
  })

  it('gives the run length and never picks a cause that depends on agent settings', () => {
    for (const [seconds, text] of [
      [2, '2s'],
      [3600, '1h'],
    ] as const) {
      const ended = attempt({ state: 'Terminal', endedAt: at(seconds) })
      const { title, description } = usagePlaceholder(done, ended, source('expired'))
      expect(title).toBe('No usage samples')
      expect(description).toContain(`ran for ${text}, but`)
      expect(description).toMatch(/may have ended before.*retention.*may not collect/)
    }
  })

  it('names the cause when the node says it deleted the samples', () => {
    const ended = attempt({ state: 'Terminal', endedAt: at(3600) })
    for (const [cause, text] of [
      ['age', /ran for 1h\. .*at the end of their retention/],
      ['disk_space', /ran for 1h\. .*early, to free disk space/],
    ] as const) {
      const { title, description } = usagePlaceholder(done, ended, source('expired', null, cause))
      expect(title).toBe('Usage samples deleted')
      expect(description).toMatch(text)
    }
  })

  it('reports an unreachable node with its reason', () => {
    const long = attempt({ state: 'Terminal', endedAt: at(3600) })
    expect(usagePlaceholder(done, long, source('unreachable', 'dial timeout')).description).toMatch(
      /could not be asked for its samples: dial timeout/,
    )
  })

  it('explains a job with no attempt by its phase', () => {
    expect(
      usagePlaceholder({ state: { kind: 'Queued' }, queue: null }, null, null).description,
    ).toMatch(/queued/)
    expect(
      usagePlaceholder({ state: { kind: 'Aborted' }, queue: null }, null, null).description,
    ).toMatch(/without being placed/)
  })
})
