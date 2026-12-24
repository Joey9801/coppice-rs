import type { ReactNode } from 'react'
import { render, screen, within } from '@testing-library/react'
import { expect, it, vi } from 'vitest'
import type { AttemptView } from '@/api/types'
import { JobAttemptsCard } from './job-attempts-card'

vi.mock('@tanstack/react-router', () => ({
  Link: ({ children }: { children?: ReactNode }) => <a href="/">{children}</a>,
}))

function attempt(n: number, overrides: Partial<AttemptView>): AttemptView {
  return {
    id: `attempt-00000000-0000-0000-0000-00000000000${n}`,
    node: 'node-00000000-0000-0000-0000-000000000001',
    state: 'Terminal',
    outcome: null,
    startedAt: null,
    endedAt: null,
    chargedUcu: 0,
    preemptible: false,
    preemption: null,
    ...overrides,
  } as AttemptView
}

it('shows each attempt’s own runtime, and a dash for one that never started', () => {
  const start = new Date('2026-01-01T00:00:00Z')
  render(
    <JobAttemptsCard
      attempts={[
        attempt(1, { startedAt: start, endedAt: new Date(start.getTime() + 90_000) }),
        attempt(2, {}),
      ]}
      currentAttempt={null}
      retriesUsed={1}
      maxRetries={2}
    />,
  )
  const column = screen.getAllByRole('columnheader').findIndex((h) => h.textContent === 'Runtime')
  const runtimes = screen
    .getAllByRole('row')
    .slice(1)
    .map((row) => within(row).getAllByRole('cell')[column]!.textContent)
  expect(runtimes).toEqual(['1m 30s', '—'])
})

it('counts retries against the budget and preemptions apart from it', () => {
  render(
    <JobAttemptsCard
      attempts={[
        attempt(1, { outcome: { kind: 'Preempted' } as AttemptView['outcome'] }),
        attempt(2, {}),
      ]}
      currentAttempt={null}
      retriesUsed={0}
      maxRetries={2}
    />,
  )
  expect(screen.getByText(/retries used/)).toHaveTextContent('0 of 2 retries used · 1 preempted')
})
