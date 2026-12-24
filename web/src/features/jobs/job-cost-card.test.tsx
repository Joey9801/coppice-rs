import { render, screen, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import type { AttemptView, CostReport, Resources } from '@/api/types'
import { JobCostCard } from './job-cost-card'

const requests: Resources = { cpuMillis: 1000, memoryBytes: 1 << 30, diskBytes: 1 << 30 }

/** A finished attempt that ran and exited on its own. */
function attempt(n: number, overrides: Partial<AttemptView> = {}): AttemptView {
  return {
    id: `attempt-00000000-0000-0000-0000-00000000000${n}`,
    job: 'job-00000000-0000-0000-0000-000000000001',
    node: 'node-00000000-0000-0000-0000-000000000001',
    allocation: `alloc-00000000-0000-0000-0000-00000000000${n}`,
    state: 'Terminal',
    outcome: { kind: 'Exited', exitCode: 0, class: 'Success' },
    startedAt: new Date('2026-01-01T00:00:00Z'),
    endedAt: new Date('2026-01-01T00:15:00Z'),
    rateUcuPerSecond: 1_000_000 / 3600,
    chargedUcu: 1_000_000,
    settledUcu: null,
    trueUp: null,
    preemptible: false,
    preemption: null,
    ...overrides,
  }
}

/** A bounded 1-hour job at 1 CU/hour, charged 1 CU upfront. */
function cost(overrides: Partial<CostReport> = {}): CostReport {
  const perSecond = 1_000_000 / 3600
  return {
    rateUcuPerSecond: perSecond,
    rateBreakdown: { cpu: perSecond, memory: 0, disk: 0 },
    priorityMultiplier: 1,
    unboundedMultiplier: 1,
    preemptibleMultiplier: 1,
    effectiveRateUcuPerSecond: perSecond,
    chargeWindowSeconds: 3600,
    chargeWindowIsDefault: false,
    estimatedUcu: 1_000_000,
    chargedUcu: 1_000_000,
    refundFraction: 0.75,
    actualUcu: null,
    trueUp: null,
    ...overrides,
  }
}

/** The text of every cell in the per-attempt breakdown, row by row. */
function breakdown(): string[][] {
  return within(screen.getByRole('table'))
    .getAllByRole('row')
    .map((row) => [...row.children].map((cell) => cell.textContent ?? ''))
}

const refunded = (n: number, refundUcu: number) =>
  attempt(n, {
    settledUcu: 1_000_000 - refundUcu,
    trueUp: { kind: 'Refund', amountUcu: refundUcu },
  })
const surcharged = (n: number, surchargeUcu: number) =>
  attempt(n, {
    settledUcu: 1_000_000 + surchargeUcu,
    trueUp: { kind: 'Surcharge', amountUcu: surchargeUcu },
  })
const running = (n: number) => attempt(n, { state: 'Running', outcome: null, endedAt: null })

describe('JobCostCard', () => {
  it('shows the refund and settled cost of a finished job', () => {
    render(
      <JobCostCard
        cost={cost({ actualUcu: 400_000, trueUp: { kind: 'Refund', amountUcu: 600_000 } })}
        requests={requests}
        terminal
        attempts={[attempt(1)]}
      />,
    )
    expect(screen.getByText('Charged at placement')).toBeInTheDocument()
    expect(screen.getByText('Refund')).toBeInTheDocument()
    expect(screen.getByText('Refund 0.600 CU')).toBeInTheDocument()
    expect(screen.getByText('75% of the unused runtime')).toBeInTheDocument()
    expect(screen.getByText('Final cost')).toBeInTheDocument()
    expect(screen.getByText('0.400 CU')).toBeInTheDocument()
    expect(screen.queryByText(/still running/)).not.toBeInTheDocument()
  })

  it('reports no refund for a finished job that ran to its limit', () => {
    render(
      <JobCostCard
        cost={cost({ actualUcu: 1_000_000 })}
        requests={requests}
        terminal
        attempts={[attempt(1)]}
      />,
    )
    expect(screen.getByText('none — ran to its limit')).toBeInTheDocument()
    expect(screen.getByText('Final cost')).toBeInTheDocument()
  })

  it('does not explain a platform-fault refund with the retained fraction', () => {
    // The node was lost: the server refunds the unused charge in full, so
    // the configured 75% would misdescribe the amount shown.
    render(
      <JobCostCard
        cost={cost({ actualUcu: 250_000, trueUp: { kind: 'Refund', amountUcu: 750_000 } })}
        requests={requests}
        terminal
        attempts={[attempt(1, { outcome: { kind: 'NodeLost', class: 'Platform' } })]}
      />,
    )
    expect(screen.getByText('Refund 0.750 CU')).toBeInTheDocument()
    expect(screen.queryByText(/of the unused runtime/)).not.toBeInTheDocument()
  })

  it('does not explain the refund of an attempt that never started', () => {
    render(
      <JobCostCard
        cost={cost({ actualUcu: 0, trueUp: { kind: 'Refund', amountUcu: 1_000_000 } })}
        requests={requests}
        terminal
        attempts={[
          attempt(1, { startedAt: null, outcome: { kind: 'Aborted', class: 'UserRequest' } }),
        ]}
      />,
    )
    expect(screen.queryByText(/of the unused runtime/)).not.toBeInTheDocument()
  })

  it('reports the settlement as unknown when the server could not settle it', () => {
    render(<JobCostCard cost={cost()} requests={requests} terminal attempts={[attempt(1)]} />)
    expect(screen.getByText('unknown')).toBeInTheDocument()
    expect(screen.getByText('unavailable')).toBeInTheDocument()
    expect(screen.queryByText(/still running/)).not.toBeInTheDocument()
  })

  it('keeps the refund pending while the job is live', () => {
    render(
      <JobCostCard cost={cost()} requests={requests} terminal={false} attempts={[attempt(1)]} />,
    )
    expect(screen.getByText('Refund at finish')).toBeInTheDocument()
    expect(screen.getByText('— still running')).toBeInTheDocument()
    expect(screen.queryByText('Final cost')).not.toBeInTheDocument()
  })

  it('explains that a never-placed terminal job cost nothing', () => {
    render(
      <JobCostCard
        cost={cost({ chargedUcu: 0, actualUcu: 0 })}
        requests={requests}
        terminal
        attempts={[]}
      />,
    )
    expect(screen.getByText('Never placed on a node, so nothing was charged.')).toBeInTheDocument()
    expect(screen.getByText('Final cost')).toBeInTheDocument()
    expect(screen.queryByText(/ran to its limit/)).not.toBeInTheDocument()
  })

  it('previews the upfront charge for a queued job', () => {
    render(
      <JobCostCard
        cost={cost({ chargedUcu: 0 })}
        requests={requests}
        terminal={false}
        attempts={[]}
      />,
    )
    expect(screen.getByText('Will be charged')).toBeInTheDocument()
  })

  it('itemises the preemptible multiplier next to the others', () => {
    render(
      <JobCostCard
        cost={cost({ preemptibleMultiplier: 0.5, effectiveRateUcuPerSecond: 500_000 / 3600 })}
        requests={requests}
        terminal={false}
        attempts={[attempt(1, { preemptible: true })]}
      />,
    )
    expect(screen.getByText('Preemptible')).toBeInTheDocument()
    expect(screen.getByText('×0.5')).toBeInTheDocument()
    expect(screen.getByText('Effective rate')).toBeInTheDocument()
  })

  it('omits the preemptible line when the job is not effectively preemptible', () => {
    render(<JobCostCard cost={cost()} requests={requests} terminal={false} attempts={[]} />)
    expect(screen.queryByText('Preemptible')).not.toBeInTheDocument()
  })
})

describe('JobCostCard with several attempts', () => {
  it('breaks a finished job down per attempt, summing to its final cost', () => {
    render(
      <JobCostCard
        cost={cost({
          chargedUcu: 2_000_000,
          actualUcu: 1_100_000,
          trueUp: { kind: 'Refund', amountUcu: 900_000 },
        })}
        requests={requests}
        terminal
        attempts={[refunded(1, 600_000), refunded(2, 300_000)]}
      />,
    )
    const [head, first, second, total] = breakdown()
    expect(head).toEqual(['Attempt', 'Charged', 'Refund', 'Cost'])
    expect(first!.slice(1)).toEqual(['1.0 CU', '−0.600 CU', '0.400 CU'])
    expect(second!.slice(1)).toEqual(['1.0 CU', '−0.300 CU', '0.700 CU'])
    expect(total).toEqual(['Final cost', '2.0 CU', '−0.900 CU', '1.1 CU'])
    // A sum over placements is not "charged at placement", and no one
    // attempt's refund fraction explains it.
    expect(screen.queryByText('Charged at placement')).not.toBeInTheDocument()
    expect(screen.queryByText(/of the unused runtime/)).not.toBeInTheDocument()
  })

  it('signs refunds and surcharges when attempts went both ways', () => {
    render(
      <JobCostCard
        cost={cost({ chargedUcu: 3_000_000, actualUcu: 3_000_000 })}
        requests={requests}
        terminal
        attempts={[
          surcharged(1, 100_000),
          refunded(2, 100_000),
          attempt(3, { settledUcu: 1_000_000 }),
        ]}
      />,
    )
    const [head, first, second, third, total] = breakdown()
    expect(head![2]).toBe('Adjustment')
    expect(first![2]).toBe('+0.100 CU')
    expect(second![2]).toBe('−0.100 CU')
    expect(third![2]).toBe('none')
    expect(total).toEqual(['Final cost', '3.0 CU', 'none', '3.0 CU'])
  })

  it('totals a live job as a cost so far', () => {
    render(
      <JobCostCard
        cost={cost({ chargedUcu: 2_000_000 })}
        requests={requests}
        terminal={false}
        attempts={[refunded(1, 900_000), running(2)]}
      />,
    )
    const [, , live, total] = breakdown()
    expect(live!.slice(1)).toEqual(['1.0 CU', 'pending', '1.0 CU'])
    expect(total).toEqual(['Cost so far', '2.0 CU', '−0.900 CU', '1.1 CU'])
    expect(screen.getByText(/The current attempt counts at its full charge/)).toBeInTheDocument()
    expect(screen.queryByText('Final cost')).not.toBeInTheDocument()
  })

  it('says what the next placement costs while a job waits to be retried', () => {
    render(
      <JobCostCard
        cost={cost({ chargedUcu: 2_000_000 })}
        requests={requests}
        terminal={false}
        attempts={[refunded(1, 900_000), refunded(2, 900_000)]}
      />,
    )
    expect(breakdown().at(-1)).toEqual(['Cost so far', '2.0 CU', '−1.8 CU', '0.200 CU'])
    expect(screen.getByText(/The next attempt will be charged 1.0 CU/)).toBeInTheDocument()
  })

  it.each([true, false])(
    'does not total an attempt whose settlement was not retained (terminal: %s)',
    (terminal) => {
      render(
        <JobCostCard
          cost={cost({ chargedUcu: 2_000_000 })}
          requests={requests}
          terminal={terminal}
          attempts={[attempt(1), terminal ? refunded(2, 600_000) : running(2)]}
        />,
      )
      const rows = breakdown()
      expect(rows[1]!.slice(1)).toEqual(['1.0 CU', 'unknown', '—'])
      expect(rows.at(-1)!.slice(1)).toEqual(['2.0 CU', 'unknown', '—'])
      expect(screen.getByText(/Settlement was not recorded for every attempt/)).toBeInTheDocument()
    },
  )

  it('describes an unbounded job by its running sum of intervals, not a placement charge', () => {
    const unbounded = {
      chargeWindowSeconds: 1800,
      chargeWindowIsDefault: true,
      estimatedUcu: 500_000,
      chargedUcu: 2_000_000,
    }
    const live = attempt(1, { state: 'Running', outcome: null, endedAt: null })
    const { rerender } = render(
      <JobCostCard cost={cost(unbounded)} requests={requests} terminal={false} attempts={[live]} />,
    )
    expect(screen.getByText('Charged so far').parentElement).toHaveTextContent('2.0 CU')
    expect(screen.getByText('1.0 CU/hour, charged 30m at a time as it runs')).toBeInTheDocument()
    expect(screen.queryByText('Charged at placement')).not.toBeInTheDocument()

    rerender(
      <JobCostCard
        cost={cost({ ...unbounded, actualUcu: 1_800_000 })}
        requests={requests}
        terminal
        attempts={[attempt(1)]}
      />,
    )
    expect(screen.getByText('Charged').parentElement).toHaveTextContent('2.0 CU')
  })

  it('does not claim a job ran to its limit when policy refunds nothing', () => {
    render(
      <JobCostCard
        cost={cost({ refundFraction: 0, actualUcu: 1_000_000 })}
        requests={requests}
        terminal
        attempts={[attempt(1, { settledUcu: 1_000_000 })]}
      />,
    )
    expect(screen.getByText('none — policy refunds no unused time')).toBeInTheDocument()
    expect(screen.queryByText(/ran to its limit/)).not.toBeInTheDocument()
  })
})
