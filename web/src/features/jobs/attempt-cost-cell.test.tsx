import { render } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import type { AttemptView } from '@/api/types'
import { AttemptCostCell } from './attempt-cost-cell'

function costCell(overrides: Partial<AttemptView>): string {
  const attempt = {
    state: 'Terminal',
    chargedUcu: 3_300_000,
    settledUcu: null,
    trueUp: null,
    ...overrides,
  } as AttemptView
  return render(<AttemptCostCell attempt={attempt} />).container.textContent ?? ''
}

describe('AttemptCostCell', () => {
  it('shows only the settled cost once the attempt ended', () => {
    expect(
      costCell({ settledUcu: 100_000, trueUp: { kind: 'Refund', amountUcu: 3_200_000 } }),
    ).toBe('0.100 CU')
  })

  it('marks a running attempt’s charge as provisional', () => {
    expect(costCell({ state: 'Running' })).toBe('Provisional: 3.3 CU')
  })

  it('does not present the gross charge as the cost when settlement is unknown', () => {
    expect(costCell({})).toBe('—')
  })
})
