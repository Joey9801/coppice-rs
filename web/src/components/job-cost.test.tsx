import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { JobCost } from './job-cost'

describe('JobCost', () => {
  it('shows a finished job’s settled cost plainly', () => {
    render(<JobCost job={{ state: { kind: 'Succeeded' }, costUcu: 11_000 }} />)
    expect(screen.getByText('0.011 CU')).not.toHaveAttribute('title')
  })

  it('marks a live job’s cost as provisional', () => {
    render(<JobCost job={{ state: { kind: 'Queued' }, costUcu: 3_300_000 }} />)
    expect(screen.getByText('3.3 CU')).toHaveAttribute(
      'title',
      expect.stringMatching(/^Charged so far/),
    )
  })

  it('shows an unknown cost as a dash, not as zero', () => {
    render(<JobCost job={{ state: { kind: 'Failed' }, costUcu: null }} />)
    expect(screen.getByText('—')).toHaveAttribute('title', expect.stringMatching(/^Unknown/))
  })
})
