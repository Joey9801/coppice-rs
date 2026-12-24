import type { ReactNode } from 'react'
import { fireEvent, render, screen } from '@testing-library/react'
import { expect, it, vi } from 'vitest'
import type { JobDetail } from '@/api/types'
import { JobTimelineCard } from './job-timeline'

vi.mock('@tanstack/react-router', () => ({
  Link: ({ children }: { children?: ReactNode }) => <a href="/">{children}</a>,
}))
vi.mock('@/api/queries', () => ({
  useJobTimeline: () => ({
    isLoading: false,
    data: [
      { index: 1, ordinal: 0, at: new Date(), kind: 'JobSubmitted', job: 'job-1' },
      { index: 2, ordinal: 0, at: new Date(), kind: 'JobMetadataUpdated', job: 'job-1' },
    ],
  }),
}))

it('shows key moments by default and every event when verbose', () => {
  const job = {
    id: 'job-1',
    state: { kind: 'Queued' },
    submittedAt: new Date(Date.now() - 90_000),
    terminalAt: null,
    attempts: [],
    spec: { maxRuntimeSeconds: 3600 },
    abortRequested: null,
  } as unknown as JobDetail
  render(<JobTimelineCard job={job} />)
  expect(screen.getByText('Submitted')).toBeVisible()
  expect(screen.getByText('Queued')).toHaveTextContent('Queued1m 30s')
  expect(screen.queryByText('Metadata updated')).not.toBeInTheDocument()

  const toggle = screen.getByRole('switch', { name: 'Verbose' })
  fireEvent.click(toggle)
  expect(toggle).toBeChecked()
  expect(screen.getByText('Metadata updated')).toBeVisible()
  expect(screen.queryByText('Queued')).not.toBeInTheDocument()
})
