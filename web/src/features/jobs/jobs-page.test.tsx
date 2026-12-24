import type { ReactNode } from 'react'
import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import type { JobSummary } from '@/api/types'
import { MockWorld } from '@/api/mock/world'
import { jobTitle } from '@/lib/job-metadata'
import { JobsPage } from './jobs-page'

let jobs: JobSummary[] = []

vi.mock('@tanstack/react-router', () => ({
  getRouteApi: () => ({ useSearch: () => ({}), useNavigate: () => vi.fn() }),
  Link: ({
    to,
    params,
    children,
    ...rest
  }: {
    to: string
    params: Record<string, string>
    children?: ReactNode
  }) => (
    <a href={to.replace(/\$\w+/, (p) => params[p.slice(1)] ?? p)} {...rest}>
      {children}
    </a>
  ),
}))

vi.mock('@/api/queries', () => ({
  useJobs: () => ({ data: { pages: [{ jobs }] } }),
  useQuotaEntities: () => ({ data: [] }),
}))

describe('JobsPage', () => {
  it('links each job by its name, or by its short id when unnamed', () => {
    const all = new MockWorld(1_767_355_200_000_000).listJobs({ limit: 200 }).jobs
    const named = all.find((j) => jobTitle(j.metadata) != null)!
    const unnamed = all.find((j) => jobTitle(j.metadata) == null)!
    jobs = [named, unnamed]
    render(<JobsPage />)

    const [first, second] = screen
      .getAllByRole('link')
      .filter((a) => a.getAttribute('href')?.startsWith('/jobs/'))
    expect(first).toHaveTextContent(named.metadata.name!)
    expect(first).toHaveAttribute('href', `/jobs/${named.id}`)
    expect(second).toHaveTextContent(/^job-…/)
    expect(second).toHaveAttribute('href', `/jobs/${unnamed.id}`)
  })
})
