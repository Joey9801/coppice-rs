import type { ReactNode } from 'react'
import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { JobLink } from './job-link'

vi.mock('@tanstack/react-router', () => ({
  Link: ({
    to,
    params,
    children,
    ...rest
  }: {
    to: string
    params: { jobId: string }
    children?: ReactNode
  }) => (
    <a href={to.replace('$jobId', params.jobId)} {...rest}>
      {children}
    </a>
  ),
}))

const ID = 'job-3f9c2e10-1a2b-4c3d-8e5f-6a7b8c9d0e1f'

describe('JobLink', () => {
  it('links the name, with the short id and a copy button beneath', () => {
    render(<JobLink id={ID} metadata={{ name: 'nightly-train' }} />)
    expect(screen.getByRole('link', { name: 'nightly-train' })).toHaveAttribute(
      'href',
      `/jobs/${ID}`,
    )
    expect(screen.getByText('job-…8c9d0e1f')).toHaveAttribute('title', ID)
    expect(screen.getByLabelText('Copy id')).toBeInTheDocument()
  })

  it('links the id when the job has no usable name', () => {
    render(<JobLink id={ID} metadata={{ name: '  ', owner: 'me' }} />)
    expect(screen.getByRole('link', { name: 'job-…8c9d0e1f' })).toHaveAttribute(
      'href',
      `/jobs/${ID}`,
    )
  })
})
