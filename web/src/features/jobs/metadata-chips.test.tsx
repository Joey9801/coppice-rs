import type { ReactNode } from 'react'
import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { MetadataChips } from './metadata-chips'

vi.mock('@tanstack/react-router', () => ({
  Link: ({
    to,
    params,
    search,
    children,
    ...rest
  }: {
    to: string
    params?: Record<string, string>
    search?: Record<string, string>
    children?: ReactNode
  }) => (
    <a href={`${to}?${JSON.stringify(params ?? search)}`} {...rest}>
      {children}
    </a>
  ),
}))

const JOB = 'job-3f9c2e10-1a2b-4c3d-8e5f-6a7b8c9d0e1f'

describe('MetadataChips', () => {
  it('renders nothing when only well-known keys are set', () => {
    const { container } = render(<MetadataChips metadata={{ name: 'n', description: 'd' }} />)
    expect(container).toBeEmptyDOMElement()
  })

  it('links a plain value to the jobs carrying the same entry', () => {
    render(<MetadataChips metadata={{ name: 'n', owner: 'ml-infra' }} />)
    const link = screen.getByRole('link')
    expect(link).toHaveTextContent('ownerml-infra')
    expect(link).toHaveAttribute('title', 'Find jobs with owner=ml-infra')
    expect(link).toHaveAttribute('href', '/jobs?{"mkey":"owner","mval":"ml-infra"}')
  })

  it('links an empty value to the jobs that have the key at all', () => {
    render(<MetadataChips metadata={{ flag: '' }} />)
    expect(screen.getByTitle('Find jobs with flag')).toHaveAttribute(
      'href',
      '/jobs?{"mkey":"flag"}',
    )
  })

  it('links a URL and an id to their targets, with the full value in the title', () => {
    render(<MetadataChips metadata={{ ticket: 'https://example.com/t/1', retry_of: JOB }} />)
    expect(screen.getByTitle('ticket: https://example.com/t/1')).toHaveAttribute(
      'href',
      'https://example.com/t/1',
    )
    expect(screen.getByTitle(`retry_of: ${JOB}`)).toHaveAttribute(
      'href',
      `/jobs/$jobId?{"jobId":"${JOB}"}`,
    )
  })

  it.each(['javascript:alert(1)', 'see https://example.com/t/1'])(
    'treats %j as plain text',
    (value) => {
      render(<MetadataChips metadata={{ note: value }} />)
      expect(screen.getByRole('link').getAttribute('href')).toMatch(/^\/jobs\?/)
    },
  )

  it('shows five chips and sends the rest to the metadata card', () => {
    const scrollIntoView = vi.fn()
    render(
      <>
        <MetadataChips metadata={{ g: '', f: '', e: '', d: '', c: '', b: '', a: '' }} />
        <div
          id="metadata"
          tabIndex={-1}
          ref={(el) => {
            if (el) el.scrollIntoView = scrollIntoView
          }}
        />
      </>,
    )
    expect(screen.getAllByRole('link').map((el) => el.textContent?.[0])).toEqual([...'abcde'])
    fireEvent.click(screen.getByRole('button', { name: '+2 more' }))
    expect(scrollIntoView).toHaveBeenCalled()
    expect(document.getElementById('metadata')).toHaveFocus()
  })
})
