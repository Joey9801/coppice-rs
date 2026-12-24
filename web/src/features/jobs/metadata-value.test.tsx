import type { ReactNode } from 'react'
import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { MetadataValue } from './metadata-value'
import { displayUrl, segmentText } from './metadata-shape'

// IdLink renders a TanStack Router `Link`, which needs a router context we
// don't set up in unit tests; render it as a plain anchor instead.
vi.mock('@tanstack/react-router', () => ({
  Link: ({
    to,
    params,
    children,
    ...rest
  }: {
    to: string
    params?: Record<string, string>
    children?: ReactNode
  }) => (
    <a href={`${to}?${new URLSearchParams(params).toString()}`} {...rest}>
      {children}
    </a>
  ),
}))

const JOB = 'job-3f9c2e10-1a2b-4c3d-8e5f-6a7b8c9d0e1f'

/** The linkified segments only, as `[kind, text]` pairs. */
const links = (text: string) =>
  segmentText(text).flatMap((s) => (s.kind === 'text' ? [] : [[s.kind, s.text]]))

describe('segmentText', () => {
  it('marks a whole-value http(s) URL', () => {
    expect(segmentText('https://example.com/path')).toEqual([
      { kind: 'url', text: 'https://example.com/path' },
    ])
    expect(links('http://example.com')).toEqual([['url', 'http://example.com']])
  })

  it('never links any other scheme', () => {
    for (const text of [
      'javascript:alert(1)',
      'JaVaScRiPt:alert(1)',
      'data:text/html,<script>alert(1)</script>',
      'file:///etc/passwd',
      'mailto:a@b.com',
      'xhttp://example.com',
      'git+https://example.com/repo',
      'https://',
    ]) {
      expect(segmentText(text)).toEqual([{ kind: 'text', text }])
    }
  })

  it('links only the http part of text that mixes in another scheme', () => {
    expect(links('javascript:alert(1) https://example.com/a')).toEqual([
      ['url', 'https://example.com/a'],
    ])
  })

  it('finds URLs and ids inside longer text, losing nothing around them', () => {
    const text = `Retry of ${JOB}, see https://example.com/run/1.\nThen compare.`
    expect(segmentText(text)).toEqual([
      { kind: 'text', text: 'Retry of ' },
      { kind: 'id', text: JOB },
      { kind: 'text', text: ', see ' },
      { kind: 'url', text: 'https://example.com/run/1' },
      { kind: 'text', text: '.\nThen compare.' },
    ])
  })

  it.each(['.', ',', ';', ')', ').', '?!', "'"])('leaves trailing %s out of a URL', (tail) => {
    expect(links(`(https://example.com/a${tail}`)).toEqual([['url', 'https://example.com/a']])
  })

  it('keeps a closing bracket the URL itself opened', () => {
    expect(links('(https://example.com/Foo_(bar))')).toEqual([
      ['url', 'https://example.com/Foo_(bar)'],
    ])
  })

  it('treats an id inside a URL as part of the URL', () => {
    expect(links(`https://example.com/${JOB}`)).toEqual([['url', `https://example.com/${JOB}`]])
  })

  it('marks the ids of objects with a page, and nothing that only resembles one', () => {
    const uuid = JOB.slice('job-'.length)
    for (const prefix of ['job', 'node', 'quota']) {
      expect(links(`${prefix}-${uuid}`)).toEqual([['id', `${prefix}-${uuid}`]])
    }
    for (const text of [`attempt-${uuid}`, `widget-${uuid}`, `my-${JOB}`, `${JOB}-x`, 'job-1']) {
      expect(links(text)).toEqual([])
    }
  })
})

describe('displayUrl', () => {
  it('drops the scheme, credentials and a bare trailing slash', () => {
    expect(displayUrl('https://example.com/')).toBe('example.com')
    expect(displayUrl('https://example.com/a/')).toBe('example.com/a/')
    expect(displayUrl('https://bank.example@evil.example/x')).toBe('evil.example/x')
  })

  it('elides the middle of a long URL but never the host', () => {
    const label = displayUrl(`https://example.com/${'a'.repeat(100)}/end`, 40)
    expect(label).toHaveLength(40)
    expect(label).toMatch(/^example\.com\/a+…a+\/end$/)

    const host = `${'sub.'.repeat(20)}example.com`
    expect(displayUrl(`https://${host}/${'a'.repeat(100)}`, 40)).toContain(host)
  })
})

describe('MetadataValue', () => {
  it('renders an http(s) string as an external link', () => {
    render(<MetadataValue value="https://example.com/ticket/1" />)
    const link = screen.getByRole('link', { name: 'example.com/ticket/1' })
    expect(link).toHaveAttribute('href', 'https://example.com/ticket/1')
    expect(link).toHaveAttribute('title', 'https://example.com/ticket/1')
    expect(link).toHaveAttribute('target', '_blank')
    expect(link).toHaveAttribute('rel', 'noreferrer')
  })

  it('does not linkify a javascript: URL', () => {
    render(<MetadataValue value="javascript:alert(1)" />)
    expect(screen.queryByRole('link')).not.toBeInTheDocument()
    expect(screen.getByText('javascript:alert(1)')).toBeInTheDocument()
  })

  it('links a typed Coppice id to its page, shortened with the full id in the title', () => {
    render(<MetadataValue value={JOB} />)
    const link = screen.getByRole('link', { name: 'job-…8c9d0e1f' })
    expect(link).toHaveAttribute('href', `/jobs/$jobId?jobId=${JOB}`)
    expect(link).toHaveAttribute('title', JOB)
  })

  it('links a URL and an id embedded in a sentence', () => {
    const { container } = render(
      <MetadataValue value={`Retry of ${JOB}; see https://example.com/run.`} />,
    )
    expect(screen.getAllByRole('link')).toHaveLength(2)
    expect(container).toHaveTextContent('Retry of job-…8c9d0e1f; see example.com/run.')
  })

  it('renders any other string as plain text', () => {
    render(<MetadataValue value="just some text" />)
    expect(screen.queryByRole('link')).not.toBeInTheDocument()
    expect(screen.getByText('just some text')).toBeInTheDocument()
  })

  it('renders a JSON-looking value literally — values are never parsed', () => {
    render(<MetadataValue value='{"a":1}' />)
    expect(screen.getByText('{"a":1}')).toBeInTheDocument()
  })
})
