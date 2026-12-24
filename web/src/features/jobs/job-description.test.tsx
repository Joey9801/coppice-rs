import { fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { JobDescription } from './job-description'

afterEach(() => vi.restoreAllMocks())

describe('JobDescription', () => {
  it('keeps line breaks and links URLs, with no toggle when it fits', () => {
    render(<JobDescription text={'First.\n\nSee https://example.com/a.'} />)
    expect(screen.getByRole('link')).toHaveAttribute('href', 'https://example.com/a')
    expect(screen.getByRole('paragraph').textContent).toBe('First.\n\nSee example.com/a.')
    expect(screen.queryByRole('button')).not.toBeInTheDocument()
  })

  it('opens and closes a description the clamp cuts short', () => {
    // jsdom has no layout; every element is clipped for this test.
    vi.spyOn(Element.prototype, 'scrollHeight', 'get').mockReturnValue(200)
    render(<JobDescription text="long" />)
    expect(screen.getByRole('paragraph')).toHaveClass('line-clamp-3')

    fireEvent.click(screen.getByRole('button', { name: 'Show more' }))
    expect(screen.getByRole('paragraph')).not.toHaveClass('line-clamp-3')

    fireEvent.click(screen.getByRole('button', { name: 'Show less' }))
    expect(screen.getByRole('paragraph')).toHaveClass('line-clamp-3')
  })
})
