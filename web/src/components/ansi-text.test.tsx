import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { parseAnsi } from '@/lib/ansi'
import { AnsiText } from './ansi-text'

const show = (sgr: string) => {
  render(<AnsiText runs={parseAnsi(`\x1b[${sgr}mtext`).runs} />)
  return screen.getByText('text')
}

describe('AnsiText', () => {
  it('combines weight, slant and decoration lines', () => {
    const text = show('1;2;3;4;9')
    expect(text).toHaveClass('font-bold', 'opacity-65', 'italic')
    expect(text.style.textDecorationLine).toBe('underline line-through')
  })

  it.each([
    ['41', 'var(--ansi-15)', 'var(--ansi-1)'],
    ['43', 'var(--ansi-0)', 'var(--ansi-3)'],
    ['48;2;250;250;250', 'var(--ansi-0)', 'rgb(250, 250, 250)'],
    ['48;2;10;10;90', 'var(--ansi-15)', 'rgb(10, 10, 90)'],
    ['34;47', 'var(--ansi-4)', 'var(--ansi-7)'],
    ['7', 'var(--background)', 'var(--foreground)'],
    ['7;31', 'var(--ansi-15)', 'var(--ansi-1)'],
    ['7;31;43', 'var(--ansi-3)', 'var(--ansi-1)'],
  ])('keeps text readable over a background: %s', (sgr, color, background) => {
    const text = show(sgr)
    expect(text.style.color).toBe(color)
    expect(text.style.backgroundColor).toBe(background)
  })
})
