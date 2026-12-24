import { describe, expect, it } from 'vitest'
import { parseAnsi } from './ansi'

const styleOf = (sgr: string) => parseAnsi(`\x1b[${sgr}mx`).runs[0]?.style

describe('parseAnsi', () => {
  it('returns plain text as one unstyled run', () => {
    expect(parseAnsi('a [2m b\n\tc').runs).toEqual([{ text: 'a [2m b\n\tc', style: {} }])
    expect(parseAnsi('').runs).toEqual([])
  })

  it('splits text where the style changes', () => {
    expect(parseAnsi('\x1b[2mtime\x1b[0m \x1b[1;32mINFO\x1b[m ok').runs).toEqual([
      { text: 'time', style: { dim: true } },
      { text: ' ', style: {} },
      { text: 'INFO', style: { bold: true, color: 'var(--ansi-2)' } },
      { text: ' ok', style: {} },
    ])
  })

  it('turns single attributes off', () => {
    expect(styleOf('1;2;3;4;7;8;9;31;41;53;22;23;24;27;28;29;39;49;55')).toEqual({
      bold: false,
      dim: false,
      italic: false,
      underline: false,
      inverse: false,
      hidden: false,
      strike: false,
      overline: false,
    })
    expect(styleOf('4:3')).toEqual({ underline: true })
    expect(styleOf('4:0')).toEqual({ underline: false })
  })

  it.each([
    ['91', 'var(--ansi-9)'],
    ['38;5;9', 'var(--ansi-9)'],
    ['38;5;208', 'rgb(255, 135, 0)'],
    ['38;5;244', 'rgb(128, 128, 128)'],
    ['38;2;1;2;3', 'rgb(1, 2, 3)'],
    ['38:5:208', 'rgb(255, 135, 0)'],
    ['38:2:1:2:3', 'rgb(1, 2, 3)'],
    ['38:2::1:2:3', 'rgb(1, 2, 3)'],
  ])('reads color %s', (sgr, color) => {
    expect(styleOf(sgr)).toEqual({ color })
    expect(styleOf(`${sgr};1`)).toEqual({ color, bold: true })
  })

  it('reads background colors and ignores malformed or unshown ones', () => {
    expect(styleOf('44')).toEqual({ background: 'var(--ansi-4)' })
    expect(styleOf('104')).toEqual({ background: 'var(--ansi-12)' })
    expect(styleOf('48;5;16')).toEqual({ background: 'rgb(0, 0, 0)' })
    expect(styleOf('38;5;999')).toEqual({})
    expect(styleOf('38;2;1')).toEqual({})
    expect(styleOf('58;5;1;3')).toEqual({ italic: true })
  })

  it('drops sequences that are not styling, keeping the text around them', () => {
    const link = '\x1b]8;;https://example.com\x1b\\link\x1b]8;;\x07'
    const input = `\x1b]0;title\x07a\x1b[2K\x1b[?25l\x1b[>4;2mb\x1b(B\x1b7${link}\x00\x08c`
    expect(parseAnsi(input).runs).toEqual([{ text: 'ablinkc', style: {} }])
  })

  it('does not let an unterminated string sequence swallow later lines', () => {
    expect(parseAnsi('\x1b]0;title\nnext').runs).toEqual([{ text: ']0;title\nnext', style: {} }])
  })

  it('resumes the style and a sequence split at any point', () => {
    const input = '\x1b[1;38;5;208ma\x1b]0;t\x1b\\b'
    for (let i = 0; i <= input.length; i += 1) {
      const first = parseAnsi(input.slice(0, i))
      const second = parseAnsi(input.slice(i), first.state)
      const runs = [...first.runs, ...second.runs]
      expect(runs.map((run) => run.text).join('')).toBe('ab')
      for (const run of runs) expect(run.style).toEqual({ bold: true, color: 'rgb(255, 135, 0)' })
    }
  })
})
