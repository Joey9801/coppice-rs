/** Colors are CSS values: a theme token for the 16 named ones, `rgb()` for the rest. */
export interface AnsiStyle {
  color?: string
  background?: string
  bold?: boolean
  dim?: boolean
  italic?: boolean
  underline?: boolean
  strike?: boolean
  overline?: boolean
  inverse?: boolean
  hidden?: boolean
}

export interface AnsiRun {
  text: string
  style: AnsiStyle
}

/** What a terminal remembers between two writes to it. */
export interface AnsiState {
  style: AnsiStyle
  /** An escape sequence the previous write ended in the middle of. */
  pending: string
}

export const ANSI_RESET: AnsiState = { style: {}, pending: '' }

// In order: a CSI sequence (its parameters and final part captured); a string
// sequence such as an OSC title or hyperlink; any other escape; and a stray
// control character. String sequences may not span lines, so that an
// unterminated one cannot swallow the output after it.
const CONTROL =
  // oxlint-disable-next-line no-control-regex
  /\x1b\[([0-?]*)([ -/]*[@-~])|\x1b[\]PX^_][^\x07\x1b\n]*(?:\x07|\x1b\\)|\x1b(?:[ -/]+[0-~]|[0-OQ-WYZ\\`-~])|[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]/g

// oxlint-disable-next-line no-control-regex
const INCOMPLETE = /\x1b(?:\[[0-?]*[ -/]*|[\]PX^_][^\x07\x1b\n]*\x1b?|[ -/]*)$/

const MAX_PENDING = 4096

/**
 * Split terminal output into styled runs. SGR sequences (`ESC [ … m`) set the
 * style; every other control sequence is dropped, because a log has no cursor
 * to move or screen to clear. Tabs and line breaks are kept.
 */
export function parseAnsi(
  input: string,
  from: AnsiState = ANSI_RESET,
): { runs: AnsiRun[]; state: AnsiState } {
  let text = from.pending + input
  let pending = INCOMPLETE.exec(text)?.[0] ?? ''
  if (pending.length > MAX_PENDING) pending = ''
  if (pending) text = text.slice(0, -pending.length)

  const runs: AnsiRun[] = []
  let style = from.style
  let last = 0
  const push = (end: number) => {
    if (end === last) return
    const chunk = text.slice(last, end)
    const previous = runs.at(-1)
    if (previous?.style === style) previous.text += chunk
    else runs.push({ text: chunk, style })
  }
  for (const match of text.matchAll(CONTROL)) {
    push(match.index)
    last = match.index + match[0].length
    const params = match[1]
    if (match[2] === 'm' && params !== undefined && /^[\d;:]*$/.test(params)) {
      style = applySgr(style, params)
    }
  }
  push(text.length)
  return { runs, state: { style, pending } }
}

function applySgr(from: AnsiStyle, params: string): AnsiStyle {
  let style = { ...from }
  const codes = params.split(';')
  for (let i = 0; i < codes.length; i += 1) {
    // Colons group one code with its arguments: `4:3`, `38:2::255:0:0`.
    const [code = 0, ...args] = codes[i]!.split(':').map(Number)
    if (code === 0) style = {}
    else if (code === 1) style.bold = true
    else if (code === 2) style.dim = true
    else if (code === 3) style.italic = true
    else if (code === 4) style.underline = args[0] !== 0
    else if (code === 7) style.inverse = true
    else if (code === 8) style.hidden = true
    else if (code === 9) style.strike = true
    else if (code === 21) style.underline = true
    else if (code === 22) style.bold = style.dim = false
    else if (code === 23) style.italic = false
    else if (code === 24) style.underline = false
    else if (code === 27) style.inverse = false
    else if (code === 28) style.hidden = false
    else if (code === 29) style.strike = false
    else if (code >= 30 && code <= 37) style.color = indexedColor(code - 30)
    else if (code === 39) style.color = undefined
    else if (code >= 40 && code <= 47) style.background = indexedColor(code - 40)
    else if (code === 49) style.background = undefined
    else if (code === 53) style.overline = true
    else if (code === 55) style.overline = false
    else if (code >= 90 && code <= 97) style.color = indexedColor(code - 82)
    else if (code >= 100 && code <= 107) style.background = indexedColor(code - 92)
    else if (code === 38 || code === 48 || code === 58) {
      let color: string | undefined
      if (args.length > 0) {
        // The colon form has an optional color space before the channels.
        const start = args[0] === 2 && args.length > 4 ? 2 : 1
        color = extendedColor(args[0], args.slice(start, args[0] === 2 ? start + 3 : start + 1))
      } else {
        const mode = Number(codes[i + 1])
        const count = mode === 2 ? 3 : mode === 5 ? 1 : 0
        color = extendedColor(mode, codes.slice(i + 2, i + 2 + count).map(Number))
        i += 1 + count
      }
      // 58 is the underline's color: parsed for its arguments, not shown.
      if (color && code === 38) style.color = color
      if (color && code === 48) style.background = color
    }
  }
  return style
}

function extendedColor(mode: number | undefined, args: number[]): string | undefined {
  if (!args.every((n) => n >= 0 && n <= 255)) return undefined
  if (mode === 5 && args.length === 1) return indexedColor(args[0]!)
  if (mode === 2 && args.length === 3) return `rgb(${args.join(', ')})`
  return undefined
}

/** The xterm 256-color palette: 16 themed colors, a 6×6×6 cube, 24 grays. */
function indexedColor(index: number): string {
  if (index < 16) return `var(--ansi-${index})`
  if (index >= 232) {
    const gray = 8 + (index - 232) * 10
    return `rgb(${gray}, ${gray}, ${gray})`
  }
  const cube = index - 16
  const channel = (n: number) => (n === 0 ? 0 : 55 + n * 40)
  return `rgb(${channel(Math.floor(cube / 36))}, ${channel(Math.floor(cube / 6) % 6)}, ${channel(cube % 6)})`
}
