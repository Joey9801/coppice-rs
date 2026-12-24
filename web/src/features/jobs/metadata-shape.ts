/**
 * Splits free text (a metadata value, ADR 0042) into plain runs, `http(s)`
 * URLs and typed Coppice ids — the pure half of `metadata-value.tsx`, kept in
 * its own module so the rendering file exports components only.
 */

export type TextSegment =
  | { kind: 'text'; text: string }
  /** `text` is a parsed `http:`/`https:` URL, safe to use as an `href`. */
  | { kind: 'url'; text: string }
  /** `text` is a typed id (ADR 0024) of an object with a page of its own. */
  | { kind: 'id'; text: string }

const UUID = '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'

/**
 * Candidates only. A URL runs to the next space, quote or angle bracket and is
 * trimmed and parsed below; the look-arounds stop an id or scheme from being
 * picked out of the middle of a longer word.
 */
const CANDIDATE = new RegExp(
  `(?<![A-Za-z0-9+])[hH][tT]{2}[pP][sS]?://[^\\s<>"\`]+|(?<![\\w-])(?:job|node|quota)-${UUID}(?![\\w-])`,
  'g',
)

const CLOSERS: Record<string, string> = { ')': '(', ']': '[', '}': '{' }

/**
 * Drop sentence punctuation from the end of a URL candidate. A closing bracket
 * goes too unless the URL itself opened it, so `(see https://x/a)` loses the
 * bracket and `https://x/Foo_(bar)` keeps it.
 */
function trimUrl(candidate: string): string {
  let url = candidate
  for (;;) {
    const last = url.at(-1) ?? ''
    const opener = CLOSERS[last]
    const unbalanced = opener != null && url.split(last).length > url.split(opener).length
    if (!unbalanced && !/[.,;:!?'*]/.test(last)) return url
    url = url.slice(0, -1)
  }
}

/** The parsed URL when its scheme is `http:` or `https:`, else null. */
function parseHttpUrl(s: string): URL | null {
  try {
    const url = new URL(s)
    return url.protocol === 'http:' || url.protocol === 'https:' ? url : null
  } catch {
    return null
  }
}

/**
 * Split `text` into segments whose `text`s concatenate back to the input.
 * Only `http`/`https` URLs are ever marked as links — `javascript:`, `data:`,
 * `file:` and friends stay plain text.
 */
export function segmentText(text: string): TextSegment[] {
  const segments: TextSegment[] = []
  let done = 0
  for (const match of text.matchAll(CANDIDATE)) {
    const isUrl = /^http/i.test(match[0])
    const found = isUrl ? trimUrl(match[0]) : match[0]
    if (isUrl && !parseHttpUrl(found)) continue
    if (match.index > done) segments.push({ kind: 'text', text: text.slice(done, match.index) })
    segments.push({ kind: isUrl ? 'url' : 'id', text: found })
    done = match.index + found.length
  }
  if (done < text.length) segments.push({ kind: 'text', text: text.slice(done) })
  return segments
}

/**
 * A URL for reading: no scheme, credentials or bare trailing slash, and the
 * middle of a long path elided. The host always survives whole, so a shortened
 * label cannot misstate where the link goes.
 */
export function displayUrl(url: string, maxLength = 60): string {
  const parsed = parseHttpUrl(url)
  if (!parsed) return url
  const rest = url.replace(/^https?:\/\/[^/?#]*/i, '')
  const label = parsed.host + (rest === '/' ? '' : rest)
  if (label.length <= maxLength) return label
  const tail = Math.floor(maxLength / 3)
  const head = Math.max(parsed.host.length + 1, maxLength - tail - 1)
  return head + tail >= label.length ? label : `${label.slice(0, head)}…${label.slice(-tail)}`
}
