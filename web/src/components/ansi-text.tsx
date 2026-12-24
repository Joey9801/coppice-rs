import { Fragment } from 'react'
import type { AnsiRun } from '@/lib/ansi'
import { cn } from '@/lib/utils'

/** Terminal output, styled as a terminal would show it. */
export function AnsiText({ runs }: { runs: AnsiRun[] }) {
  return runs.map(({ text, style }, i) => {
    if (!Object.values(style).some(Boolean)) return <Fragment key={i}>{text}</Fragment>
    let { color, background } = style
    if (style.inverse) [color, background] = [background, color]
    // Over a color the output chose, neither theme's text color is a safe default.
    const filled = background !== undefined
    if (background) color ??= isLight(background) ? 'var(--ansi-0)' : 'var(--ansi-15)'
    else if (style.inverse) {
      color ??= 'var(--background)'
      background = 'var(--foreground)'
    }
    const lines = [
      style.underline && 'underline',
      style.overline && 'overline',
      style.strike && 'line-through',
    ].filter(Boolean)
    return (
      <span
        key={i}
        className={cn(
          filled && 'ansi-filled',
          style.bold && 'font-bold',
          style.dim && 'opacity-65',
          style.italic && 'italic',
        )}
        style={{
          color: style.hidden ? 'transparent' : color,
          backgroundColor: background,
          textDecorationLine: lines.join(' ') || undefined,
        }}
      >
        {text}
      </span>
    )
  })
}

/** Whether dark text reads better than light text on a color from `parseAnsi`. */
function isLight(color: string): boolean {
  const [r = 0, g, b] = (color.match(/\d+/g) ?? []).map(Number)
  if (g === undefined || b === undefined) return [3, 7, 10, 11, 14, 15].includes(r)
  return 0.299 * r + 0.587 * g + 0.114 * b > 140
}
