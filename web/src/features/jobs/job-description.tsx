import { useId, useLayoutEffect, useRef, useState } from 'react'
import { cn } from '@/lib/utils'
import { MetadataValue } from './metadata-value'

/**
 * The job's `description` (ADR 0042) as plain text with its links live,
 * clamped to three lines until opened. "Show more" appears only when the clamp
 * actually hides something at the current width.
 */
export function JobDescription({ text }: { text: string }) {
  const id = useId()
  const ref = useRef<HTMLParagraphElement>(null)
  const [open, setOpen] = useState(false)
  const [clipped, setClipped] = useState(false)

  useLayoutEffect(() => {
    const el = ref.current
    // Opened, nothing is hidden: keep the last answer so "Show less" stays.
    if (!el || open) return
    const measure = () => setClipped(el.scrollHeight > el.clientHeight)
    measure()
    window.addEventListener('resize', measure)
    return () => window.removeEventListener('resize', measure)
  }, [open, text])

  return (
    <div className="max-w-3xl text-sm">
      <p id={id} ref={ref} className={cn('text-foreground/90', !open && 'line-clamp-3')}>
        <MetadataValue value={text.trim()} />
      </p>
      {clipped ? (
        <button
          type="button"
          aria-expanded={open}
          aria-controls={id}
          onClick={() => setOpen((o) => !o)}
          className="mt-0.5 rounded text-xs text-primary hover:underline focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
        >
          {open ? 'Show less' : 'Show more'}
        </button>
      ) : null}
    </div>
  )
}
