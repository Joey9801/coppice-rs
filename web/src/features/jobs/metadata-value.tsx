import { ExternalLink } from 'lucide-react'
import { RoutedIdLink } from '@/components'
import { shortId } from '@/lib/format'
import { cn } from '@/lib/utils'
import { displayUrl, segmentText } from './metadata-shape'

/**
 * Shape-based rendering of one metadata value (ADR 0042): `http(s)` URLs and
 * the ids of jobs, nodes and quota entities become links wherever they appear
 * in the text; everything else is shown as written, line breaks included.
 * Phrasing content only, so it can sit inside a paragraph.
 */
export function MetadataValue({ value, className }: { value: string; className?: string }) {
  return (
    <span className={cn('whitespace-pre-wrap wrap-anywhere', className)}>
      {segmentText(value).map((segment, i) => {
        switch (segment.kind) {
          case 'url':
            return (
              <a
                key={i}
                href={segment.text}
                title={segment.text}
                target="_blank"
                rel="noreferrer"
                className="text-primary hover:underline"
              >
                <UrlLabel label={displayUrl(segment.text)} />
              </a>
            )
          case 'id':
            return (
              <RoutedIdLink
                key={i}
                id={segment.text}
                className="font-mono text-[0.925em] text-primary hover:underline"
              >
                {shortId(segment.text)}
              </RoutedIdLink>
            )
          case 'text':
            return segment.text
        }
      })}
    </span>
  )
}

/** The icon is glued to the last few characters so it never wraps alone. */
function UrlLabel({ label }: { label: string }) {
  return (
    <>
      {label.slice(0, -4)}
      <span className="whitespace-nowrap">
        {label.slice(-4)}
        <ExternalLink className="ml-1 inline size-3 align-[-0.0625rem] opacity-70" />
      </span>
    </>
  )
}
