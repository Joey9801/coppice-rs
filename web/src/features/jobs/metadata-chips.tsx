import type { ReactNode } from 'react'
import { Link } from '@tanstack/react-router'
import { ExternalLink } from 'lucide-react'
import type { JobMetadata } from '@/api/types'
import { RoutedIdLink } from '@/components'
import { shortId } from '@/lib/format'
import { otherMetadata } from '@/lib/job-metadata'
import { displayUrl, segmentText } from './metadata-shape'

const MAX_CHIPS = 5

const CHIP =
  'group/chip inline-flex max-w-full min-w-0 items-center rounded border bg-muted/50 text-[11px] leading-5 transition-colors hover:border-primary/50 hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none'

/**
 * A job's metadata at a glance for the page header: one `key | value` chip per
 * entry, leaving out the well-known keys shown elsewhere. Entries past
 * `MAX_CHIPS` are left to the metadata card.
 */
export function MetadataChips({ metadata }: { metadata: JobMetadata }) {
  const entries = otherMetadata(metadata)
  if (entries.length === 0) return null
  const hidden = entries.length - MAX_CHIPS
  return (
    <div className="mt-2.5 flex flex-wrap items-center gap-1.5">
      {entries.slice(0, MAX_CHIPS).map(([key, value]) => (
        <MetadataChip key={key} metadataKey={key} value={value} />
      ))}
      {hidden > 0 ? (
        <button
          type="button"
          onClick={showMetadataCard}
          className="rounded px-1 text-[11px] leading-5 text-primary hover:underline focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
        >
          +{hidden} more
        </button>
      ) : null}
    </div>
  )
}

function showMetadataCard() {
  const card = document.getElementById('metadata')
  card?.scrollIntoView({ block: 'center' })
  card?.focus({ preventScroll: true })
}

/**
 * The whole chip is one link: to the target when the value is exactly one URL
 * or id, otherwise to the jobs carrying the same entry.
 */
function MetadataChip({ metadataKey, value }: { metadataKey: string; value: string }) {
  const segments = segmentText(value)
  const only = segments.length === 1 ? segments[0] : undefined

  if (only?.kind === 'url') {
    return (
      <a
        href={only.text}
        target="_blank"
        rel="noreferrer"
        title={`${metadataKey}: ${value}`}
        className={CHIP}
      >
        <ChipBody label={metadataKey} linked>
          {displayUrl(only.text, 40)}
        </ChipBody>
        <ExternalLink className="mr-1.5 size-2.5 shrink-0 text-primary opacity-70" />
      </a>
    )
  }
  if (only?.kind === 'id') {
    return (
      <RoutedIdLink id={only.text} title={`${metadataKey}: ${value}`} className={CHIP}>
        <ChipBody label={metadataKey} linked>
          <span className="font-mono">{shortId(only.text)}</span>
        </ChipBody>
      </RoutedIdLink>
    )
  }
  return (
    <Link
      to="/jobs"
      // An empty value cannot be matched by the jobs filter, only presence can.
      search={{ mkey: metadataKey, mval: value || undefined }}
      title={value ? `Find jobs with ${metadataKey}=${value}` : `Find jobs with ${metadataKey}`}
      className={CHIP}
    >
      <ChipBody label={metadataKey}>
        {value || <span className="font-normal text-muted-foreground italic">empty</span>}
      </ChipBody>
    </Link>
  )
}

function ChipBody({
  label,
  linked = false,
  children,
}: {
  label: string
  linked?: boolean
  children: ReactNode
}) {
  return (
    <>
      <span className="max-w-[12rem] truncate px-1.5 text-muted-foreground">{label}</span>
      <span
        className={`max-w-[16rem] min-w-0 truncate border-l px-1.5 font-medium ${linked ? 'text-primary' : 'text-foreground'}`}
      >
        {children}
      </span>
    </>
  )
}
