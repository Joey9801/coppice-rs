import type { JobId, JobMetadata } from '@/api/types'
import { shortId } from '@/lib/format'
import { jobTitle } from '@/lib/job-metadata'
import { cn } from '@/lib/utils'
import { CopyButton } from './copy-button'
import { IdLink, RoutedIdLink } from './id-link'

export interface JobLinkProps {
  id: JobId
  metadata: JobMetadata
  className?: string
}

/**
 * A job reference for table cells: its title (ADR 0042's `name`) as the link
 * over the short id, or just the id when the job is unnamed.
 */
export function JobLink({ id, metadata, className }: JobLinkProps) {
  const title = jobTitle(metadata)
  if (title == null) return <IdLink id={id} className={className} />
  return (
    <span className={cn('flex max-w-[18rem] min-w-0 flex-col items-start', className)}>
      <RoutedIdLink
        id={id}
        title={title}
        className="max-w-full truncate text-sm font-medium text-primary hover:underline"
      >
        {title}
      </RoutedIdLink>
      <span className="inline-flex items-center gap-1 whitespace-nowrap">
        <span className="font-mono text-xs text-muted-foreground" title={id}>
          {shortId(id)}
        </span>
        <CopyButton value={id} />
      </span>
    </span>
  )
}
