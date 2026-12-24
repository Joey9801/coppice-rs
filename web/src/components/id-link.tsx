import type { ReactNode } from 'react'
import { Link } from '@tanstack/react-router'
import { shortId } from '@/lib/format'
import { cn } from '@/lib/utils'
import { CopyButton } from './copy-button'

export interface RoutedIdLinkProps {
  id: string
  /** Tooltip; the full id by default. */
  title?: string
  className?: string
  children: ReactNode
}

/**
 * A bare link to the page of the object a typed id names (`job-…`, `node-…`,
 * `quota-…`), with the caller's own label; a plain span when that kind of
 * object has no page. `IdLink` is the usual ready-made rendering.
 */
export function RoutedIdLink({ id, title = id, className, children }: RoutedIdLinkProps) {
  if (id.startsWith('job-')) {
    return (
      <Link to="/jobs/$jobId" params={{ jobId: id }} title={title} className={className}>
        {children}
      </Link>
    )
  }
  if (id.startsWith('node-')) {
    return (
      <Link to="/nodes/$nodeId" params={{ nodeId: id }} title={title} className={className}>
        {children}
      </Link>
    )
  }
  if (id.startsWith('quota-')) {
    return (
      <Link to="/entities/$entityId" params={{ entityId: id }} title={title} className={className}>
        {children}
      </Link>
    )
  }
  return (
    <span title={title} className={cn(className, 'text-foreground hover:no-underline')}>
      {children}
    </span>
  )
}

export interface IdLinkProps {
  id: string
  full?: boolean
  className?: string
}

/**
 * Renders a typed id (`job-…`, `node-…`, …) in mono, linking to its detail
 * route when the prefix is routable, with a copy-to-clipboard affordance.
 */
export function IdLink({ id, full = false, className }: IdLinkProps) {
  return (
    <span className={cn('inline-flex items-center gap-1 whitespace-nowrap', className)}>
      <RoutedIdLink id={id} className="font-mono text-sm text-primary hover:underline">
        {full ? id : shortId(id)}
      </RoutedIdLink>
      <CopyButton value={id} />
    </span>
  )
}
