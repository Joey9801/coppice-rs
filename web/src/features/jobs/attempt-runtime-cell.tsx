import type { AttemptView } from '@/api/types'
import { formatDuration } from '@/lib/format'
import { useNow } from '@/lib/use-now'
import { attemptRuntimeSeconds } from './attempt-runtime'

/** How long the attempt ran, ticking while it still is. */
export function AttemptRuntimeCell({ attempt }: { attempt: AttemptView }) {
  const seconds = attemptRuntimeSeconds(attempt, useNow())
  return <>{seconds != null ? formatDuration(seconds) : '—'}</>
}
