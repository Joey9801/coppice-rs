import { derivePhase, type AttemptView, type JobDetail, type UsageSourceRecord } from '@/api/types'
import { formatDuration } from '@/lib/format'

export interface UsagePlaceholder {
  title: string
  description: string
}

/**
 * Why an attempt has nothing to chart. The attempt's own stamps settle whether
 * it ran and whether it still is running. A node that deleted the samples says
 * why, for as long as it remembers. Otherwise `expired` covers both samples
 * deleted long ago and samples never written, which depends on agent settings
 * the UI does not know, so it gives the run's length and the possible causes
 * rather than picking one.
 */
export function usagePlaceholder(
  job: Pick<JobDetail, 'state' | 'queue'>,
  attempt: AttemptView | null,
  source: Pick<UsageSourceRecord, 'availability' | 'reclaimed' | 'reason'> | null,
): UsagePlaceholder {
  if (attempt === null || attempt.startedAt === null) {
    if (attempt?.state === 'Terminal') {
      return {
        title: 'No usage recorded',
        description: 'This attempt ended before its container started.',
      }
    }
    return { title: 'No usage yet', description: notStartedText(job, attempt) }
  }

  if (source?.availability === 'unreachable') {
    return {
      title: 'Usage unavailable',
      description: `The node that ran this attempt could not be asked for its samples${
        source.reason ? `: ${source.reason}` : ''
      }.`,
    }
  }

  if (attempt.state !== 'Terminal') {
    return {
      title: 'No samples yet',
      description:
        'The container is running. Charts appear once its node reports usage samples, if it is set up to collect them.',
    }
  }

  const ran =
    attempt.endedAt === null
      ? 'This attempt ran'
      : `This attempt ran for ${formatDuration(
          Math.max(0, (attempt.endedAt.getTime() - attempt.startedAt.getTime()) / 1000),
        )}`
  if (source?.reclaimed === 'age') {
    return {
      title: 'Usage samples deleted',
      description: `${ran}. Its node has since deleted the samples, at the end of their retention.`,
    }
  }
  if (source?.reclaimed === 'disk_space') {
    return {
      title: 'Usage samples deleted',
      description: `${ran}. Its node deleted the samples early, to free disk space.`,
    }
  }
  return {
    title: 'No usage samples',
    description: `${ran}, but its node holds no samples for it. It may have ended before it was sampled, the samples may have been deleted by retention or to free disk space, or the node may not collect them.`,
  }
}

function notStartedText(job: Pick<JobDetail, 'state' | 'queue'>, attempt: AttemptView | null) {
  switch (derivePhase(job.state, attempt?.state ?? null)) {
    case 'Submitted':
    case 'Accepted':
      return "The job hasn't started yet — it is still being admitted."
    case 'Queued':
      // Presence (not the fields) is what matters here: a queue explainer
      // means the scheduler produced ranking terms for this job at all.
      return job.queue
        ? 'The job is queued; the scheduler admits jobs by priority, discounted for quota pressure. Usage appears once it starts running.'
        : 'The job is queued; usage appears once it starts running.'
    case 'Accruing':
      return 'The job is waiting for capacity on its node; usage appears once it starts running.'
    case 'Succeeded':
    case 'Failed':
    case 'Aborted':
      return 'The job ended without being placed on a node.'
    default:
      return 'The container is being prepared; usage appears once it starts running.'
  }
}
