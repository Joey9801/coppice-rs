import { isTerminalJobState, type JobSummary } from '@/api/types'
import { formatUcu } from '@/lib/format'

/**
 * A list row's cost figure. Only a finished job's cost is final; a live job's
 * is muted, because a refund for unused time may still be to come.
 */
export function JobCost({ job }: { job: Pick<JobSummary, 'state' | 'costUcu'> }) {
  if (job.costUcu == null) {
    return (
      <span
        className="text-muted-foreground"
        title="Unknown: the refund for this job was not recorded"
      >
        —
      </span>
    )
  }
  if (isTerminalJobState(job.state)) return <>{formatUcu(job.costUcu)}</>
  return (
    <span
      className="text-muted-foreground"
      title={
        job.costUcu === 0
          ? 'Nothing charged yet'
          : 'Charged so far. Any refund for unused time is settled when the job finishes.'
      }
    >
      {formatUcu(job.costUcu)}
    </span>
  )
}
