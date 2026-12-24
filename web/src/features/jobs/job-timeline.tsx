import { Fragment, useState, type ReactNode } from 'react'
import {
  Activity,
  AlarmClock,
  Ban,
  Gavel,
  CircleCheck,
  CircleDot,
  CircleX,
  type LucideIcon,
  LogOut,
  MapPin,
  Play,
  RefreshCw,
  RotateCcw,
  Send,
  Shuffle,
  Tags,
} from 'lucide-react'
import type { JobDetail, TimelineEvent } from '@/api/types'
import { useJobTimeline } from '@/api/queries'
import { formatDuration, formatTimeAgo, formatTimestamp } from '@/lib/format'
import { useNow } from '@/lib/use-now'
import { cn } from '@/lib/utils'
import { EmptyState, IdLink, outcomePill, preemptReasonLabel } from '@/components'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Skeleton } from '@/components/ui/skeleton'
import { Switch } from '@/components/ui/switch'
import { buildMilestones, type Milestone, type Phase } from './job-milestones'

/**
 * The job's history. By default its key moments with the time spent between
 * them; "Verbose" switches to every event this replica holds.
 *
 * Fills the height its parent gives it and scrolls inside, so a long history
 * never stretches the panels beside it.
 */
export function JobTimelineCard({ job, className }: { job: JobDetail; className?: string }) {
  const [verbose, setVerbose] = useState(false)
  const timeline = useJobTimeline(job.id)

  return (
    <Card className={cn('flex min-h-0 flex-col', className)}>
      <CardHeader className="flex shrink-0 flex-row items-center justify-between gap-2 p-4 pb-2">
        <CardTitle className="text-sm">Timeline</CardTitle>
        <Switch checked={verbose} onCheckedChange={setVerbose}>
          Verbose
        </Switch>
      </CardHeader>
      <CardContent
        // Reversed, a long history opens at its latest entry and stays there as
        // it grows; the auto margin keeps a short one at the top.
        className="flex min-h-0 flex-1 flex-col-reverse overflow-auto p-4 pt-0"
        tabIndex={0}
        role="region"
        aria-label="Job timeline"
      >
        <div className="mb-auto">
          {verbose ? (
            <EventList events={timeline.data} loading={timeline.isLoading} />
          ) : (
            // Drawn from the job record, so it neither waits for the event
            // window nor depends on it.
            <MilestoneList job={job} events={timeline.data ?? []} />
          )}
        </div>
      </CardContent>
    </Card>
  )
}

function MilestoneList({ job, events }: { job: JobDetail; events: TimelineEvent[] }) {
  const now = useNow()
  const { milestones, current } = buildMilestones(job, events, now)
  const { maxRuntimeSeconds } = job.spec

  return (
    <ol className="py-2">
      {milestones.map((milestone, i) => {
        const { icon, tone } = milestoneLook(milestone)
        const last = i === milestones.length - 1 && current === null
        return (
          <Fragment key={milestone.key}>
            {milestone.phase ? (
              <PhaseRow phase={milestone.phase} maxRuntimeSeconds={maxRuntimeSeconds} />
            ) : null}
            <TimelineRow icon={icon} tone={tone} connect={!last}>
              <div className="text-sm text-foreground">{milestoneSentence(milestone)}</div>
              <div className="mt-0.5 text-xs text-muted-foreground">
                {milestone.at ? <EventTime at={milestone.at} /> : 'time not recorded'}
                {'totalRunSeconds' in milestone && milestone.totalRunSeconds !== null
                  ? ` · ran ${formatDuration(milestone.totalRunSeconds)} in total`
                  : null}
              </div>
            </TimelineRow>
          </Fragment>
        )
      })}
      {current ? <PhaseRow phase={current} maxRuntimeSeconds={maxRuntimeSeconds} live /> : null}
    </ol>
  )
}

/** The time between two milestones, on the connecting line. */
function PhaseRow({
  phase,
  maxRuntimeSeconds,
  live = false,
}: {
  phase: Phase
  maxRuntimeSeconds: number | null
  live?: boolean
}) {
  return (
    <li className="relative flex min-h-9 items-center gap-3 pb-1">
      {/* The live phase is open-ended: its line fades out instead of reaching a milestone. */}
      <span
        className={cn(
          'absolute left-3 -ml-px w-px',
          live ? 'top-0 h-1/2 bg-border' : 'inset-y-0 bg-border',
        )}
        aria-hidden
      />
      <span className="relative z-10 flex w-6 shrink-0 justify-center" aria-hidden>
        {live ? (
          <span className="flex size-2">
            <span className="absolute inline-flex size-2 animate-ping rounded-full bg-primary opacity-60" />
            <span className="relative inline-flex size-2 rounded-full bg-primary" />
          </span>
        ) : null}
      </span>
      <span
        className={cn(
          'inline-flex items-baseline gap-1.5 rounded-md bg-muted px-2 py-0.5 text-xs text-muted-foreground',
          live && 'bg-primary/10 text-primary',
        )}
      >
        {phase.label}
        <span className={cn('font-medium tabular-nums', !live && 'text-foreground')}>
          {formatDuration(phase.seconds)}
        </span>
        {phase.label === 'Running' && maxRuntimeSeconds !== null ? (
          <span>· limit {formatDuration(maxRuntimeSeconds)}</span>
        ) : null}
      </span>
    </li>
  )
}

function EventList({ events, loading }: { events?: TimelineEvent[]; loading: boolean }) {
  if (loading) {
    return (
      <div className="space-y-4 py-2">
        {Array.from({ length: 5 }).map((_, i) => (
          <Skeleton key={i} className="h-8" />
        ))}
      </div>
    )
  }

  if (!events || events.length === 0) {
    return <EmptyState icon={Activity} title="No events retained" />
  }

  return (
    <ol className="py-2">
      {events.map((event, i) => (
        // `(index, ordinal)` is the event's identity (ADR 0032).
        <TimelineRow
          key={`${event.index}:${event.ordinal}`}
          icon={eventIcon(event)}
          connect={i !== events.length - 1}
          className="pb-5 last:pb-0"
        >
          <div className="text-sm text-foreground">{eventSentence(event)}</div>
          <div className="mt-0.5 text-xs text-muted-foreground">
            <EventTime at={event.at} />
          </div>
        </TimelineRow>
      ))}
    </ol>
  )
}

function TimelineRow({
  icon: Icon,
  tone,
  connect,
  className,
  children,
}: {
  icon: LucideIcon
  tone?: string
  connect: boolean
  className?: string
  children: ReactNode
}) {
  return (
    <li className={cn('relative flex gap-3 pb-1', className)}>
      {connect ? (
        <span className="absolute bottom-0 left-3 top-6 -ml-px w-px bg-border" aria-hidden />
      ) : null}
      <span
        className={cn(
          'relative z-10 mt-0.5 flex size-6 shrink-0 items-center justify-center rounded-full border bg-card text-muted-foreground',
          tone,
        )}
      >
        <Icon className="size-3.5" />
      </span>
      <div className="min-w-0 flex-1">{children}</div>
    </li>
  )
}

function EventTime({ at }: { at: Date }) {
  return (
    <>
      {formatTimestamp(at)}
      <span className="mx-1.5">·</span>
      {formatTimeAgo(at)}
    </>
  )
}

const TONE = {
  good: 'text-emerald-600 dark:text-emerald-400',
  bad: 'text-destructive',
  warn: 'text-amber-600 dark:text-amber-400',
}

function milestoneLook(m: Milestone): { icon: LucideIcon; tone?: string } {
  switch (m.kind) {
    case 'Submitted':
      return { icon: Send }
    case 'Placed':
      return { icon: MapPin }
    case 'Funded':
      return { icon: CircleCheck }
    case 'Started':
      return { icon: Play }
    case 'PreemptionRequested':
      return { icon: Gavel, tone: TONE.warn }
    case 'AbortRequested':
      return { icon: Ban, tone: TONE.warn }
    case 'AttemptEnded':
      return { icon: RotateCcw, tone: TONE.warn }
    case 'JobEnded':
      return m.state === 'Succeeded'
        ? { icon: CircleCheck, tone: TONE.good }
        : m.state === 'Failed'
          ? { icon: CircleX, tone: TONE.bad }
          : { icon: Ban, tone: TONE.warn }
  }
}

function milestoneSentence(m: Milestone): ReactNode {
  switch (m.kind) {
    case 'Submitted':
      return 'Submitted'
    case 'Placed':
      return (
        <>
          Placed on <IdLink id={m.node} />
          <AttemptNumber n={m.attemptNumber} />
        </>
      )
    case 'Funded':
      return 'Capacity secured'
    case 'Started':
      return m.node === null ? (
        'Started running'
      ) : (
        <>
          Started running on <IdLink id={m.node} />
          <AttemptNumber n={m.attemptNumber} />
        </>
      )
    case 'PreemptionRequested':
      return `Chosen for ${preemptReasonLabel(m.reason)} preemption`
    case 'AbortRequested':
      return m.reason ? `Abort requested: ${m.reason}` : 'Abort requested'
    case 'AttemptEnded':
      return (
        <span className="inline-flex flex-wrap items-center gap-1.5">
          Attempt {m.attemptNumber} ended
          {m.outcome ? outcomePill(m.outcome) : null}
        </span>
      )
    case 'JobEnded':
      return (
        <span className="inline-flex flex-wrap items-center gap-1.5">
          {m.state}
          {/* "Aborted" is both a job state and an outcome; say it once. */}
          {m.outcome && m.outcome.kind !== 'Aborted' ? outcomePill(m.outcome) : null}
        </span>
      )
  }
}

/** Which attempt this was, once there is more than one to tell apart. */
function AttemptNumber({ n }: { n: number }) {
  return n > 1 ? <span className="text-muted-foreground"> (attempt {n})</span> : null
}

function eventIcon(event: TimelineEvent): LucideIcon {
  switch (event.kind) {
    case 'JobSubmitted':
      return Send
    case 'JobStateChanged':
      return Shuffle
    case 'AttemptStateChanged':
      return Activity
    case 'AllocationFunded':
      return CircleCheck
    case 'StopRequested':
      return Ban
    case 'PreemptRequested':
      return Gavel
    case 'AttemptNotified':
      return AlarmClock
    case 'NodeEpochBumped':
      return RefreshCw
    case 'JobEvicted':
      return LogOut
    case 'JobMetadataUpdated':
      return Tags
    default:
      return CircleDot
  }
}

function eventSentence(event: TimelineEvent): ReactNode {
  switch (event.kind) {
    case 'JobSubmitted':
      return 'Job submitted'
    case 'JobStateChanged':
      return (
        <>
          State changed <Mono>{event.from}</Mono> → <Mono>{event.to}</Mono>
        </>
      )
    case 'AttemptStateChanged':
      return (
        <>
          Attempt <IdLink id={event.attempt} /> became <Mono>{event.state}</Mono> on{' '}
          <IdLink id={event.node} />
        </>
      )
    case 'AllocationFunded':
      return (
        <>
          Allocation <span className="font-mono text-xs">{event.allocation}</span> fully funded on{' '}
          <IdLink id={event.node} />
        </>
      )
    case 'StopRequested':
      return (
        <>
          Stop requested on <IdLink id={event.node} />
        </>
      )
    case 'PreemptRequested':
      return (
        <>
          Attempt <IdLink id={event.attempt} /> chosen for {preemptReasonLabel(event.reason)}{' '}
          preemption on <IdLink id={event.node} />
          {event.forJob != null ? (
            <>
              {' '}
              · made way for <IdLink id={event.forJob} />
            </>
          ) : null}
        </>
      )
    case 'AttemptNotified':
      return (
        <>
          Attempt <IdLink id={event.attempt} /> given preemption notice on{' '}
          <IdLink id={event.node} />
        </>
      )
    case 'NodeEpochBumped':
      return (
        <>
          Node <IdLink id={event.node} /> registration epoch advanced to <Mono>{event.epoch}</Mono>
        </>
      )
    case 'JobEvicted':
      return 'Job history removed after retention expired'
    case 'JobMetadataUpdated':
      return 'Metadata updated'
    default:
      return 'Unknown event'
  }
}

function Mono({ children }: { children: ReactNode }) {
  return <span className="font-mono text-xs">{children}</span>
}
