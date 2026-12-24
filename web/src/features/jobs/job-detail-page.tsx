import type { ReactNode } from 'react'
import { Link } from '@tanstack/react-router'
import { AlertTriangle, ArrowLeft, SearchX } from 'lucide-react'
import {
  derivePhase,
  isTerminalJobState,
  jobAttemptId,
  jobCurrentAttempt,
  type JobDetail,
  type JobId,
  type QuotaEntityView,
} from '@/api/types'
import { useJob, useJobLogs } from '@/api/queries'
import { formatMultiplier, formatTimestamp, shortId } from '@/lib/format'
import { jobDescription, jobTitle } from '@/lib/job-metadata'
import { useDocumentTitle } from '@/lib/use-document-title'
import { cn } from '@/lib/utils'
import {
  CopyButton,
  EmptyState,
  EntityBreadcrumb,
  LogViewer,
  PageHeader,
  StatePill,
  TimeAgo,
} from '@/components'
import { Badge } from '@/components/ui/badge'
import { Card } from '@/components/ui/card'
import { Skeleton } from '@/components/ui/skeleton'
import { JobAccrualPanel } from './job-accrual-panel'
import { JobAttemptsCard } from './job-attempts-card'
import { JobCostCard } from './job-cost-card'
import { JobDescription } from './job-description'
import { JobMetadataCard } from './job-metadata-card'
import { JobQueuePanel } from './job-queue-panel'
import { JobSpecCard } from './job-spec-card'
import { JobTimelineCard } from './job-timeline'
import { JobUsageSection } from './job-usage-section'
import { MetadataChips } from './metadata-chips'

export function JobDetailPage({ jobId }: { jobId: JobId }) {
  const job = useJob(jobId)

  if (job.isPending) {
    return (
      <div className="space-y-6">
        <Skeleton className="h-8 w-96" />
        <div className="grid gap-4 xl:grid-cols-[22rem_minmax(0,1fr)] 2xl:grid-cols-[26rem_minmax(0,1fr)]">
          <Skeleton className="h-64" />
          <Skeleton className="h-64" />
        </div>
        <Skeleton className="h-64" />
      </div>
    )
  }

  if (job.error) {
    const notFound = (job.error as { code?: string }).code === 'NotFound'
    return (
      <div>
        <BackLink />
        <EmptyState
          icon={SearchX}
          title={notFound ? 'Job not found' : 'Could not load job'}
          description={
            notFound ? (
              <>
                No job with id <span className="font-mono">{jobId}</span> exists.
              </>
            ) : (
              job.error.message
            )
          }
        />
      </div>
    )
  }

  if (!job.data) return null

  // Keyed so a link to another job starts fresh instead of inheriting an open
  // metadata draft.
  return <JobDetailView key={job.data.id} job={job.data} />
}

/**
 * One stable, scrollable page — no tabs. Every section is always present
 * (so nothing appears or vanishes as the job moves through its lifecycle);
 * only the state-specific panels (queue position, capacity accrual) come
 * and go, and they do so inline where the "why isn't it running yet" story
 * belongs.
 */
function JobDetailView({ job }: { job: JobDetail }) {
  const attempt = jobCurrentAttempt(job)
  const phase = derivePhase(job.state, attempt?.state ?? null)
  const title = jobTitle(job.metadata)
  const description = jobDescription(job.metadata)
  useDocumentTitle(title ?? shortId(job.id))

  return (
    <div>
      <BackLink />

      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            <span className={cn('min-w-0 wrap-anywhere', title == null && 'font-mono text-lg')}>
              {title ?? job.id}
            </span>
            {title == null ? <CopyButton value={job.id} /> : null}
            <StatePill state={phase} />
          </span>
        }
        description={
          <span className="flex flex-wrap items-center gap-x-1.5 gap-y-1">
            {title != null ? (
              <span className="inline-flex items-center gap-1">
                <span className="font-mono text-xs wrap-anywhere">{job.id}</span>
                <CopyButton value={job.id} />
              </span>
            ) : null}
            <EntityChain chain={job.entityChain} />
            <span className="text-muted-foreground">· submitted</span>
            <TimeAgo t={job.submittedAt} />
          </span>
        }
      >
        {description != null ? <JobDescription text={description} /> : null}
        <MetadataChips metadata={job.metadata} />
      </PageHeader>

      <div className="space-y-4">
        {/* Terminal Aborted jobs carry the reason in the timeline; the
            banner is for an abort still in flight (or one that lost the
            race to a natural exit). */}
        {job.abortRequested && job.state.kind !== 'Aborted' ? (
          <Card className="border-destructive/40 bg-destructive/5 p-4">
            <div className="flex gap-3">
              <AlertTriangle className="mt-0.5 size-4 shrink-0 text-destructive" />
              <div className="text-sm">
                <p className="font-medium text-foreground">Abort requested</p>
                <p className="text-muted-foreground">
                  {job.abortRequested.reason ?? 'No reason given'} ·{' '}
                  {formatTimestamp(job.abortRequested.requestedAt)}
                </p>
              </div>
            </div>
          </Card>
        ) : null}

        {job.queue ? <JobQueuePanel queue={job.queue} /> : null}
        {job.accrual ? <JobAccrualPanel accrual={job.accrual} /> : null}

        {/* The timeline sets the row's height, up to a cap it scrolls within;
            the usage charts stretch to match. */}
        <div className="grid gap-4 xl:grid-cols-[22rem_minmax(0,1fr)] 2xl:grid-cols-[26rem_minmax(0,1fr)]">
          <JobTimelineCard job={job} className="max-h-[28rem]" />
          <JobUsageSection job={job} />
        </div>

        {/* The cost build-up is a narrow label/value list, so it never gets
            more than a sidebar's width once there is room beside it. */}
        <div className="grid items-start gap-4 lg:grid-cols-[minmax(0,1fr)_22rem] min-[90rem]:grid-cols-[minmax(0,1fr)_24rem_minmax(0,1fr)] 2xl:grid-cols-[minmax(0,1fr)_26rem_minmax(0,1fr)]">
          <JobSpecCard job={job} />
          <JobCostCard
            cost={job.cost}
            requests={job.spec.requests}
            terminal={isTerminalJobState(job.state)}
            attempts={job.attempts}
          />
          <div className="min-w-0 lg:col-span-2 min-[90rem]:col-span-1">
            <JobMetadataCard job={job} />
          </div>
        </div>

        <JobAttemptsCard
          attempts={job.attempts}
          currentAttempt={jobAttemptId(job.state)}
          retriesUsed={job.retriesUsed}
          maxRetries={job.spec.retry.maxRetries}
        />

        <JobLogs jobId={job.id} />
      </div>
    </div>
  )
}

function JobLogs({ jobId }: { jobId: JobId }) {
  const logs = useJobLogs(jobId)
  return <LogViewer title="Logs" controller={logs} className="rounded-xl bg-card shadow-sm" />
}

/**
 * The owning entity's path in the header, each segment linking to its entity
 * (the leaf too — this is a job page); the leaf's id is subtext in the
 * Specification card, and every segment's tooltip carries its path and id.
 */
function EntityChain({ chain }: { chain: QuotaEntityView[] }): ReactNode {
  if (chain.length === 0) return <span className="text-muted-foreground">no entity</span>
  return (
    <EntityBreadcrumb
      chain={chain}
      linkLeaf
      renderSuffix={(entity) =>
        entity.penalty > 1 ? (
          <Badge
            variant="outline"
            className="border-amber-500/40 text-amber-600 dark:text-amber-400"
          >
            over quota {formatMultiplier(entity.penalty)}
          </Badge>
        ) : null
      }
    />
  )
}

function BackLink() {
  return (
    <Link
      to="/jobs"
      className="mb-3 inline-flex items-center gap-1.5 text-sm text-muted-foreground hover:text-foreground"
    >
      <ArrowLeft className="size-4" />
      Jobs
    </Link>
  )
}
