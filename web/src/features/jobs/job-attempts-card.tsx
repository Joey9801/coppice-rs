import { Fragment } from 'react'
import type { AttemptId, AttemptView } from '@/api/types'
import { shortId } from '@/lib/format'
import { IdLink, outcomePill, StatePill, TimeAgo } from '@/components'
import { cn } from '@/lib/utils'
import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { AttemptCostCell } from './attempt-cost-cell'
import { AttemptPreemptionDetail } from './attempt-preemption'
import { AttemptRuntimeCell } from './attempt-runtime-cell'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'

export function JobAttemptsCard({
  attempts,
  currentAttempt,
  retriesUsed,
  maxRetries,
}: {
  attempts: AttemptView[]
  currentAttempt: AttemptId | null
  retriesUsed: number
  maxRetries: number
}) {
  const preempted = attempts.filter((a) => a.outcome?.kind === 'Preempted').length

  return (
    <Card>
      <CardHeader className="flex flex-row flex-wrap items-baseline justify-between gap-x-3 gap-y-1 p-4 pb-0">
        <CardTitle className="text-sm">Attempts ({attempts.length})</CardTitle>
        <p className="text-xs text-muted-foreground">
          {maxRetries === 0 ? 'No retries allowed' : `${retriesUsed} of ${maxRetries} retries used`}
          {/* A preempted attempt requeues for free (ADR 0044 §2): it does not
              count against the budget. */}
          {preempted > 0 ? (
            <span title="A preempted attempt is requeued without using a retry">
              {' '}
              · {preempted} preempted
            </span>
          ) : null}
        </p>
      </CardHeader>
      <CardContent className="p-4">
        {attempts.length === 0 ? (
          <p className="py-4 text-center text-sm text-muted-foreground">
            No attempts yet — the job hasn't been placed on a node.
          </p>
        ) : (
          <div className="rounded-lg border">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Attempt</TableHead>
                  <TableHead>Node</TableHead>
                  <TableHead>State</TableHead>
                  <TableHead>Runtime</TableHead>
                  {/* First to go when narrow: runtime and end already imply it. */}
                  <TableHead className="hidden xl:table-cell">Started</TableHead>
                  <TableHead>Ended</TableHead>
                  <TableHead className="text-right">Cost</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {attempts.map((attempt) => {
                  const isCurrent = attempt.id === currentAttempt
                  const preemption = attempt.preemption
                  return (
                    <Fragment key={attempt.id}>
                      <TableRow
                        className={cn(isCurrent && 'bg-muted/40', preemption && 'border-b-0')}
                      >
                        <TableCell className="whitespace-nowrap font-mono text-xs">
                          {shortId(attempt.id)}
                          {isCurrent || attempt.preemptible ? (
                            <div className="mt-1 flex items-center gap-1.5">
                              {isCurrent ? (
                                <span className="rounded-full bg-primary/10 px-1.5 py-0.5 text-[10px] font-medium text-primary">
                                  current
                                </span>
                              ) : null}
                              {attempt.preemptible ? (
                                <Badge
                                  variant="outline"
                                  className="text-[10px]"
                                  title="Placed as effectively preemptible: eligible for preemption and charged at the preemptible discount"
                                >
                                  preemptible
                                </Badge>
                              ) : null}
                            </div>
                          ) : null}
                        </TableCell>
                        <TableCell>
                          <IdLink id={attempt.node} />
                        </TableCell>
                        <TableCell>
                          {/* How it ended says that it ended. */}
                          {attempt.outcome ? (
                            outcomePill(attempt.outcome)
                          ) : (
                            <StatePill state={attempt.state} />
                          )}
                        </TableCell>
                        <TableCell className="whitespace-nowrap tabular-nums">
                          <AttemptRuntimeCell attempt={attempt} />
                        </TableCell>
                        <TableCell className="hidden whitespace-nowrap text-muted-foreground xl:table-cell">
                          {attempt.startedAt != null ? <TimeAgo t={attempt.startedAt} /> : '—'}
                        </TableCell>
                        <TableCell className="whitespace-nowrap text-muted-foreground">
                          {attempt.endedAt != null ? <TimeAgo t={attempt.endedAt} /> : '—'}
                        </TableCell>
                        <TableCell className="whitespace-nowrap text-right tabular-nums">
                          <AttemptCostCell attempt={attempt} />
                        </TableCell>
                      </TableRow>
                      {preemption ? (
                        <TableRow
                          className={cn('hover:bg-transparent', isCurrent && 'bg-muted/40')}
                        >
                          <TableCell colSpan={7} className="pt-0">
                            <AttemptPreemptionDetail preemption={preemption} />
                          </TableCell>
                        </TableRow>
                      ) : null}
                    </Fragment>
                  )
                })}
              </TableBody>
            </Table>
          </div>
        )}
      </CardContent>
    </Card>
  )
}
