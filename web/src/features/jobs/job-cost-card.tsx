import { type ReactNode } from 'react'
import type { AttemptView, CostReport, Resources } from '@/api/types'
import {
  formatBytes,
  formatCpu,
  formatDuration,
  formatMultiplier,
  formatPercent,
  formatUcu,
  formatUcuRatePerHour,
  formatUnitPrice,
  shortId,
} from '@/lib/format'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { attemptCost, totalAttemptCost } from './attempt-cost'
import { TrueUpAmount } from './true-up-amount'

/**
 * The single home for a job's cost story (ADR 0005/0029). It always reads
 * top-to-bottom as one build-up — the per-resource rate, then the charge it
 * implies, then the refund — revealing only the parts the job's state has
 * actually produced: a queued job shows what it *will* be charged, a running
 * job shows the upfront charge with the refund still pending, a finished job
 * shows the refund and the final settled cost.
 *
 * `terminal` is the job's own state, not inferred from which cost fields are
 * populated: the settled figures follow from it, never the other way round.
 * A job placed more than once has no single charge or refund, so its cost is
 * told per attempt (`AttemptsBreakdown`). For one attempt, how it ended decides
 * what can honestly be said of its refund.
 */
export function JobCostCard({
  cost,
  requests,
  terminal,
  attempts,
}: {
  cost: CostReport
  requests: Resources
  terminal: boolean
  attempts: AttemptView[]
}) {
  const hasPenalty =
    cost.priorityMultiplier !== 1 ||
    cost.unboundedMultiplier !== 1 ||
    cost.preemptibleMultiplier !== 1
  const charged = cost.chargedUcu > 0
  // Mirrors the server's retention rule (ADR 0029): the recorded refund
  // fraction applied only if the attempt ran and its end was the user's own.
  // A platform fault (node lost, revoked, …) or an attempt that never
  // started refunds the unused charge in full, whatever the fraction says.
  const last = attempts[attempts.length - 1]
  const fractionApplied =
    attempts.length === 1 &&
    last != null &&
    last.startedAt != null &&
    last.outcome?.class !== 'Platform'

  return (
    <Card>
      <CardHeader className="p-4 pb-0">
        <CardTitle className="text-sm">Cost</CardTitle>
      </CardHeader>
      <CardContent className="space-y-4 p-4">
        <div>
          <div className="flex items-baseline gap-2">
            <span className="text-2xl font-semibold tabular-nums text-foreground">
              {formatUcu(cost.effectiveRateUcuPerSecond * 3600)}
            </span>
            <span className="text-sm text-muted-foreground">
              /hour {hasPenalty ? 'effective rate' : 'rate'}
            </span>
          </div>
          <RateBreakdown cost={cost} requests={requests} hasPenalty={hasPenalty} />
        </div>

        <div className="border-t pt-4">
          {attempts.length > 1 ? (
            <AttemptsBreakdown cost={cost} terminal={terminal} attempts={attempts} />
          ) : (
            <ChargeSection
              cost={cost}
              terminal={terminal}
              charged={charged}
              fractionApplied={fractionApplied}
            />
          )}
        </div>
      </CardContent>
    </Card>
  )
}

/** Always-visible itemisation: each resource priced per unit, then the multipliers. */
function RateBreakdown({
  cost,
  requests,
  hasPenalty,
}: {
  cost: CostReport
  requests: Resources
  hasPenalty: boolean
}) {
  return (
    <div className="mt-3 space-y-1.5 rounded-md border bg-muted/30 p-3 text-sm">
      <ResourceRow
        label="CPU"
        requested={formatCpu(requests.cpuMillis)}
        ratePerSecond={cost.rateBreakdown.cpu}
        price={formatUnitPrice(cost.rateBreakdown.cpu, 'cpu', requests.cpuMillis)}
      />
      <ResourceRow
        label="Memory"
        requested={formatBytes(requests.memoryBytes)}
        ratePerSecond={cost.rateBreakdown.memory}
        price={formatUnitPrice(cost.rateBreakdown.memory, 'bytes', requests.memoryBytes)}
      />
      <ResourceRow
        label="Disk"
        requested={formatBytes(requests.diskBytes)}
        ratePerSecond={cost.rateBreakdown.disk}
        price={formatUnitPrice(cost.rateBreakdown.disk, 'bytes', requests.diskBytes)}
      />
      <BuildupRow
        label="Base rate"
        value={formatUcuRatePerHour(cost.rateUcuPerSecond)}
        divide
        strong={!hasPenalty}
      />
      {cost.priorityMultiplier !== 1 ? (
        <BuildupRow
          label="Priority class"
          value={formatMultiplier(cost.priorityMultiplier)}
          muted
        />
      ) : null}
      {cost.unboundedMultiplier !== 1 ? (
        <BuildupRow
          label="No runtime limit"
          value={formatMultiplier(cost.unboundedMultiplier)}
          warn
        />
      ) : null}
      {cost.preemptibleMultiplier !== 1 ? (
        <BuildupRow
          label="Preemptible"
          value={formatMultiplier(cost.preemptibleMultiplier)}
          muted
        />
      ) : null}
      {hasPenalty ? (
        <BuildupRow
          label="Effective rate"
          value={formatUcuRatePerHour(cost.effectiveRateUcuPerSecond)}
          divide
          strong
        />
      ) : null}
    </div>
  )
}

/** One resource line: "Memory · 64 GiB · 16 GiB-hours/CU" on the left, its total on the right. */
function ResourceRow({
  label,
  requested,
  ratePerSecond,
  price,
}: {
  label: string
  requested: string
  ratePerSecond: number
  price: string | null
}) {
  return (
    <div className="flex items-baseline justify-between gap-3">
      <span className="min-w-0 text-muted-foreground">
        <span className="text-foreground">{label}</span> · {requested}
        {price ? ` · ${price}` : ''}
      </span>
      <span className="shrink-0 tabular-nums text-foreground">
        {formatUcuRatePerHour(ratePerSecond)}
      </span>
    </div>
  )
}

/** The charge / refund lines of a job placed at most once, as far as its state supports. */
function ChargeSection({
  cost,
  terminal,
  charged,
  fractionApplied,
}: {
  cost: CostReport
  terminal: boolean
  charged: boolean
  /** Whether `cost.refundFraction` is what the displayed refund applied. */
  fractionApplied: boolean
}) {
  // An unbounded job pays an interval at a time (ADR 0046), so its charge is a
  // running sum: not made at placement, and not one window's worth.
  const renews = cost.chargeWindowIsDefault
  const chargedLabel = !renews ? 'Charged at placement' : terminal ? 'Charged' : 'Charged so far'
  const rate = formatUcuRatePerHour(cost.effectiveRateUcuPerSecond)
  const window = formatDuration(cost.chargeWindowSeconds)
  const windowLine = (
    <span className="text-xs text-muted-foreground">
      {rate} × {window} {renews ? 'renewal interval' : 'max runtime'}
    </span>
  )
  const chargedLine = renews ? (
    <p className="text-xs text-muted-foreground">
      {rate}, charged {window} at a time as it runs
    </p>
  ) : null

  if (!charged && !terminal) {
    return (
      <div className="space-y-1">
        <BuildupRow label="Will be charged" value={formatUcu(cost.estimatedUcu)} strong />
        {windowLine}
        <p className="pt-1 text-xs text-muted-foreground">
          Charged upfront to your quota when the job is placed on a node.
        </p>
      </div>
    )
  }

  if (!charged) {
    // Terminal without ever being placed (aborted while queued): nothing was
    // charged, so there is nothing to refund or settle.
    return (
      <div className="space-y-1">
        <BuildupRow label="Final cost" value={formatUcu(0)} strong />
        <p className="pt-1 text-xs text-muted-foreground">
          Never placed on a node, so nothing was charged.
        </p>
      </div>
    )
  }

  if (!terminal) {
    return (
      <div className="space-y-1">
        <BuildupRow label={chargedLabel} value={formatUcu(cost.chargedUcu)} strong />
        {chargedLine ?? windowLine}
        <BuildupRow
          label="Refund at finish"
          value={<span className="text-muted-foreground">— still running</span>}
        />
      </div>
    )
  }

  if (cost.actualUcu == null) {
    // Terminal, but the server could not settle it: an attempt finished
    // before its settlement was retained. Say so rather than show the gross
    // charge as the final cost.
    return (
      <div className="space-y-1.5">
        <BuildupRow label={chargedLabel} value={formatUcu(cost.chargedUcu)} />
        {chargedLine}
        <BuildupRow label="Refund" value={<span className="text-muted-foreground">unknown</span>} />
        <BuildupRow
          label="Final cost"
          value={<span className="text-muted-foreground">unavailable</span>}
          divide
          strong
        />
        <p className="text-xs text-muted-foreground">
          Settlement was not recorded for this job, so the refund and final cost cannot be shown.
        </p>
      </div>
    )
  }

  return (
    <div className="space-y-1.5">
      <BuildupRow label={chargedLabel} value={formatUcu(cost.chargedUcu)} />
      {chargedLine}
      <div>
        <BuildupRow
          label={cost.trueUp?.kind === 'Surcharge' ? 'Surcharge' : 'Refund'}
          value={
            cost.trueUp ? (
              <TrueUpAmount trueUp={cost.trueUp} />
            ) : (
              // Policy may refund none of the unused time, so an early finish
              // can leave no refund too.
              <span className="text-muted-foreground">
                {fractionApplied && cost.refundFraction === 0
                  ? 'none — policy refunds no unused time'
                  : 'none — ran to its limit'}
              </span>
            )
          }
        />
        {cost.trueUp?.kind === 'Refund' && fractionApplied ? (
          <p className="text-xs text-muted-foreground">
            {formatPercent(cost.refundFraction)} of the unused runtime
          </p>
        ) : null}
      </div>
      <BuildupRow label="Final cost" value={formatUcu(cost.actualUcu)} divide strong />
    </div>
  )
}

/**
 * A retried job's cost, one row per attempt: each was charged on its own
 * placement and settled on its own end. The last row is their sum, which is
 * the job's final cost once it is terminal and provisional before that.
 */
function AttemptsBreakdown({
  cost,
  terminal,
  attempts,
}: {
  cost: CostReport
  terminal: boolean
  attempts: AttemptView[]
}) {
  const total = terminal ? cost.actualUcu : totalAttemptCost(attempts)
  const kinds = new Set(attempts.flatMap((a) => (a.trueUp ? [a.trueUp.kind] : [])))
  const adjustmentLabel = kinds.size > 1 ? 'Adjustment' : ([...kinds][0] ?? 'Refund')

  return (
    <div className="space-y-2 overflow-x-auto">
      <table className="w-full text-sm tabular-nums">
        <thead>
          <tr className="text-xs text-muted-foreground [&>th]:pb-1.5 [&>th]:font-medium">
            <th className="text-left">Attempt</th>
            <th className="pl-2 text-right">Charged</th>
            <th className="pl-2 text-right">{adjustmentLabel}</th>
            <th className="pl-2 text-right">Cost</th>
          </tr>
        </thead>
        <tbody>
          {attempts.map((attempt) => {
            const own = attemptCost(attempt)
            return (
              <tr key={attempt.id} className="[&>td]:whitespace-nowrap [&>td]:py-1">
                <td className="font-mono text-xs">{shortId(attempt.id)}</td>
                <td className="pl-2 text-right">{formatUcu(attempt.chargedUcu)}</td>
                <td className="pl-2 text-right">
                  {own.kind === 'settled' ? (
                    <SignedAdjustment ucu={own.ucu - attempt.chargedUcu} />
                  ) : (
                    <span className="text-muted-foreground">
                      {own.kind === 'live' ? 'pending' : 'unknown'}
                    </span>
                  )}
                </td>
                <td
                  className={
                    'pl-2 text-right' + (own.kind === 'settled' ? '' : ' text-muted-foreground')
                  }
                >
                  {own.kind === 'unknown' ? '—' : formatUcu(own.ucu)}
                </td>
              </tr>
            )
          })}
        </tbody>
        <tfoot>
          <tr className="border-t [&>*]:whitespace-nowrap [&>*]:pt-1.5">
            <th className="text-left font-normal">{terminal ? 'Final cost' : 'Cost so far'}</th>
            <td className="pl-2 text-right">{formatUcu(cost.chargedUcu)}</td>
            <td className="pl-2 text-right">
              {total == null ? (
                <span className="text-muted-foreground">unknown</span>
              ) : (
                <SignedAdjustment ucu={total - cost.chargedUcu} />
              )}
            </td>
            <td className="pl-2 text-right font-medium text-foreground">
              {total == null ? <span className="text-muted-foreground">—</span> : formatUcu(total)}
            </td>
          </tr>
        </tfoot>
      </table>
      <BreakdownNote cost={cost} terminal={terminal} attempts={attempts} total={total} />
    </div>
  )
}

/** What the breakdown's total leaves out, when it is not simply final. */
function BreakdownNote({
  cost,
  terminal,
  attempts,
  total,
}: {
  cost: CostReport
  terminal: boolean
  attempts: AttemptView[]
  total: number | null
}) {
  let note: string | null = null
  if (total == null) {
    note = `Settlement was not recorded for every attempt, so the ${
      terminal ? 'final cost' : 'cost so far'
    } cannot be shown.`
  } else if (!terminal) {
    note = attempts.some((a) => attemptCost(a).kind === 'live')
      ? 'The current attempt counts at its full charge. Any refund for unused time is settled when it ends.'
      : `The next attempt will be charged ${formatUcu(cost.estimatedUcu)} when it is placed on a node.`
  }
  return note ? <p className="text-xs text-muted-foreground">{note}</p> : null
}

/** A settled adjustment as a signed amount: "−3.2 CU" refunded, "+0.1 CU" surcharged. */
function SignedAdjustment({ ucu }: { ucu: number }) {
  if (ucu === 0) return <span className="text-muted-foreground">none</span>
  return (
    <span
      className={
        ucu < 0 ? 'text-emerald-600 dark:text-emerald-400' : 'text-amber-600 dark:text-amber-400'
      }
    >
      {ucu < 0 ? '−' : '+'}
      {formatUcu(Math.abs(ucu))}
    </span>
  )
}

/** One label/value line in the build-up, with optional divider and emphasis. */
function BuildupRow({
  label,
  value,
  muted,
  strong,
  warn,
  divide,
}: {
  label: string
  value: ReactNode
  muted?: boolean
  strong?: boolean
  warn?: boolean
  divide?: boolean
}) {
  return (
    <div
      className={
        'flex items-baseline justify-between gap-3' +
        (divide ? ' border-t pt-1.5' : '') +
        (warn ? ' text-amber-600 dark:text-amber-400' : '')
      }
    >
      <span className={warn ? '' : muted ? 'text-muted-foreground' : 'text-foreground'}>
        {label}
      </span>
      <span className={'tabular-nums ' + (strong ? 'font-medium text-foreground' : '')}>
        {value}
      </span>
    </div>
  )
}
