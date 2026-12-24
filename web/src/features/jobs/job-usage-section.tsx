import { useMemo, useState } from 'react'
import {
  Area,
  AreaChart,
  CartesianGrid,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts'
import { Gauge } from 'lucide-react'
import { jobAttemptId, type AttemptId, type JobDetail, type UsagePoint } from '@/api/types'
import { useJobUsage } from '@/api/queries'
import { formatBytes, formatCpu, formatTimeOfDay, shortId } from '@/lib/format'
import { byteTicks, cpuTicks } from '@/lib/ticks'
import { EmptyState } from '@/components'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Select } from '@/components/ui/select'
import { Skeleton } from '@/components/ui/skeleton'
import { AXIS_TICK, TOOLTIP_CONTENT_STYLE } from './chart-theme'
import { usagePlaceholder } from './usage-placeholder'

/**
 * Resource usage of one attempt: CPU / memory / disk charts with an attempt
 * picker (usage is measured per attempt, so retries each have their own
 * series). An attempt with nothing to chart gets a placeholder saying why.
 */
export function JobUsageSection({ job }: { job: JobDetail }) {
  const attempts = job.attempts
  const currentAttemptId = jobAttemptId(job.state)
  const fallback = currentAttemptId ?? attempts[attempts.length - 1]?.id ?? null
  const [picked, setPicked] = useState<AttemptId | null>(null)
  // A stale pick (e.g. the world moved on) falls back to the current attempt.
  const attemptId = picked !== null && attempts.some((a) => a.id === picked) ? picked : fallback
  const usage = useJobUsage(job.id, attemptId)
  // The wire response carries cumulative counters (a client differences
  // consecutive samples to derive rates); this derives the chartable
  // instantaneous series once per fetch. `requested` for the reference
  // lines comes from the job's own spec — the usage response no longer
  // echoes it (see the "Job usage metrics" note in api/types.ts).
  const series = useMemo(() => deriveUsageSeries(usage.data?.samples ?? []), [usage.data])
  const requested = job.spec.requests
  const attempt = attempts.find((a) => a.id === attemptId) ?? null
  const source = usage.data?.sources.find((s) => s.attempt === attemptId) ?? null
  // Switching attempts keeps the previous answer on screen while the next one
  // loads; without samples there is nothing to keep, and the old attempt's
  // verdict must not be read as this one's.
  const loading = usage.isLoading || (usage.isPlaceholderData && series.length === 0)

  return (
    <Card className="flex min-w-0 flex-col">
      <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-3 p-4 pb-0">
        <CardTitle className="text-sm">Usage</CardTitle>
        {attempts.length > 1 ? (
          <label className="flex items-center gap-2 text-xs text-muted-foreground">
            Attempt
            <Select
              value={attemptId ?? ''}
              onChange={(e) => setPicked(e.target.value)}
              className="h-8 font-mono text-xs"
              aria-label="Attempt to chart"
            >
              {[...attempts].reverse().map((a) => (
                <option key={a.id} value={a.id}>
                  {shortId(a.id)} · {a.state}
                  {a.id === currentAttemptId ? ' (current)' : ''}
                </option>
              ))}
            </Select>
          </label>
        ) : null}
      </CardHeader>
      <CardContent className="@container flex-1 p-4">
        {loading ? (
          <Skeleton className="h-48" />
        ) : usage.isError && series.length === 0 ? (
          <EmptyState
            icon={Gauge}
            title="Could not load usage"
            description="The request for this attempt's samples failed; it is retried automatically."
          />
        ) : series.length === 0 ? (
          <EmptyState icon={Gauge} {...usagePlaceholder(job, attempt, source)} />
        ) : (
          <div className="grid h-full gap-4 @xl:grid-cols-3">
            <UsageChart
              title="CPU"
              samples={series}
              dataKey="cpuMillis"
              requested={requested.cpuMillis}
              format={formatCpu}
              makeTicks={cpuTicks}
              color="var(--chart-1)"
            />
            <UsageChart
              title="Memory"
              samples={series}
              dataKey="memoryBytes"
              requested={requested.memoryBytes}
              format={formatBytes}
              makeTicks={byteTicks}
              color="var(--chart-2)"
            />
            <UsageChart
              title="Disk"
              samples={series}
              dataKey="diskBytes"
              requested={requested.diskBytes}
              format={formatBytes}
              makeTicks={byteTicks}
              color="var(--chart-3)"
            />
          </div>
        )}
      </CardContent>
    </Card>
  )
}

/** One instantaneous chart point, derived from the wire's cumulative samples. */
interface UsageChartPoint {
  t: Date
  cpuMillis: number
  memoryBytes: number
  diskBytes: number
}

/**
 * Turn the wire's cumulative `UsagePoint`s into instantaneous chart points:
 * CPU is a rate (derived by differencing consecutive `cpuUsageTotalUs`
 * against the elapsed wall time), while memory and disk are already
 * point-in-time quantities on the wire, so they pass through directly. The
 * first sample has no predecessor to difference against, so it is dropped —
 * every returned point has a well-defined instantaneous CPU rate.
 */
function deriveUsageSeries(samples: UsagePoint[]): UsageChartPoint[] {
  const points: UsageChartPoint[] = []
  for (let i = 1; i < samples.length; i += 1) {
    const prev = samples[i - 1]!
    const cur = samples[i]!
    const dtSeconds = (cur.at.getTime() - prev.at.getTime()) / 1000
    const cpuDeltaUs = cur.cpuUsageTotalUs - prev.cpuUsageTotalUs
    // (µs of CPU time / 1e6) = core-seconds consumed over dtSeconds;
    // /dtSeconds = cores; *1000 = millicores.
    const cpuMillis = dtSeconds > 0 ? Math.max(0, (cpuDeltaUs / 1_000_000 / dtSeconds) * 1000) : 0
    points.push({
      t: cur.at,
      cpuMillis,
      memoryBytes: cur.memoryUsedBytes,
      diskBytes: cur.diskWritableBytes + cur.diskImageBytes,
    })
  }
  return points
}

function UsageChart({
  title,
  samples,
  dataKey,
  requested,
  format,
  makeTicks,
  color,
}: {
  title: string
  samples: UsageChartPoint[]
  dataKey: 'cpuMillis' | 'memoryBytes' | 'diskBytes'
  requested: number
  format: (n: number) => string
  /** Nice-tick generator for this dimension's unit (see lib/ticks.ts). */
  makeTicks: (max: number) => number[]
  color: string
}) {
  const gradientId = `usage-fill-${dataKey}`
  const data = samples.map((s) => ({ tUs: s.t, value: s[dataKey] }))
  const dataMax = data.reduce((m, d) => Math.max(m, d.value), 0)
  const ticks = makeTicks(Math.max(dataMax, requested))
  const top = ticks[ticks.length - 1] ?? requested

  return (
    <div className="flex min-w-0 flex-col">
      <h4 className="mb-1 text-xs font-medium text-muted-foreground">{title}</h4>
      {/* Taken out of flow so the chart fills its row without holding it open. */}
      <div className="relative min-h-45 flex-1">
        <div className="absolute inset-0">
          <ResponsiveContainer width="100%" height="100%">
            <AreaChart data={data} margin={{ top: 8, right: 8, bottom: 0, left: 0 }}>
              <defs>
                <linearGradient id={gradientId} x1="0" y1="0" x2="0" y2="1">
                  <stop offset="0%" stopColor={color} stopOpacity={0.35} />
                  <stop offset="100%" stopColor={color} stopOpacity={0.02} />
                </linearGradient>
              </defs>
              <CartesianGrid stroke="var(--border)" strokeDasharray="3 3" vertical={false} />
              <XAxis
                dataKey="tUs"
                tickFormatter={formatTimeOfDay}
                tick={AXIS_TICK}
                stroke="var(--border)"
                minTickGap={48}
              />
              <YAxis
                tick={AXIS_TICK}
                stroke="var(--border)"
                width={64}
                tickFormatter={format}
                ticks={ticks}
                interval={0}
                domain={[0, top]}
              />
              <Tooltip
                contentStyle={TOOLTIP_CONTENT_STYLE}
                labelFormatter={(ms) => formatTimeOfDay(new Date(Number(ms)))}
                formatter={(value) => [format(Number(value)), title]}
              />
              <ReferenceLine
                y={requested}
                stroke="var(--muted-foreground)"
                strokeDasharray="4 4"
                label={{
                  value: 'requested',
                  position: 'insideTopRight',
                  fill: 'var(--muted-foreground)',
                  fontSize: 11,
                }}
              />
              <Area
                type="monotone"
                dataKey="value"
                stroke={color}
                strokeWidth={2}
                fill={`url(#${gradientId})`}
                isAnimationActive={false}
              />
            </AreaChart>
          </ResponsiveContainer>
        </div>
      </div>
    </div>
  )
}
