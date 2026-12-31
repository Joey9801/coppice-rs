import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { ApiError } from './client'
import { setTokensForTests } from '@/auth/oidc'
import { createRealClient } from './real-client'

/**
 * Focused wire-mapping tests for the real client: fetch is stubbed so these
 * never touch a network, and each test asserts one boundary concern —
 * request shape (path/query), response mapping (snake_case → camelCase,
 * ISO strings → `Date`, lower_snake enum values → the PascalCase unions in
 * `types.ts`), or error translation. Full read-path coverage (every field
 * of every DTO) lives in the Rust `dto.rs`/`routes.rs` tests; these guard
 * the TS-side boundary only.
 */

function jsonResponse(body: unknown, init?: Partial<{ status: number; headers: HeadersInit }>) {
  return new Response(JSON.stringify(body), {
    status: init?.status ?? 200,
    headers: { 'Content-Type': 'application/json', ...init?.headers },
  })
}

let fetchMock: ReturnType<typeof vi.fn>

beforeEach(() => {
  fetchMock = vi.fn()
  vi.stubGlobal('fetch', fetchMock)
})

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('getClusterOverview', () => {
  it('maps snake_case fields, phase keys, and ISO instants', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        cluster_id: 'cluster-00000000-0000-0000-0000-000000000001',
        queue: {
          depth: 3,
          accruing: 1,
          drain_rate_per_minute: 1.5,
          arrival_rate_per_minute: null,
          oldest_queued_age_seconds: 42,
          by_state: { queued: 3, running: 1 },
          history: [
            {
              t: '2026-01-01T00:00:00.000000Z',
              depth: 3,
              drained_per_minute: 1,
              arrived_per_minute: 2,
            },
          ],
        },
        capacity: {
          nodes: { total: 2, open: 2, lost: 0 },
          capacity: { cpu_millis: 1000, memory_bytes: 2, disk_bytes: 3 },
          allocated: { cpu_millis: 100, memory_bytes: 1, disk_bytes: 1 },
          used: { cpu_millis: 50, memory_bytes: 0, disk_bytes: 0 },
          reporting_nodes: 1,
          total_nodes: 2,
          history: [
            {
              t: '2026-01-01T00:00:00.000000Z',
              capacity: { cpu_millis: 1000, memory_bytes: 2, disk_bytes: 3 },
              allocated: { cpu_millis: 90, memory_bytes: 1, disk_bytes: 1 },
              used: null,
              reporting_nodes: 1,
              total_nodes: 2,
            },
          ],
        },
      }),
    )
    const client = createRealClient()
    const overview = await client.getClusterOverview()

    expect(fetchMock).toHaveBeenCalledWith('/api/v1/overview', expect.anything())
    expect(overview.clusterId).toBe('cluster-00000000-0000-0000-0000-000000000001')
    expect(overview.queue.depth).toBe(3)
    expect(overview.queue.accruing).toBe(1)
    expect(overview.queue.drainRatePerMinute).toBe(1.5)
    expect(overview.queue.arrivalRatePerMinute).toBeNull()
    expect(overview.queue.byState.Queued).toBe(3)
    expect(overview.queue.byState.Running).toBe(1)
    expect(overview.queue.byState.Succeeded).toBe(0)
    expect(overview.queue.history[0]!.t).toBeInstanceOf(Date)
    expect(overview.queue.history[0]!.t.toISOString()).toBe('2026-01-01T00:00:00.000Z')
    expect(overview.capacity.capacity.cpuMillis).toBe(1000)
    expect(overview.capacity.used).toEqual({ cpuMillis: 50, memoryBytes: 0, diskBytes: 0 })
    expect(overview.capacity.reportingNodes).toBe(1)
    expect(overview.capacity.totalNodes).toBe(2)
    expect(overview.capacity.history).toHaveLength(1)
    expect(overview.capacity.history[0]!.used).toBeNull()
    expect(overview.capacity.history[0]!.reportingNodes).toBe(1)
    expect(overview.capacity.history[0]!.totalNodes).toBe(2)
  })

  it('maps a null cluster-wide `used` (no node reporting) through as null', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        cluster_id: 'cluster-00000000-0000-0000-0000-000000000001',
        queue: {
          depth: 0,
          drain_rate_per_minute: null,
          arrival_rate_per_minute: null,
          oldest_queued_age_seconds: null,
          by_state: {},
          history: [],
        },
        capacity: {
          nodes: { total: 1, open: 1, lost: 0 },
          capacity: { cpu_millis: 1000, memory_bytes: 2, disk_bytes: 3 },
          allocated: { cpu_millis: 0, memory_bytes: 0, disk_bytes: 0 },
          used: null,
          reporting_nodes: 0,
          total_nodes: 1,
          history: [],
        },
        recent_events: { floor_index: 0, events: [] },
      }),
    )
    const client = createRealClient()
    const overview = await client.getClusterOverview()

    expect(overview.capacity.used).toBeNull()
    expect(overview.capacity.reportingNodes).toBe(0)
    expect(overview.capacity.totalNodes).toBe(1)
    expect(overview.capacity.history).toEqual([])
  })
})

describe('listJobs', () => {
  it('encodes the filter as URL-encoded JSON with wire casing', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ jobs: [], next_cursor: null }))
    const client = createRealClient()
    await client.listJobs({
      filter: { phase: { in: ['Queued', 'Running'] } },
      limit: 50,
    })

    const url = fetchMock.mock.calls[0]![0] as string
    expect(url.startsWith('/api/v1/jobs?')).toBe(true)
    const params = new URLSearchParams(url.split('?')[1])
    expect(JSON.parse(params.get('filter')!)).toEqual({ phase: { in: ['queued', 'running'] } })
    expect(params.get('limit')).toBe('50')
  })

  it('reconstructs Attempting state from the flattened wire fields', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        jobs: [
          {
            id: 'job-00000000-0000-0000-0000-000000000001',
            state: 'attempting',
            attempt: 'attempt-00000000-0000-0000-0000-000000000001',
            image: 'busybox',
            quota_entity: 'quota-00000000-0000-0000-0000-000000000001',
            quota_entity_path: 'acme/root',
            priority: 0,
            submitted_at: '2026-01-01T00:00:00.000000Z',
            terminal_at: null,
            node: 'node-00000000-0000-0000-0000-000000000001',
            attempt_state: 'running',
            funding_fraction: null,
            cost_ucu: 10,
            outcome: null,
          },
        ],
        next_cursor: null,
      }),
    )
    const client = createRealClient()
    const result = await client.listJobs({})
    expect(result.jobs[0]!.state).toEqual({
      kind: 'Attempting',
      attempt: 'attempt-00000000-0000-0000-0000-000000000001',
    })
    expect(result.jobs[0]!.attemptState).toBe('Running')
    expect(result.jobs[0]!.costUcu).toBe(10)
  })
})

describe('getJobUsage', () => {
  it('scopes the request to the attempt and passes cumulative counters through', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        samples: [
          {
            attempt: 'attempt-00000000-0000-0000-0000-000000000001',
            at: '2026-01-01T00:00:01.000000Z',
            cpu_usage_total_us: 500_000,
            cpu_throttled_total_us: 0,
            memory_used_bytes: 1024,
            memory_peak_bytes: 2048,
            disk_writable_bytes: 10,
            disk_image_bytes: 20,
            net_rx_bytes_total: 0,
            net_tx_bytes_total: 0,
            blkio_read_bytes_total: 0,
            blkio_write_bytes_total: 0,
          },
        ],
        sources: [
          {
            attempt: 'attempt-00000000-0000-0000-0000-000000000001',
            node: 'node-00000000-0000-0000-0000-000000000001',
            availability: 'expired',
            truncated: false,
            earliest_available_at: null,
            reclaimed: 'age',
            reason: null,
          },
        ],
        next_cursor: null,
      }),
    )
    const client = createRealClient()
    const usage = await client.getJobUsage(
      'job-00000000-0000-0000-0000-000000000001',
      'attempt-00000000-0000-0000-0000-000000000001',
    )

    const url = fetchMock.mock.calls[0]![0] as string
    expect(url).toContain('/jobs/job-00000000-0000-0000-0000-000000000001/usage?')
    expect(url).toContain('attempt=attempt-00000000-0000-0000-0000-000000000001')
    expect(usage.samples[0]!.cpuUsageTotalUs).toBe(500_000)
    expect(usage.samples[0]!.at).toBeInstanceOf(Date)
    expect(usage.sources[0]).toMatchObject({ availability: 'expired', reclaimed: 'age' })
  })
})

describe('getNodeUtilization', () => {
  it('fetches the node utilization route and maps null `used` samples through as null', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        capacity: { cpu_millis: 8000, memory_bytes: 1000, disk_bytes: 2000 },
        samples: [
          {
            t: '2026-01-01T00:00:00.000000Z',
            allocated: { cpu_millis: 4000, memory_bytes: 500, disk_bytes: 1000 },
            used: { cpu_millis: 3000, memory_bytes: 400, disk_bytes: 900 },
          },
          {
            t: '2026-01-01T00:00:30.000000Z',
            allocated: { cpu_millis: 4000, memory_bytes: 500, disk_bytes: 1000 },
            used: null,
          },
        ],
      }),
    )
    const client = createRealClient()
    const utilization = await client.getNodeUtilization('node-00000000-0000-0000-0000-000000000001')

    expect(fetchMock).toHaveBeenCalledWith(
      '/api/v1/nodes/node-00000000-0000-0000-0000-000000000001/utilization',
      expect.anything(),
    )
    expect(utilization.capacity.cpuMillis).toBe(8000)
    expect(utilization.samples[0]!.used).toEqual({
      cpuMillis: 3000,
      memoryBytes: 400,
      diskBytes: 900,
    })
    expect(utilization.samples[1]!.used).toBeNull()
    expect(utilization.samples[1]!.t).toBeInstanceOf(Date)
  })
})

describe('getQuotaEntity', () => {
  it('maps a null over_quota_ratio/penalty (infinite on the wire) to Infinity', async () => {
    const entityWithInfiniteFields = {
      id: 'quota-00000000-0000-0000-0000-000000000001',
      name: 'zero-quota-team',
      path: 'zero-quota-team',
      parent: null,
      quota_ucu: 0,
      usage_ucu: 10,
      over_quota_ratio: null,
      penalty: null,
      created_at: '2026-01-01T00:00:00.000000Z',
      updated_at: '2026-01-01T00:00:00.000000Z',
      preemptible: true,
      queued_count: 0,
      running_count: 1,
    }
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        entity: entityWithInfiniteFields,
        chain: [
          {
            id: 'quota-00000000-0000-0000-0000-000000000001',
            name: 'zero-quota-team',
            path: 'zero-quota-team',
            parent: null,
            quota_ucu: 0,
            usage_ucu: 10,
            over_quota_ratio: null,
            penalty: null,
          },
        ],
        children: [],
        stats: {
          by_state: {},
          oldest_queued_age_seconds: null,
          burn_rate_ucu_per_second: 0,
          charged_ucu_24h: null,
          usage_history: [],
        },
      }),
    )
    const client = createRealClient()
    const detail = await client.getQuotaEntity('quota-00000000-0000-0000-0000-000000000001')

    expect(detail.entity.overQuotaRatio).toBe(Infinity)
    expect(detail.entity.penalty).toBe(Infinity)
    expect(detail.chain[0]!.overQuotaRatio).toBe(Infinity)
    expect(detail.chain[0]!.penalty).toBe(Infinity)
  })
})

describe('getJob queue explainer', () => {
  it('maps a null penalty_chain entry and penalty_product (infinite on the wire) to Infinity', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        id: 'job-00000000-0000-0000-0000-000000000001',
        state: 'queued',
        spec: {
          image: 'busybox',
          command: [],
          entrypoint: null,
          requests: { cpu_millis: 100, memory_bytes: 1, disk_bytes: 1 },
          priority: 0,
          max_runtime_seconds: null,
          quota_entity: 'quota-00000000-0000-0000-0000-000000000001',
          quota_entity_path: 'acme/root',
          retry: { max_retries: 0, retry_user_errors: false },
          preemption: { preemptible: false, notice_seconds: 60, notice_signal: 'SIGUSR1' },
        },
        submitted_at: '2026-01-01T00:00:00.000000Z',
        state_since: '2026-01-01T00:00:00.000000Z',
        terminal_at: null,
        retries_used: 0,
        abort_requested: null,
        entity_chain: [],
        attempts: [],
        queue: {
          multiplier: 1,
          penalty_chain: [
            {
              entity: 'quota-00000000-0000-0000-0000-000000000001',
              name: 'zero-quota-team',
              path: 'zero-quota-team',
              usage_ucu: 10,
              quota_ucu: 0,
              over_quota_ratio: null,
              penalty: null,
            },
          ],
          penalty_product: null,
          age_seconds: 5,
        },
        accrual: null,
        cost: {
          rate_ucu_per_second: 0,
          rate_breakdown: { cpu: 0, memory: 0, disk: 0 },
          priority_multiplier: 1,
          unbounded_multiplier: 1,
          preemptible_multiplier: 1,
          effective_rate_ucu_per_second: 0,
          charge_window_seconds: 0,
          charge_window_is_default: true,
          estimated_ucu: 0,
          charged_ucu: 0,
          refund_fraction: 0,
          actual_ucu: null,
          true_up: null,
        },
      }),
    )
    const client = createRealClient()
    const job = await client.getJob('job-00000000-0000-0000-0000-000000000001')

    expect(job.queue).not.toBeNull()
    expect(job.queue!.penaltyChain[0]!.overQuotaRatio).toBe(Infinity)
    expect(job.queue!.penaltyChain[0]!.penalty).toBe(Infinity)
    expect(job.queue!.penaltyProduct).toBe(Infinity)
    // The explainer carries exactly the server's terms — no fabricated
    // position or composed score: `null` on the wire is the honest
    // in-memory Infinity, and age passes through untouched.
    expect(job.queue!.multiplier).toBe(1)
    expect(job.queue!.ageSeconds).toBe(5)
    expect(Object.keys(job.queue!).sort()).toEqual([
      'ageSeconds',
      'multiplier',
      'penaltyChain',
      'penaltyProduct',
    ])
  })
})

describe('getJob spec env', () => {
  it('maps env straight through from the wire (no fabricated default)', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        id: 'job-00000000-0000-0000-0000-000000000001',
        state: 'queued',
        spec: {
          image: 'busybox',
          command: [],
          entrypoint: null,
          env: { FOO: 'bar', PATH: '/usr/bin' },
          requests: { cpu_millis: 100, memory_bytes: 1, disk_bytes: 1 },
          priority: 0,
          max_runtime_seconds: null,
          quota_entity: 'quota-00000000-0000-0000-0000-000000000001',
          quota_entity_path: 'acme/root',
          retry: { max_retries: 0, retry_user_errors: false },
          preemption: { preemptible: false, notice_seconds: 60, notice_signal: 'SIGUSR1' },
        },
        submitted_at: '2026-01-01T00:00:00.000000Z',
        state_since: '2026-01-01T00:00:00.000000Z',
        terminal_at: null,
        retries_used: 0,
        abort_requested: null,
        entity_chain: [],
        attempts: [],
        queue: null,
        accrual: null,
        cost: {
          rate_ucu_per_second: 0,
          rate_breakdown: { cpu: 0, memory: 0, disk: 0 },
          priority_multiplier: 1,
          unbounded_multiplier: 1,
          preemptible_multiplier: 1,
          effective_rate_ucu_per_second: 0,
          charge_window_seconds: 0,
          charge_window_is_default: true,
          estimated_ucu: 0,
          charged_ucu: 0,
          refund_fraction: 0,
          actual_ucu: null,
          true_up: null,
        },
        metadata: {},
      }),
    )
    const client = createRealClient()
    const job = await client.getJob('job-00000000-0000-0000-0000-000000000001')

    expect(job.spec.env).toEqual({ FOO: 'bar', PATH: '/usr/bin' })
  })
})

describe('getJob attempts', () => {
  it('maps attempt started_at/ended_at to Dates, honestly absent when null', async () => {
    const attempt = (overrides: Record<string, unknown>) => ({
      id: 'attempt-00000000-0000-0000-0000-00000000000a',
      job: 'job-00000000-0000-0000-0000-000000000001',
      node: 'node-00000000-0000-0000-0000-000000000001',
      allocation: 'alloc-00000000-0000-0000-0000-000000000001',
      state: 'Terminal',
      outcome: { kind: 'Exited', exit_code: 0, class: 'Success' },
      started_at: '2026-01-01T00:01:00.000000Z',
      ended_at: '2026-01-01T00:05:00.000000Z',
      rate_ucu_per_second: 1,
      charged_ucu: 240,
      settled_ucu: null,
      true_up: null,
      preemptible: false,
      preemption: null,
      ...overrides,
    })
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        id: 'job-00000000-0000-0000-0000-000000000001',
        state: 'succeeded',
        spec: {
          image: 'busybox',
          command: [],
          entrypoint: null,
          requests: { cpu_millis: 100, memory_bytes: 1, disk_bytes: 1 },
          priority: 0,
          max_runtime_seconds: null,
          quota_entity: 'quota-00000000-0000-0000-0000-000000000001',
          quota_entity_path: 'acme/root',
          retry: { max_retries: 0, retry_user_errors: false },
          preemption: { preemptible: false, notice_seconds: 60, notice_signal: 'SIGUSR1' },
        },
        submitted_at: '2026-01-01T00:00:00.000000Z',
        state_since: '2026-01-01T00:05:00.000000Z',
        terminal_at: '2026-01-01T00:05:00.000000Z',
        retries_used: 0,
        abort_requested: null,
        entity_chain: [],
        attempts: [
          // A terminal attempt with both stamps, settled.
          attempt({ settled_ucu: 40, true_up: { kind: 'refund', amount_ucu: 200 } }),
          // A live attempt: no end yet — the field stays null on the wire,
          // never a fabricated instant.
          attempt({
            id: 'attempt-00000000-0000-0000-0000-00000000000b',
            state: 'Running',
            outcome: null,
            ended_at: null,
          }),
        ],
        queue: null,
        accrual: null,
        cost: {
          rate_ucu_per_second: 0,
          rate_breakdown: { cpu: 0, memory: 0, disk: 0 },
          priority_multiplier: 1,
          unbounded_multiplier: 1,
          preemptible_multiplier: 1,
          effective_rate_ucu_per_second: 0,
          charge_window_seconds: 0,
          charge_window_is_default: true,
          estimated_ucu: 0,
          charged_ucu: 0,
          refund_fraction: 0,
          actual_ucu: null,
          true_up: null,
        },
      }),
    )
    const client = createRealClient()
    const job = await client.getJob('job-00000000-0000-0000-0000-000000000001')

    const [ended, live] = job.attempts
    expect(ended!.startedAt).toBeInstanceOf(Date)
    expect(ended!.endedAt).toBeInstanceOf(Date)
    expect(ended!.endedAt!.toISOString()).toBe('2026-01-01T00:05:00.000Z')
    expect(live!.endedAt).toBeNull()
    expect(ended!.chargedUcu).toBe(240)
    expect(ended!.settledUcu).toBe(40)
    expect(ended!.trueUp).toEqual({ kind: 'Refund', amountUcu: 200 })
    expect(live!.settledUcu).toBeNull()
    expect(live!.trueUp).toBeNull()
  })
})

describe('platform terminations (ADR 0044 §2–§5)', () => {
  const jobId = 'job-00000000-0000-0000-0000-000000000001'
  const otherJob = 'job-00000000-0000-0000-0000-000000000002'
  const wireAttempt = (n: number, overrides: Record<string, unknown>) => ({
    id: `attempt-00000000-0000-0000-0000-00000000000${n}`,
    job: jobId,
    node: 'node-00000000-0000-0000-0000-000000000001',
    allocation: `alloc-00000000-0000-0000-0000-00000000000${n}`,
    state: 'terminal',
    outcome: null,
    started_at: '2026-01-01T00:01:00.000000Z',
    ended_at: null,
    rate_ucu_per_second: 1,
    charged_ucu: 0,
    settled_ucu: null,
    true_up: null,
    preemptible: true,
    preemption: null,
    ...overrides,
  })
  const jobWith = (attempts: unknown[]) => ({
    id: jobId,
    state: 'attempting',
    attempt: 'attempt-00000000-0000-0000-0000-000000000003',
    spec: {
      image: 'busybox',
      command: [],
      entrypoint: null,
      env: {},
      requests: { cpu_millis: 100, memory_bytes: 1, disk_bytes: 1 },
      priority: 0,
      max_runtime_seconds: null,
      quota_entity: 'quota-00000000-0000-0000-0000-000000000001',
      quota_entity_path: 'acme/root',
      retry: { max_retries: 0, retry_user_errors: false },
      preemption: { preemptible: true, notice_seconds: 120, notice_signal: 'SIGUSR1' },
    },
    submitted_at: '2026-01-01T00:00:00.000000Z',
    state_since: '2026-01-01T00:05:00.000000Z',
    terminal_at: null,
    retries_used: 0,
    abort_requested: null,
    entity_chain: [],
    attempts,
    queue: null,
    accrual: null,
    cost: {
      rate_ucu_per_second: 1,
      rate_breakdown: { cpu: 1, memory: 0, disk: 0 },
      priority_multiplier: 1,
      unbounded_multiplier: 1,
      preemptible_multiplier: 0.75,
      effective_rate_ucu_per_second: 0.75,
      charge_window_seconds: 0,
      charge_window_is_default: true,
      estimated_ucu: 0,
      charged_ucu: 0,
      refund_fraction: 0,
      actual_ucu: null,
      true_up: null,
    },
  })

  it('maps the preempted outcome, the termination record and the preempting state', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse(
        jobWith([
          wireAttempt(1, {
            outcome: {
              kind: 'preempted',
              class: 'platform',
              reason: 'priority',
              for_job: otherJob,
            },
            ended_at: '2026-01-01T00:03:00.000000Z',
            preemption: {
              reason: 'priority',
              for_job: otherJob,
              requested_at: '2026-01-01T00:00:58.000000Z',
              notified_at: '2026-01-01T00:01:00.000000Z',
              deadline: '2026-01-01T00:03:00.000000Z',
              notice_shortfall_seconds: 0,
            },
          }),
          wireAttempt(2, {
            // `reason` present, `for_job` omitted: a node-driven termination.
            outcome: { kind: 'preempted', class: 'platform', reason: 'interruption' },
            ended_at: '2026-01-01T00:04:00.000000Z',
            preemption: {
              reason: 'interruption',
              for_job: null,
              requested_at: '2026-01-01T00:03:30.000000Z',
              notified_at: '2026-01-01T00:03:30.000000Z',
              deadline: '2026-01-01T00:04:00.000000Z',
              notice_shortfall_seconds: 90,
            },
          }),
          wireAttempt(3, {
            state: 'preempting',
            preemption: {
              reason: 'drain',
              for_job: null,
              requested_at: '2026-01-01T00:05:00.000000Z',
              notified_at: null,
              deadline: null,
              notice_shortfall_seconds: null,
            },
          }),
        ]),
      ),
    )
    const job = await createRealClient().getJob(jobId)
    const [byPriority, byInterruption, preempting] = job.attempts

    expect(byPriority!.outcome).toEqual({
      kind: 'Preempted',
      class: 'Platform',
      reason: 'Priority',
      forJob: otherJob,
    })
    expect(byPriority!.preemption).toEqual({
      reason: 'Priority',
      forJob: otherJob,
      requestedAt: new Date('2026-01-01T00:00:58Z'),
      notifiedAt: new Date('2026-01-01T00:01:00Z'),
      deadline: new Date('2026-01-01T00:03:00Z'),
      noticeShortfallSeconds: 0,
    })
    expect(byInterruption!.outcome).toEqual({
      kind: 'Preempted',
      class: 'Platform',
      reason: 'Interruption',
    })
    expect(byInterruption!.preemption?.noticeShortfallSeconds).toBe(90)

    expect(preempting!.state).toBe('Preempting')
    expect(preempting!.outcome).toBeNull()
    expect(preempting!.preemption).toEqual({
      reason: 'Drain',
      forJob: null,
      requestedAt: new Date('2026-01-01T00:05:00Z'),
      notifiedAt: null,
      deadline: null,
      noticeShortfallSeconds: null,
    })
  })

  it('maps an outcome without preemption fields to one without them', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse(
        jobWith([wireAttempt(1, { outcome: { kind: 'node_lost', class: 'platform' } })]),
      ),
    )
    const job = await createRealClient().getJob(jobId)
    expect(job.attempts[0]!.outcome).toEqual({ kind: 'NodeLost', class: 'Platform' })
    expect(job.attempts[0]!.preemption).toBeNull()
  })

  it("maps a node's interruption deadline", async () => {
    const node = (deadline: string | null) => ({
      id: 'node-00000000-0000-0000-0000-000000000001',
      capacity: { cpu_millis: 1, memory_bytes: 1, disk_bytes: 1 },
      allocated: { cpu_millis: 0, memory_bytes: 0, disk_bytes: 0 },
      used: null,
      labels: {},
      agent_draining: true,
      drain: null,
      preemptible_only: true,
      interruption_deadline: deadline,
      health: 'healthy',
      epoch: 1,
      last_heartbeat: null,
      running_count: 0,
      accruing_count: 0,
    })
    fetchMock.mockResolvedValueOnce(
      jsonResponse({ nodes: [node('2026-01-01T00:02:00.000000Z'), node(null)] }),
    )
    const [interrupted, plain] = await createRealClient().listNodes()
    expect(interrupted!.interruptionDeadline).toEqual(new Date('2026-01-01T00:02:00Z'))
    expect(plain!.interruptionDeadline).toBeNull()
  })

  it('maps the preempt_requested timeline event', async () => {
    const wire = (extra: object) =>
      jsonResponse({
        events: [
          {
            index: 6,
            ordinal: 0,
            at: '2026-01-01T00:04:00.000000Z',
            kind: 'preempt_requested',
            attempt: 'attempt-00000000-0000-0000-0000-000000000003',
            allocation: 'alloc-1',
            job: jobId,
            node: 'node-00000000-0000-0000-0000-000000000001',
            reason: 'priority',
            ...extra,
          },
        ],
        floor_index: 0,
        next_cursor: null,
      })
    const beneficiary = 'job-00000000-0000-0000-0000-000000000009'
    fetchMock.mockResolvedValueOnce(wire({ for_job: beneficiary }))
    const [withFor] = await createRealClient().getJobTimeline(jobId)
    expect(withFor).toEqual({
      index: 6,
      ordinal: 0,
      at: new Date('2026-01-01T00:04:00Z'),
      kind: 'PreemptRequested',
      attempt: 'attempt-00000000-0000-0000-0000-000000000003',
      allocation: 'alloc-1',
      job: jobId,
      node: 'node-00000000-0000-0000-0000-000000000001',
      reason: 'Priority',
      forJob: beneficiary,
    })
    fetchMock.mockResolvedValueOnce(wire({}))
    const [without] = await createRealClient().getJobTimeline(jobId)
    expect(without).toMatchObject({ kind: 'PreemptRequested', forJob: null })
  })

  it('maps the attempt_notified timeline event', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        events: [
          {
            index: 7,
            ordinal: 1,
            at: '2026-01-01T00:05:00.000000Z',
            kind: 'attempt_notified',
            attempt: 'attempt-00000000-0000-0000-0000-000000000003',
            job: jobId,
            node: 'node-00000000-0000-0000-0000-000000000001',
          },
        ],
        floor_index: 0,
        next_cursor: null,
      }),
    )
    const [event] = await createRealClient().getJobTimeline(jobId)
    expect(event).toEqual({
      index: 7,
      ordinal: 1,
      at: new Date('2026-01-01T00:05:00Z'),
      kind: 'AttemptNotified',
      attempt: 'attempt-00000000-0000-0000-0000-000000000003',
      job: jobId,
      node: 'node-00000000-0000-0000-0000-000000000001',
    })
  })
})

describe('preemption fields (ADR 0044)', () => {
  it('maps job spec, attempt, cost, entity and node preemption fields from the wire', async () => {
    const jobId = 'job-00000000-0000-0000-0000-000000000001'
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        id: jobId,
        state: 'succeeded',
        spec: {
          image: 'busybox',
          command: [],
          entrypoint: null,
          env: {},
          requests: { cpu_millis: 100, memory_bytes: 1, disk_bytes: 1 },
          priority: 0,
          max_runtime_seconds: null,
          quota_entity: 'quota-00000000-0000-0000-0000-000000000001',
          quota_entity_path: 'acme/root',
          retry: { max_retries: 0, retry_user_errors: false },
          preemption: { preemptible: true, notice_seconds: 120, notice_signal: 'SIGTERM' },
        },
        submitted_at: '2026-01-01T00:00:00.000000Z',
        state_since: '2026-01-01T00:05:00.000000Z',
        terminal_at: '2026-01-01T00:05:00.000000Z',
        retries_used: 0,
        abort_requested: null,
        entity_chain: [],
        attempts: [
          {
            id: 'attempt-00000000-0000-0000-0000-00000000000a',
            job: jobId,
            node: 'node-00000000-0000-0000-0000-000000000001',
            allocation: 'alloc-00000000-0000-0000-0000-000000000001',
            state: 'Terminal',
            outcome: { kind: 'Exited', exit_code: 0, class: 'Success' },
            started_at: '2026-01-01T00:01:00.000000Z',
            ended_at: '2026-01-01T00:05:00.000000Z',
            rate_ucu_per_second: 1,
            charged_ucu: 240,
            settled_ucu: 240,
            true_up: null,
            preemptible: true,
            preemption: null,
          },
        ],
        queue: null,
        accrual: null,
        cost: {
          rate_ucu_per_second: 2,
          rate_breakdown: { cpu: 2, memory: 0, disk: 0 },
          priority_multiplier: 1,
          unbounded_multiplier: 1,
          preemptible_multiplier: 0.5,
          effective_rate_ucu_per_second: 1,
          charge_window_seconds: 0,
          charge_window_is_default: true,
          estimated_ucu: 0,
          charged_ucu: 0,
          refund_fraction: 0,
          actual_ucu: null,
          true_up: null,
        },
      }),
    )
    const job = await createRealClient().getJob(jobId)
    expect(job.spec.preemption).toEqual({
      preemptible: true,
      noticeSeconds: 120,
      noticeSignal: 'SIGTERM',
    })
    expect(job.attempts[0]!.preemptible).toBe(true)
    expect(job.cost.preemptibleMultiplier).toBe(0.5)

    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        entities: [
          {
            id: 'quota-00000000-0000-0000-0000-000000000001',
            name: 'acme',
            path: 'acme',
            parent: null,
            quota_ucu: 0,
            usage_ucu: 0,
            over_quota_ratio: 0,
            penalty: 1,
            created_at: '2026-01-01T00:00:00.000000Z',
            updated_at: '2026-01-01T00:00:00.000000Z',
            preemptible: false,
            queued_count: 0,
            running_count: 0,
          },
        ],
      }),
    )
    const entities = await createRealClient().listQuotaEntities()
    expect(entities[0]!.preemptible).toBe(false)

    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        nodes: [
          {
            id: 'node-00000000-0000-0000-0000-000000000001',
            capacity: { cpu_millis: 1, memory_bytes: 1, disk_bytes: 1 },
            allocated: { cpu_millis: 0, memory_bytes: 0, disk_bytes: 0 },
            used: null,
            labels: {},
            agent_draining: false,
            drain: null,
            preemptible_only: true,
            interruption_deadline: null,
            health: 'healthy',
            epoch: 1,
            last_heartbeat: null,
            running_count: 0,
            accruing_count: 0,
          },
        ],
      }),
    )
    const nodes = await createRealClient().listNodes()
    expect(nodes[0]!.preemptibleOnly).toBe(true)
  })

  it('maps the operator drain record and the agent announcement separately', async () => {
    const node = (id: string, extra: Record<string, unknown>) => ({
      id: `node-00000000-0000-0000-0000-00000000000${id}`,
      capacity: { cpu_millis: 1, memory_bytes: 1, disk_bytes: 1 },
      allocated: { cpu_millis: 0, memory_bytes: 0, disk_bytes: 0 },
      used: null,
      labels: {},
      agent_draining: false,
      drain: null,
      preemptible_only: false,
      interruption_deadline: null,
      health: 'healthy',
      epoch: 1,
      last_heartbeat: null,
      running_count: 0,
      accruing_count: 0,
      ...extra,
    })
    const requested = '2026-10-12T10:00:00Z'
    const regularDrain = {
      requested_at: requested,
      horizon: null,
      complete: false,
      deadline: null,
      notice_at: null,
      empty_by: null,
      max_notice_shortfall_seconds: null,
    }
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        nodes: [
          node('1', {}),
          node('2', {
            drain: {
              ...regularDrain,
              requested_at: requested,
              horizon: '2026-10-12T12:00:00Z',
              empty_by: '2026-10-12T12:00:00Z',
            },
          }),
          node('3', { drain: { ...regularDrain, requested_at: requested } }),
          node('4', {
            agent_draining: true,
            drain: { ...regularDrain, requested_at: requested, complete: true },
          }),
          node('5', { agent_draining: true }),
          node('6', {
            drain: {
              ...regularDrain,
              horizon: '2026-10-12T18:00:00Z',
              deadline: '2026-10-12T11:00:00Z',
              notice_at: '2026-10-12T10:50:00Z',
              empty_by: '2026-10-12T11:02:00Z',
              max_notice_shortfall_seconds: 120,
            },
          }),
        ],
      }),
    )
    const nodes = await createRealClient().listNodes()
    expect(nodes[0]).toMatchObject({ drain: null, agentDraining: false })
    expect(nodes[1]!.drain).toEqual({
      requestedAt: new Date(requested),
      horizon: new Date('2026-10-12T12:00:00Z'),
      complete: false,
      deadline: null,
      noticeAt: null,
      emptyBy: new Date('2026-10-12T12:00:00Z'),
      maxNoticeShortfallSeconds: null,
    })
    expect(nodes[2]!.drain).toEqual({
      requestedAt: new Date(requested),
      horizon: null,
      complete: false,
      deadline: null,
      noticeAt: null,
      emptyBy: null,
      maxNoticeShortfallSeconds: null,
    })
    expect(nodes[3]).toMatchObject({ agentDraining: true })
    expect(nodes[3]!.drain).toMatchObject({ horizon: null, complete: true })
    expect(nodes[4]).toMatchObject({ drain: null, agentDraining: true })
    expect(nodes[5]!.drain).toMatchObject({
      deadline: new Date('2026-10-12T11:00:00Z'),
      noticeAt: new Date('2026-10-12T10:50:00Z'),
      emptyBy: new Date('2026-10-12T11:02:00Z'),
      maxNoticeShortfallSeconds: 120,
    })
  })

  it('sends the entity preemption switch only when set', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ entity: 'quota-x', path: 'x', log_index: 3 }))
    fetchMock.mockRejectedValueOnce(new Error('stop after the write'))
    await createRealClient()
      .configureQuotaEntity({
        entity: 'quota-x',
        parent: null,
        name: 'x',
        quotaUcu: 1,
        preemptible: false,
      })
      .catch(() => {})
    const body = JSON.parse(String((fetchMock.mock.calls[0]![1] as RequestInit).body))
    expect(body.preemptible).toBe(false)
  })
})

describe('error translation', () => {
  it('maps a wire error code to the matching ApiErrorCode', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({ code: 'NOT_FOUND', message: 'job not found' }, { status: 404 }),
    )
    const client = createRealClient()
    await expect(client.getJob('job-00000000-0000-0000-0000-000000000001')).rejects.toMatchObject({
      code: 'NotFound',
      message: 'job not found',
    })
  })

  it('carries the Coppice-Leader hint on a NotLeader response', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse(
        { code: 'NOT_LEADER', message: 'not the leader' },
        { status: 421, headers: { 'Coppice-Leader': 'coordinator-2:7070' } },
      ),
    )
    const client = createRealClient()
    try {
      await client.getQuotaEntity('quota-00000000-0000-0000-0000-000000000001')
      expect.unreachable('expected getQuotaEntity to reject')
    } catch (err) {
      expect(err).toBeInstanceOf(ApiError)
      expect((err as ApiError).code).toBe('NotLeader')
      expect((err as ApiError).leaderHint).toBe('coordinator-2:7070')
    }
  })

  it('maps a bodyless 401 by status so the re-login still fires', async () => {
    // A 401 from something in front of the coordinator (a reverse proxy, an
    // auth gateway) carries no `{ code, message }` body at all; falling back
    // to `Internal` would silently disable the centralized re-login.
    fetchMock.mockResolvedValueOnce(new Response(null, { status: 401 }))
    await expect(createRealClient().listNodes()).rejects.toMatchObject({
      code: 'Unauthenticated',
      message: 'request failed with status 401',
    })
  })

  it('maps a non-JSON 403 by status', async () => {
    fetchMock.mockResolvedValueOnce(
      new Response('<html>Forbidden</html>', {
        status: 403,
        headers: { 'Content-Type': 'text/html' },
      }),
    )
    await expect(createRealClient().listNodes()).rejects.toMatchObject({
      code: 'PermissionDenied',
    })
  })

  it('translates a network failure to Unavailable', async () => {
    fetchMock.mockRejectedValueOnce(new TypeError('fetch failed'))
    const client = createRealClient()
    await expect(client.listNodes()).rejects.toMatchObject({ code: 'Unavailable' })
  })
})

describe('getSession', () => {
  it('summarizes the ADR 0023 bindings into flat roles', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        principal: 'auth0|42',
        groups: ['batch-users'],
        auth_method: 'bearer',
        name: 'Ada Lovelace',
        email: 'ada@example.test',
        bindings: [
          {
            role: 'admin',
            scope: 'quota-00000000-0000-0000-0000-000000000001',
            scope_path: 'acme',
          },
          { role: 'submitter', scope: null, scope_path: null },
          {
            role: 'submitter',
            scope: 'quota-00000000-0000-0000-0000-000000000002',
            scope_path: 'acme/eng',
          },
        ],
        implicit_admin: false,
      }),
    )
    const session = await createRealClient().getSession()
    expect(fetchMock.mock.calls[0]![0]).toBe('/api/v1/session')
    expect(session).toEqual({
      subject: 'auth0|42',
      name: 'Ada Lovelace',
      email: 'ada@example.test',
      roles: ['submitter', 'admin'],
      implicitAdmin: false,
    })
  })

  it('honors implicit_admin for a principal with no bindings', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        principal: 'cert:ops-laptop',
        groups: [],
        auth_method: 'operator_cert',
        name: null,
        email: null,
        bindings: [],
        implicit_admin: true,
      }),
    )
    const session = await createRealClient().getSession()
    expect(session.roles).toEqual([])
    expect(session.implicitAdmin).toBe(true)
    // No name or email claim: the opaque principal is what gets rendered.
    expect(session.name).toBe('cert:ops-laptop')
  })

  it('falls back to the email claim for a display name', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        principal: 'auth0|43',
        groups: [],
        auth_method: 'bearer',
        name: null,
        email: 'grace@example.test',
        bindings: [{ role: 'operator', scope: null, scope_path: null }],
        implicit_admin: false,
      }),
    )
    const session = await createRealClient().getSession()
    expect(session.name).toBe('grace@example.test')
  })
})

describe('bearer credentials', () => {
  afterEach(() => {
    setTokensForTests(null)
  })

  it('attaches the held access token to every request', async () => {
    setTokensForTests({
      accessToken: 'at-live',
      refreshToken: null,
      expiresAt: Date.now() + 300_000,
    })
    fetchMock.mockResolvedValueOnce(jsonResponse({ nodes: [] }))
    await createRealClient().listNodes()
    const headers = (fetchMock.mock.calls[0]![1] as RequestInit).headers as Record<string, string>
    expect(headers.Authorization).toBe('Bearer at-live')
  })

  it('sends no Authorization header when no token is held (open mode)', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ nodes: [] }))
    await createRealClient().listNodes()
    const headers = (fetchMock.mock.calls[0]![1] as RequestInit).headers as Record<string, string>
    expect(headers.Authorization).toBeUndefined()
  })
})

describe('getCoordinatorStatus', () => {
  const baseStatus = {
    cluster_id: 'coppice-prod-1',
    // A random 64-bit raft id: above 2^53, so it MUST travel as a string.
    leader: '7234980239847293847',
    term: 7,
    known_committed: 42000,
    last_applied: 41998,
    state_version: 61000,
    state_counts: {
      jobs: 3,
      attempts: 5,
      allocations: 4,
      nodes: 16,
      quota_entities: 2,
    },
    members: [
      {
        id: '7234980239847293847',
        addr: 'coord-1.internal:7071',
        role: 'leader',
        voter: true,
        last_applied: 41998,
        replication_lag_entries: 0,
      },
      {
        id: '7235980239847293848',
        addr: 'coord-2.internal:7071',
        role: 'follower',
        voter: true,
        last_applied: null,
        replication_lag_entries: null,
      },
    ],
  }

  it('preserves an absent snapshot as null (no synthetic zeroed snapshot)', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ ...baseStatus, snapshot: null }))
    const status = await createRealClient().getCoordinatorStatus()

    expect(fetchMock).toHaveBeenCalledWith('/api/v1/coordinators', expect.anything())
    expect(status.snapshot).toBeNull()
    expect(status.leader).toBe('7234980239847293847')
    expect(status.term).toBe(7)
    expect(status.knownCommitted).toBe(42000)
    expect(status.lastApplied).toBe(41998)
  })

  it('maps a present snapshot and nullable per-member metadata', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        ...baseStatus,
        snapshot: {
          size_bytes: 40 * 1024 * 1024,
          last_included_index: 41000,
          taken_at: '2026-01-01T00:00:00.000000Z',
          entries_since_snapshot: 998,
        },
      }),
    )
    const status = await createRealClient().getCoordinatorStatus()

    expect(status.snapshot).toEqual({
      sizeBytes: 40 * 1024 * 1024,
      lastIncludedIndex: 41000,
      takenAt: new Date('2026-01-01T00:00:00.000000Z'),
      entriesSinceSnapshot: 998,
    })
    // Only the serving replica reports its applied index and lag.
    expect(status.members[0]).toMatchObject({
      id: '7234980239847293847',
      addr: 'coord-1.internal:7071',
      role: 'Leader',
      voter: true,
      lastApplied: 41998,
      replicationLagEntries: 0,
    })
    expect(status.members[1]).toMatchObject({
      role: 'Follower',
      lastApplied: 0,
      replicationLagEntries: 0,
    })
  })

  it('keeps nullable snapshot metadata (size, taken_at) as null when absent', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        ...baseStatus,
        snapshot: {
          size_bytes: null,
          last_included_index: 41000,
          taken_at: null,
          entries_since_snapshot: 998,
        },
      }),
    )
    const status = await createRealClient().getCoordinatorStatus()

    expect(status.snapshot).not.toBeNull()
    expect(status.snapshot!.sizeBytes).toBeNull()
    expect(status.snapshot!.takenAt).toBeNull()
    expect(status.snapshot!.lastIncludedIndex).toBe(41000)
    expect(status.snapshot!.entriesSinceSnapshot).toBe(998)
  })
})

describe('log contracts', () => {
  it('requests directional pages and preserves identity, precision, raw streams and source availability', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        entries: [
          {
            id: 'second',
            attempt: 'attempt-a',
            at: '2026-01-01T00:00:00.000002Z',
            stream: 'stderr',
            text: 'raw warning?',
            truncated: true,
          },
          {
            id: 'first',
            attempt: 'attempt-a',
            at: '2026-01-01T00:00:00.000001Z',
            stream: 'stdout',
            text: 'raw output',
            truncated: false,
          },
        ],
        sources: [
          {
            attempt: 'attempt-a',
            node: 'node-a',
            availability: 'unreachable',
            reason: 'offline',
            truncated: true,
            earliest_available_at: '2026-01-01T00:00:00Z',
            reclaimed: null,
          },
        ],
        next_cursor: 'older',
        resume_cursor: null,
        live: true,
      }),
    )
    const chunk = await createRealClient().getJobLogs('job-a', 'cursor', {
      order: 'desc',
      limit: 50,
    })
    if (chunk.unsupported) throw new Error('Job logs must be supported')
    const url = String(fetchMock.mock.calls[0]![0])
    expect(url).toContain('cursor=cursor')
    expect(url).toContain('order=desc')
    expect(url).toContain('limit=50')
    expect(chunk.entries.map((e) => e.id)).toEqual(['first', 'second'])
    expect(chunk.entries[1]).toMatchObject({
      at: '2026-01-01T00:00:00.000002Z',
      stream: 'stderr',
      attempt: 'attempt-a',
      truncated: true,
    })
    expect(chunk.entries[1]!.level).toBeUndefined()
    expect(chunk.sources?.[0]).toMatchObject({
      availability: 'unreachable',
      reason: 'offline',
      truncated: true,
    })
    expect(chunk.sources?.[0]?.earliestAvailableAt).toBeInstanceOf(Date)
  })

  it('retains forward range and high-water mark, and reports unsupported real sources without mock data', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        entries: [],
        sources: [],
        next_cursor: null,
        resume_cursor: 'watermark',
        live: false,
      }),
    )
    const api = createRealClient()
    expect(
      await api.getJobLogs('job-a', 'watermark', {
        order: 'asc',
        limit: 200,
        from: '2026-01-01T00:00:00.000001Z',
      }),
    ).toMatchObject({ resumeCursor: 'watermark', live: false })
    expect(String(fetchMock.mock.calls[0]![0])).toContain('from=2026-01-01T00%3A00%3A00.000001Z')
    expect(await api.getNodeLogs('node-a', null, { order: 'desc', limit: 200 })).toMatchObject({
      unsupported: true,
    })
    expect(await api.getCoordinatorLogs('1', null, { order: 'desc', limit: 200 })).toMatchObject({
      unsupported: true,
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })
})

describe('job metadata (ADR 0042)', () => {
  const JOB = 'job-00000000-0000-0000-0000-000000000001'

  /** The minimal `GetJobResponse` the write path reads back. */
  function jobDetailBody(metadata: Record<string, string>) {
    return {
      id: JOB,
      state: 'queued',
      spec: {
        image: 'busybox',
        command: [],
        entrypoint: null,
        requests: { cpu_millis: 100, memory_bytes: 1, disk_bytes: 1 },
        priority: 0,
        max_runtime_seconds: null,
        quota_entity: 'quota-00000000-0000-0000-0000-000000000001',
        quota_entity_path: 'acme/root',
        retry: { max_retries: 0, retry_user_errors: false },
        preemption: { preemptible: false, notice_seconds: 60, notice_signal: 'SIGUSR1' },
      },
      submitted_at: '2026-01-01T00:00:00.000000Z',
      state_since: '2026-01-01T00:00:00.000000Z',
      terminal_at: null,
      retries_used: 0,
      abort_requested: null,
      entity_chain: [],
      attempts: [],
      queue: null,
      accrual: null,
      cost: {
        rate_ucu_per_second: 1,
        rate_breakdown: { cpu: 1, memory: 0, disk: 0 },
        priority_multiplier: 1,
        unbounded_multiplier: 1,
        preemptible_multiplier: 1,
        effective_rate_ucu_per_second: 1,
        charge_window_seconds: 3600,
        charge_window_is_default: false,
        estimated_ucu: 3600,
        charged_ucu: 0,
        refund_fraction: 0.75,
        actual_ucu: null,
        true_up: null,
      },
      metadata,
    }
  }

  it('PUTs a full replacement then re-reads the job at the write index', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ job: JOB, log_index: 77 }))
    fetchMock.mockResolvedValueOnce(jsonResponse(jobDetailBody({ name: 'nightly-train-42' })))
    const client = createRealClient()
    const detail = await client.replaceJobMetadata(JOB, { name: 'nightly-train-42' })

    const [writeUrl, writeInit] = fetchMock.mock.calls[0]! as [string, RequestInit]
    expect(writeUrl).toBe(`/api/v1/jobs/${JOB}/metadata`)
    expect(writeInit.method).toBe('PUT')
    expect(JSON.parse(writeInit.body as string)).toEqual({
      metadata: { name: 'nightly-train-42' },
    })
    expect(fetchMock.mock.calls[1]![0]).toBe(`/api/v1/jobs/${JOB}?min_index=77&consistency=strong`)
    expect(detail.metadata).toEqual({ name: 'nightly-train-42' })
  })

  it('POSTs a patch with both halves defaulted to empty', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ job: JOB, log_index: 78 }))
    fetchMock.mockResolvedValueOnce(jsonResponse(jobDetailBody({})))
    const client = createRealClient()
    await client.updateJobMetadata(JOB, { unset: ['ticket'] })

    const [writeUrl, writeInit] = fetchMock.mock.calls[0]! as [string, RequestInit]
    expect(writeUrl).toBe(`/api/v1/jobs/${JOB}/metadata`)
    expect(writeInit.method).toBe('POST')
    expect(JSON.parse(writeInit.body as string)).toEqual({ set: {}, unset: ['ticket'] })
  })

  it('passes the metadata filter leaf through unchanged', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ jobs: [], next_cursor: null }))
    const client = createRealClient()
    await client.listJobs({ filter: { metadata: { key: 'name', equals: 'nightly-train-42' } } })

    const params = new URLSearchParams((fetchMock.mock.calls[0]![0] as string).split('?')[1])
    expect(JSON.parse(params.get('filter')!)).toEqual({
      metadata: { key: 'name', equals: 'nightly-train-42' },
    })
  })

  it('passes a bare presence leaf through with no operand', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ jobs: [], next_cursor: null }))
    const client = createRealClient()
    await client.listJobs({ filter: { metadata: { key: 'ticket' } } })

    const params = new URLSearchParams((fetchMock.mock.calls[0]![0] as string).split('?')[1])
    expect(JSON.parse(params.get('filter')!)).toEqual({ metadata: { key: 'ticket' } })
  })

  it('carries the metadata map onto job summaries', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse({
        jobs: [
          {
            id: JOB,
            state: 'queued',
            attempt: null,
            image: 'busybox',
            quota_entity: 'quota-00000000-0000-0000-0000-000000000001',
            quota_entity_path: 'acme/root',
            priority: 0,
            submitted_at: '2026-01-01T00:00:00.000000Z',
            terminal_at: null,
            node: null,
            attempt_state: null,
            funding_fraction: null,
            cost_ucu: 0,
            outcome: null,
            metadata: { name: 'nightly-train-42', ticket: 'INC-1234' },
          },
        ],
        next_cursor: null,
      }),
    )
    const client = createRealClient()
    const result = await client.listJobs({})
    expect(result.jobs[0]!.metadata).toEqual({ name: 'nightly-train-42', ticket: 'INC-1234' })
  })
})
