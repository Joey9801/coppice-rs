import type { AttemptView } from '@/api/types'

/**
 * What an attempt has cost: `settled` once it ended, `live` while its charge
 * is still held against the quota, `unknown` when it ended but the server did
 * not retain its settlement.
 */
export type AttemptCost =
  { kind: 'settled'; ucu: number } | { kind: 'live'; ucu: number } | { kind: 'unknown' }

export function attemptCost(attempt: AttemptView): AttemptCost {
  if (attempt.settledUcu != null) return { kind: 'settled', ucu: attempt.settledUcu }
  if (attempt.state !== 'Terminal') return { kind: 'live', ucu: attempt.chargedUcu }
  return { kind: 'unknown' }
}

/** The attempts' costs summed, or null when any of them is unknown. */
export function totalAttemptCost(attempts: AttemptView[]): number | null {
  let total = 0
  for (const attempt of attempts) {
    const cost = attemptCost(attempt)
    if (cost.kind === 'unknown') return null
    total += cost.ucu
  }
  return total
}
