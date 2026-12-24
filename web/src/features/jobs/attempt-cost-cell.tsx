import { Clock } from 'lucide-react'
import type { AttemptView } from '@/api/types'
import { formatUcu } from '@/lib/format'
import { attemptCost } from './attempt-cost'

/**
 * What the attempt cost, as one figure. The charge and refund behind it are
 * the Cost card's to itemise; here a running attempt only gets a mark that its
 * figure is not final.
 */
export function AttemptCostCell({ attempt }: { attempt: AttemptView }) {
  const cost = attemptCost(attempt)
  switch (cost.kind) {
    case 'settled':
      return <>{formatUcu(cost.ucu)}</>
    case 'live':
      return (
        <span
          className="inline-flex items-center gap-1 text-muted-foreground"
          title="Provisional: charged so far. Any refund for unused time is settled when the attempt ends."
        >
          <Clock className="size-3" aria-hidden />
          <span className="sr-only">Provisional: </span>
          {formatUcu(cost.ucu)}
        </span>
      )
    case 'unknown':
      return (
        <span
          className="text-muted-foreground"
          title="Unknown: the refund for this attempt was not recorded"
        >
          —
        </span>
      )
  }
}
