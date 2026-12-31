# 50. Telemetry has a disk budget, and the least valuable segments go first

- **Status:** Accepted
- **Date:** 2026-12-31
- **Amends:** [ADR 0012](0012-data-retention.md) (what "a valid candidate for
  reclamation under disk pressure" means for logs and metrics), and
  [ADR 0034](0034-best-effort-job-log-retrieval.md) (`truncated`)

## Context

An agent kept a finished attempt's logs and metrics for a fixed time, 60
minutes by default. Above the disk's high-water mark it dropped them oldest
first until the disk was back under it.

Both halves were wrong. A node with an empty disk threw away logs people still
wanted. A node filled by something else threw away everything it had, every
minute, to free a few megabytes of an 80 GB shortfall (issue #215). In neither
case did it matter whether a log was a failed job's last words or the middle of
a chatty success.

## Decision

Two separate questions get two separate answers.

**How much may telemetry hold? A budget.** Each sink may fill
`telemetry.budget.max_pct` of its filesystem (10%). Between `pressure.high_pct`
and `pressure.critical_pct` that shrinks in a straight line to
`telemetry.budget.min_pct` (1%), and never further. Only the filesystem the sink
is on counts. Segments that may not be deleted count as other usage rather than
against the budget, or enough running jobs would cost every finished one its
logs.

**Which segments fit? The highest scores.**

```text
score = weight × ½^(age ÷ half_life) ÷ max(distance, tail)
```

- `weight` depends on whether the attempt is running, failed or succeeded
  (10, 10 and 1).
- `age` runs from the attempt's end or, while it runs, from when the segment was
  closed. `half_life` is 24h.
- `distance` is the bytes from the segment's start to the end of the log. The end
  says how a job finished, so a log is trimmed from the front. It also makes
  length count against a log without a term for size.
- `tail` (1 MiB) is the length below which logs count as equally short.

Every number is a setting. A segment the writer holds open is never deleted, nor
is the newest one of a running attempt.

**Metrics get their own segment files.** They are tiny, and shared files meant
that trimming a long log took the attempt's usage history with it.

**Age limits stay, as ceilings.** `retention` and `live_retention` both default
to 72h. That is the default `terminal_retention`, past which the job's record is
gone and nobody can ask for its logs.

**A trimmed log says so.** The agent marks a stream that has lost its start, and
`sources[].truncated` is true on the page that reaches back past what is left,
including for a request with no `from`. Reading only the end of a log is not
truncated. It used to need a `from`, so an
ordinary read of a trimmed log looked complete.

## Consequences

- A disk something else filled costs at most the difference between the two
  budgets. The node stays under pressure until an operator frees space, rather
  than shedding logs that would not have saved it.
- An outsized log pays for itself before well-behaved jobs lose anything, even a
  failed job's.
- Whole segments go, so `telemetry.segment_max` is the step a log is trimmed in.
  It drops from 256 MiB to 32 MiB.
- Agents use more disk than before when it is free.
- With several sinks on one filesystem, each has its own budget.
- The defaults are judgement, not measurement.

## Alternatives considered

- **A score threshold that moves with disk usage.** The bytes a threshold frees
  depend on what the node happens to hold, so it cannot be set with any
  confidence. A budget is in the unit that matters.
- **Keeping the first segment as well as the last.** It would leave a gap in the
  middle, which the read API has no way to report.
- **Scoring images in the same pool.** Images could use the same approach, but
  comparing the two needs an exchange rate between a slower start and a lost log.
  Left for later. Until then images go first: the budget does not start to
  shrink until the image cache has finished a sweep under pressure.
