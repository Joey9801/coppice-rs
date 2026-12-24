//! Read-model projections: `StateMachine` → JSON DTOs ([`super::dto`]).
//!
//! These are pure functions of the replicated state, run at read time in
//! the handler (never in apply). Aggregations that scan the allocation or
//! attempt maps are handler-scoped throwaway memos, never stored on the
//! state machine.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use coppice_core::allocation::AllocationState;
use coppice_core::attempt::AttemptState;
use coppice_core::bytes::ByteSize;
use coppice_core::id::{AllocationId, ClusterId, JobId, NodeId, QuotaEntityId};
use coppice_core::job::JobState;
use coppice_core::quota::{self, CostUnits, PriorityMultiplier, TrueUp};
use coppice_core::resource::Resources;
use coppice_core::time::{Duration, Timestamp};
use coppice_scheduler::{projected_starts_cached, ProjectedStarts};
use coppice_state::{
    AllocationRecord, AttemptRecord, JobRecord, NodeHorizon, PolicyConfig, QuotaEntity,
    StateMachine, ViewMemos, QUOTA_TREE_DEPTH_CAP,
};

use crate::{
    CoordinatorSummary, JobTimelineWindow, LivenessMark, LivenessMarks, QueueWindow, UsageSnapshot,
};

use super::dto;

/// How many of the newest closed buckets feed the headline queue rates:
/// nominally 10 × 30 s = a 5-minute window (buckets record their actual
/// span, so a stall-stretched bucket widens the window rather than skewing
/// the rate). The full retained hour still ships in `history`.
const RATE_WINDOW_BUCKETS: usize = 10;

/// How silent a node may be — the monotonic `silent_for` of its
/// [`LivenessMark`] — before a read reports it `lost`. Matched to
/// the coordinator's `AGENT_LIVENESS_DEADLINE`, comparison included (the
/// monitor declares loss at *exactly* the deadline): the leader's health
/// monitor proposes `DeclareNodeLost` from the same marks at the same span,
/// so the health a read derives is the verdict the monitor reaches (give or
/// take a housekeeping tick).
const HEARTBEAT_LIVENESS_DEADLINE: std::time::Duration = std::time::Duration::from_secs(90);

#[derive(Default)]
struct NodeMemo {
    allocated: Resources,
    running_count: u32,
    accruing_count: u32,
}

fn build_node_memos(state: &StateMachine) -> BTreeMap<NodeId, NodeMemo> {
    let mut memos: BTreeMap<NodeId, NodeMemo> = BTreeMap::new();

    for (_, alloc_record) in &state.allocations {
        let alloc = &alloc_record.allocation;
        if alloc.state.is_terminal() {
            continue;
        }
        let memo = memos.entry(alloc.node).or_default();
        memo.allocated = memo.allocated.saturating_add(&alloc.funded);
        if matches!(alloc.state, AllocationState::Accruing) {
            memo.accruing_count += 1;
        }
    }

    for (_, attempt_record) in &state.attempts {
        if matches!(attempt_record.attempt.state, AttemptState::Running) {
            memos
                .entry(attempt_record.attempt.node)
                .or_default()
                .running_count += 1;
        }
    }

    memos
}

/// A node's health at read time, from the leader's liveness marks for the
/// term it leads ([`LivenessMarks`], fetched from the leader when a follower
/// serves the read — ADR 0040). The verdict reads only the mark's monotonic
/// `silent_for`, never its wall stamp: silent for the deadline or longer is
/// `lost` — the verdict the health monitor's `DeclareNodeLost` reaches from
/// the same span (the read may show it a housekeeping tick early, or keep
/// showing it after the loss is applied, since `DeclareNodeLost` leaves no
/// replicated flag to project); heard from within it is `healthy`. `unknown`
/// is the honest "nothing to judge by": no mark at all — a node the leader
/// is not tracking, or every node when the marks could not be fetched at all
/// — or a node still inside the grace window a new leader granted it, which
/// is a courtesy of the monitor's, not a report.
///
/// One function so the node views and the cluster's `lost` count can never
/// disagree about what a node's health is.
fn node_health(mark: Option<&LivenessMark>) -> dto::NodeHealth {
    match mark {
        None => dto::NodeHealth::Unknown,
        Some(mark) if mark.silent_for >= HEARTBEAT_LIVENESS_DEADLINE => dto::NodeHealth::Lost,
        Some(LivenessMark {
            last_heartbeat: Some(_),
            ..
        }) => dto::NodeHealth::Healthy,
        Some(_) => dto::NodeHealth::Unknown,
    }
}

/// The drain view of every node in `nodes` (all of them drained), in one
/// allocation scan (ADR 0044 §5) — derived at read time, never stored.
///
/// - `horizon` / `complete`: from [`StateMachine::node_horizons`].
/// - `notice_at`: `T_notice` of a deadline drain, else `null`.
/// - `empty_by`: a regular drain's is its `horizon` (`null` when unbounded
///   or complete). A deadline drain's is
///   `max(D, ack.deadline + abort_grace + drain_cleanup_margin)` over the
///   node's live (non-`Released`)
///   allocations whose attempt has an acknowledged preemption — later than
///   `D` only while a notice issued under an earlier, later deadline is still
///   outstanding — and `null` once the drain is `complete`, matching a regular
///   drain.
/// - `max_notice_shortfall_seconds`: the largest acknowledged
///   `notice_shortfall` among those attempts, whole seconds rounded up;
///   `null` when no live attempt has an acknowledged preemption.
fn drain_views(state: &StateMachine, nodes: &BTreeSet<NodeId>) -> BTreeMap<NodeId, dto::NodeDrain> {
    let horizons = state.node_horizons(nodes);
    // node -> (latest ack.deadline + grace + margin, max shortfall)
    let mut acked: BTreeMap<NodeId, (Timestamp, Duration)> = BTreeMap::new();
    let policy = &state.policy;
    for record in state.allocations.values() {
        let alloc = &record.allocation;
        if matches!(alloc.state, AllocationState::Released) || !nodes.contains(&alloc.node) {
            continue;
        }
        let Some(ack) = state
            .attempts
            .get(&alloc.attempt)
            .and_then(|a| a.preemption.as_ref())
            .and_then(|p| p.acknowledged.as_ref())
        else {
            continue;
        };
        let clear = ack
            .deadline
            .saturating_add(policy.abort_grace)
            .saturating_add(policy.drain_cleanup_margin);
        let entry = acked
            .entry(alloc.node)
            .or_insert((clear, ack.notice_shortfall));
        entry.0 = entry.0.max(clear);
        entry.1 = entry.1.max(ack.notice_shortfall);
    }

    nodes
        .iter()
        .filter_map(|id| {
            let drain = state.nodes.get(id)?.node.drain.as_ref()?;
            let (horizon, complete) = match horizons.get(id).copied().unwrap_or(NodeHorizon::Empty)
            {
                NodeHorizon::Empty => (None, true),
                NodeHorizon::Unbounded => (None, false),
                NodeHorizon::Bounded(at) => (Some(at), false),
            };
            let acked = acked.get(id);
            let (notice_at, empty_by) = match drain.deadline {
                None => (None, horizon),
                Some(d) => (
                    Some(policy.deadline_drain_times(d).t_notice),
                    (!complete).then(|| acked.map_or(d, |(clear, _)| d.max(*clear))),
                ),
            };
            Some((
                *id,
                dto::NodeDrain {
                    requested_at: drain.requested_at,
                    deadline: drain.deadline,
                    notice_at,
                    horizon,
                    empty_by,
                    max_notice_shortfall_seconds: acked.map(|(_, shortfall)| {
                        let us = shortfall.as_micros().max(0);
                        ((us + 999_999) / 1_000_000) as u64
                    }),
                    complete,
                },
            ))
        })
        .collect()
}

fn drained_nodes(state: &StateMachine) -> BTreeSet<NodeId> {
    state
        .nodes
        .iter()
        .filter(|(_, record)| record.node.drain.is_some())
        .map(|(id, _)| *id)
        .collect()
}

fn node_summary(
    node_id: &NodeId,
    record: &coppice_state::NodeRecord,
    memo: &NodeMemo,
    drains: &BTreeMap<NodeId, dto::NodeDrain>,
    usage: &UsageSnapshot,
    liveness: &LivenessMarks,
) -> dto::NodeSummary {
    let mark = liveness.get(node_id);
    dto::NodeSummary {
        id: *node_id,
        capacity: (&record.node.capacity).into(),
        allocated: (&memo.allocated).into(),
        // Absent when this node is not reporting (ADR 0039) — which is every
        // node when a follower serves the read.
        used: usage
            .current
            .get(node_id)
            .map(|sample| (&sample.used).into()),
        labels: record.node.labels.clone(),
        drain: drains.get(node_id).cloned(),
        agent_draining: record.draining,
        preemptible_only: record.node.preemptible_only,
        interruption_deadline: record.interruption_deadline,
        health: node_health(mark),
        epoch: record.epoch,
        // The wall stamp is display-only: health above never reads it.
        last_heartbeat: mark.and_then(|mark| mark.last_heartbeat),
        running_count: memo.running_count,
        accruing_count: memo.accruing_count,
    }
}

/// `GET /api/v1/nodes`. Pure over the state, the leader's usage snapshot and
/// its liveness marks: node health comes from the marks' monotonic spans, so
/// no reader clock is involved.
pub fn list_nodes(
    state: &StateMachine,
    usage: &UsageSnapshot,
    liveness: &LivenessMarks,
) -> dto::ListNodesResponse {
    let memos = build_node_memos(state);
    let drains = drain_views(state, &drained_nodes(state));
    let empty = NodeMemo::default();

    let nodes = state
        .nodes
        .iter()
        .map(|(id, record)| {
            let memo = memos.get(id).unwrap_or(&empty);
            node_summary(id, record, memo, &drains, usage, liveness)
        })
        .collect();

    dto::ListNodesResponse { nodes }
}

/// `GET /api/v1/nodes/{node}` — the node detail projection. `view_memos` is
/// the published view's memo table (a `ReadView` carries its state's own
/// table), so the accrual `projected_start` sweep runs once per published
/// view rather than once per request.
pub fn get_node(
    state: &StateMachine,
    id: &NodeId,
    usage: &UsageSnapshot,
    liveness: &LivenessMarks,
    view_memos: &ViewMemos,
) -> Option<dto::GetNodeResponse> {
    let record = state.nodes.get(id)?;
    let memos = build_node_memos(state);
    let empty = NodeMemo::default();
    let memo = memos.get(id).unwrap_or(&empty);
    let drains = match record.node.drain {
        Some(_) => drain_views(state, &BTreeSet::from([*id])),
        None => BTreeMap::new(),
    };

    let summary = node_summary(id, record, memo, &drains, usage, liveness);

    let active_attempts = state
        .attempts
        .iter()
        .filter(|(_, ar)| {
            ar.attempt.node == *id
                && matches!(
                    ar.attempt.state,
                    AttemptState::Dispatching | AttemptState::Running | AttemptState::Finalizing
                )
        })
        .map(|(_, ar)| attempt_view(ar))
        .collect();

    // Only this node's queue slice, ranged rather than filtered over the
    // whole map, and only then the memoized sweep: a node detail read with
    // no accruals anywhere must not pay the O(all allocations) sweep for a
    // view whose memo table has not been filled yet.
    let queued_allocs: Vec<AllocationId> = state
        .accrual_queue
        .range((*id, 0)..=(*id, u64::MAX))
        .map(|(_, alloc_id)| *alloc_id)
        .collect();
    let accrual_queue = if queued_allocs.is_empty() {
        Vec::new()
    } else {
        let accrual_starts = projected_starts_cached(state, view_memos);
        queued_allocs
            .iter()
            .filter_map(|alloc_id| {
                let alloc_record = state.allocations.get(alloc_id)?;
                Some(accrual_view(alloc_record, &accrual_starts))
            })
            .collect()
    };

    Some(dto::GetNodeResponse {
        summary,
        host: record.node.host_facts.as_ref().map(Into::into),
        detected_capacity: record.node.detected_capacity.as_ref().map(Into::into),
        active_attempts,
        accrual_queue,
    })
}

/// `GET /api/v1/overview`.
///
/// `now` is the reader's wall clock, used only for `oldest_queued_age_seconds`
/// — a *read-time* age, not replicated state (apply never reads a clock).
/// The caller passes it in so this stays a pure function of its inputs, as
/// are the two derived sources: `window` (this replica's queue buckets,
/// ADR 0032 tier 3) and `usage` (the leader's best-effort node-usage
/// snapshot, ADR 0039).
pub fn cluster_overview(
    state: &StateMachine,
    cluster_id: ClusterId,
    now: Timestamp,
    window: &QueueWindow,
    usage: &UsageSnapshot,
    liveness: &LivenessMarks,
) -> dto::GetClusterOverviewResponse {
    dto::GetClusterOverviewResponse {
        cluster_id,
        queue: queue_stats(state, now, window),
        capacity: cluster_capacity(state, usage, liveness),
    }
}

/// `GET /api/v1/jobs/{job}/timeline` — project the ring window (ADR 0032,
/// tier 1) onto the wire shape, ascending by `(index, ordinal)`. Pure over
/// the window: the 404-vs-empty verdict and cursor parsing stay in the
/// handler. The `next` content coordinate becomes the opaque
/// [`dto::TimelineCursor`].
pub fn job_timeline(window: &JobTimelineWindow) -> dto::GetJobTimelineResponse {
    dto::GetJobTimelineResponse {
        events: window
            .events
            .iter()
            .map(|e| dto::TimelineEvent {
                index: e.index,
                ordinal: e.ordinal,
                at: e.at,
                body: (&e.event).into(),
            })
            .collect(),
        floor_index: window.floor_index,
        next_cursor: window.next.map(dto::TimelineCursor::format),
    }
}

fn cluster_capacity(
    state: &StateMachine,
    usage: &UsageSnapshot,
    liveness: &LivenessMarks,
) -> dto::ClusterCapacity {
    let memos = build_node_memos(state);
    let empty = NodeMemo::default();

    let mut nodes = dto::NodeCounts {
        total: 0,
        open: 0,
        lost: 0,
    };
    let mut capacity = Resources::ZERO;
    let mut allocated = Resources::ZERO;

    for (id, record) in &state.nodes {
        nodes.total += 1;
        // A lost node's capacity is not the cluster's to schedule against, so
        // it is excluded from the total rather than counted and discounted.
        if node_health(liveness.get(id)) == dto::NodeHealth::Lost {
            nodes.lost += 1;
        } else {
            capacity = capacity.saturating_add(&record.node.capacity);
            if !record.is_draining() {
                nodes.open += 1;
            }
        }
        // Allocations on a lost node still hold their funding until the loss
        // is reconciled, so they count wherever the node does.
        let memo = memos.get(id).unwrap_or(&empty);
        allocated = allocated.saturating_add(&memo.allocated);
    }

    // The sum of the per-node readings that exist, over the nodes still in
    // state — never a zero standing in for "nobody reported" (ADR 0039) — and
    // counted, so the wire carries how much of the cluster the sum covers
    // rather than leaving a partial sum to read as a total.
    let mut used: Option<Resources> = None;
    let mut reporting_nodes: u32 = 0;
    for id in state.nodes.keys() {
        if let Some(sample) = usage.current.get(id) {
            reporting_nodes += 1;
            used = Some(used.unwrap_or(Resources::ZERO).saturating_add(&sample.used));
        }
    }

    dto::ClusterCapacity {
        total_nodes: nodes.total,
        nodes,
        capacity: (&capacity).into(),
        allocated: (&allocated).into(),
        used: used.as_ref().map(Into::into),
        reporting_nodes,
        history: capacity_history(usage),
    }
}

/// The cluster's rolling capacity history, oldest first (ADR 0039). Missing
/// coverage is a missing sample — a bucket the leader never produced simply
/// is not here — and a bucket in which no node reported carries `used: null`
/// rather than a zero.
fn capacity_history(usage: &UsageSnapshot) -> Vec<dto::CapacitySample> {
    usage
        .history
        .cluster
        .iter()
        .map(|b| dto::CapacitySample {
            t: b.bucket.start,
            capacity: (&b.bucket.capacity).into(),
            allocated: (&b.bucket.allocated).into(),
            used: b.bucket.used.as_ref().map(Into::into),
            reporting_nodes: b.reporting_nodes,
            total_nodes: b.total_nodes,
        })
        .collect()
}

/// `GET /api/v1/nodes/{node}/utilization` (ADR 0039). `None` when the node is
/// not in the replicated state — a 404, distinct from a known node whose
/// window is empty because nothing has been collected for it yet.
pub fn node_utilization(
    state: &StateMachine,
    id: &NodeId,
    usage: &UsageSnapshot,
) -> Option<dto::GetNodeUtilizationResponse> {
    let record = state.nodes.get(id)?;
    let samples = usage
        .history
        .nodes
        .get(id)
        .map(|window| {
            window
                .buckets
                .iter()
                .map(|b| dto::UtilizationSample {
                    t: b.start,
                    allocated: (&b.allocated).into(),
                    used: b.used.as_ref().map(Into::into),
                })
                .collect()
        })
        .unwrap_or_default();

    Some(dto::GetNodeUtilizationResponse {
        capacity: (&record.node.capacity).into(),
        samples,
    })
}

/// `GET /api/v1/queue/stats`. The `queue` field of the overview, served on
/// its own (the UI's `QueueStats` is byte-for-byte that object). Same derived
/// inputs as [`cluster_overview`]'s queue block: `now` for the read-time
/// oldest-queued age, `window` for the replica-local rates/history.
pub(crate) fn queue_stats(
    state: &StateMachine,
    now: Timestamp,
    window: &QueueWindow,
) -> dto::QueueStats {
    // Seeded with every phase so the response reports a count for each one,
    // zeros included.
    let mut by_state: BTreeMap<dto::JobPhase, u32> =
        dto::JobPhase::ALL.iter().map(|phase| (*phase, 0)).collect();
    let mut oldest_queued_age: Option<Duration> = None;
    let mut accruing: u32 = 0;

    for (_, record) in &state.jobs {
        *by_state.entry(job_phase(state, record)).or_default() += 1;
        if is_accruing(state, record) {
            accruing += 1;
        }

        if record.state == JobState::Queued {
            // A `submitted_at` in the future (proposer clock skew) is an age
            // of zero, never a negative one.
            let age = (now - record.submitted_at).max(Duration::ZERO);
            oldest_queued_age = Some(oldest_queued_age.map_or(age, |old| old.max(age)));
        }
    }

    let rates = queue_rates(window);

    dto::QueueStats {
        // Waiting-for-capacity, not just `Queued`: an accruing job holds a
        // partial allocation and has not started (see `dto::QueueStats::depth`).
        // The two sets are disjoint — an accruing job is `Attempting`, never
        // `Queued` — so this never double-counts. `accruing` is exactly
        // `by_state[JobPhase::Accruing]`: the job_phase join and `is_accruing`
        // read the same attempt state, so the breakdown can never disagree
        // with the totals.
        depth: by_state[&dto::JobPhase::Queued] + accruing,
        accruing,
        drain_rate_per_minute: rates.drains_per_minute,
        arrival_rate_per_minute: rates.arrivals_per_minute,
        oldest_queued_age_seconds: oldest_queued_age.map(Duration::as_secs),
        by_state,
        history: queue_history(window),
    }
}

/// Headline queue rates per minute over the newest closed buckets. Each field
/// is `None` when the window covers no time at all — never a fabricated `0.0`
/// (see `dto::QueueStats`).
struct QueueRates {
    /// Jobs enqueued per minute, scaled by the buckets' recorded spans.
    arrivals_per_minute: Option<f64>,
    /// Jobs drained per minute, scaled the same way.
    drains_per_minute: Option<f64>,
}

/// Headline [`QueueRates`] (`arrivals_per_minute`, `drains_per_minute`) over
/// the newest [`RATE_WINDOW_BUCKETS`] closed buckets, scaled by their
/// *recorded* spans — a stall-stretched bucket contributes its real coverage,
/// never an assumed 30 s. Each field is `None` when the window covers no time
/// at all (never a fabricated `0.0` — see `dto::QueueStats`).
fn queue_rates(window: &QueueWindow) -> QueueRates {
    let newest = &window.buckets[window.buckets.len().saturating_sub(RATE_WINDOW_BUCKETS)..];
    let covered: Duration = newest
        .iter()
        .map(|b| (b.end - b.start).max(Duration::ZERO))
        .sum();
    if !covered.is_positive() {
        return QueueRates {
            arrivals_per_minute: None,
            drains_per_minute: None,
        };
    }
    let minutes = covered.as_secs_f64() / 60.0;
    let arrivals: u64 = newest.iter().map(|b| u64::from(b.arrivals)).sum();
    let drains: u64 = newest.iter().map(|b| u64::from(b.drains)).sum();
    QueueRates {
        arrivals_per_minute: Some(arrivals as f64 / minutes),
        drains_per_minute: Some(drains as f64 / minutes),
    }
}

/// Every retained bucket as a history sample, oldest first, each scaled by
/// its own recorded span. Missing coverage is a missing sample (its `t`
/// never appears), never a zero; a degenerate zero-length bucket has no
/// honest rate and is skipped.
fn queue_history(window: &QueueWindow) -> Vec<dto::QueueSample> {
    window
        .buckets
        .iter()
        .filter(|b| b.end > b.start)
        .map(|b| {
            let per_minute = 60.0 / (b.end - b.start).as_secs_f64();
            dto::QueueSample {
                t: b.start,
                depth: b.depth,
                drained_per_minute: f64::from(b.drains) * per_minute,
                arrived_per_minute: f64::from(b.arrivals) * per_minute,
            }
        })
        .collect()
}

/// Whether the job's current attempt is `Accruing` — the predicate behind
/// both `QueueStats::accruing` (and so the queue depth it feeds) and the
/// coordinator's `derived_stats` depth sampler, which must agree with it or
/// the queue history chart and the stat card disagree.
///
/// A job with no current attempt, or one whose attempt is missing from the
/// map, is not accruing.
pub fn is_accruing(state: &StateMachine, record: &JobRecord) -> bool {
    record
        .state
        .attempt()
        .and_then(|id| state.attempts.get(&id))
        .is_some_and(|ar| matches!(ar.attempt.state, AttemptState::Accruing))
}

/// The read-time join of a job's state with its attempt's (ADR 0030).
///
/// The one canonical phase derivation: every surface that counts or colors a
/// job by phase (overview `by_state`, entity stats, list filters, the job
/// list/detail pills) calls this or its web mirror, so no two surfaces can
/// disagree about what an `Attempting` job is called. `Accruing` and
/// `Preparing` are deliberately separate phases — see the `JobPhase` doc for
/// the vocabulary and the subset relationships (accruing ⊂ queue depth).
///
/// An `Attempting` job whose attempt is missing from the map cannot happen
/// (apply mints the attempt in the same command), but it reads as
/// `Finalizing` — the same as a `Terminal` attempt — rather than panicking on
/// a state a future command shape might produce.
fn job_phase(state: &StateMachine, record: &JobRecord) -> dto::JobPhase {
    let attempt = match record.state {
        JobState::Submitted => return dto::JobPhase::Submitted,
        JobState::Accepted => return dto::JobPhase::Accepted,
        JobState::Queued => return dto::JobPhase::Queued,
        JobState::Succeeded => return dto::JobPhase::Succeeded,
        JobState::Failed => return dto::JobPhase::Failed,
        JobState::Aborted => return dto::JobPhase::Aborted,
        JobState::Attempting(attempt) => attempt,
    };

    match state.attempts.get(&attempt).map(|ar| &ar.attempt.state) {
        Some(AttemptState::Accruing) => dto::JobPhase::Accruing,
        Some(AttemptState::Ready | AttemptState::Dispatching) => dto::JobPhase::Preparing,
        Some(AttemptState::Running) => dto::JobPhase::Running,
        Some(AttemptState::Finalizing | AttemptState::Terminal(_)) | None => {
            dto::JobPhase::Finalizing
        }
    }
}

fn attempt_view(ar: &AttemptRecord) -> dto::AttemptView {
    dto::AttemptView {
        id: ar.attempt.id,
        job: ar.attempt.job,
        node: ar.attempt.node,
        allocation: ar.attempt.allocation,
        // "Preempting" is derived here and nowhere else (ADR 0044 §3): a
        // running attempt the platform has asked to stop.
        state: match (&ar.attempt.state, &ar.preemption) {
            (AttemptState::Running, Some(_)) => dto::AttemptState::Preempting,
            (state, _) => state.into(),
        },
        outcome: match &ar.attempt.state {
            AttemptState::Terminal(outcome) => Some(outcome.into()),
            _ => None,
        },
        started_at: ar.started_at,
        ended_at: ar.ended_at,
        rate_ucu_per_second: ar.rate_ucu_per_second,
        charged_ucu: ar.charge.amount.0,
        settled_ucu: attempt_settled_cost(ar),
        true_up: ar
            .settlement
            .and_then(|s| non_zero_true_up(s.true_up))
            .map(Into::into),
        preemptible: ar.effective_preemptible,
        preemption: ar.preemption.as_ref().map(Into::into),
    }
}

fn funded_fraction(funded: &Resources, requested: &Resources) -> dto::FundedFraction {
    let frac = |funded: f64, requested: f64| -> f64 {
        if requested == 0.0 {
            1.0
        } else {
            funded / requested
        }
    };
    // Sizes widen through `u128` before the float: the ratio is fractional by
    // nature, and `u128` keeps a maxed-out size from wrapping on the way in.
    let size = |s: ByteSize| s.as_u128() as f64;
    dto::FundedFraction {
        cpu: frac(funded.cpu_millis as f64, requested.cpu_millis as f64),
        memory: frac(size(funded.memory), size(requested.memory)),
        disk: frac(size(funded.disk), size(requested.disk)),
    }
}

// ---------------------------------------------------------------------------
// Coordinators (GET /api/v1/coordinators)
// ---------------------------------------------------------------------------

/// `GET /api/v1/coordinators`.
///
/// Joins the consensus/membership `summary` (leader, term, indexes, roster)
/// with a replica-local `state` snapshot (version + object counts) and the
/// replica's own `cluster_id`. Pure: role, per-member lag, and the snapshot
/// derivation are computed here from the inputs, never stored.
pub fn coordinator_status(
    summary: &CoordinatorSummary,
    cluster_id: ClusterId,
    state: &StateMachine,
) -> dto::GetCoordinatorStatusResponse {
    let members = summary
        .members
        .iter()
        .map(|m| {
            let role = if summary.leader == Some(m.id) {
                dto::CoordinatorRole::Leader
            } else if !m.voter {
                dto::CoordinatorRole::Learner
            } else {
                dto::CoordinatorRole::Follower
            };
            dto::CoordinatorMember {
                id: m.id.to_string(),
                addr: m.addr.clone(),
                role,
                voter: m.voter,
                // Exact for the serving replica; unknowable for peers (their
                // apply progress is not tracked — only their replicated index).
                last_applied: (m.id == summary.local_id).then_some(summary.last_applied),
                // Leader-only, from the matched (replicated) index.
                replication_lag_entries: m
                    .matched_index
                    .map(|matched| summary.known_committed.saturating_sub(matched)),
            }
        })
        .collect();

    // A snapshot section only when this replica has actually taken one; size
    // and time have no source, so they are null (see `dto::CoordinatorSnapshot`).
    let snapshot =
        summary
            .snapshot_last_index
            .map(|last_included_index| dto::CoordinatorSnapshot {
                size_bytes: None,
                last_included_index,
                taken_at: None,
                entries_since_snapshot: summary.last_applied.saturating_sub(last_included_index),
            });

    dto::GetCoordinatorStatusResponse {
        cluster_id,
        // u64 raft ids cross the JSON boundary as decimal strings — see the
        // `leader` doc comment on the DTO.
        leader: summary.leader.map(|id| id.to_string()),
        term: summary.term,
        known_committed: summary.known_committed,
        last_applied: summary.last_applied,
        state_version: state.version,
        snapshot,
        state_counts: dto::CoordinatorStateCounts {
            jobs: state.jobs.len() as u64,
            attempts: state.attempts.len() as u64,
            allocations: state.allocations.len() as u64,
            nodes: state.nodes.len() as u64,
            quota_entities: state.quota_entities.len() as u64,
        },
        members,
    }
}

// ---------------------------------------------------------------------------
// Job list (GET /api/v1/jobs)
// ---------------------------------------------------------------------------

/// Records examined per request before a page is returned short with a
/// cursor (ADR 0031 as amended). The bound keeps a filter that matches
/// little against a huge job map from turning one read into an unbounded
/// scan; the client continues from `next_cursor`.
const JOB_SCAN_BUDGET: usize = 100_000;

/// `GET /api/v1/jobs`.
///
/// Descending scan of `state.jobs` (JobId order ≈ newest-submitted first,
/// UUIDv7) starting strictly below `cursor`, evaluating `filter` per record
/// and collecting matches until `limit`. See [`list_jobs_scan`] for the
/// cursor and budget semantics.
pub fn list_jobs(
    state: &StateMachine,
    filter: Option<&dto::JobFilter>,
    cursor: Option<JobId>,
    limit: usize,
) -> dto::ListJobsResponse {
    list_jobs_scan(state, filter, cursor, limit, JOB_SCAN_BUDGET)
}

/// [`list_jobs`] with the scan budget injected, so the short-page-with-cursor
/// path is testable without a 100 000-record fixture.
///
/// `next_cursor` is the token for the **last record examined** (matched or
/// not) and is `null` iff the scan reached the low end of the map — i.e. the
/// descending iterator was exhausted rather than cut off by `limit` or the
/// budget. Continuing from a non-null cursor resumes strictly below that id,
/// so a new head inserted between requests is never skipped and an already
/// returned id is never repeated.
fn list_jobs_scan(
    state: &StateMachine,
    filter: Option<&dto::JobFilter>,
    cursor: Option<JobId>,
    limit: usize,
    budget: usize,
) -> dto::ListJobsResponse {
    // Per-request memo: the descendant id set of every entity-subtree leaf,
    // computed once (BFS over the bounded `quota_entities` tree), never a
    // field on the state machine.
    let ctx = FilterContext::build(state, filter);

    // `imbl::OrdMap::range` is double-ended, so a strictly-below-cursor
    // descending walk is `range((Unbounded, Excluded(cursor))).rev()` — the
    // whole map is never collected.
    let upper = cursor.map_or(Bound::Unbounded, Bound::Excluded);
    let iter = state.jobs.range((Bound::Unbounded, upper));

    let mut jobs = Vec::new();
    let mut last_examined: Option<JobId> = None;
    // Stays true only if the iterator runs out on its own; any early break
    // (page full or budget spent) means more records may lie below.
    let mut exhausted = true;
    // `examined` is the count already inspected, so `examined >= budget`
    // stops the scan after exactly `budget` records.
    for (examined, (id, record)) in iter.rev().enumerate() {
        if jobs.len() >= limit || examined >= budget {
            exhausted = false;
            break;
        }
        last_examined = Some(*id);
        if filter.is_none_or(|f| ctx.matches(state, f, record)) {
            jobs.push(job_summary(state, record));
        }
    }

    dto::ListJobsResponse {
        next_cursor: if exhausted {
            None
        } else {
            last_examined.map(dto::JobCursor::format)
        },
        jobs,
    }
}

/// Per-request evaluation memo for a [`dto::JobFilter`].
///
/// Holds the precomputed descendant id set of each entity-subtree leaf, so
/// filter evaluation is O(1) per job after this bounded setup. An unknown
/// entity id resolves to an empty set (matches nothing), never an error.
struct FilterContext {
    subtrees: BTreeMap<QuotaEntityId, BTreeSet<QuotaEntityId>>,
}

impl FilterContext {
    fn build(state: &StateMachine, filter: Option<&dto::JobFilter>) -> FilterContext {
        let mut ids = BTreeSet::new();
        if let Some(f) = filter {
            collect_subtree_ids(f, &mut ids);
        }
        let mut subtrees = BTreeMap::new();
        if !ids.is_empty() {
            let children = child_adjacency(state);
            for id in ids {
                subtrees.insert(id, descendant_set(&children, state, id));
            }
        }
        FilterContext { subtrees }
    }

    fn matches(&self, state: &StateMachine, filter: &dto::JobFilter, record: &JobRecord) -> bool {
        use dto::JobFilter as F;
        match filter {
            F::All(fs) => fs.iter().all(|f| self.matches(state, f, record)),
            F::Any(fs) => fs.iter().any(|f| self.matches(state, f, record)),
            F::Not(f) => !self.matches(state, f, record),
            F::Phase(p) => p.r#in.contains(&job_phase(state, record)),
            F::Entity(e) => match e.scope {
                // `id()` is `None` only for a path the handler never
                // resolved, which matches nothing.
                dto::EntityScope::Subtree => e
                    .id()
                    .and_then(|id| self.subtrees.get(&id))
                    .is_some_and(|set| set.contains(&record.spec.quota_entity)),
                dto::EntityScope::Exact => Some(record.spec.quota_entity) == e.id(),
            },
            F::Node(n) => current_attempt_node(state, record) == Some(*n),
            F::Image(dto::ImageFilter::Contains(s)) => record.spec.image.contains(s),
            F::Image(dto::ImageFilter::Equals(s)) => record.spec.image == *s,
            F::Id(i) => i.r#in.contains(&record.spec.id),
            F::Search(s) => {
                let needle = s.to_lowercase();
                record.spec.id.to_string().to_lowercase().contains(&needle)
                    || record.spec.image.to_lowercase().contains(&needle)
            }
            // Exact principal match; a job with no submitter matches nothing.
            F::SubmittedBy(p) => record.spec.submitted_by.as_deref() == Some(p.as_str()),
            // `after` inclusive (≥), `before` exclusive (<) — the contract's
            // half-open window.
            F::Submitted(sf) => {
                sf.after.is_none_or(|a| record.submitted_at >= a)
                    && sf.before.is_none_or(|b| record.submitted_at < b)
            }
            // Both bounds inclusive.
            F::Requests(r) => {
                // The filter's bounds arrive as bare `uint64` from the JSON
                // filter AST, so the comparison happens in the wire's units.
                let value = match r.resource {
                    dto::RequestsResource::CpuMillis => record.spec.requests.cpu_millis,
                    dto::RequestsResource::MemoryBytes => record.spec.requests.memory.as_u64(),
                    dto::RequestsResource::DiskBytes => record.spec.requests.disk.as_u64(),
                };
                r.min.is_none_or(|m| value >= m) && r.max.is_none_or(|m| value <= m)
            }
            F::Metadata(m) => self.matches_metadata(m, record),
        }
    }

    /// The ADR 0042 metadata leaf: presence, or exact string equality.
    ///
    /// Both short-circuit on the key being absent — a job without the key
    /// never matches either.
    fn matches_metadata(&self, filter: &dto::MetadataFilter, record: &JobRecord) -> bool {
        let Some(stored) = record.spec.metadata.get(&filter.key) else {
            return false;
        };
        match &filter.equals {
            // Byte for byte, case-sensitive.
            Some(operand) => stored == operand,
            // Presence: the key exists, whatever the value.
            None => true,
        }
    }
}

/// Every entity id referenced by an entity-**subtree** leaf; exact-scope
/// leaves need no descendant set, so they are not collected.
fn collect_subtree_ids(filter: &dto::JobFilter, out: &mut BTreeSet<QuotaEntityId>) {
    use dto::JobFilter as F;
    match filter {
        F::All(fs) | F::Any(fs) => fs.iter().for_each(|f| collect_subtree_ids(f, out)),
        F::Not(f) => collect_subtree_ids(f, out),
        F::Entity(e) if e.scope == dto::EntityScope::Subtree => {
            out.extend(e.id());
        }
        _ => {}
    }
}

/// Parent → children adjacency over the (bounded) quota-entity tree, built
/// once per request that needs a subtree set.
fn child_adjacency(state: &StateMachine) -> BTreeMap<QuotaEntityId, Vec<QuotaEntityId>> {
    let mut children: BTreeMap<QuotaEntityId, Vec<QuotaEntityId>> = BTreeMap::new();
    for (id, entity) in &state.quota_entities {
        if let Some(parent) = entity.parent {
            children.entry(parent).or_default().push(*id);
        }
    }
    children
}

/// The entity and all its descendants (BFS). An id absent from the tree
/// yields the empty set — an unknown entity matches nothing, not itself.
fn descendant_set(
    children: &BTreeMap<QuotaEntityId, Vec<QuotaEntityId>>,
    state: &StateMachine,
    root: QuotaEntityId,
) -> BTreeSet<QuotaEntityId> {
    let mut set = BTreeSet::new();
    if !state.quota_entities.contains_key(&root) {
        return set;
    }
    let mut queue = vec![root];
    while let Some(id) = queue.pop() {
        if set.insert(id) {
            if let Some(kids) = children.get(&id) {
                queue.extend(kids.iter().copied());
            }
        }
    }
    set
}

fn current_attempt_node(state: &StateMachine, record: &JobRecord) -> Option<NodeId> {
    let attempt = record.state.attempt()?;
    state.attempts.get(&attempt).map(|ar| ar.attempt.node)
}

/// Gross µCU charged across a job's attempts: every placement charge and
/// renewal, before any true-up. What those charges come to once settled is
/// [`job_cost`].
fn total_charged(state: &StateMachine, record: &JobRecord) -> u64 {
    record
        .attempts
        .iter()
        .filter_map(|id| state.attempts.get(id))
        .map(|ar| ar.charge.amount.0)
        .fold(0u64, |acc, amount| acc.saturating_add(amount))
}

/// What a job's charges come to now: each ended attempt at its settled cost,
/// a live attempt at its charge so far. `None` when an ended attempt's
/// settlement was not retained — the cost is then unknown, and the gross
/// charge would overstate it. Once the job is terminal this is the same
/// figure as `CostReport::actual_ucu`.
fn job_cost(state: &StateMachine, record: &JobRecord) -> Option<u64> {
    record.attempts.iter().try_fold(0u64, |acc, id| {
        let ar = state.attempts.get(id)?;
        let cost = match ar.attempt.state {
            AttemptState::Terminal(_) => attempt_settled_cost(ar)?,
            _ => ar.charge.amount.0,
        };
        Some(acc.saturating_add(cost))
    })
}

/// The last attempt's terminal outcome, if it has one.
fn last_attempt_outcome(state: &StateMachine, record: &JobRecord) -> Option<dto::AttemptOutcome> {
    let last = record.attempts.last()?;
    match &state.attempts.get(last)?.attempt.state {
        AttemptState::Terminal(outcome) => Some(outcome.into()),
        _ => None,
    }
}

fn job_summary(state: &StateMachine, record: &JobRecord) -> dto::JobSummary {
    let current = record.state.attempt();
    let attempt = current.and_then(|id| state.attempts.get(&id));

    // Funding progress is meaningful only while the attempt is accruing —
    // the min funded/requested across dimensions (the contract's scalar).
    let funding_fraction = attempt.and_then(|ar| {
        if matches!(ar.attempt.state, AttemptState::Accruing) {
            state.allocations.get(&ar.attempt.allocation).map(|alloc| {
                let ff = funded_fraction(&alloc.allocation.funded, &alloc.allocation.requested);
                ff.cpu.min(ff.memory).min(ff.disk)
            })
        } else {
            None
        }
    });

    dto::JobSummary {
        id: record.spec.id,
        state: record.state.into(),
        attempt: current,
        image: record.spec.image.clone(),
        quota_entity: record.spec.quota_entity,
        quota_entity_path: state
            .quota_entity_path(record.spec.quota_entity)
            .unwrap_or_default(),
        priority: record.spec.priority,
        submitted_at: record.submitted_at,
        submitted_by: record.spec.submitted_by.clone(),
        terminal_at: record.terminal_at,
        node: attempt.map(|ar| ar.attempt.node),
        attempt_state: attempt.map(|ar| (&ar.attempt.state).into()),
        funding_fraction,
        cost_ucu: job_cost(state, record),
        outcome: if record.state.is_terminal() {
            last_attempt_outcome(state, record)
        } else {
            None
        },
        metadata: record.spec.metadata.clone(),
    }
}

// ---------------------------------------------------------------------------
// Job detail (GET /api/v1/jobs/{job})
// ---------------------------------------------------------------------------

/// 2³², the Q32.32 scale factor — the same conversion the scheduler's
/// `score` module uses to render a fixed-point multiplier as a real number.
const Q32_SCALE: f64 = 4_294_967_296.0;

/// A quota entity's decayed metrics as of `now`, shared by the two ancestry
/// projections (`entity_chain` root-first, `penalty_chain` leaf-first).
struct EntityMetrics {
    id: QuotaEntityId,
    name: String,
    path: String,
    parent: Option<QuotaEntityId>,
    quota_ucu: u64,
    usage_ucu: u64,
    over_quota_ratio: f64,
    penalty: f64,
}

fn entity_metrics(
    state: &StateMachine,
    id: QuotaEntityId,
    now: Timestamp,
) -> Option<EntityMetrics> {
    let e = state.quota_entities.get(&id)?;
    let policy = &state.policy;
    let decayed = policy
        .decay
        .decay_between(e.usage.usage, e.usage.last_update, now);
    let over_quota_ratio = quota::over_quota_ratio(decayed, e.quota);
    Some(EntityMetrics {
        id,
        name: e.name.clone(),
        path: state.quota_entity_path(id).unwrap_or_default(),
        parent: e.parent,
        quota_ucu: e.quota.0,
        usage_ucu: decayed.0,
        over_quota_ratio,
        penalty: quota::penalty(over_quota_ratio, policy.penalty_exponent_milli),
    })
}

/// A job's quota-entity ancestry, leaf → root. Walks parents exactly as apply
/// and the scheduler do: depth-capped at [`QUOTA_TREE_DEPTH_CAP`], stopping at
/// a missing parent.
fn ancestor_ids(state: &StateMachine, leaf: QuotaEntityId) -> Vec<QuotaEntityId> {
    let mut ids = Vec::new();
    let mut cur = Some(leaf);
    for _ in 0..QUOTA_TREE_DEPTH_CAP {
        let Some(id) = cur else { break };
        let Some(e) = state.quota_entities.get(&id) else {
            break;
        };
        ids.push(id);
        cur = e.parent;
    }
    ids
}

/// The `entity_chain` field: ancestry root → leaf, usage decayed to `now`.
fn entity_chain(
    state: &StateMachine,
    leaf: QuotaEntityId,
    now: Timestamp,
) -> Vec<dto::QuotaEntityView> {
    let mut chain: Vec<dto::QuotaEntityView> = ancestor_ids(state, leaf)
        .into_iter()
        .filter_map(|id| entity_metrics(state, id, now))
        .map(|m| dto::QuotaEntityView {
            id: m.id,
            name: m.name,
            path: m.path,
            parent: m.parent,
            quota_ucu: m.quota_ucu,
            usage_ucu: m.usage_ucu,
            over_quota_ratio: m.over_quota_ratio,
            penalty: m.penalty,
        })
        .collect();
    chain.reverse();
    chain
}

/// The `penalty_chain` field: ancestry leaf → root, usage decayed to `now`.
fn penalty_chain(
    state: &StateMachine,
    leaf: QuotaEntityId,
    now: Timestamp,
) -> Vec<dto::PenaltyLink> {
    ancestor_ids(state, leaf)
        .into_iter()
        .filter_map(|id| entity_metrics(state, id, now))
        .map(|m| dto::PenaltyLink {
            entity: m.id,
            name: m.name,
            path: m.path,
            usage_ucu: m.usage_ucu,
            quota_ucu: m.quota_ucu,
            over_quota_ratio: m.over_quota_ratio,
            penalty: m.penalty,
        })
        .collect()
}

/// The `queue` explainer for a job — `None` unless the job is `Queued`.
///
/// Reports the ADR 0021 priority-term inputs that replicated state alone can
/// answer: the multiplier, the per-ancestor penalty chain and its product,
/// and the job's age. Rank, queue depth, and the composed score are
/// deliberately absent — ranking would mean either an O(queue) scan per read
/// or duplicating scheduler-owned scoring inputs (`w_age`, `age_weights`, the
/// age horizon) that would drift from what the scheduler actually applies. If
/// those fields return, they should be read from a scheduler-published
/// structure recording how the last invocation's unplaced jobs fared against
/// each other, never recomputed per request.
fn queue_explainer(
    state: &StateMachine,
    record: &JobRecord,
    now: Timestamp,
) -> Option<dto::QueuePositionExplainer> {
    if record.state != JobState::Queued {
        return None;
    }
    let chain = penalty_chain(state, record.spec.quota_entity, now);
    // The product of the chain's links: the same per-link `quota::penalty`
    // values the scheduler's penalty product composes, over the same
    // depth-capped ancestor walk with the same read-time decay.
    let penalty_product = chain.iter().map(|l| l.penalty).product();
    let age = (now - record.submitted_at).max(Duration::ZERO);

    Some(dto::QueuePositionExplainer {
        multiplier: record.multiplier.0 as f64 / Q32_SCALE,
        penalty_chain: chain,
        penalty_product,
        age_seconds: age.as_secs(),
    })
}

/// The `AccrualView` for one accruing allocation — the one shape behind both
/// the node detail's `accrual_queue` and the job detail's `accrual` field, so
/// the two surfaces cannot disagree about the same allocation.
///
/// `projected_start` comes from the scheduler's read projection
/// ([`projected_starts_cached`]): the same guaranteed-release sweep
/// (ADR 0014/0027) the scheduling pass runs at its start, recomputed here
/// from committed state — `None` stays the honest "unbounded", never a
/// fabricated time.
fn accrual_view(alloc_record: &AllocationRecord, starts: &ProjectedStarts) -> dto::AccrualView {
    let alloc = &alloc_record.allocation;
    dto::AccrualView {
        allocation: dto::AllocationView {
            id: alloc.id,
            job: alloc.job,
            attempt: alloc.attempt,
            node: alloc.node,
            requested: (&alloc.requested).into(),
            funded: (&alloc.funded).into(),
            state: alloc.state.into(),
            seq: alloc_record.seq,
        },
        funded_fraction: funded_fraction(&alloc.funded, &alloc.requested),
        projected_start: starts.get(&alloc.id).copied().flatten(),
    }
}

/// The `accrual` field — `Some` only while the current attempt is `Accruing`,
/// built from the attempt's allocation exactly as [`get_node`]'s accrual queue.
fn job_accrual(
    state: &StateMachine,
    record: &JobRecord,
    view_memos: &ViewMemos,
) -> Option<dto::AccrualView> {
    let attempt = state.attempts.get(&record.state.attempt()?)?;
    if !matches!(attempt.attempt.state, AttemptState::Accruing) {
        return None;
    }
    let alloc_record = state.allocations.get(&attempt.attempt.allocation)?;
    let starts = projected_starts_cached(state, view_memos);
    Some(accrual_view(alloc_record, &starts))
}

/// The `state_since` approximation — see the doc on [`dto::JobDetail::state_since`].
fn state_since(state: &StateMachine, record: &JobRecord) -> Timestamp {
    if record.state.is_terminal() {
        return record.terminal_at.unwrap_or(record.submitted_at);
    }
    // A live attempt that has been observed running dates the current state
    // from its start; otherwise (queued, or an attempt still preparing) the
    // best proxy is submission time.
    record
        .state
        .attempt()
        .and_then(|id| state.attempts.get(&id))
        .and_then(|ar| ar.started_at)
        .unwrap_or(record.submitted_at)
}

/// A job's [`dto::CostReport`], computed from replicated policy and the job's
/// spec/charges with the ADR 0019 quota arithmetic (`coppice_core::quota`) —
/// the charge formulas are called, never re-derived here.
fn cost_report(state: &StateMachine, record: &JobRecord) -> dto::CostReport {
    let policy = &state.policy;
    let weights = &policy.cost_weights;
    let requests = &record.spec.requests;

    // Per-dimension rate via the canonical `resource_rate`, isolating one
    // dimension at a time (the other terms contribute zero) so the breakdown
    // uses exactly the same arithmetic as the total.
    let only = |cpu: u64, memory: ByteSize, disk: ByteSize| {
        quota::resource_rate(
            &Resources {
                cpu_millis: cpu,
                memory,
                disk,
            },
            weights,
        )
    };
    let rate_breakdown = dto::RateBreakdown {
        cpu: only(requests.cpu_millis, ByteSize::ZERO, ByteSize::ZERO),
        memory: only(0, requests.memory, ByteSize::ZERO),
        disk: only(0, ByteSize::ZERO, requests.disk),
    };
    let rate_ucu_per_second = quota::resource_rate(requests, weights);

    let priority_multiplier = record.multiplier;
    // The unbounded-runtime surcharge is folded in only for a job with no
    // declared `max_runtime` (ADR 0029).
    let (unbounded_multiplier, effective_multiplier) = if record.spec.max_runtime.is_none() {
        let u = policy.unbounded_runtime_multiplier;
        (u, priority_multiplier.saturating_mul(u))
    } else {
        (PriorityMultiplier::ONE, priority_multiplier)
    };
    // The preemptibility discount folds in after it, the same arithmetic
    // `commit_placements` uses (ADR 0044 §1), for an effectively preemptible
    // job: as the latest attempt recorded it, or — before any placement —
    // as a placement now would resolve it.
    let preemptible = record
        .attempts
        .last()
        .and_then(|id| state.attempts.get(id))
        .map_or_else(
            || state.effective_preemptible(&record.spec),
            |ar| ar.effective_preemptible,
        );
    let (preemptible_multiplier, effective_multiplier) = if preemptible {
        let p = policy.preemptible_multiplier;
        (p, effective_multiplier.saturating_mul(p))
    } else {
        (PriorityMultiplier::ONE, effective_multiplier)
    };
    // The component multipliers above are informational, read from the
    // current policy. The effective figures for a placed job are the ones
    // its latest attempt froze at placement (`AttemptRecord.multiplier`,
    // already fully folded), so a later policy edit never reprices it;
    // before any placement the policy-based fold above is the estimate.
    let effective_multiplier = record
        .attempts
        .last()
        .and_then(|id| state.attempts.get(id))
        .map_or(effective_multiplier, |ar| ar.multiplier);

    // The charge window: the declared bound, or — for a job with no bound —
    // the renewal interval it is charged in (ADR 0046): the one captured on
    // the latest attempt's charge, or before any placement what a placement
    // now would capture.
    let (charge_window_seconds, charge_window_is_default) = match record.spec.max_runtime {
        Some(d) => (quota::runtime_seconds_ceil(d), false),
        None => (
            record
                .attempts
                .last()
                .and_then(|id| state.attempts.get(id))
                .and_then(|ar| ar.charge.interval)
                .map_or(policy.unbounded_charge_interval_s, |i| i.seconds),
            true,
        ),
    };

    let effective_rate_ucu_per_second =
        quota::cost_from_rate(rate_ucu_per_second, 1, effective_multiplier).0;
    let estimated_ucu = quota::cost_from_rate(
        rate_ucu_per_second,
        charge_window_seconds,
        effective_multiplier,
    )
    .0;

    // The refund fraction actually captured on the latest attempt's charge
    // (ADR 0029 freezes it at placement); before any placement, what a
    // placement now would capture — full for an unbounded job, else policy.
    let refund_fraction_milli = record
        .attempts
        .last()
        .and_then(|id| state.attempts.get(id))
        .map(|ar| ar.charge.refund_fraction_milli)
        .unwrap_or(if record.spec.max_runtime.is_none() {
            quota::FULL_REFUND_MILLI
        } else {
            policy.refund_fraction_milli
        });

    let charged_ucu = total_charged(state, record);
    // The settled figures exist only once the job is terminal: every attempt
    // has then trued up, and the net of their settlements is the job's. They
    // stay unknown when any attempt's settlement was not retained (a job
    // finished before the field existed), rather than passing the gross
    // charge off as settled.
    let (actual_ucu, true_up) = match (record.state.is_terminal(), net_true_up(state, record)) {
        (true, NetTrueUp::Settled(net)) => {
            (Some(settled_cost(charged_ucu, net)), net.map(Into::into))
        }
        _ => (None, None),
    };

    dto::CostReport {
        rate_ucu_per_second,
        rate_breakdown,
        priority_multiplier: priority_multiplier.0 as f64 / Q32_SCALE,
        unbounded_multiplier: unbounded_multiplier.0 as f64 / Q32_SCALE,
        preemptible_multiplier: preemptible_multiplier.0 as f64 / Q32_SCALE,
        effective_rate_ucu_per_second,
        charge_window_seconds,
        charge_window_is_default,
        estimated_ucu,
        charged_ucu,
        refund_fraction: refund_fraction_milli as f64 / 1000.0,
        actual_ucu,
        true_up,
    }
}

/// The net true-up across a job's attempts, or that it cannot be known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NetTrueUp {
    /// Some attempt has no retained settlement: it finished before
    /// `AttemptRecord::settlement` existed and was restored from an older
    /// snapshot, or has not finished yet. The net cannot be reported without
    /// misstating it, so nothing is.
    Unknown,
    /// Every attempt has settled: refunds less surcharges, as a single refund
    /// or surcharge, or `None` when nothing was adjusted (no attempts, or the
    /// adjustments cancel exactly).
    Settled(Option<TrueUp>),
}

/// Net the job's attempts' settlements. Each settlement is the replicated
/// record of what that attempt's charge trued up to
/// (`AttemptRecord::settlement`), so this is read, never re-derived.
fn net_true_up(state: &StateMachine, record: &JobRecord) -> NetTrueUp {
    let (mut refunds, mut surcharges) = (0u64, 0u64);
    for id in &record.attempts {
        let Some(settlement) = state.attempts.get(id).and_then(|ar| ar.settlement) else {
            return NetTrueUp::Unknown;
        };
        match settlement.true_up {
            TrueUp::Refund(c) => refunds = refunds.saturating_add(c.0),
            TrueUp::Surcharge(c) => surcharges = surcharges.saturating_add(c.0),
        }
    }
    NetTrueUp::Settled(if refunds > surcharges {
        Some(TrueUp::Refund(CostUnits(refunds - surcharges)))
    } else if surcharges > refunds {
        Some(TrueUp::Surcharge(CostUnits(surcharges - refunds)))
    } else {
        None
    })
}

/// A true-up that adjusted nothing (the attempt ran to its limit) is reported
/// as none at all, not as a refund of zero.
fn non_zero_true_up(true_up: TrueUp) -> Option<TrueUp> {
    let (TrueUp::Refund(amount) | TrueUp::Surcharge(amount)) = true_up;
    (!amount.is_zero()).then_some(true_up)
}

/// What one attempt's charge settled to, or `None` when it has no retained
/// settlement: it has not ended, or it ended before the field existed.
///
/// Built from the charge and its true-up rather than
/// `Settlement::actual_cost`. The two differ whenever part of the unused
/// charge was retained (ADR 0029) or the refund decayed, and only this one
/// sums to the job's `CostReport::actual_ucu`.
fn attempt_settled_cost(ar: &AttemptRecord) -> Option<u64> {
    ar.settlement
        .map(|s| settled_cost(ar.charge.amount.0, Some(s.true_up)))
}

/// What a charge settled to: the gross charged, less the (net) refund or plus
/// the (net) surcharge — the amount its entity was left holding.
fn settled_cost(charged_ucu: u64, net: Option<TrueUp>) -> u64 {
    match net {
        Some(TrueUp::Refund(c)) => charged_ucu.saturating_sub(c.0),
        Some(TrueUp::Surcharge(c)) => charged_ucu.saturating_add(c.0),
        None => charged_ucu,
    }
}

/// A job's attempts, oldest first, exactly as `JobDetail` gives them.
fn job_attempts(state: &StateMachine, record: &JobRecord) -> Vec<dto::AttemptView> {
    record
        .attempts
        .iter()
        .filter_map(|aid| state.attempts.get(aid))
        .map(attempt_view)
        .collect()
}

/// One requested id's entry in a batched read: the job's summary row and
/// attempts, or `not_found`.
fn job_query_entry(state: &StateMachine, job: JobId) -> dto::JobQueryEntry {
    match state.jobs.get(&job) {
        Some(record) => dto::JobQueryEntry {
            job,
            status: dto::JobQueryStatus::Found,
            summary: Some(job_summary(state, record)),
            attempts: Some(job_attempts(state, record)),
        },
        None => dto::JobQueryEntry {
            job,
            status: dto::JobQueryStatus::NotFound,
            summary: None,
            attempts: None,
        },
    }
}

/// `POST /api/v1/jobs/query` (ADR 0049), rendered straight to the JSON body
/// of a [`dto::QueryJobsResponse`].
///
/// Entries are added in request order while their encoded bytes fit
/// `budget`; from the first that does not, every remaining id is listed in
/// `omitted` instead, so a caller re-asks for a contiguous tail. The first
/// entry is always included, so a read always makes progress. `budget`
/// bounds the entries; the envelope and the omitted ids (at most ~45 bytes
/// each) come on top.
///
/// Each entry is encoded once, here, rather than built into a response value
/// and measured and encoded again: at a budget of tens of MiB the second pass
/// would be most of the cost.
///
/// Only the parts of `JobDetail` that are a lookup: the queue explainer, the
/// accrual view and the cost report are what make a detail read expensive.
pub fn query_jobs_body(
    state: &StateMachine,
    ids: &[JobId],
    applied_index: u64,
    budget: usize,
) -> Vec<u8> {
    let mut entries: Vec<u8> = Vec::new();
    let mut answered = 0;
    for &job in ids {
        let entry =
            serde_json::to_vec(&job_query_entry(state, job)).expect("a job entry always encodes");
        let separator = usize::from(answered > 0);
        if answered > 0 && entries.len() + separator + entry.len() > budget {
            break;
        }
        if separator == 1 {
            entries.push(b',');
        }
        entries.extend_from_slice(&entry);
        answered += 1;
    }
    let omitted = serde_json::to_vec(&ids[answered..]).expect("a list of job ids always encodes");
    let mut body = Vec::with_capacity(entries.len() + omitted.len() + 64);
    body.extend_from_slice(format!(r#"{{"applied_index":{applied_index},"jobs":["#).as_bytes());
    body.extend_from_slice(&entries);
    body.extend_from_slice(br#"],"omitted":"#);
    body.extend_from_slice(&omitted);
    body.push(b'}');
    body
}

/// `GET /api/v1/jobs/{job}`. `None` when the id is not in the view (a 404 at
/// the handler). `now` is the reader's wall clock, feeding the read-time
/// entity-usage decay, queue age, and penalty product — never replicated.
/// `view_memos` is the published view's memo table (a `ReadView` carries its
/// state's own table), so the accrual `projected_start` sweep runs once per
/// published view rather than once per request — job-scaled maps can hold
/// millions of entries, and an accrued job's detail is polled.
pub fn get_job(
    state: &StateMachine,
    id: &JobId,
    now: Timestamp,
    view_memos: &ViewMemos,
) -> Option<dto::JobDetail> {
    let record = state.jobs.get(id)?;
    let spec = &record.spec;

    Some(dto::JobDetail {
        id: spec.id,
        state: record.state.into(),
        spec: dto::JobSpecView {
            image: spec.image.clone(),
            command: spec.command.clone(),
            entrypoint: spec.entrypoint.clone(),
            env: spec.env.clone(),
            requests: (&spec.requests).into(),
            priority: spec.priority,
            max_runtime_seconds: spec.max_runtime.map(Duration::as_secs),
            quota_entity: spec.quota_entity,
            quota_entity_path: state
                .quota_entity_path(spec.quota_entity)
                .unwrap_or_default(),
            retry: dto::RetryPolicy {
                max_retries: spec.retry.max_retries,
                retry_user_errors: spec.retry.retry_user_errors,
            },
            submitted_by: spec.submitted_by.clone(),
            preemption: dto::PreemptionView {
                preemptible: spec.preemption.preemptible,
                // Resolved at apply, so always present on a stored job; the
                // policy floor is what an absent notice would have resolved
                // to.
                notice_seconds: spec
                    .preemption
                    .notice
                    .unwrap_or(state.policy.preemption_notice_floor)
                    .as_secs(),
                notice_signal: spec.preemption.notice_signal.name().to_string(),
            },
        },
        submitted_at: record.submitted_at,
        state_since: state_since(state, record),
        terminal_at: record.terminal_at,
        retries_used: record.retries_used,
        abort_requested: spec
            .abort_requested
            .as_ref()
            .map(|a| dto::AbortRequestedView {
                reason: a.reason.clone(),
                requested_at: a.requested_at,
            }),
        entity_chain: entity_chain(state, spec.quota_entity, now),
        attempts: job_attempts(state, record),
        queue: queue_explainer(state, record, now),
        accrual: job_accrual(state, record, view_memos),
        cost: cost_report(state, record),
        metadata: spec.metadata.clone(),
    })
}

// Quota entities (GET /api/v1/quota-entities[/{entity}])
// ---------------------------------------------------------------------------

/// Subtree-inclusive queued/running job counts for one entity.
#[derive(Default, Clone, Copy)]
struct QuotaCounts {
    queued: u32,
    running: u32,
}

/// Subtree-inclusive queued/running counts for **every** entity, in one pass
/// over the jobs. Each queued/running job increments the counter of its own
/// entity and every ancestor (bounded by [`QUOTA_TREE_DEPTH_CAP`], exactly as
/// apply walks the tree), so a node's count covers itself and all descendants
/// — the `types.ts` `QuotaEntityNode` semantics. Cheaper than a per-entity
/// subtree scan (`O(jobs × depth)`, not `O(entities × jobs)`), and a
/// handler-scoped memo, never state.
fn subtree_job_counts(state: &StateMachine) -> BTreeMap<QuotaEntityId, QuotaCounts> {
    let mut counts: BTreeMap<QuotaEntityId, QuotaCounts> = BTreeMap::new();
    for (_, record) in &state.jobs {
        let bump: fn(&mut QuotaCounts) = match job_phase(state, record) {
            dto::JobPhase::Queued => |c: &mut QuotaCounts| c.queued += 1,
            dto::JobPhase::Running => |c: &mut QuotaCounts| c.running += 1,
            _ => continue,
        };
        let mut cur = Some(record.spec.quota_entity);
        for _ in 0..QUOTA_TREE_DEPTH_CAP {
            let Some(id) = cur else { break };
            bump(counts.entry(id).or_default());
            cur = state.quota_entities.get(&id).and_then(|e| e.parent);
        }
    }
    counts
}

/// Decayed usage, over-quota ratio, and penalty for an entity at read time —
/// the shared derivation behind both the node and the chain view, matching
/// `score.rs`'s lazy decay so a listed figure never disagrees with the
/// scheduler's.
fn decayed_quota_figures(
    e: &QuotaEntity,
    now: Timestamp,
    policy: &PolicyConfig,
) -> (u64, f64, f64) {
    let usage = policy
        .decay
        .decay_between(e.usage.usage, e.usage.last_update, now);
    let ratio = quota::over_quota_ratio(usage, e.quota);
    let penalty = quota::penalty(ratio, policy.penalty_exponent_milli);
    (usage.0, ratio, penalty)
}

fn quota_entity_node(
    id: &QuotaEntityId,
    e: &QuotaEntity,
    now: Timestamp,
    state: &StateMachine,
    counts: &BTreeMap<QuotaEntityId, QuotaCounts>,
) -> dto::QuotaEntityNode {
    let (usage_ucu, over_quota_ratio, penalty) = decayed_quota_figures(e, now, &state.policy);
    let count = counts.get(id).copied().unwrap_or_default();
    dto::QuotaEntityNode {
        id: *id,
        name: e.name.clone(),
        path: state.quota_entity_path(*id).unwrap_or_default(),
        parent: e.parent,
        // No auto-minted (SSO) entity path exists yet, so provenance is
        // uniformly "configured" — see the `QuotaEntityOrigin` DTO doc.
        origin: dto::QuotaEntityOrigin::Configured,
        principal: None,
        quota_ucu: e.quota.0,
        usage_ucu,
        over_quota_ratio,
        penalty,
        created_at: e.created_at,
        updated_at: e.updated_at,
        preemptible: e.preemptible,
        queued_count: count.queued,
        running_count: count.running,
    }
}

fn quota_entity_view(
    id: &QuotaEntityId,
    e: &QuotaEntity,
    now: Timestamp,
    state: &StateMachine,
) -> dto::QuotaEntityView {
    let (usage_ucu, over_quota_ratio, penalty) = decayed_quota_figures(e, now, &state.policy);
    dto::QuotaEntityView {
        id: *id,
        name: e.name.clone(),
        path: state.quota_entity_path(*id).unwrap_or_default(),
        parent: e.parent,
        quota_ucu: e.quota.0,
        usage_ucu,
        over_quota_ratio,
        penalty,
    }
}

/// `GET /api/v1/quota-entities`.
///
/// Every entity as a subtree-counted node, in id order (`quota_entities` is a
/// `BTreeMap`, so iteration is deterministic). `now` is the reader's wall
/// clock, used only to decay usage to read time — never replicated state.
pub fn list_quota_entities(state: &StateMachine, now: Timestamp) -> dto::ListQuotaEntitiesResponse {
    let counts = subtree_job_counts(state);
    let entities = state
        .quota_entities
        .iter()
        .map(|(id, e)| quota_entity_node(id, e, now, state, &counts))
        .collect();
    dto::ListQuotaEntitiesResponse { entities }
}

/// `GET /api/v1/quota-entities/{entity}`; `None` when the id is not in the
/// tree (the handler's 404). `now` decays usage to read time, as in the list.
pub fn get_quota_entity(
    state: &StateMachine,
    id: &QuotaEntityId,
    now: Timestamp,
) -> Option<dto::GetQuotaEntityResponse> {
    let entity = state.quota_entities.get(id)?;
    let counts = subtree_job_counts(state);
    let node = quota_entity_node(id, entity, now, state, &counts);

    // Ancestry, this entity first then up to the root, bounded by the depth
    // cap; reversed to root-first for the response.
    let mut chain_ids = Vec::new();
    let mut cur = Some(*id);
    for _ in 0..QUOTA_TREE_DEPTH_CAP {
        let Some(cid) = cur else { break };
        chain_ids.push(cid);
        cur = state.quota_entities.get(&cid).and_then(|e| e.parent);
    }
    chain_ids.reverse();
    let chain = chain_ids
        .iter()
        .filter_map(|cid| {
            state
                .quota_entities
                .get(cid)
                .map(|e| quota_entity_view(cid, e, now, state))
        })
        .collect();

    // Direct children only, in id order.
    let children = state
        .quota_entities
        .iter()
        .filter(|(_, e)| e.parent == Some(*id))
        .map(|(cid, e)| quota_entity_node(cid, e, now, state, &counts))
        .collect();

    let stats = quota_entity_stats(state, *id, now);

    Some(dto::GetQuotaEntityResponse {
        entity: node,
        chain,
        children,
        stats,
    })
}

/// Subtree-inclusive stats for one entity: job counts by phase, oldest
/// queued age, and the running burn rate over the entity and its descendants.
///
/// Reuses ListJobs' subtree machinery ([`child_adjacency`] +
/// [`descendant_set`]) to resolve the descendant id set once, then a single
/// pass over the jobs. `charged_ucu_24h` and `usage_history` are left
/// unbacked (null / empty): no charge ledger or usage-series sampler exists.
fn quota_entity_stats(
    state: &StateMachine,
    id: QuotaEntityId,
    now: Timestamp,
) -> dto::QuotaEntityStats {
    let children = child_adjacency(state);
    let subtree = descendant_set(&children, state, id);

    let mut by_state: BTreeMap<dto::JobPhase, u32> =
        dto::JobPhase::ALL.iter().map(|phase| (*phase, 0)).collect();
    let mut oldest_queued_age: Option<Duration> = None;
    let mut burn_rate: u64 = 0;

    for (_, record) in &state.jobs {
        if !subtree.contains(&record.spec.quota_entity) {
            continue;
        }
        *by_state.entry(job_phase(state, record)).or_default() += 1;

        if record.state == JobState::Queued {
            let age = (now - record.submitted_at).max(Duration::ZERO);
            oldest_queued_age = Some(oldest_queued_age.map_or(age, |old| old.max(age)));
        }
        // The running attempt's recorded charge rate is µCU/s already — the
        // same figure `AttemptView::rate_ucu_per_second` reports, no re-derive.
        if let Some(attempt_id) = record.state.attempt() {
            if let Some(ar) = state.attempts.get(&attempt_id) {
                if matches!(ar.attempt.state, AttemptState::Running) {
                    burn_rate = burn_rate.saturating_add(ar.rate_ucu_per_second);
                }
            }
        }
    }

    dto::QuotaEntityStats {
        by_state,
        oldest_queued_age_seconds: oldest_queued_age.map(Duration::as_secs),
        burn_rate_ucu_per_second: burn_rate,
        // No charge ledger or usage-series sampler exists — served unbacked
        // rather than fabricated (null / empty).
        charged_ucu_24h: None,
        usage_history: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coppice_core::allocation::Allocation;
    use coppice_core::attempt::Attempt;
    use coppice_core::attempt::AttemptOutcome;
    use coppice_core::id::GroupId;
    use coppice_core::id::{AllocationId, AttemptId, JobId, QuotaEntityId};
    use coppice_core::node::Node;
    use coppice_core::quota::{
        ChargeInterval, ChargeRecord, CostUnits, PriorityClass, PriorityMultiplier, Settlement,
        TrueUp, FULL_REFUND_MILLI,
    };
    use coppice_state::{AllocationRecord, AttemptRecord, NodeRecord};

    fn test_node(id: NodeId) -> NodeRecord {
        NodeRecord {
            node: Node {
                id,
                capacity: Resources {
                    cpu_millis: 4000,
                    memory: ByteSize::from_bytes(8_000_000_000),
                    disk: ByteSize::from_bytes(100_000_000_000),
                },
                labels: BTreeMap::new(),
                drain: None,
                service_addr: None,
                host_facts: None,
                detected_capacity: None,
                preemptible_only: false,
            },
            epoch: 1,
            draining: false,
            interruption_deadline: None,
        }
    }

    fn test_attempt(id: AttemptId, job: JobId, node: NodeId, state: AttemptState) -> AttemptRecord {
        AttemptRecord {
            attempt: Attempt {
                id,
                job,
                allocation: AllocationId::new(),
                node,
                state,
            },
            group: GroupId(job.0),
            charge: ChargeRecord {
                amount: CostUnits(1000),
                charged_at: ts(0),
                refund_fraction_milli: FULL_REFUND_MILLI,
                interval: None,
            },
            rate_ucu_per_second: 100,
            multiplier: PriorityMultiplier::ONE,
            started_at: Some(ts(1000)),
            ended_at: None,
            settlement: None,
            effective_preemptible: false,
            preemption: None,
            drain_cutoff: None,
        }
    }

    fn test_allocation(
        id: AllocationId,
        job: JobId,
        attempt: AttemptId,
        node: NodeId,
        state: AllocationState,
    ) -> AllocationRecord {
        AllocationRecord {
            allocation: Allocation {
                id,
                job,
                attempt,
                node,
                requested: Resources {
                    cpu_millis: 1000,
                    memory: ByteSize::from_bytes(1_000_000),
                    disk: ByteSize::ZERO,
                },
                funded: Resources {
                    cpu_millis: 1000,
                    memory: ByteSize::from_bytes(1_000_000),
                    disk: ByteSize::ZERO,
                },
                state,
            },
            seq: 1,
        }
    }

    #[test]
    fn list_nodes_returns_empty_for_no_nodes() {
        let state = StateMachine::default();
        let response = list_nodes(&state, &no_usage(), &no_liveness());
        assert!(response.nodes.is_empty());
    }

    /// ADR 0044 §5: the drain record carries its derived status, computed
    /// at read time — complete when the node is empty, unbounded while live
    /// work has no enforced bound — and the agent flag is reported apart.
    #[test]
    fn list_nodes_derives_the_drain_status() {
        let empty = NodeId::new();
        let busy = NodeId::new();
        let open = NodeId::new();
        let drain = Some(coppice_core::node::Drain {
            requested_at: ts(5),
            deadline: None,
        });
        let mut state = StateMachine::default();
        let mut record = test_node(empty);
        record.node.drain = drain;
        state.nodes.insert(empty, record);
        let mut record = test_node(busy);
        record.node.drain = drain;
        record.draining = true;
        state.nodes.insert(busy, record);
        state.nodes.insert(open, test_node(open));
        // A live allocation whose attempt is not on record: nothing bounds it.
        let alloc = AllocationId::new();
        state.allocations.insert(
            alloc,
            test_allocation(
                alloc,
                JobId::new(),
                AttemptId::new(),
                busy,
                AllocationState::Funded,
            ),
        );

        let by_id: BTreeMap<_, _> = list_nodes(&state, &no_usage(), &no_liveness())
            .nodes
            .into_iter()
            .map(|n| (n.id, n))
            .collect();
        let complete = by_id[&empty].drain.clone().expect("drained");
        assert!(complete.complete);
        assert_eq!(complete.horizon, None);
        assert_eq!(complete.empty_by, complete.horizon);
        assert_eq!(complete.deadline, None);
        assert_eq!(complete.notice_at, None);
        assert_eq!(complete.max_notice_shortfall_seconds, None);
        assert!(!by_id[&empty].agent_draining);
        let unbounded = by_id[&busy].drain.clone().expect("drained");
        assert!(!unbounded.complete);
        assert_eq!(unbounded.horizon, None);
        assert_eq!(unbounded.empty_by, unbounded.horizon);
        assert!(by_id[&busy].agent_draining);
        assert_eq!(by_id[&open].drain, None);
    }

    /// ADR 0044 §5: a deadline drain reports its notice time, an effective
    /// emptying time of `D` — later only while an acknowledged notice from an
    /// earlier, later deadline is outstanding — and the worst shortfall.
    #[test]
    fn a_deadline_drain_reports_notice_empty_by_and_shortfall() {
        let node = NodeId::new();
        let mut state = StateMachine::default();
        let deadline = ts(10_000_000_000);
        let mut record = test_node(node);
        record.node.drain = Some(coppice_core::node::Drain {
            requested_at: ts(5),
            deadline: Some(deadline),
        });
        state.nodes.insert(node, record);
        let times = state.policy.deadline_drain_times(deadline);

        let view = |state: &StateMachine| {
            list_nodes(state, &no_usage(), &no_liveness()).nodes[0]
                .drain
                .clone()
                .expect("drained")
        };

        // Nothing live: complete, so no emptying time; no acknowledged notice.
        let v = view(&state);
        assert_eq!(v.deadline, Some(deadline));
        assert_eq!(v.notice_at, Some(times.t_notice));
        assert!(v.complete);
        assert_eq!(v.empty_by, None);
        assert_eq!(v.max_notice_shortfall_seconds, None);

        // Live work with no acknowledged preemption: empty by D.
        let (job, attempt, alloc) = (JobId::new(), AttemptId::new(), AllocationId::new());
        state.attempts.insert(
            attempt,
            test_attempt(attempt, job, node, AttemptState::Running),
        );
        state.allocations.insert(
            alloc,
            test_allocation(alloc, job, attempt, node, AllocationState::Active),
        );
        let v = view(&state);
        assert!(!v.complete);
        assert_eq!(v.empty_by, Some(deadline));
        assert_eq!(v.max_notice_shortfall_seconds, None);

        // An acknowledged notice that clears before D leaves D; a zero
        // shortfall is reported as 0, not null.
        let policy = state.policy.clone();
        let acknowledged = |ack_deadline: Timestamp, shortfall: Duration| {
            Some(coppice_core::attempt::Preemption {
                reason: coppice_core::attempt::PreemptReason::Drain,
                requested_at: ts(6),
                acknowledged: Some(coppice_core::attempt::Acknowledged {
                    notified_at: ts(7),
                    deadline: ack_deadline,
                    notice_shortfall: shortfall,
                }),
            })
        };
        state.attempts.get_mut(&attempt).unwrap().preemption =
            acknowledged(ts(1_000), Duration::ZERO);
        let v = view(&state);
        assert_eq!(v.empty_by, Some(deadline));
        assert_eq!(v.max_notice_shortfall_seconds, Some(0));

        // A notice issued under an earlier, later deadline is still
        // outstanding: the node empties after D, and the shortfall rounds up.
        let late = deadline.saturating_add(Duration::from_secs(100));
        state.attempts.get_mut(&attempt).unwrap().preemption =
            acknowledged(late, Duration::from_millis(1_500));
        let v = view(&state);
        assert_eq!(
            v.empty_by,
            Some(
                late.saturating_add(policy.abort_grace)
                    .saturating_add(policy.drain_cleanup_margin)
            )
        );
        assert_eq!(v.max_notice_shortfall_seconds, Some(2));

        // A released allocation no longer counts.
        state.allocations.get_mut(&alloc).unwrap().allocation.state = AllocationState::Released;
        let v = view(&state);
        assert!(v.complete);
        assert_eq!(v.max_notice_shortfall_seconds, None);
    }

    #[test]
    fn list_nodes_includes_all_registered_nodes() {
        let n1 = NodeId::new();
        let n2 = NodeId::new();
        let mut state = StateMachine::default();
        state.nodes.insert(n1, test_node(n1));
        state.nodes.insert(n2, test_node(n2));

        let response = list_nodes(&state, &no_usage(), &no_liveness());
        assert_eq!(response.nodes.len(), 2);
    }

    #[test]
    fn list_nodes_counts_running_and_accruing() {
        let node = NodeId::new();
        let job = JobId::new();
        let attempt_running = AttemptId::new();
        let attempt_accruing = AttemptId::new();
        let alloc_active = AllocationId::new();
        let alloc_accruing = AllocationId::new();

        let mut state = StateMachine::default();
        state.nodes.insert(node, test_node(node));

        state.attempts.insert(
            attempt_running,
            test_attempt(attempt_running, job, node, AttemptState::Running),
        );
        state.attempts.insert(
            attempt_accruing,
            test_attempt(attempt_accruing, job, node, AttemptState::Accruing),
        );
        state.allocations.insert(
            alloc_active,
            test_allocation(
                alloc_active,
                job,
                attempt_running,
                node,
                AllocationState::Active,
            ),
        );
        state.allocations.insert(
            alloc_accruing,
            test_allocation(
                alloc_accruing,
                job,
                attempt_accruing,
                node,
                AllocationState::Accruing,
            ),
        );

        let response = list_nodes(&state, &no_usage(), &no_liveness());
        assert_eq!(response.nodes.len(), 1);
        let summary = &response.nodes[0];
        assert_eq!(summary.running_count, 1);
        assert_eq!(summary.accruing_count, 1);
    }

    #[test]
    fn a_node_with_no_heartbeat_marks_reads_unknown_and_never() {
        // A follower, or a leader no agent has reported to: no marks means
        // no verdict and no stamp — never a fabricated `healthy`.
        let node = NodeId::new();
        let mut state = StateMachine::default();
        state.nodes.insert(node, test_node(node));

        let response = list_nodes(&state, &no_usage(), &no_liveness());
        assert_eq!(response.nodes[0].health, dto::NodeHealth::Unknown);
        assert_eq!(response.nodes[0].last_heartbeat, None);
    }

    /// The leader's marks for the health-derivation tests: each is (node,
    /// wall stamp of its last report if any, monotonic silence since its
    /// last report or grace grant).
    fn liveness_of(marks: &[(NodeId, Option<Timestamp>, std::time::Duration)]) -> LivenessMarks {
        marks
            .iter()
            .map(|(node, last_heartbeat, silent_for)| {
                (
                    *node,
                    LivenessMark {
                        last_heartbeat: *last_heartbeat,
                        silent_for: *silent_for,
                    },
                )
            })
            .collect()
    }

    /// What a replica with no marks to judge by serves — a follower whose
    /// fetch of the leader's map failed, or a leader that has not seeded the
    /// term yet. Every node reads `unknown` (ADR 0040).
    fn no_liveness() -> LivenessMarks {
        LivenessMarks::default()
    }

    #[test]
    fn node_health_and_last_heartbeat_derive_from_the_leaders_marks() {
        let heard_at = ts(1_000_000_000);
        let (fresh, silent, seeded, seeded_overdue, unheard) = (
            NodeId::new(),
            NodeId::new(),
            NodeId::new(),
            NodeId::new(),
            NodeId::new(),
        );
        let mut state = StateMachine::default();
        for id in [fresh, silent, seeded, seeded_overdue, unheard] {
            state.nodes.insert(id, test_node(id));
        }

        // Silent for exactly the deadline is lost — the monitor's own
        // comparison (`>=`), so a read never calls a node healthy that the
        // monitor is declaring lost on the same tick; a nanosecond short of
        // it is still healthy.
        let just_inside = HEARTBEAT_LIVENESS_DEADLINE - std::time::Duration::from_nanos(1);
        let marks = liveness_of(&[
            (fresh, Some(heard_at), just_inside),
            (silent, Some(heard_at), HEARTBEAT_LIVENESS_DEADLINE),
            // Granted grace on leadership gain, no report yet: nothing to
            // call healthy, but the grant does start the monitor's clock.
            (seeded, None, just_inside),
            (seeded_overdue, None, HEARTBEAT_LIVENESS_DEADLINE),
        ]);

        let by_id: BTreeMap<_, _> = list_nodes(&state, &no_usage(), &marks)
            .nodes
            .into_iter()
            .map(|n| (n.id, n))
            .collect();

        assert_eq!(by_id[&fresh].health, dto::NodeHealth::Healthy);
        assert_eq!(by_id[&fresh].last_heartbeat, Some(heard_at));
        // The stamp is still served — silence is the whole story for health.
        assert_eq!(by_id[&silent].health, dto::NodeHealth::Lost);
        assert_eq!(by_id[&silent].last_heartbeat, Some(heard_at));
        assert_eq!(by_id[&seeded].health, dto::NodeHealth::Unknown);
        assert_eq!(by_id[&seeded].last_heartbeat, None);
        assert_eq!(by_id[&seeded_overdue].health, dto::NodeHealth::Lost);
        assert_eq!(by_id[&seeded_overdue].last_heartbeat, None);
        assert_eq!(by_id[&unheard].health, dto::NodeHealth::Unknown);
        assert_eq!(by_id[&unheard].last_heartbeat, None);
    }

    /// Health reads the monotonic silence and nothing else: a wall-clock
    /// step in either direction moves the displayed stamp's apparent age,
    /// never the verdict — which stays the monitor's.
    #[test]
    fn health_ignores_the_wall_stamp_entirely() {
        let (stepped_forward, stepped_back) = (NodeId::new(), NodeId::new());
        let mut state = StateMachine::default();
        state
            .nodes
            .insert(stepped_forward, test_node(stepped_forward));
        state.nodes.insert(stepped_back, test_node(stepped_back));

        let marks = liveness_of(&[
            // Stamped an hour "ago" on the wall clock (the clock jumped
            // forward), but heard from a second ago: healthy.
            (
                stepped_forward,
                Some(ts(1_000_000_000) - Duration::from_secs(3600)),
                std::time::Duration::from_secs(1),
            ),
            // Stamped in the wall clock's "future" (the clock jumped back),
            // but silent past the deadline: lost.
            (
                stepped_back,
                Some(ts(1_000_000_000) + Duration::from_secs(3600)),
                HEARTBEAT_LIVENESS_DEADLINE + std::time::Duration::from_secs(1),
            ),
        ]);
        let by_id: BTreeMap<_, _> = list_nodes(&state, &no_usage(), &marks)
            .nodes
            .into_iter()
            .map(|n| (n.id, n))
            .collect();
        assert_eq!(by_id[&stepped_forward].health, dto::NodeHealth::Healthy);
        assert_eq!(by_id[&stepped_back].health, dto::NodeHealth::Lost);
    }

    /// A lost node leaves the cluster's open capacity — the read-side
    /// half of the `DeclareNodeLost` the monitor reaches from the same marks
    /// — while its allocations keep counting until the loss is reconciled.
    #[test]
    fn overview_counts_a_silent_node_lost_and_excludes_its_capacity() {
        let now = ts(1_000_000_000);
        let (live, lost) = (NodeId::new(), NodeId::new());
        let job = JobId::new();
        let attempt = AttemptId::new();
        let alloc = AllocationId::new();

        let mut state = StateMachine::default();
        state.nodes.insert(live, test_node(live));
        state.nodes.insert(lost, test_node(lost));
        state.allocations.insert(
            alloc,
            test_allocation(alloc, job, attempt, lost, AllocationState::Active),
        );

        let marks = liveness_of(&[
            (live, Some(now), std::time::Duration::from_secs(1)),
            (
                lost,
                Some(now),
                HEARTBEAT_LIVENESS_DEADLINE + std::time::Duration::from_secs(1),
            ),
        ]);
        let capacity = cluster_overview(
            &state,
            cluster(),
            now,
            &QueueWindow::default(),
            &no_usage(),
            &marks,
        )
        .capacity;

        assert_eq!(capacity.nodes.total, 2);
        assert_eq!(capacity.nodes.lost, 1);
        assert_eq!(capacity.nodes.open, 1);
        // Only the live node's capacity; the lost node's allocation still
        // holds its funding.
        assert_eq!(capacity.capacity.cpu_millis, 4000);
        assert_eq!(capacity.allocated.cpu_millis, 1000);
    }

    #[test]
    fn get_node_returns_none_for_missing() {
        let state = StateMachine::default();
        assert!(get_node(
            &state,
            &NodeId::new(),
            &no_usage(),
            &no_liveness(),
            &no_memos()
        )
        .is_none());
    }

    #[test]
    fn get_node_returns_active_attempts_and_accrual_queue() {
        let node = NodeId::new();
        let job = JobId::new();
        let attempt = AttemptId::new();
        let alloc = AllocationId::new();

        let mut state = StateMachine::default();
        state.nodes.insert(node, test_node(node));
        state.attempts.insert(
            attempt,
            test_attempt(attempt, job, node, AttemptState::Running),
        );
        state.allocations.insert(
            alloc,
            test_allocation(alloc, job, attempt, node, AllocationState::Active),
        );

        let response = get_node(&state, &node, &no_usage(), &no_liveness(), &no_memos()).unwrap();
        assert_eq!(response.active_attempts.len(), 1);
        assert_eq!(response.active_attempts[0].rate_ucu_per_second, 100);
        assert_eq!(response.active_attempts[0].outcome, None);
    }

    /// Host facts are detail-only and are normalized for display; the summary
    /// the list view renders stays lean, which is the whole reason they live
    /// on `GetNodeResponse` rather than `NodeSummary`.
    #[test]
    fn get_node_carries_host_facts_and_the_detected_vector() {
        let node = NodeId::new();
        let mut record = test_node(node);
        record.node.host_facts = Some(coppice_core::node::HostFacts {
            os: "macos".into(),
            os_version: "15.5".into(),
            kernel_version: "24.5.0".into(),
            arch: "x86_64".into(),
            cpu_model: "AMD EPYC 7763 64-Core Processor".into(),
            physical_cores: 8,
            logical_cores: 16,
            total_memory_bytes: 64 << 30,
            total_disk_bytes: 512 << 30,
            agent_version: "0.0.1".into(),
        });
        // An operator override: the box detects 16 cores, the node advertises
        // the 4 the fixture's capacity carries.
        record.node.detected_capacity = Some(Resources {
            cpu_millis: 16_000,
            memory: ByteSize::from_bytes(64 << 30),
            disk: ByteSize::from_bytes(512 << 30),
        });

        let mut state = StateMachine::default();
        state.nodes.insert(node, record);

        let response = get_node(&state, &node, &no_usage(), &no_liveness(), &no_memos())
            .expect("the node exists");
        let host = response.host.expect("facts pass through");
        assert_eq!(host.os_version, "macOS 15.5");
        assert_eq!(host.kernel_version, "Darwin 24.5.0");
        assert_eq!(host.cpu_model, "AMD EPYC 7763 64-Core Processor");
        assert_eq!(host.physical_cores, 8);
        assert_eq!(host.total_disk_bytes, 512 << 30);
        assert_eq!(
            response.detected_capacity.map(|d| d.cpu_millis),
            Some(16_000),
            "the detected vector rides beside the advertised one"
        );
        assert_eq!(response.summary.capacity.cpu_millis, 4000);

        // A node whose agent reported nothing reads as unknown, not as zeros.
        let bare = NodeId::new();
        state.nodes.insert(bare, test_node(bare));
        let response = get_node(&state, &bare, &no_usage(), &no_liveness(), &no_memos())
            .expect("the node exists");
        assert!(response.host.is_none());
        assert!(response.detected_capacity.is_none());
    }

    /// ADR 0049: a batched read stops adding entries at the byte budget and
    /// lists every id past it, in order, as omitted — always answering at
    /// least the first id, so a re-ask makes progress.
    #[test]
    fn a_batched_read_stops_at_the_budget_and_lists_the_rest_as_omitted() {
        let mut state = StateMachine::default();
        let ids: Vec<JobId> = (0..5).map(|_| JobId::new()).collect();
        for &id in &ids {
            let mut job = test_job(id, JobState::Queued, ts(0));
            job.spec.metadata = [("blob".to_string(), "x".repeat(1_000))]
                .into_iter()
                .collect();
            state.jobs.insert(id, job);
        }
        let missing = JobId::new();
        let mut request = ids.clone();
        request.insert(1, missing);
        let parse = |body: Vec<u8>| -> dto::QueryJobsResponse {
            serde_json::from_slice(&body).expect("the body is a QueryJobsResponse")
        };

        // Ample: everything answered, nothing omitted.
        let all = parse(query_jobs_body(&state, &request, 9, usize::MAX));
        assert_eq!(all.applied_index, 9);
        assert_eq!(all.jobs.len(), request.len());
        assert!(all.omitted.is_empty());
        assert_eq!(all.jobs[1].status, dto::JobQueryStatus::NotFound);

        // Room for two and a half found entries: the found, the missing and
        // the next found one fit, and the contiguous rest is omitted, in
        // request order.
        let found = serde_json::to_vec(&all.jobs[0]).unwrap().len();
        let some = parse(query_jobs_body(&state, &request, 9, found * 5 / 2));
        assert_eq!(some.jobs.len(), 3);
        let answered: Vec<JobId> = some.jobs.iter().map(|e| e.job).collect();
        assert_eq!(answered, request[..answered.len()]);
        assert_eq!(some.omitted, request[answered.len()..]);

        // No room at all: the first entry still comes back.
        let one = parse(query_jobs_body(&state, &request, 9, 0));
        assert_eq!(one.jobs.len(), 1);
        assert_eq!(one.jobs[0].job, request[0]);
        assert_eq!(one.omitted, request[1..]);
    }

    fn test_job(id: JobId, state: JobState, submitted_at: Timestamp) -> coppice_state::JobRecord {
        coppice_state::JobRecord {
            spec: coppice_core::job::Job {
                id,
                image: "busybox".to_string(),
                command: vec!["run".to_string()],
                entrypoint: None,
                env: Default::default(),
                requests: Resources::ZERO,
                priority: PriorityClass(0),
                max_runtime: None,
                quota_entity: QuotaEntityId::new(),
                retry: Default::default(),
                abort_requested: None,
                submitted_by: None,
                metadata: Default::default(),
                preemption: Default::default(),
            },
            state,
            multiplier: PriorityMultiplier::ONE,
            submitted_at,
            terminal_at: None,
            retries_used: 0,
            attempts: Vec::new(),
        }
    }

    const CLUSTER: &str = "cluster-00000000-0000-0000-0000-000000000009";

    /// Fixture instants are seconds from the epoch, so the range check
    /// cannot fire.
    fn ts(micros: i64) -> Timestamp {
        Timestamp::from_micros(micros).expect("fixture timestamps are in range")
    }

    fn cluster() -> coppice_core::id::ClusterId {
        CLUSTER.parse().unwrap()
    }

    /// The usage snapshot a replica with no measurements serves — a
    /// follower, or a leader no agent has reported to yet. Every `used`
    /// projected from it is honestly absent (ADR 0039).
    fn no_usage() -> UsageSnapshot {
        UsageSnapshot::default()
    }

    /// An empty per-view memo table — what a read of a view nobody has yet
    /// projected carries. Each call gets a fresh table, so a test never
    /// inherits a memo from another.
    fn no_memos() -> ViewMemos {
        ViewMemos::default()
    }

    /// [`cluster_overview`] with empty derived sources — what a replica with
    /// no bucket coverage serves.
    fn overview(state: &StateMachine, now: Timestamp) -> dto::GetClusterOverviewResponse {
        cluster_overview(
            state,
            cluster(),
            now,
            &QueueWindow::default(),
            &no_usage(),
            &no_liveness(),
        )
    }

    #[test]
    fn overview_of_an_empty_cluster_counts_nothing() {
        let response = overview(&StateMachine::default(), ts(1_000));

        assert_eq!(response.cluster_id, cluster());
        assert_eq!(response.queue.depth, 0);
        assert_eq!(response.queue.oldest_queued_age_seconds, None);
        assert_eq!(response.capacity.nodes.total, 0);
        // Every phase is reported, at zero — never an absent key.
        assert_eq!(response.queue.by_state.len(), dto::JobPhase::ALL.len());
        assert!(response.queue.by_state.values().all(|count| *count == 0));
    }

    /// Regression: the accruing/preparing split must reconcile. An accruing
    /// attempt is its own `Accruing` phase — never folded into `Preparing` —
    /// so `accruing == by_state[Accruing]`, `depth == by_state[Queued] +
    /// accruing`, and no job is counted under two labels.
    #[test]
    fn accruing_and_preparing_phases_reconcile_in_the_overview() {
        let mut state = StateMachine::default();
        let entity = QuotaEntityId::new();

        // Helper: a job in `Attempting(attempt)` whose attempt is in `state`.
        let add_attempting = |state_map: &mut StateMachine,
                              attempt: AttemptId,
                              attempt_state: AttemptState,
                              attempts_of_job: u32| {
            let job = JobId::new();
            let mut record = test_job(job, JobState::Attempting(attempt), ts(1_000));
            record.spec.quota_entity = entity;
            record.attempts = (0..attempts_of_job).map(|_| AttemptId::new()).collect();
            record.attempts.push(attempt);
            state_map.jobs.insert(job, record);
            state_map.attempts.insert(
                attempt,
                test_attempt(attempt, job, NodeId::new(), attempt_state),
            );
        };

        // 2 queued, 1 accruing, 1 ready (preparing), 1 running, 1 succeeded.
        for _ in 0..2 {
            let job = JobId::new();
            let mut record = test_job(job, JobState::Queued, ts(1_000));
            record.spec.quota_entity = entity;
            state.jobs.insert(job, record);
        }
        add_attempting(&mut state, AttemptId::new(), AttemptState::Accruing, 0);
        add_attempting(&mut state, AttemptId::new(), AttemptState::Ready, 0);
        add_attempting(&mut state, AttemptId::new(), AttemptState::Running, 0);
        let done = JobId::new();
        state
            .jobs
            .insert(done, test_job(done, JobState::Succeeded, ts(1_000)));

        let queue = overview(&state, ts(2_000)).queue;
        assert_eq!(queue.by_state[&dto::JobPhase::Queued], 2);
        assert_eq!(queue.by_state[&dto::JobPhase::Accruing], 1);
        assert_eq!(queue.by_state[&dto::JobPhase::Preparing], 1);
        assert_eq!(queue.by_state[&dto::JobPhase::Running], 1);
        assert_eq!(queue.by_state[&dto::JobPhase::Succeeded], 1);
        // The subset/aggregate identities hold exactly.
        assert_eq!(queue.accruing, queue.by_state[&dto::JobPhase::Accruing]);
        assert_eq!(
            queue.depth,
            queue.by_state[&dto::JobPhase::Queued] + queue.accruing
        );
        // The phase counts partition the jobs: nothing is double-counted.
        let total: u32 = queue.by_state.values().sum();
        assert_eq!(total, 6);
        // Filters over the same derivation agree with the counts: the
        // accruing job matches `phase: accruing` and not `preparing`.
        let accruing_filter = dto::JobFilter::Phase(dto::PhaseFilter {
            r#in: vec![dto::JobPhase::Accruing],
        });
        let preparing_filter = dto::JobFilter::Phase(dto::PhaseFilter {
            r#in: vec![dto::JobPhase::Preparing],
        });
        assert_eq!(
            list_jobs(&state, Some(&accruing_filter), None, 100)
                .jobs
                .len(),
            1
        );
        assert_eq!(
            list_jobs(&state, Some(&preparing_filter), None, 100)
                .jobs
                .len(),
            1
        );
    }

    /// Regression: `AttemptView.ended_at` is the attempt's replicated end
    /// stamp — set on terminal attempts, absent while live. Never fabricated.
    #[test]
    fn attempt_views_carry_the_replicated_ended_at() {
        let mut state = StateMachine::default();
        let job = JobId::new();
        let live = AttemptId::new();
        let ended = AttemptId::new();
        let mut record = test_job(job, JobState::Queued, ts(1_000));
        record.attempts = vec![live, ended];
        state.jobs.insert(job, record);

        state.attempts.insert(
            live,
            test_attempt(live, job, NodeId::new(), AttemptState::Running),
        );
        let mut terminal = test_attempt(
            ended,
            job,
            NodeId::new(),
            AttemptState::Terminal(coppice_core::attempt::AttemptOutcome::Exited { code: 0 }),
        );
        terminal.ended_at = Some(ts(9_000));
        state.attempts.insert(ended, terminal);

        let record = state.jobs.get_mut(&job).unwrap();
        record.state = JobState::Attempting(live);

        let detail = get_job(&state, &job, ts(10_000), &no_memos()).unwrap();
        let by_id = |id| detail.attempts.iter().find(|a| a.id == id).unwrap();
        assert_eq!(by_id(live).ended_at, None, "a live attempt has no end");
        assert_eq!(
            by_id(ended).ended_at,
            Some(ts(9_000)),
            "a terminal attempt carries its replicated end stamp"
        );
    }

    #[test]
    fn overview_sums_capacity_over_nodes_and_allocations() {
        let n1 = NodeId::new();
        let n2 = NodeId::new();
        let job = JobId::new();
        let attempt = AttemptId::new();
        let alloc = AllocationId::new();

        let mut state = StateMachine::default();
        state.nodes.insert(n1, test_node(n1));
        let mut draining = test_node(n2);
        draining.node.drain = Some(coppice_core::node::Drain {
            requested_at: ts(0),
            deadline: None,
        });
        state.nodes.insert(n2, draining);
        state.allocations.insert(
            alloc,
            test_allocation(alloc, job, attempt, n1, AllocationState::Active),
        );

        let capacity = overview(&state, ts(0)).capacity;

        assert_eq!(capacity.nodes.total, 2);
        // A draining node is registered capacity but not open.
        assert_eq!(capacity.nodes.open, 1);
        assert_eq!(capacity.nodes.lost, 0);
        assert_eq!(capacity.capacity.cpu_millis, 8000);
        assert_eq!(capacity.allocated.cpu_millis, 1000);
        // No telemetry: measured use is honestly absent, as on every node
        // summary — never a zero vector (ADR 0039) — and coverage says zero
        // of the two nodes stand behind it.
        assert_eq!(capacity.used, None);
        assert_eq!(capacity.reporting_nodes, 0);
        assert_eq!(capacity.total_nodes, 2);
    }

    #[test]
    fn overview_excludes_an_agent_draining_node_from_open_even_though_not_drained() {
        let n1 = NodeId::new();
        let n2 = NodeId::new();

        let mut state = StateMachine::default();
        state.nodes.insert(n1, test_node(n1));
        let mut agent_draining = test_node(n2);
        // Not drained: the admin never asked for this. The agent announced
        // its own shutdown, which must still exclude it from `open`.
        assert_eq!(agent_draining.node.drain, None);
        agent_draining.draining = true;
        state.nodes.insert(n2, agent_draining);

        let capacity = overview(&state, ts(0)).capacity;

        assert_eq!(capacity.nodes.total, 2);
        assert_eq!(capacity.nodes.open, 1);
        assert!(capacity.history.is_empty());
    }

    /// A partial `used` is served *with its coverage*: the sum over the one
    /// reporting node of two, plus the pair that says so. Without them a
    /// client renders half the cluster's consumption as the cluster's.
    #[test]
    fn overview_reports_the_coverage_behind_a_partial_used_total() {
        let (reporting, silent) = (NodeId::new(), NodeId::new());
        let mut state = StateMachine::default();
        state.nodes.insert(reporting, test_node(reporting));
        state.nodes.insert(silent, test_node(silent));

        let usage = UsageSnapshot {
            current: std::collections::BTreeMap::from([(
                reporting,
                crate::NodeUsageSample {
                    used: coppice_core::resource::Resources {
                        cpu_millis: 1_500,
                        memory: coppice_core::bytes::ByteSize::ZERO,
                        disk: coppice_core::bytes::ByteSize::ZERO,
                    },
                    // Advisory, and deliberately absurd: the projection must
                    // not read the agent's clock for anything.
                    sampled_at: ts(999_999_999),
                    received_at: ts(1_000),
                },
            )]),
            history: Default::default(),
            total_nodes: 2,
        };
        let capacity = cluster_overview(
            &state,
            cluster(),
            ts(1_000),
            &QueueWindow::default(),
            &usage,
            &no_liveness(),
        )
        .capacity;

        assert_eq!(capacity.used.unwrap().cpu_millis, 1_500);
        assert_eq!(capacity.reporting_nodes, 1);
        assert_eq!(capacity.total_nodes, 2);
        assert_eq!(capacity.total_nodes, capacity.nodes.total);
    }

    #[test]
    fn overview_tallies_jobs_by_displayed_phase() {
        let node = NodeId::new();
        let running_job = JobId::new();
        let preparing_job = JobId::new();
        let running_attempt = AttemptId::new();
        let accruing_attempt = AttemptId::new();

        let queued_job = JobId::new();
        let mut state = StateMachine::default();
        state
            .jobs
            .insert(queued_job, test_job(queued_job, JobState::Queued, ts(0)));
        state.jobs.insert(
            running_job,
            test_job(running_job, JobState::Attempting(running_attempt), ts(0)),
        );
        state.jobs.insert(
            preparing_job,
            test_job(preparing_job, JobState::Attempting(accruing_attempt), ts(0)),
        );
        state.attempts.insert(
            running_attempt,
            test_attempt(running_attempt, running_job, node, AttemptState::Running),
        );
        state.attempts.insert(
            accruing_attempt,
            test_attempt(
                accruing_attempt,
                preparing_job,
                node,
                AttemptState::Accruing,
            ),
        );

        let queue = overview(&state, ts(0)).queue;

        // `Attempting` is never reported raw: an accruing attempt reads as
        // `Accruing`, a running one as `Running` (ADR 0030's read-time join).
        // `Accruing` is its own phase — the overview's separate accruing count
        // is exactly `by_state[Accruing]`, never a slice of `Preparing`.
        assert_eq!(queue.by_state[&dto::JobPhase::Queued], 1);
        assert_eq!(queue.by_state[&dto::JobPhase::Accruing], 1);
        assert_eq!(queue.by_state[&dto::JobPhase::Preparing], 0);
        assert_eq!(queue.by_state[&dto::JobPhase::Running], 1);
        // Depth spans both waiting sets: the queued job and the accruing one,
        // each counted once.
        assert_eq!(queue.accruing, 1);
        assert_eq!(queue.depth, 2);
    }

    /// A `Preparing` job past accrual (`Ready`/`Dispatching`) is no longer
    /// waiting for capacity, so it leaves `depth` while staying `Preparing`.
    #[test]
    fn queue_depth_counts_accruing_attempts_but_not_ready_ones() {
        let node = NodeId::new();
        let ready_job = JobId::new();
        let ready_attempt = AttemptId::new();

        let mut state = StateMachine::default();
        state.jobs.insert(
            ready_job,
            test_job(ready_job, JobState::Attempting(ready_attempt), ts(0)),
        );
        state.attempts.insert(
            ready_attempt,
            test_attempt(ready_attempt, ready_job, node, AttemptState::Ready),
        );

        let queue = overview(&state, ts(0)).queue;
        assert_eq!(queue.by_state[&dto::JobPhase::Preparing], 1);
        assert_eq!(queue.accruing, 0);
        assert_eq!(queue.depth, 0);
    }

    #[test]
    fn an_attempting_job_whose_attempt_is_terminal_reads_as_finalizing() {
        let node = NodeId::new();
        let job = JobId::new();
        let attempt = AttemptId::new();

        let mut state = StateMachine::default();
        state
            .jobs
            .insert(job, test_job(job, JobState::Attempting(attempt), ts(0)));
        state.attempts.insert(
            attempt,
            test_attempt(
                attempt,
                job,
                node,
                AttemptState::Terminal(coppice_core::attempt::AttemptOutcome::Exited { code: 0 }),
            ),
        );

        let queue = overview(&state, ts(0)).queue;
        assert_eq!(queue.by_state[&dto::JobPhase::Finalizing], 1);
    }

    #[test]
    fn oldest_queued_age_is_the_longest_wait_at_read_time() {
        let old = JobId::new();
        let recent = JobId::new();
        let running = JobId::new();

        let mut state = StateMachine::default();
        state
            .jobs
            .insert(old, test_job(old, JobState::Queued, ts(1_000_000)));
        state
            .jobs
            .insert(recent, test_job(recent, JobState::Queued, ts(9_000_000)));
        // A job that has left the queue no longer ages it, however old.
        state
            .jobs
            .insert(running, test_job(running, JobState::Succeeded, ts(0)));

        // Read at t=10 s: the older job has waited 9 s, the recent one 1 s.
        let queue = overview(&state, ts(10_000_000)).queue;
        assert_eq!(queue.oldest_queued_age_seconds, Some(9));
    }

    #[test]
    fn a_submission_timestamp_in_the_future_ages_to_zero_never_negative() {
        // Proposer clock skew: `submitted_at` rides in on the command, so a
        // reader's clock can legitimately be behind it.
        let job = JobId::new();
        let mut state = StateMachine::default();
        state
            .jobs
            .insert(job, test_job(job, JobState::Queued, ts(5_000_000)));

        let queue = overview(&state, ts(1_000_000)).queue;
        assert_eq!(queue.oldest_queued_age_seconds, Some(0));
    }

    fn window_of(buckets: Vec<crate::QueueBucket>) -> QueueWindow {
        QueueWindow { buckets }
    }

    /// A nominal-width (30 s) bucket.
    fn bucket(start_us: i64, depth: u32, arrivals: u32, drains: u32) -> crate::QueueBucket {
        crate::QueueBucket {
            start: ts(start_us),
            end: ts(start_us) + Duration::from_secs(30),
            depth,
            arrivals,
            drains,
        }
    }

    #[test]
    fn queue_rates_are_per_minute_over_the_covered_window() {
        // Two closed 30 s buckets = one covered minute: 3 arrivals and 1
        // drain in it are exactly those per-minute rates.
        let window = window_of(vec![bucket(0, 5, 2, 1), bucket(30_000_000, 6, 1, 0)]);
        let rates = queue_rates(&window);
        assert_eq!(rates.arrivals_per_minute, Some(3.0));
        assert_eq!(rates.drains_per_minute, Some(1.0));
    }

    #[test]
    fn queue_rates_use_only_the_newest_rate_window_buckets() {
        // An old burst outside the 10-bucket rate window must not inflate
        // the headline rate (it still ships in `history`).
        let mut buckets = vec![bucket(0, 0, 600, 600)];
        for i in 1..=(RATE_WINDOW_BUCKETS as i64) {
            buckets.push(bucket(i * 30_000_000, 0, 1, 0));
        }
        let rates = queue_rates(&window_of(buckets));
        // 10 buckets × 30 s = 5 minutes, 10 arrivals → 2/min.
        assert_eq!(rates.arrivals_per_minute, Some(2.0));
        assert_eq!(rates.drains_per_minute, Some(0.0));
    }

    /// A missed-tick stall closes one honest long bucket; rates must scale
    /// by its recorded span, not the nominal width — a five-minute bucket
    /// with 10 arrivals is 2/min, not 20/min.
    #[test]
    fn a_stall_stretched_bucket_scales_by_its_recorded_span() {
        let long = crate::QueueBucket {
            start: ts(0),
            end: ts(0) + Duration::from_mins(5),
            depth: 0,
            arrivals: 10,
            drains: 5,
        };
        let rates = queue_rates(&window_of(vec![long]));
        assert_eq!(rates.arrivals_per_minute, Some(2.0));
        assert_eq!(rates.drains_per_minute, Some(1.0));

        let history = queue_history(&window_of(vec![long]));
        assert_eq!(history[0].arrived_per_minute, 2.0);
        assert_eq!(history[0].drained_per_minute, 1.0);
    }

    #[test]
    fn queue_history_carries_every_retained_bucket_scaled_per_minute() {
        let window = window_of(vec![bucket(0, 5, 2, 1), bucket(30_000_000, 6, 0, 3)]);
        let history = queue_history(&window);
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].t, ts(0));
        assert_eq!(history[0].depth, 5);
        assert_eq!(history[0].arrived_per_minute, 4.0);
        assert_eq!(history[0].drained_per_minute, 2.0);
        assert_eq!(history[1].t, ts(30_000_000));
        assert_eq!(history[1].drained_per_minute, 6.0);
    }

    #[test]
    fn overview_serves_rates_and_history_from_the_window() {
        let window = window_of(vec![bucket(0, 5, 2, 1)]);
        let queue = cluster_overview(
            &StateMachine::default(),
            cluster(),
            ts(0),
            &window,
            &no_usage(),
            &no_liveness(),
        )
        .queue;
        assert_eq!(queue.arrival_rate_per_minute, Some(4.0));
        assert_eq!(queue.drain_rate_per_minute, Some(2.0));
        assert_eq!(queue.history.len(), 1);
    }

    #[test]
    fn queue_rates_and_history_are_absent_not_zero() {
        // A window with no coverage (fresh replica, or one that just lost
        // the event stream); `0.0` would claim "nothing is draining" (see
        // `dto::QueueStats`).
        let queue = overview(&StateMachine::default(), ts(0)).queue;
        assert_eq!(queue.drain_rate_per_minute, None);
        assert_eq!(queue.arrival_rate_per_minute, None);
        assert!(queue.history.is_empty());
    }

    #[test]
    fn funded_fraction_handles_zero_requested() {
        let ff = funded_fraction(&Resources::ZERO, &Resources::ZERO);
        assert_eq!(ff.cpu, 1.0);
        assert_eq!(ff.memory, 1.0);
        assert_eq!(ff.disk, 1.0);
    }

    // ---- job list ---------------------------------------------------------

    /// A JobId whose numeric order is `n`, so descending JobId order is
    /// descending `n` — deterministic, unlike freshly minted UUIDv7s.
    fn job_id(n: u16) -> JobId {
        format!("job-00000000-0000-0000-0000-{n:012x}")
            .parse()
            .unwrap()
    }

    fn quota_id(n: u16) -> QuotaEntityId {
        format!("quota-00000000-0000-0000-0000-{n:012x}")
            .parse()
            .unwrap()
    }

    /// A queued job with a controllable id and submission time; other spec
    /// fields default (image `busybox`, zero requests, a fresh entity).
    fn queued(id: JobId, submitted_us: i64) -> JobRecord {
        test_job(id, JobState::Queued, ts(submitted_us))
    }

    /// A job with the spec fields the leaf filters key on made explicit.
    fn spec_job(
        id: JobId,
        image: &str,
        entity: QuotaEntityId,
        requests: Resources,
        submitted_us: i64,
    ) -> JobRecord {
        let mut record = queued(id, submitted_us);
        record.spec.image = image.to_string();
        record.spec.quota_entity = entity;
        record.spec.requests = requests;
        record
    }

    fn ids(response: &dto::ListJobsResponse) -> Vec<JobId> {
        response.jobs.iter().map(|j| j.id).collect()
    }

    // ---- metadata leaf (ADR 0042) -----------------------------------------

    /// A queued job carrying exactly the metadata given.
    fn metadata_job(id: JobId, metadata: &[(&str, &str)]) -> JobRecord {
        let mut record = queued(id, 0);
        record.spec.metadata = metadata
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        record
    }

    /// The single leaf, built for brevity at the call sites below.
    fn metadata_leaf(key: &str, equals: Option<&str>) -> dto::JobFilter {
        dto::JobFilter::Metadata(dto::MetadataFilter {
            key: key.to_string(),
            equals: equals.map(str::to_string),
        })
    }

    #[test]
    fn metadata_key_alone_is_presence_whatever_the_value() {
        let with_empty = job_id(1);
        let with_value = job_id(2);
        let without = job_id(3);
        let mut state = StateMachine::default();
        // An empty value is a stored value, so it is present.
        state
            .jobs
            .insert(with_empty, metadata_job(with_empty, &[("k", "")]));
        state
            .jobs
            .insert(with_value, metadata_job(with_value, &[("k", "v")]));
        // A job with *some* metadata but not this key must not match, which
        // is a different miss from a job with no metadata at all.
        state
            .jobs
            .insert(without, metadata_job(without, &[("other", "1")]));

        let filter = metadata_leaf("k", None);
        assert_eq!(
            ids(&list_jobs(&state, Some(&filter), None, 100)),
            vec![with_value, with_empty]
        );
    }

    #[test]
    fn metadata_equals_is_exact_case_sensitive_string_equality() {
        let text = job_id(1);
        let cased = job_id(2);
        let empty = job_id(3);
        let mut state = StateMachine::default();
        for (id, value) in [(text, "INC-1234"), (cased, "inc-1234"), (empty, "")] {
            state.jobs.insert(id, metadata_job(id, &[("k", value)]));
        }
        let matching = |operand: &str| {
            let filter = metadata_leaf("k", Some(operand));
            ids(&list_jobs(&state, Some(&filter), None, 100))
        };

        assert_eq!(matching("INC-1234"), vec![text]);
        // Exact, not substring, and case-sensitive — unlike the image leaf.
        assert!(matching("INC").is_empty());
        assert_eq!(matching("inc-1234"), vec![cased]);
        // `""` is equality with the empty value, not presence: it matches
        // only the job storing the empty string.
        assert_eq!(matching(""), vec![empty]);
        // A key nobody carries matches nothing, operand or not.
        let filter = metadata_leaf("absent", Some("v"));
        assert!(list_jobs(&state, Some(&filter), None, 100).jobs.is_empty());
    }

    #[test]
    fn list_jobs_returns_newest_first_and_null_cursor_when_exhausted() {
        let mut state = StateMachine::default();
        for n in 1..=3 {
            let id = job_id(n);
            state.jobs.insert(id, queued(id, n as i64));
        }
        let response = list_jobs(&state, None, None, 100);
        assert_eq!(ids(&response), vec![job_id(3), job_id(2), job_id(1)]);
        // The scan ran off the low end: no more to fetch.
        assert_eq!(response.next_cursor, None);
    }

    #[test]
    fn a_full_page_carries_the_cursor_of_the_last_examined_record() {
        let mut state = StateMachine::default();
        for n in 1..=4 {
            let id = job_id(n);
            state.jobs.insert(id, queued(id, n as i64));
        }
        let page = list_jobs(&state, None, None, 2);
        assert_eq!(ids(&page), vec![job_id(4), job_id(3)]);
        assert_eq!(page.next_cursor, Some(dto::JobCursor::format(job_id(3))));
    }

    #[test]
    fn cursor_continuation_neither_skips_nor_duplicates_across_a_new_head() {
        let mut state = StateMachine::default();
        for n in 1..=4 {
            let id = job_id(n);
            state.jobs.insert(id, queued(id, n as i64));
        }
        let page1 = list_jobs(&state, None, None, 2);
        assert_eq!(ids(&page1), vec![job_id(4), job_id(3)]);
        let cursor = dto::JobCursor::parse(page1.next_cursor.as_deref().unwrap()).unwrap();

        // A newer job arrives between requests; keyset paging on immutable
        // ids ignores it (it sorts above the cursor) rather than shifting the
        // page and skipping job_id(2).
        let head = job_id(5);
        state.jobs.insert(head, queued(head, 5));

        let page2 = list_jobs(&state, None, Some(cursor), 2);
        assert_eq!(ids(&page2), vec![job_id(2), job_id(1)]);
        assert_eq!(page2.next_cursor, None);
    }

    #[test]
    fn budget_exhaustion_returns_a_short_page_with_a_cursor() {
        let mut state = StateMachine::default();
        for n in 1..=5 {
            let id = job_id(n);
            state.jobs.insert(id, queued(id, n as i64));
        }
        // No job is Running, so the page stays empty; a budget of 3 stops the
        // scan after the three newest, cursor at the last examined.
        let filter = dto::JobFilter::Phase(dto::PhaseFilter {
            r#in: vec![dto::JobPhase::Running],
        });
        let response = list_jobs_scan(&state, Some(&filter), None, 100, 3);
        assert!(response.jobs.is_empty());
        assert_eq!(
            response.next_cursor,
            Some(dto::JobCursor::format(job_id(3)))
        );
    }

    #[test]
    fn phase_leaf_matches_the_derived_phase() {
        let mut state = StateMachine::default();
        let q = job_id(1);
        let s = job_id(2);
        state.jobs.insert(q, test_job(q, JobState::Queued, ts(0)));
        state
            .jobs
            .insert(s, test_job(s, JobState::Succeeded, ts(0)));
        let filter = dto::JobFilter::Phase(dto::PhaseFilter {
            r#in: vec![dto::JobPhase::Queued],
        });
        assert_eq!(ids(&list_jobs(&state, Some(&filter), None, 100)), vec![q]);
    }

    #[test]
    fn entity_leaf_distinguishes_subtree_from_exact() {
        // root → child; a job under each.
        let root = quota_id(1);
        let child = quota_id(2);
        let mut state = StateMachine::default();
        state.quota_entities.insert(
            root,
            coppice_state::QuotaEntity {
                parent: None,
                name: "root".to_string(),
                quota: coppice_core::quota::CostUnits::ZERO,
                usage: coppice_core::quota::UsageState::new(ts(0)),
                created_at: ts(0),
                updated_at: ts(0),
                preemptible: true,
            },
        );
        state.quota_entities.insert(
            child,
            coppice_state::QuotaEntity {
                parent: Some(root),
                name: "child".to_string(),
                quota: coppice_core::quota::CostUnits::ZERO,
                usage: coppice_core::quota::UsageState::new(ts(0)),
                created_at: ts(0),
                updated_at: ts(0),
                preemptible: true,
            },
        );
        let root_job = job_id(1);
        let child_job = job_id(2);
        state.jobs.insert(
            root_job,
            spec_job(root_job, "img", root, Resources::ZERO, 0),
        );
        state.jobs.insert(
            child_job,
            spec_job(child_job, "img", child, Resources::ZERO, 0),
        );

        let subtree = dto::JobFilter::Entity(dto::EntityFilter {
            entity: root.into(),
            scope: dto::EntityScope::Subtree,
        });
        assert_eq!(
            ids(&list_jobs(&state, Some(&subtree), None, 100)),
            vec![child_job, root_job]
        );

        let exact = dto::JobFilter::Entity(dto::EntityFilter {
            entity: root.into(),
            scope: dto::EntityScope::Exact,
        });
        assert_eq!(
            ids(&list_jobs(&state, Some(&exact), None, 100)),
            vec![root_job]
        );

        // An unknown entity matches nothing, even under subtree scope.
        let unknown = dto::JobFilter::Entity(dto::EntityFilter {
            entity: quota_id(99).into(),
            scope: dto::EntityScope::Subtree,
        });
        assert!(list_jobs(&state, Some(&unknown), None, 100).jobs.is_empty());
    }

    #[test]
    fn node_leaf_matches_the_current_attempts_node() {
        let node = NodeId::new();
        let attempting = job_id(2);
        let queued_job = job_id(1);
        let attempt = AttemptId::new();
        let mut state = StateMachine::default();
        state
            .jobs
            .insert(queued_job, test_job(queued_job, JobState::Queued, ts(0)));
        state.jobs.insert(
            attempting,
            test_job(attempting, JobState::Attempting(attempt), ts(0)),
        );
        state.attempts.insert(
            attempt,
            test_attempt(attempt, attempting, node, AttemptState::Running),
        );

        let filter = dto::JobFilter::Node(node);
        assert_eq!(
            ids(&list_jobs(&state, Some(&filter), None, 100)),
            vec![attempting]
        );
        // An unknown node matches nothing.
        let other = dto::JobFilter::Node(NodeId::new());
        assert!(list_jobs(&state, Some(&other), None, 100).jobs.is_empty());
    }

    #[test]
    fn image_leaf_matches_contains_and_equals() {
        let mut state = StateMachine::default();
        let a = job_id(1);
        let b = job_id(2);
        state
            .jobs
            .insert(a, spec_job(a, "alpine:3", quota_id(1), Resources::ZERO, 0));
        state
            .jobs
            .insert(b, spec_job(b, "busybox:1", quota_id(1), Resources::ZERO, 0));

        let contains = dto::JobFilter::Image(dto::ImageFilter::Contains("alpine".to_string()));
        assert_eq!(ids(&list_jobs(&state, Some(&contains), None, 100)), vec![a]);

        let equals = dto::JobFilter::Image(dto::ImageFilter::Equals("busybox:1".to_string()));
        assert_eq!(ids(&list_jobs(&state, Some(&equals), None, 100)), vec![b]);
    }

    #[test]
    fn id_and_search_leaves() {
        let mut state = StateMachine::default();
        let a = job_id(1);
        let b = job_id(2);
        state
            .jobs
            .insert(a, spec_job(a, "alpine:3", quota_id(1), Resources::ZERO, 0));
        state
            .jobs
            .insert(b, spec_job(b, "busybox:1", quota_id(1), Resources::ZERO, 0));

        let id = dto::JobFilter::Id(dto::IdFilter { r#in: vec![b] });
        assert_eq!(ids(&list_jobs(&state, Some(&id), None, 100)), vec![b]);

        // Case-insensitive over the image string.
        let by_image = dto::JobFilter::Search("ALPINE".to_string());
        assert_eq!(ids(&list_jobs(&state, Some(&by_image), None, 100)), vec![a]);
        // …and over the job id string.
        let by_id = dto::JobFilter::Search(format!("{a}"));
        assert_eq!(ids(&list_jobs(&state, Some(&by_id), None, 100)), vec![a]);
    }

    #[test]
    fn submitted_window_is_after_inclusive_before_exclusive() {
        let mut state = StateMachine::default();
        for n in 1..=3u16 {
            let id = job_id(n);
            state.jobs.insert(id, queued(id, i64::from(n) * 1_000_000));
        }
        // after >= 1s, before < 3s → only the job at exactly 1s and 2s.
        let filter = dto::JobFilter::Submitted(dto::SubmittedFilter {
            after: Timestamp::from_micros(1_000_000),
            before: Timestamp::from_micros(3_000_000),
        });
        let matched = ids(&list_jobs(&state, Some(&filter), None, 100));
        assert_eq!(matched, vec![job_id(2), job_id(1)]);
    }

    #[test]
    fn requests_bounds_are_inclusive() {
        let mut state = StateMachine::default();
        let small = job_id(1);
        let big = job_id(2);
        state
            .jobs
            .insert(small, spec_job(small, "img", quota_id(1), cpu(1000), 0));
        state
            .jobs
            .insert(big, spec_job(big, "img", quota_id(1), cpu(4000), 0));

        let filter = dto::JobFilter::Requests(dto::RequestsFilter {
            resource: dto::RequestsResource::CpuMillis,
            min: Some(1000),
            max: Some(1000),
        });
        assert_eq!(
            ids(&list_jobs(&state, Some(&filter), None, 100)),
            vec![small]
        );
    }

    fn cpu(millis: u64) -> Resources {
        Resources {
            cpu_millis: millis,
            memory: ByteSize::ZERO,
            disk: ByteSize::ZERO,
        }
    }

    #[test]
    fn and_any_not_compose() {
        let mut state = StateMachine::default();
        let a = job_id(1); // alpine, queued
        let b = job_id(2); // busybox, queued
        let c = job_id(3); // alpine, succeeded
        state
            .jobs
            .insert(a, spec_job(a, "alpine", quota_id(1), Resources::ZERO, 0));
        state
            .jobs
            .insert(b, spec_job(b, "busybox", quota_id(1), Resources::ZERO, 0));
        let mut c_rec = spec_job(c, "alpine", quota_id(1), Resources::ZERO, 0);
        c_rec.state = JobState::Succeeded;
        state.jobs.insert(c, c_rec);

        // alpine AND (NOT succeeded) → just `a`.
        let filter = dto::JobFilter::All(vec![
            dto::JobFilter::Image(dto::ImageFilter::Contains("alpine".to_string())),
            dto::JobFilter::Not(Box::new(dto::JobFilter::Phase(dto::PhaseFilter {
                r#in: vec![dto::JobPhase::Succeeded],
            }))),
        ]);
        assert_eq!(ids(&list_jobs(&state, Some(&filter), None, 100)), vec![a]);

        // busybox OR succeeded → b and c.
        let either = dto::JobFilter::Any(vec![
            dto::JobFilter::Image(dto::ImageFilter::Equals("busybox".to_string())),
            dto::JobFilter::Phase(dto::PhaseFilter {
                r#in: vec![dto::JobPhase::Succeeded],
            }),
        ]);
        assert_eq!(
            ids(&list_jobs(&state, Some(&either), None, 100)),
            vec![c, b]
        );
    }

    #[test]
    fn summary_attempt_fields_track_the_current_attempt() {
        let node = NodeId::new();
        let job = job_id(1);
        let attempt = AttemptId::new();
        let mut state = StateMachine::default();
        let mut record = test_job(job, JobState::Attempting(attempt), ts(0));
        record.attempts = vec![attempt];
        state.jobs.insert(job, record);
        // An accruing attempt pointing at a half-funded allocation.
        let alloc = AllocationId::new();
        let mut attempt_rec = test_attempt(attempt, job, node, AttemptState::Accruing);
        attempt_rec.attempt.allocation = alloc;
        state.attempts.insert(attempt, attempt_rec);
        let mut alloc_rec = test_allocation(alloc, job, attempt, node, AllocationState::Accruing);
        // requested cpu 1000 / mem 1_000_000 → min funded fraction 0.5.
        alloc_rec.allocation.funded = Resources {
            cpu_millis: 500,
            memory: ByteSize::from_bytes(500_000),
            disk: ByteSize::ZERO,
        };
        state.allocations.insert(alloc, alloc_rec);

        let summary = &list_jobs(&state, None, None, 100).jobs[0];
        assert_eq!(summary.state, dto::JobStateKind::Attempting);
        assert_eq!(summary.attempt, Some(attempt));
        assert_eq!(summary.node, Some(node));
        assert_eq!(summary.attempt_state, Some(dto::AttemptState::Accruing));
        assert_eq!(summary.funding_fraction, Some(0.5));
        assert_eq!(summary.outcome, None);
        // The live attempt's charge so far (test fixture: 1000 µCU).
        assert_eq!(summary.cost_ucu, Some(1000));
    }

    #[test]
    fn summary_outcome_present_only_when_terminal() {
        let node = NodeId::new();
        let job = job_id(1);
        let attempt = AttemptId::new();
        let mut state = StateMachine::default();
        let mut record = test_job(job, JobState::Failed, ts(0));
        record.attempts = vec![attempt];
        record.terminal_at = Some(ts(5));
        state.jobs.insert(job, record);
        state.attempts.insert(
            attempt,
            test_attempt(
                attempt,
                job,
                node,
                AttemptState::Terminal(coppice_core::attempt::AttemptOutcome::MemoryLimitExceeded),
            ),
        );

        let summary = &list_jobs(&state, None, None, 100).jobs[0];
        assert_eq!(summary.state, dto::JobStateKind::Failed);
        assert_eq!(summary.attempt, None);
        assert_eq!(summary.node, None);
        assert_eq!(summary.attempt_state, None);
        assert_eq!(summary.funding_fraction, None);
        assert_eq!(
            summary.outcome.as_ref().map(|o| o.kind),
            Some(dto::AttemptOutcomeKind::MemoryLimitExceeded)
        );
        assert_eq!(summary.terminal_at, Some(ts(5)));
    }

    // ---- settled cost, per attempt and per job ----------------------------

    /// A job whose attempts (each charged 1000 µCU) ended with the given
    /// true-ups. `None` is an attempt that ended without a retained
    /// settlement; `live` appends one more that is still running.
    fn job_with_true_ups(true_ups: &[Option<TrueUp>], live: bool) -> (StateMachine, JobId) {
        let node = NodeId::new();
        let id = job_id(1);
        let mut state = StateMachine::default();
        let mut attempts = Vec::new();
        for true_up in true_ups {
            let attempt = AttemptId::new();
            let mut rec = test_attempt(
                attempt,
                id,
                node,
                AttemptState::Terminal(AttemptOutcome::Exited { code: 0 }),
            );
            rec.ended_at = Some(ts(2000));
            rec.settlement = true_up.map(|true_up| Settlement {
                // Deliberately not charge − refund: part of the unused charge
                // is retained, so `actual_cost` is not the settled cost.
                actual_cost: CostUnits(1),
                true_up,
            });
            state.attempts.insert(attempt, rec);
            attempts.push(attempt);
        }
        let job_state = if live {
            let attempt = AttemptId::new();
            state.attempts.insert(
                attempt,
                test_attempt(attempt, id, node, AttemptState::Running),
            );
            attempts.push(attempt);
            JobState::Attempting(attempt)
        } else {
            JobState::Succeeded
        };
        let mut record = test_job(id, job_state, ts(0));
        record.attempts = attempts;
        state.jobs.insert(id, record);
        (state, id)
    }

    fn summary_cost(state: &StateMachine) -> Option<u64> {
        list_jobs(state, None, None, 100).jobs[0].cost_ucu
    }

    fn detail(state: &StateMachine, id: &JobId) -> dto::JobDetail {
        get_job(state, id, ts(1_000_000), &no_memos()).unwrap()
    }

    #[test]
    fn a_settled_attempt_reports_its_charge_less_the_refund() {
        let (state, id) = job_with_true_ups(&[Some(TrueUp::Refund(CostUnits(990)))], false);
        let detail = detail(&state, &id);
        let attempt = &detail.attempts[0];
        assert_eq!(attempt.charged_ucu, 1000);
        assert_eq!(attempt.settled_ucu, Some(10));
        assert_eq!(
            attempt.true_up,
            Some(dto::TrueUpView {
                kind: dto::TrueUpKind::Refund,
                amount_ucu: 990,
            })
        );
        assert_eq!(summary_cost(&state), Some(10));
        assert_eq!(detail.cost.actual_ucu, Some(10));
    }

    #[test]
    fn a_surcharged_attempt_reports_its_charge_plus_the_surcharge() {
        let (state, id) = job_with_true_ups(&[Some(TrueUp::Surcharge(CostUnits(50)))], false);
        let detail = detail(&state, &id);
        assert_eq!(detail.attempts[0].settled_ucu, Some(1050));
        assert_eq!(
            detail.attempts[0].true_up,
            Some(dto::TrueUpView {
                kind: dto::TrueUpKind::Surcharge,
                amount_ucu: 50,
            })
        );
        assert_eq!(summary_cost(&state), Some(1050));
    }

    /// Settled with nothing to adjust is not the same as unsettled: the cost
    /// is known, there is just no true-up to show.
    #[test]
    fn an_attempt_with_a_zero_true_up_is_settled_with_no_adjustment() {
        let (state, id) = job_with_true_ups(&[Some(TrueUp::Refund(CostUnits::ZERO))], false);
        let attempt = &detail(&state, &id).attempts[0];
        assert_eq!(attempt.settled_ucu, Some(1000));
        assert_eq!(attempt.true_up, None);
    }

    /// A retried job counts its ended attempt at what that settled to and the
    /// live one at its charge so far.
    #[test]
    fn a_live_retry_counts_ended_attempts_settled_and_the_live_one_charged() {
        let (state, id) = job_with_true_ups(&[Some(TrueUp::Refund(CostUnits(900)))], true);
        let detail = detail(&state, &id);
        assert_eq!(detail.attempts[0].settled_ucu, Some(100));
        assert_eq!(detail.attempts[1].charged_ucu, 1000);
        assert_eq!(detail.attempts[1].settled_ucu, None);
        assert_eq!(detail.attempts[1].true_up, None);
        assert_eq!(summary_cost(&state), Some(1100));
        // The job itself settles only once it is terminal.
        assert_eq!(detail.cost.actual_ucu, None);
    }

    /// An ended attempt without a retained settlement makes the job's cost
    /// unknown, live or terminal — never the gross charge.
    #[test]
    fn an_unretained_settlement_leaves_the_cost_unknown() {
        for live in [false, true] {
            let (state, id) =
                job_with_true_ups(&[Some(TrueUp::Refund(CostUnits(900))), None], live);
            let detail = detail(&state, &id);
            assert_eq!(detail.attempts[0].settled_ucu, Some(100));
            assert_eq!(detail.attempts[1].charged_ucu, 1000);
            assert_eq!(detail.attempts[1].settled_ucu, None);
            assert_eq!(detail.attempts[1].true_up, None);
            assert_eq!(summary_cost(&state), None, "live: {live}");
            assert_eq!(detail.cost.actual_ucu, None);
        }
    }

    #[test]
    fn attempts_settled_costs_sum_to_the_jobs() {
        let (state, id) = job_with_true_ups(
            &[
                Some(TrueUp::Surcharge(CostUnits(100))),
                Some(TrueUp::Refund(CostUnits::ZERO)),
                Some(TrueUp::Refund(CostUnits(700))),
            ],
            false,
        );
        let detail = detail(&state, &id);
        let sum = detail.attempts.iter().map(|a| a.settled_ucu.unwrap()).sum();
        assert_eq!(detail.cost.actual_ucu, Some(sum));
        assert_eq!(summary_cost(&state), Some(sum));
        assert_eq!(sum, 2400);
    }

    #[test]
    fn a_job_with_no_attempts_costs_nothing() {
        let (state, _) = job_with_true_ups(&[], false);
        assert_eq!(summary_cost(&state), Some(0));
    }

    // ---- job detail (GET /api/v1/jobs/{job}) ------------------------------

    /// The documented reference calibration (ADR 0019): 1 core-second = 1 CU
    /// = 1_000_000 µCU.
    const REFERENCE_WEIGHTS: coppice_core::quota::CostWeights = coppice_core::quota::CostWeights {
        per_cpu_milli_second: 1000 << 32,
        per_memory_byte_second: 1_000_000,
        per_disk_byte_second: 62_500,
    };

    fn put_entity(
        state: &mut StateMachine,
        id: QuotaEntityId,
        parent: Option<QuotaEntityId>,
        name: &str,
        quota: u64,
        usage: u64,
        at: Timestamp,
    ) {
        state.quota_entities.insert(
            id,
            coppice_state::QuotaEntity {
                parent,
                name: name.to_string(),
                quota: CostUnits(quota),
                usage: coppice_core::quota::UsageState {
                    usage: CostUnits(usage),
                    last_update: at,
                },
                created_at: at,
                updated_at: at,
                preemptible: true,
            },
        );
    }

    #[test]
    fn get_job_returns_none_for_missing() {
        let state = StateMachine::default();
        assert!(get_job(&state, &job_id(1), ts(0), &no_memos()).is_none());
    }

    #[test]
    fn get_job_projects_spec_and_entity_chain_root_first() {
        let root = quota_id(1);
        let leaf = quota_id(2);
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        // No decay: usage stamped at `now`.
        put_entity(&mut state, root, None, "root", 1_000_000, 0, now);
        put_entity(&mut state, leaf, Some(root), "leaf", 1_000_000, 0, now);

        let id = job_id(1);
        let mut record = spec_job(id, "alpine:3", leaf, cpu(1000), 1_000_000);
        record.spec.command = vec!["sh".to_string(), "-c".to_string()];
        record.spec.entrypoint = Some(vec!["/bin/init".to_string()]);
        record.spec.max_runtime = Some(Duration::from_secs(3600));
        state.jobs.insert(id, record);

        let detail = get_job(&state, &id, now, &no_memos()).unwrap();
        assert_eq!(detail.id, id);
        assert_eq!(detail.spec.image, "alpine:3");
        assert_eq!(detail.spec.command, vec!["sh", "-c"]);
        assert_eq!(detail.spec.entrypoint, Some(vec!["/bin/init".to_string()]));
        assert_eq!(detail.spec.max_runtime_seconds, Some(3600));
        assert_eq!(detail.spec.quota_entity, leaf);
        // Ancestry is root first, the owning (leaf) entity last.
        let names: Vec<&str> = detail
            .entity_chain
            .iter()
            .map(|e| e.name.as_str())
            .collect();
        assert_eq!(names, vec!["root", "leaf"]);
    }

    #[test]
    fn get_job_state_since_approximates_by_phase() {
        let now = ts(10_000_000);
        // Terminal: dates from terminal_at.
        let mut state = StateMachine::default();
        let term = job_id(1);
        let mut rec = test_job(term, JobState::Succeeded, ts(0));
        rec.terminal_at = Some(ts(5_000_000));
        state.jobs.insert(term, rec);
        let detail = get_job(&state, &term, now, &no_memos()).unwrap();
        assert_eq!(detail.state_since, ts(5_000_000));
        // A terminal job is never queued and never accruing.
        assert!(detail.queue.is_none());
        assert!(detail.accrual.is_none());

        // Running: dates from the current attempt's started_at.
        let running = job_id(2);
        let attempt = AttemptId::new();
        let node = NodeId::new();
        let mut rrec = test_job(running, JobState::Attempting(attempt), ts(0));
        rrec.attempts = vec![attempt];
        state.jobs.insert(running, rrec);
        let mut arec = test_attempt(attempt, running, node, AttemptState::Running);
        arec.started_at = Some(ts(3_000_000));
        state.attempts.insert(attempt, arec);
        assert_eq!(
            get_job(&state, &running, now, &no_memos())
                .unwrap()
                .state_since,
            ts(3_000_000)
        );

        // Queued: dates from submission.
        let queued_j = job_id(3);
        state.jobs.insert(
            queued_j,
            test_job(queued_j, JobState::Queued, ts(2_000_000)),
        );
        assert_eq!(
            get_job(&state, &queued_j, now, &no_memos())
                .unwrap()
                .state_since,
            ts(2_000_000)
        );
    }

    #[test]
    fn get_job_cost_report_prices_a_bounded_job() {
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        state.policy.cost_weights = REFERENCE_WEIGHTS;
        let entity = quota_id(1);
        put_entity(&mut state, entity, None, "e", 1_000_000, 0, now);

        let id = job_id(1);
        // 1 core → 1 CU/s = 1_000_000 µCU/s; 2× priority; a declared 1h bound.
        let mut rec = spec_job(id, "img", entity, cpu(1000), 1_000_000);
        rec.spec.max_runtime = Some(Duration::from_secs(3600));
        rec.multiplier = PriorityMultiplier::from_integer(2);
        state.jobs.insert(id, rec);

        let cost = get_job(&state, &id, now, &no_memos()).unwrap().cost;
        assert_eq!(cost.rate_ucu_per_second, 1_000_000);
        assert_eq!(cost.rate_breakdown.cpu, 1_000_000);
        assert_eq!(cost.rate_breakdown.memory, 0);
        assert_eq!(cost.rate_breakdown.disk, 0);
        assert_eq!(cost.priority_multiplier, 2.0);
        // Bounded: no unbounded surcharge.
        assert_eq!(cost.unbounded_multiplier, 1.0);
        assert_eq!(cost.effective_rate_ucu_per_second, 2_000_000);
        assert_eq!(cost.charge_window_seconds, 3600);
        assert!(!cost.charge_window_is_default);
        // 1_000_000 µCU/s × 3600 s × 2 = 7_200_000_000 µCU.
        assert_eq!(cost.estimated_ucu, 7_200_000_000);
        // Not placed: nothing charged yet.
        assert_eq!(cost.charged_ucu, 0);
        // Bounded default refund fraction (750 milli).
        assert_eq!(cost.refund_fraction, 0.75);
        // Not terminal: nothing settled yet.
        assert_eq!(cost.actual_ucu, None);
        assert!(cost.true_up.is_none());
    }

    /// A terminal job's settled figures are read from its attempts' retained
    /// settlements — netted across a retried (surcharged) attempt and the
    /// refunded final one — never re-derived.
    #[test]
    fn get_job_cost_report_nets_the_retained_settlements_when_terminal() {
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        let entity = quota_id(1);
        put_entity(&mut state, entity, None, "e", 1_000_000, 0, now);
        let node = NodeId::new();

        let id = job_id(1);
        let mut rec = test_job(id, JobState::Succeeded, ts(0));
        rec.spec.quota_entity = entity;
        rec.spec.max_runtime = Some(Duration::from_secs(3600));
        let first = AttemptId::new();
        let second = AttemptId::new();
        rec.attempts = vec![first, second];
        state.jobs.insert(id, rec);

        // First attempt overran its charge (surcharge 100); the retry
        // finished early (refund 700). Each was charged 1000.
        let mut a1 = test_attempt(
            first,
            id,
            node,
            AttemptState::Terminal(AttemptOutcome::RuntimeLimitExceeded),
        );
        a1.settlement = Some(Settlement {
            actual_cost: CostUnits(1100),
            true_up: TrueUp::Surcharge(CostUnits(100)),
        });
        let mut a2 = test_attempt(
            second,
            id,
            node,
            AttemptState::Terminal(AttemptOutcome::Exited { code: 0 }),
        );
        a2.settlement = Some(Settlement {
            actual_cost: CostUnits(100),
            true_up: TrueUp::Refund(CostUnits(700)),
        });
        state.attempts.insert(first, a1);
        state.attempts.insert(second, a2);

        let cost = get_job(&state, &id, now, &no_memos()).unwrap().cost;
        assert_eq!(cost.charged_ucu, 2000);
        assert_eq!(
            cost.true_up,
            Some(dto::TrueUpView {
                kind: dto::TrueUpKind::Refund,
                amount_ucu: 600,
            })
        );
        // Gross 2000, net refund 600.
        assert_eq!(cost.actual_ucu, Some(1400));
    }

    /// While the job is live nothing is settled — even a retried attempt's
    /// own settlement waits for the job to finish before it is reported.
    #[test]
    fn get_job_cost_report_has_no_settled_figures_while_live() {
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        let entity = quota_id(1);
        put_entity(&mut state, entity, None, "e", 1_000_000, 0, now);
        let node = NodeId::new();

        let id = job_id(1);
        let first = AttemptId::new();
        let second = AttemptId::new();
        let mut rec = test_job(id, JobState::Attempting(second), ts(0));
        rec.spec.quota_entity = entity;
        rec.attempts = vec![first, second];
        state.jobs.insert(id, rec);
        let mut a1 = test_attempt(
            first,
            id,
            node,
            AttemptState::Terminal(AttemptOutcome::NodeLost),
        );
        a1.settlement = Some(Settlement {
            actual_cost: CostUnits(0),
            true_up: TrueUp::Refund(CostUnits(1000)),
        });
        state.attempts.insert(first, a1);
        state.attempts.insert(
            second,
            test_attempt(second, id, node, AttemptState::Running),
        );

        let cost = get_job(&state, &id, now, &no_memos()).unwrap().cost;
        assert_eq!(cost.charged_ucu, 2000);
        assert_eq!(cost.actual_ucu, None);
        assert!(cost.true_up.is_none());
    }

    /// A terminal job that was never placed settled nothing: its final cost
    /// is its (zero) charge and there is no true-up to report.
    /// `settlement` is an additive snapshot field: a job that finished before
    /// it existed restores with none. Its settled figures are then unknown,
    /// never the gross charge dressed up as settled.
    #[test]
    fn get_job_cost_report_leaves_an_unsettled_terminal_attempt_unknown() {
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        let entity = quota_id(1);
        put_entity(&mut state, entity, None, "e", 1_000_000, 0, now);
        let node = NodeId::new();

        let id = job_id(1);
        let mut rec = test_job(id, JobState::Succeeded, ts(0));
        rec.spec.quota_entity = entity;
        let first = AttemptId::new();
        let second = AttemptId::new();
        rec.attempts = vec![first, second];
        state.jobs.insert(id, rec);

        // The first attempt settled; the second predates the field.
        let mut a1 = test_attempt(
            first,
            id,
            node,
            AttemptState::Terminal(AttemptOutcome::Exited { code: 1 }),
        );
        a1.settlement = Some(Settlement {
            actual_cost: CostUnits(300),
            true_up: TrueUp::Refund(CostUnits(700)),
        });
        let a2 = test_attempt(
            second,
            id,
            node,
            AttemptState::Terminal(AttemptOutcome::Exited { code: 0 }),
        );
        state.attempts.insert(first, a1);
        state.attempts.insert(second, a2);

        let cost = get_job(&state, &id, now, &no_memos()).unwrap().cost;
        assert_eq!(cost.charged_ucu, 2000);
        assert_eq!(cost.actual_ucu, None);
        assert_eq!(cost.true_up, None);
    }

    /// Adjustments that cancel exactly across retries settle to the gross
    /// charge with no net true-up — distinct from the unknown case above.
    #[test]
    fn get_job_cost_report_settles_cancelling_true_ups_to_the_gross_charge() {
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        let entity = quota_id(1);
        put_entity(&mut state, entity, None, "e", 1_000_000, 0, now);
        let node = NodeId::new();

        let id = job_id(1);
        let mut rec = test_job(id, JobState::Succeeded, ts(0));
        rec.spec.quota_entity = entity;
        let first = AttemptId::new();
        let second = AttemptId::new();
        rec.attempts = vec![first, second];
        state.jobs.insert(id, rec);

        let mut a1 = test_attempt(
            first,
            id,
            node,
            AttemptState::Terminal(AttemptOutcome::RuntimeLimitExceeded),
        );
        a1.settlement = Some(Settlement {
            actual_cost: CostUnits(1300),
            true_up: TrueUp::Surcharge(CostUnits(300)),
        });
        let mut a2 = test_attempt(
            second,
            id,
            node,
            AttemptState::Terminal(AttemptOutcome::Exited { code: 0 }),
        );
        a2.settlement = Some(Settlement {
            actual_cost: CostUnits(700),
            true_up: TrueUp::Refund(CostUnits(300)),
        });
        state.attempts.insert(first, a1);
        state.attempts.insert(second, a2);

        let cost = get_job(&state, &id, now, &no_memos()).unwrap().cost;
        assert_eq!(cost.actual_ucu, Some(2000));
        assert_eq!(cost.true_up, None);
    }

    #[test]
    fn get_job_cost_report_of_a_never_placed_terminal_job_is_zero() {
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        let id = job_id(1);
        state
            .jobs
            .insert(id, test_job(id, JobState::Aborted, ts(0)));

        let cost = get_job(&state, &id, now, &no_memos()).unwrap().cost;
        assert_eq!(cost.charged_ucu, 0);
        assert_eq!(cost.actual_ucu, Some(0));
        assert!(cost.true_up.is_none());
    }

    #[test]
    fn get_job_cost_report_does_not_reprice_a_placed_attempt() {
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        state.policy.cost_weights = REFERENCE_WEIGHTS;
        state.policy.preemptible_multiplier = PriorityMultiplier(PriorityMultiplier::ONE.0 / 2);
        let entity = quota_id(1);
        put_entity(&mut state, entity, None, "e", 1_000_000, 0, now);

        let id = job_id(1);
        let mut rec = spec_job(id, "img", entity, cpu(1000), 1_000_000);
        rec.spec.max_runtime = Some(Duration::from_secs(3600));
        rec.spec.preemption.preemptible = true;
        let attempt = AttemptId::new();
        rec.state = JobState::Attempting(attempt);
        rec.attempts = vec![attempt];
        state.jobs.insert(id, rec);
        // Placed under the 0.5 discount: the attempt froze the folded 0.5.
        let mut ar = test_attempt(attempt, id, NodeId::new(), AttemptState::Running);
        ar.multiplier = PriorityMultiplier(PriorityMultiplier::ONE.0 / 2);
        ar.effective_preemptible = true;
        state.attempts.insert(attempt, ar);

        let before = get_job(&state, &id, now, &no_memos()).unwrap().cost;
        assert_eq!(before.effective_rate_ucu_per_second, 500_000);

        state.policy.preemptible_multiplier = PriorityMultiplier::ONE;
        let after = get_job(&state, &id, now, &no_memos()).unwrap().cost;
        assert_eq!(after.effective_rate_ucu_per_second, 500_000);
        assert_eq!(after.estimated_ucu, before.estimated_ucu);
    }

    #[test]
    fn get_job_cost_report_folds_the_unbounded_surcharge() {
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        state.policy.cost_weights = REFERENCE_WEIGHTS;
        let entity = quota_id(1);
        put_entity(&mut state, entity, None, "e", 1_000_000, 0, now);

        let id = job_id(1);
        // No max_runtime: the default 2× unbounded multiplier folds in and the
        // charge window is the policy's renewal interval (ADR 0046).
        let mut rec = spec_job(id, "img", entity, cpu(1000), 1_000_000);
        rec.spec.max_runtime = None;
        state.jobs.insert(id, rec);

        let cost = get_job(&state, &id, now, &no_memos()).unwrap().cost;
        assert_eq!(cost.unbounded_multiplier, 2.0);
        assert_eq!(cost.priority_multiplier, 1.0);
        assert_eq!(cost.effective_rate_ucu_per_second, 2_000_000);
        assert_eq!(
            cost.charge_window_seconds,
            state.policy.unbounded_charge_interval_s
        );
        assert!(cost.charge_window_is_default);
        // The estimate is the cost of one interval, not of the whole run.
        assert_eq!(
            cost.estimated_ucu,
            2_000_000 * state.policy.unbounded_charge_interval_s
        );
        // Unbounded jobs get a full refund fraction.
        assert_eq!(cost.refund_fraction, 1.0);
    }

    /// Once placed, an unbounded job's window is the interval captured on its
    /// latest attempt's charge — a later policy edit does not re-chunk it, so
    /// the report must not claim it does (ADR 0046).
    #[test]
    fn get_job_cost_report_uses_the_captured_interval() {
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        state.policy.cost_weights = REFERENCE_WEIGHTS;
        let entity = quota_id(1);
        put_entity(&mut state, entity, None, "e", 1_000_000, 0, now);

        let id = job_id(1);
        let attempt = AttemptId::new();
        let mut rec = spec_job(id, "img", entity, cpu(1000), 1_000_000);
        rec.spec.max_runtime = None;
        rec.attempts.push(attempt);
        rec.state = JobState::Attempting(attempt);
        state.jobs.insert(id, rec);
        let mut a = test_attempt(attempt, id, NodeId::new(), AttemptState::Running);
        // What placement records for an unbounded job: the surcharge folded in.
        a.multiplier =
            PriorityMultiplier::ONE.saturating_mul(state.policy.unbounded_runtime_multiplier);
        a.charge.interval = Some(ChargeInterval {
            seconds: 600,
            paid: 3,
            last_tranche: a.charge.amount,
            prior_charged_at: a.charge.charged_at,
        });
        state.attempts.insert(attempt, a);
        state.policy.unbounded_charge_interval_s = 3600;

        let cost = get_job(&state, &id, now, &no_memos()).unwrap().cost;
        assert_eq!(cost.charge_window_seconds, 600);
        assert!(cost.charge_window_is_default);
        assert_eq!(cost.estimated_ucu, 2_000_000 * 600);
    }

    #[test]
    fn get_job_queue_explainer_reports_the_penalty_chain() {
        let now = ts(1_000_000);
        let mut state = StateMachine::default();
        // A two-level ancestry, stamped at `now` so usage does not decay.
        let root = quota_id(1);
        let leaf = quota_id(2);
        // Root: 2× over quota → penalty 4 (quadratic default exponent).
        put_entity(&mut state, root, None, "team", 1_000_000, 2_000_000, now);
        // Leaf: within quota → penalty 1.
        put_entity(&mut state, leaf, Some(root), "user", 1_000_000, 0, now);

        let a = job_id(1);
        let mut ra = test_job(a, JobState::Queued, now);
        ra.spec.quota_entity = leaf;
        ra.multiplier = PriorityMultiplier::from_integer(2);
        state.jobs.insert(a, ra);

        let qa = get_job(&state, &a, now, &no_memos())
            .unwrap()
            .queue
            .expect("A is queued");
        assert_eq!(qa.multiplier, 2.0);
        // Chain is leaf → root.
        assert_eq!(qa.penalty_chain.len(), 2);
        assert_eq!(qa.penalty_chain[0].entity, leaf);
        assert_eq!(qa.penalty_chain[0].penalty, 1.0);
        let link = &qa.penalty_chain[1];
        assert_eq!(link.entity, root);
        assert_eq!(link.usage_ucu, 2_000_000);
        assert_eq!(link.quota_ucu, 1_000_000);
        assert_eq!(link.over_quota_ratio, 2.0);
        assert_eq!(link.penalty, 4.0);
        // The product composes the chain's links: 1 × 4.
        assert_eq!(qa.penalty_product, 4.0);
        assert_eq!(qa.age_seconds, 0);
    }

    #[test]
    fn get_job_accrual_present_only_while_accruing() {
        let now = ts(0);
        let node = NodeId::new();
        let job = job_id(1);
        let attempt = AttemptId::new();
        let alloc = AllocationId::new();
        let mut state = StateMachine::default();
        let mut rec = test_job(job, JobState::Attempting(attempt), ts(0));
        rec.attempts = vec![attempt];
        state.jobs.insert(job, rec);
        let mut arec = test_attempt(attempt, job, node, AttemptState::Accruing);
        arec.attempt.allocation = alloc;
        state.attempts.insert(attempt, arec);
        state.allocations.insert(
            alloc,
            test_allocation(alloc, job, attempt, node, AllocationState::Accruing),
        );

        let detail = get_job(&state, &job, now, &no_memos()).unwrap();
        let accrual = detail.accrual.expect("accruing");
        assert_eq!(accrual.allocation.id, alloc);
        // The attempt is surfaced too.
        assert_eq!(detail.attempts.len(), 1);
        // Attempting, not queued: no queue explainer.
        assert!(detail.queue.is_none());
    }

    /// A node holding a bounded-or-unbounded runner (started at
    /// `ts(1_000_000)`) and one accruing allocation queued behind it, plus
    /// the ids the assertions read. The runner holds 3000 of the node's
    /// 4000 cpu; the accrual holds the last 1000 and still needs 3000.
    fn state_with_runner_and_accrual(
        runner_max_runtime: Option<Duration>,
    ) -> (StateMachine, NodeId, JobId, AllocationId) {
        let node = NodeId::new();
        let runner = job_id(1);
        let waiter = job_id(2);
        let runner_attempt = AttemptId::new();
        let waiter_attempt = AttemptId::new();
        let runner_alloc = AllocationId::new();
        let waiter_alloc = AllocationId::new();
        let start = ts(1_000_000);

        let mut state = StateMachine::default();
        state.nodes.insert(node, test_node(node));

        let mut rec = test_job(runner, JobState::Attempting(runner_attempt), start);
        rec.spec.max_runtime = runner_max_runtime;
        rec.attempts = vec![runner_attempt];
        state.jobs.insert(runner, rec);

        let mut rec = test_job(waiter, JobState::Attempting(waiter_attempt), start);
        rec.attempts = vec![waiter_attempt];
        state.jobs.insert(waiter, rec);

        let mut arec = test_attempt(runner_attempt, runner, node, AttemptState::Running);
        arec.attempt.allocation = runner_alloc;
        arec.started_at = Some(start);
        state.attempts.insert(runner_attempt, arec);

        let mut arec = test_attempt(waiter_attempt, waiter, node, AttemptState::Accruing);
        arec.attempt.allocation = waiter_alloc;
        arec.started_at = None;
        state.attempts.insert(waiter_attempt, arec);

        let mut r = test_allocation(
            runner_alloc,
            runner,
            runner_attempt,
            node,
            AllocationState::Active,
        );
        r.allocation.requested.cpu_millis = 3000;
        r.allocation.funded.cpu_millis = 3000;
        r.seq = 0;
        state.allocations.insert(runner_alloc, r);

        let mut w = test_allocation(
            waiter_alloc,
            waiter,
            waiter_attempt,
            node,
            AllocationState::Accruing,
        );
        w.allocation.requested.cpu_millis = 4000;
        w.allocation.funded.cpu_millis = 1000;
        w.seq = 1;
        state.allocations.insert(waiter_alloc, w);
        state.accrual_queue.insert((node, 1), waiter_alloc);

        (state, node, waiter, waiter_alloc)
    }

    #[test]
    fn accrual_projected_start_agrees_between_job_and_node_views() {
        let (state, node, waiter, waiter_alloc) =
            state_with_runner_and_accrual(Some(Duration::from_secs(3600)));
        // The runner's guaranteed release at start + 3600 s frees exactly the
        // accrual's remaining 3000 cpu.
        let expected = Some(ts(1_000_000) + Duration::from_secs(3600));

        // One published view, one memo table, both surfaces — exactly how a
        // pair of polls against the same view would share the sweep.
        let memos = ViewMemos::default();

        let node_view = get_node(&state, &node, &no_usage(), &no_liveness(), &memos).unwrap();
        assert_eq!(node_view.accrual_queue.len(), 1);
        assert_eq!(node_view.accrual_queue[0].allocation.id, waiter_alloc);
        assert_eq!(node_view.accrual_queue[0].projected_start, expected);

        let job_view = get_job(&state, &waiter, ts(1_000_000), &memos).unwrap();
        let accrual = job_view.accrual.expect("accruing");
        assert_eq!(accrual.allocation.id, waiter_alloc);
        // The one answer, shown twice — from the memo the node read filled.
        assert_eq!(accrual.projected_start, expected);
        assert_eq!(
            accrual.projected_start,
            node_view.accrual_queue[0].projected_start
        );
    }

    #[test]
    fn accrual_projected_start_stays_unbounded_without_guaranteed_releases() {
        // The runner declared no max_runtime: capacity frees only when apply
        // observes it, so both views report the honest `None`.
        let (state, node, waiter, _) = state_with_runner_and_accrual(None);

        let node_view = get_node(&state, &node, &no_usage(), &no_liveness(), &no_memos()).unwrap();
        assert_eq!(node_view.accrual_queue[0].projected_start, None);

        let job_view = get_job(&state, &waiter, ts(1_000_000), &no_memos()).unwrap();
        assert_eq!(job_view.accrual.expect("accruing").projected_start, None);
    }

    // ---- quota entities ---------------------------------------------------

    /// A quota entity with the fields the projections read made explicit.
    /// `usage`'s accumulator is stamped at `last_update`, and `created_at ==
    /// updated_at` (the freshly created case).
    fn entity(
        parent: Option<QuotaEntityId>,
        name: &str,
        quota: u64,
        usage: u64,
        last_update: Timestamp,
        created_at: Timestamp,
    ) -> QuotaEntity {
        QuotaEntity {
            parent,
            name: name.to_string(),
            quota: CostUnits(quota),
            usage: coppice_core::quota::UsageState {
                usage: CostUnits(usage),
                last_update,
            },
            created_at,
            updated_at: created_at,
            preemptible: true,
        }
    }

    /// An `Attempting` job in the given phase-driving attempt state, charged
    /// to `entity`.
    fn attempting_job(
        state: &mut StateMachine,
        id: JobId,
        entity_id: QuotaEntityId,
        node: NodeId,
        attempt_state: AttemptState,
    ) {
        let attempt = AttemptId::new();
        let mut record = spec_job(id, "img", entity_id, Resources::ZERO, 0);
        record.state = JobState::Attempting(attempt);
        record.attempts = vec![attempt];
        state.jobs.insert(id, record);
        state
            .attempts
            .insert(attempt, test_attempt(attempt, id, node, attempt_state));
    }

    #[test]
    fn list_quota_entities_projects_figures_and_subtree_counts() {
        let root = quota_id(1);
        let child = quota_id(2);
        let now = ts(2_000_000);
        let mut state = StateMachine::default();
        // No decay at read time (last_update == now): usage is the stored
        // accumulator, so ratio/penalty are exact. Root is 2× over quota →
        // quadratic penalty 4.0 at the default exponent.
        state.quota_entities.insert(
            root,
            entity(None, "root", 1_000_000, 2_000_000, now, ts(1_000_000)),
        );
        state.quota_entities.insert(
            child,
            entity(Some(root), "child", 4_000_000, 0, now, ts(1_500_000)),
        );
        // A queued job and a running job, both charged to the child.
        let node = NodeId::new();
        state.jobs.insert(
            job_id(1),
            spec_job(job_id(1), "img", child, Resources::ZERO, 0),
        );
        attempting_job(&mut state, job_id(2), child, node, AttemptState::Running);

        let response = list_quota_entities(&state, now);
        // BTreeMap id order: root (id 1) then child (id 2).
        assert_eq!(response.entities.len(), 2);
        let root_node = &response.entities[0];
        assert_eq!(root_node.id, root);
        assert_eq!(root_node.usage_ucu, 2_000_000);
        assert_eq!(root_node.over_quota_ratio, 2.0);
        assert_eq!(root_node.penalty, 4.0);
        assert_eq!(root_node.created_at, ts(1_000_000));
        // Subtree counts: both the child's jobs roll up to the root.
        assert_eq!(root_node.queued_count, 1);
        assert_eq!(root_node.running_count, 1);
        // The child counts its own jobs too.
        let child_node = &response.entities[1];
        assert_eq!(child_node.queued_count, 1);
        assert_eq!(child_node.running_count, 1);
        // Within quota → penalty 1.0.
        assert_eq!(child_node.over_quota_ratio, 0.0);
        assert_eq!(child_node.penalty, 1.0);
    }

    #[test]
    fn list_quota_entities_decays_usage_to_read_time() {
        let root = quota_id(1);
        let mut state = StateMachine::default();
        // Accumulator stamped at the epoch; read one default half-life later
        // (1440 × 60 s ticks) must show decayed — strictly less — usage.
        state.quota_entities.insert(
            root,
            entity(None, "root", 10_000_000, 1_000_000, ts(0), ts(0)),
        );
        let one_half_life = ts(86_400_000_000);
        let node = &list_quota_entities(&state, one_half_life).entities[0];
        assert!(node.usage_ucu < 1_000_000, "usage must decay to read time");
        assert!(node.usage_ucu > 0);
    }

    #[test]
    fn get_quota_entity_returns_none_for_missing() {
        let state = StateMachine::default();
        assert!(get_quota_entity(&state, &quota_id(99), ts(0)).is_none());
    }

    #[test]
    fn get_quota_entity_returns_chain_children_and_subtree_stats() {
        let root = quota_id(1);
        let mid = quota_id(2);
        let leaf = quota_id(3);
        let now = ts(2_000_000);
        let mut state = StateMachine::default();
        state
            .quota_entities
            .insert(root, entity(None, "root", 1_000_000, 0, now, ts(0)));
        state
            .quota_entities
            .insert(mid, entity(Some(root), "mid", 1_000_000, 0, now, ts(0)));
        state
            .quota_entities
            .insert(leaf, entity(Some(mid), "leaf", 1_000_000, 0, now, ts(0)));

        // Under the subtree of `mid`: a queued job on leaf, a running job on
        // mid. A job on the root is *outside* mid's subtree.
        let node = NodeId::new();
        state.jobs.insert(
            job_id(1),
            spec_job(job_id(1), "img", leaf, Resources::ZERO, 0),
        );
        attempting_job(&mut state, job_id(2), mid, node, AttemptState::Running);
        state.jobs.insert(
            job_id(3),
            spec_job(job_id(3), "img", root, Resources::ZERO, 0),
        );

        let detail = get_quota_entity(&state, &mid, now).expect("mid exists");
        assert_eq!(detail.entity.id, mid);
        // Chain is root-first, this entity last.
        let chain_ids: Vec<_> = detail.chain.iter().map(|v| v.id).collect();
        assert_eq!(chain_ids, vec![root, mid]);
        // Only direct children.
        let child_ids: Vec<_> = detail.children.iter().map(|c| c.id).collect();
        assert_eq!(child_ids, vec![leaf]);
        // Subtree stats cover mid + leaf, not the root's own job.
        assert_eq!(detail.stats.by_state[&dto::JobPhase::Queued], 1);
        assert_eq!(detail.stats.by_state[&dto::JobPhase::Running], 1);
        // Oldest queued job submitted at 0, read at 2 s → age 2 s.
        assert_eq!(detail.stats.oldest_queued_age_seconds, Some(2));
        // The one running attempt's fixture rate (100 µCU/s).
        assert_eq!(detail.stats.burn_rate_ucu_per_second, 100);
        // Unbacked stats: null / empty, never fabricated.
        assert_eq!(detail.stats.charged_ucu_24h, None);
        assert!(detail.stats.usage_history.is_empty());
        // Every phase present at zero-or-more, none missing.
        assert_eq!(detail.stats.by_state.len(), dto::JobPhase::ALL.len());
    }

    #[test]
    fn get_quota_entity_chain_and_counts_are_depth_capped() {
        // A chain longer than the depth cap is walked at most
        // QUOTA_TREE_DEPTH_CAP hops, exactly as apply and the counts do.
        let mut state = StateMachine::default();
        let depth = QUOTA_TREE_DEPTH_CAP + 5;
        for i in 0..depth {
            let id = quota_id(i as u16 + 1);
            let parent = (i > 0).then(|| quota_id(i as u16));
            state
                .quota_entities
                .insert(id, entity(parent, "e", 1_000_000, 0, ts(0), ts(0)));
        }
        let leaf = quota_id(depth as u16);
        let detail = get_quota_entity(&state, &leaf, ts(0)).expect("leaf exists");
        // The chain is capped at the depth cap, not the full ancestry.
        assert_eq!(detail.chain.len(), QUOTA_TREE_DEPTH_CAP as usize);
    }
}
