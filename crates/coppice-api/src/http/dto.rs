//! Handwritten JSON DTOs for the `/api/v1` surface — read models and
//! write bodies alike.
//!
//! The JSON contract is owned by these types, not by protobuf: they are
//! versioned with the route prefix (`/api/v1` ⇔ this module), serialized
//! with plain serde, and mirror `web/src/api/types.ts` by name and
//! semantics (the TS side spells keys in camelCase; the web client maps
//! casing at its wire boundary). Protobuf remains the canonical format
//! for internal RPC, storage, and replication — it never leaks its wire
//! idioms (wrapped ids, stringified u64, `SCREAMING_CASE` enum names,
//! omitted empties) into these bodies. Each endpoint adds its DTOs here
//! in the change that implements it (ADR 0031, "Wire format").
//!
//! Conventions, fixed for the v1 surface:
//! - `snake_case` keys (`"cpu_millis"`) and enum values (`"unknown"`,
//!   `"memory_limit_exceeded"`);
//! - ids as their typed string form (`"node-<uuid>"`, ADR 0024);
//! - **instants as ISO 8601 / RFC 3339 strings**
//!   (`"2026-07-16T09:30:00.000000Z"`, always UTC, µs precision) — a bare
//!   integer carries neither its epoch nor its unit, and the mistake it
//!   invites (reading µs as ms) is silent and off by a thousand;
//! - **durations as whole seconds**, in a `_seconds`-suffixed key
//!   (`"max_runtime_seconds"`). Named units, but a number: a duration has no
//!   epoch or timezone to lose, which is what motivates strings for instants,
//!   and every client can do arithmetic on it without a parser;
//! - other integers as JSON numbers (costs µCU, cpu millicores);
//! - absent optionals as explicit `null`, empty lists as `[]`.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};

use coppice_core::attempt;
use coppice_core::bytes::ByteSize;
use coppice_core::entity_ref::QuotaEntityRef;
use coppice_core::env::JobEnv;
use coppice_core::id::{AllocationId, AttemptId, ClusterId, JobId, NodeId, QuotaEntityId};
use coppice_core::metadata::{self, JobMetadata};
use coppice_core::quota::{PriorityClass, TrueUp};
use coppice_core::time::Timestamp;

/// `GET /healthz` (ADR 0041) — the whole body. Outside `/api/v1` and its
/// versioning; carries no readiness, phase, or cluster information on
/// purpose (`/readyz` is where a verdict lives). Serialize-only: nothing
/// ever parses this body back into Rust.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct HealthzResponse {
    /// Always `"ok"`: the process answered.
    pub status: &'static str,
}

/// Resource quantities (mirrors `coppice_core::resource::Resources`).
///
/// `deny_unknown_fields` because this nests inside write requests: a typo
/// (`"cpu_milis"`) must be `INVALID_ARGUMENT`, not a silent zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    pub cpu_millis: u64,
    pub memory_bytes: u64,
    pub disk_bytes: u64,
}

impl From<&coppice_core::resource::Resources> for Resources {
    fn from(r: &coppice_core::resource::Resources) -> Self {
        Resources {
            cpu_millis: r.cpu_millis,
            memory_bytes: r.memory.as_u64(),
            disk_bytes: r.disk.as_u64(),
        }
    }
}

/// Liveness, derived at read time from the leader's heartbeat marks for
/// the term it currently leads (ADR 0009) — the same marks, on the same
/// monotonic clock, its health monitor declares losses from. Heard from
/// within the liveness deadline is `healthy`; tracked but silent for the
/// deadline or longer is `lost`. `Unknown` is the honest "no marks to judge
/// by": a follower or stepped-down replica serving the read (the marks are
/// leader-local, like `used`), a leader no agent has reported to yet, or a
/// node inside the grace window a new leader granted it — never a
/// fabricated `healthy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeHealth {
    Unknown,
    Healthy,
    Lost,
}

/// `coppice_core::attempt::AttemptState`, flattened for display (the
/// `Terminal` outcome payload travels separately as [`AttemptView::outcome`]).
///
/// `Preempting` is derived for display (ADR 0044 §3): a `Running` attempt with
/// a termination record. Replicated state has no such phase, so it never
/// appears on a timeline event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptState {
    Accruing,
    Ready,
    Dispatching,
    Running,
    Preempting,
    Finalizing,
    Terminal,
}

impl From<&attempt::AttemptState> for AttemptState {
    fn from(s: &attempt::AttemptState) -> Self {
        match s {
            attempt::AttemptState::Accruing => AttemptState::Accruing,
            attempt::AttemptState::Ready => AttemptState::Ready,
            attempt::AttemptState::Dispatching => AttemptState::Dispatching,
            attempt::AttemptState::Running => AttemptState::Running,
            attempt::AttemptState::Finalizing => AttemptState::Finalizing,
            attempt::AttemptState::Terminal(_) => AttemptState::Terminal,
        }
    }
}

/// Why an attempt reached `Terminal` (mirrors
/// `coppice_core::attempt::AttemptOutcome`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptOutcomeKind {
    Exited,
    MemoryLimitExceeded,
    RuntimeLimitExceeded,
    DiskLimitExceeded,
    Aborted,
    Revoked,
    PullFailed,
    StartFailed,
    NodeLost,
    AgentError,
    Preempted,
}

/// Mirrors `coppice_core::attempt::PreemptReason`; the job it made room for
/// travels beside it as `for_job`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PreemptReason {
    Priority,
    Relocation,
    Drain,
    Interruption,
}

impl From<&attempt::PreemptReason> for PreemptReason {
    fn from(r: &attempt::PreemptReason) -> Self {
        match r {
            attempt::PreemptReason::Priority { .. } => PreemptReason::Priority,
            attempt::PreemptReason::Relocation { .. } => PreemptReason::Relocation,
            attempt::PreemptReason::Drain => PreemptReason::Drain,
            attempt::PreemptReason::Interruption => PreemptReason::Interruption,
        }
    }
}

/// Who "owns" an outcome (drives retry policy).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutcomeClass {
    Success,
    UserError,
    UserRequest,
    Platform,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptOutcome {
    pub kind: AttemptOutcomeKind,
    /// Present when `kind` is `Exited`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub exit_code: Option<i32>,
    pub class: OutcomeClass,
    /// Present when `kind` is `Preempted`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub reason: Option<PreemptReason>,
    /// The job a `priority` or `relocation` preemption made room for.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub for_job: Option<JobId>,
}

impl From<&attempt::AttemptOutcome> for AttemptOutcome {
    fn from(o: &attempt::AttemptOutcome) -> Self {
        use attempt::AttemptOutcome as O;
        let (reason, for_job) = match o {
            O::Preempted { reason } => (Some(reason.into()), reason.for_job()),
            _ => (None, None),
        };
        let (kind, exit_code) = match o {
            O::Exited { code } => (AttemptOutcomeKind::Exited, Some(*code)),
            O::MemoryLimitExceeded => (AttemptOutcomeKind::MemoryLimitExceeded, None),
            O::RuntimeLimitExceeded => (AttemptOutcomeKind::RuntimeLimitExceeded, None),
            O::DiskLimitExceeded => (AttemptOutcomeKind::DiskLimitExceeded, None),
            O::Aborted => (AttemptOutcomeKind::Aborted, None),
            O::Revoked => (AttemptOutcomeKind::Revoked, None),
            O::PullFailed { .. } => (AttemptOutcomeKind::PullFailed, None),
            O::StartFailed { .. } => (AttemptOutcomeKind::StartFailed, None),
            O::NodeLost => (AttemptOutcomeKind::NodeLost, None),
            O::AgentError => (AttemptOutcomeKind::AgentError, None),
            O::Preempted { .. } => (AttemptOutcomeKind::Preempted, None),
        };
        let class = match o.class() {
            attempt::OutcomeClass::Success => OutcomeClass::Success,
            attempt::OutcomeClass::UserError => OutcomeClass::UserError,
            attempt::OutcomeClass::UserRequest => OutcomeClass::UserRequest,
            attempt::OutcomeClass::Platform => OutcomeClass::Platform,
        };
        AttemptOutcome {
            kind,
            exit_code,
            class,
            reason,
            for_job,
        }
    }
}

/// `coppice_core::allocation::AllocationState` as its display union.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AllocationState {
    Accruing,
    Funded,
    Active,
    Released,
}

impl From<coppice_core::allocation::AllocationState> for AllocationState {
    fn from(s: coppice_core::allocation::AllocationState) -> Self {
        use coppice_core::allocation::AllocationState as S;
        match s {
            S::Accruing => AllocationState::Accruing,
            S::Funded => AllocationState::Funded,
            S::Active => AllocationState::Active,
            S::Released => AllocationState::Released,
        }
    }
}

/// Read-model projection of an attempt with its charge metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttemptView {
    pub id: AttemptId,
    pub job: JobId,
    pub node: NodeId,
    pub allocation: AllocationId,
    pub state: AttemptState,
    /// Present iff `state` is `Terminal`.
    pub outcome: Option<AttemptOutcome>,
    pub started_at: Option<Timestamp>,
    pub ended_at: Option<Timestamp>,
    /// µCU per second while running (cost weights × requested resources).
    pub rate_ucu_per_second: u64,
    /// Gross µCU charged for this attempt: the placement charge plus any
    /// renewals (ADR 0046), before the true-up. Unchanged when it ends.
    pub charged_ucu: u64,
    /// What the charge settled to: `charged_ucu` less the refund, or plus the
    /// surcharge. `null` until the attempt ends, and `null` on an ended
    /// attempt whose settlement was not retained (it finished before the
    /// field existed). A terminal job's attempts sum to
    /// `CostReport::actual_ucu`.
    pub settled_ucu: Option<u64>,
    /// The adjustment between `charged_ucu` and `settled_ucu`; `null` whenever
    /// `settled_ucu` is, and when nothing was adjusted.
    pub true_up: Option<TrueUpView>,
    /// The attempt's effective preemptibility, recorded at placement
    /// (ADR 0044 §1): the job's `preemptible` and every ancestor entity's
    /// switch, as they stood then. When `true` the charge carries the
    /// preemptibility discount.
    pub preemptible: bool,
    /// The termination record (ADR 0044 §3): `null` unless the platform has
    /// asked this attempt to stop; kept after the attempt ends.
    pub preemption: Option<AttemptPreemption>,
}

/// An attempt's termination record (mirrors
/// `coppice_core::attempt::Preemption`, with `Acknowledged` flattened in).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptPreemption {
    pub reason: PreemptReason,
    /// The job a `priority` or `relocation` preemption made room for.
    pub for_job: Option<JobId>,
    /// When the coordinator committed to, or first learned of, the
    /// termination.
    pub requested_at: Timestamp,
    /// When the notice was delivered; `null` until then, as are `deadline` and
    /// `notice_shortfall_seconds`.
    pub notified_at: Option<Timestamp>,
    /// The attempt's stop time as the coordinator plans against it. Only ever
    /// moves earlier.
    pub deadline: Option<Timestamp>,
    /// Declared notice minus notice actually given, in whole seconds
    /// (rounded up, so any lost notice shows); zero when none was lost.
    pub notice_shortfall_seconds: Option<i64>,
}

impl From<&attempt::Preemption> for AttemptPreemption {
    fn from(p: &attempt::Preemption) -> Self {
        let ack = p.acknowledged.as_ref();
        AttemptPreemption {
            reason: (&p.reason).into(),
            for_job: p.reason.for_job(),
            requested_at: p.requested_at,
            notified_at: ack.map(|a| a.notified_at),
            deadline: ack.map(|a| a.deadline),
            notice_shortfall_seconds: ack.map(|a| {
                let us = a.notice_shortfall.as_micros().max(0);
                (us + 999_999) / 1_000_000
            }),
        }
    }
}

/// Read-model projection of an allocation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AllocationView {
    pub id: AllocationId,
    pub job: JobId,
    pub attempt: AttemptId,
    pub node: NodeId,
    pub requested: Resources,
    pub funded: Resources,
    pub state: AllocationState,
    /// Commit order — drives funding priority within a node.
    pub seq: u64,
}

/// Per-dimension funding progress, 0..1.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FundedFraction {
    pub cpu: f64,
    pub memory: f64,
    pub disk: f64,
}

/// An accruing allocation with funding progress.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccrualView {
    pub allocation: AllocationView,
    pub funded_fraction: FundedFraction,
    /// Earliest guaranteed full-funding time; `null` means unbounded.
    pub projected_start: Option<Timestamp>,
}

/// Summary of a compute node's current state for the list view.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeSummary {
    pub id: NodeId,
    pub capacity: Resources,
    /// Sum of funded resources across non-Released allocations.
    pub allocated: Resources,
    /// Measured job-attributable consumption, as the node last reported it
    /// (ADR 0039). `null` means the node is not reporting usage — a
    /// follower serving the read, an executor with no sampler, or a node
    /// whose last sample aged out. Never a zero standing in for absence.
    pub used: Option<Resources>,
    pub labels: BTreeMap<String, String>,
    /// The operator's drain (`SetNodeDrain` / `DeclareNodeLost`, ADR 0044
    /// §5): `null` while the node is open. Survives agent restarts. A
    /// draining node admits only bounded backfill.
    pub drain: Option<NodeDrain>,
    /// The agent's own announcement that it is shutting down (its
    /// heartbeat), cleared on re-registration. Distinct from the operator's
    /// `drain`: an operator did not necessarily ask for this. An announced
    /// node admits nothing.
    pub agent_draining: bool,
    /// The node takes only effectively preemptible work (ADR 0044 §4) —
    /// spot capacity, from the agent's `[preemption] preemptible_only`.
    pub preemptible_only: bool,
    /// The provider's interruption deadline (ADR 0044 §5), by the agent's wall
    /// clock: display only, never a scheduling input.
    pub interruption_deadline: Option<Timestamp>,
    pub health: NodeHealth,
    /// Bumps on (re)registration or loss; fences stale agent commands.
    pub epoch: u64,
    /// Wall-clock stamp of the last report of any shape heard from this
    /// node's agent. Leader-local, like `used`: `null` on a follower, and on
    /// a leader that has not heard from the node in the term it leads —
    /// never a fabricated stamp. No staleness cutoff: the stamp stays as it
    /// ages. Display only — [`NodeHealth`] is derived from the coordinator's
    /// monotonic clock, so a wall-clock step never moves it.
    pub last_heartbeat: Option<Timestamp>,
    /// Attempts currently `Running` on this node.
    pub running_count: u32,
    /// Allocations currently `Accruing` on this node.
    pub accruing_count: u32,
}

/// An operator's drain of one node (ADR 0044 §5), as the node views show it,
/// with its derived status computed from the snapshot at read time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeDrain {
    /// When the drain was first requested; a repeated drain keeps it.
    pub requested_at: Timestamp,
    /// A deadline drain's deadline `D`; `null` for a regular drain.
    pub deadline: Option<Timestamp>,
    /// A deadline drain's `T_notice` (`T_stop - preemption_notice_cap`): when
    /// notices go out, and its backfill cutoff. `null` for a regular drain.
    pub notice_at: Option<Timestamp>,
    /// The node's horizon: the latest enforced completion bound among its
    /// live commitments, by which it will be empty and up to which it still
    /// admits bounded backfill. `null` either when the drain is `complete`
    /// or when some commitment (running work with no `max_runtime`, work not
    /// yet started, an accrual) is unbounded — then nothing bounds when the
    /// node empties, and no backfill is admitted.
    pub horizon: Option<Timestamp>,
    /// When the node will be empty. A regular drain: its `horizon`. A deadline
    /// drain: `max(D, ack.deadline + abort_grace + drain_cleanup_margin)` over
    /// live attempts holding an acknowledged preemption, so later than `D`
    /// only while a notice issued under an earlier, later deadline is still
    /// outstanding. `null` when `complete` (either kind), and for a regular
    /// drain whose horizon is unbounded.
    pub empty_by: Option<Timestamp>,
    /// The largest acknowledged notice shortfall among the node's live
    /// attempts, in whole seconds (rounded up); `null` when none of them has
    /// an acknowledged preemption.
    pub max_notice_shortfall_seconds: Option<u64>,
    /// The node holds no live allocation: the drain is done. Admission stays
    /// closed until the operator undrains.
    pub complete: bool,
}

/// `GET /api/v1/nodes` — an envelope, never a bare array, so fields can
/// be added later.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListNodesResponse {
    pub nodes: Vec<NodeSummary>,
}

/// `GET /api/v1/nodes/{node}` (mirrors `NodeDetail` in `types.ts`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetNodeResponse {
    pub summary: NodeSummary,
    /// What the node's machine is, as its agent reported at registration.
    /// Detail-only: [`NodeSummary`] stays lean because the list view renders
    /// dozens of them. `null` when the agent reported no facts.
    pub host: Option<HostFacts>,
    /// What capacity detection read on that host *before* the agent's
    /// `[capacity]` overrides. Differs from `summary.capacity` exactly when an
    /// operator overrode a dimension or the system reservation withheld room;
    /// `null` when the agent detected nothing.
    pub detected_capacity: Option<Resources>,
    /// Attempts currently dispatching/running/finalizing on this node.
    pub active_attempts: Vec<AttemptView>,
    /// Accruing allocations queued against this node, in funding order.
    pub accrual_queue: Vec<AccrualView>,
}

/// Static description of a node's machine (mirrors `HostFacts` in `types.ts`).
///
/// Every field is best-effort: an empty string or a zero count is "the agent
/// could not read this", never a claim about the hardware. Nothing here is
/// authoritative — `NodeSummary.capacity` is what the node advertises, and
/// these facts only explain where that number came from.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostFacts {
    /// Operating system family, e.g. `linux`, `macos`.
    pub os: String,
    /// Human-readable OS release. Linux values preserve their useful
    /// `PRETTY_NAME`; known non-Linux families receive a label in responses.
    pub os_version: String,
    /// Human-readable kernel release, including a family label in responses.
    pub kernel_version: String,
    /// CPU architecture, e.g. `x86_64`, `aarch64`.
    pub arch: String,
    /// Marketing name of the CPU.
    pub cpu_model: String,
    /// Physical cores, ignoring SMT siblings. Zero = not determined.
    pub physical_cores: u32,
    /// Hardware threads the OS schedules on. Zero = not determined.
    pub logical_cores: u32,
    /// Total installed RAM in bytes. Zero = not determined.
    pub total_memory_bytes: u64,
    /// Total size of the filesystem holding the agent's data directory, in
    /// bytes. Zero = not determined.
    pub total_disk_bytes: u64,
    /// The version of the agent binary running on the node.
    pub agent_version: String,
}

impl From<&coppice_core::node::HostFacts> for HostFacts {
    fn from(f: &coppice_core::node::HostFacts) -> Self {
        // Normalize at the API boundary so older registrations are
        // self-describing without rewriting the replicated record.
        let (os_version, kernel_version) = f.normalized_versions();
        HostFacts {
            os: f.os.clone(),
            os_version,
            kernel_version,
            arch: f.arch.clone(),
            cpu_model: f.cpu_model.clone(),
            physical_cores: f.physical_cores,
            logical_cores: f.logical_cores,
            total_memory_bytes: f.total_memory_bytes,
            total_disk_bytes: f.total_disk_bytes,
            agent_version: f.agent_version.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// Cluster overview
// ---------------------------------------------------------------------------

/// A job's flat display **phase**: the read-time join of its `JobState` with
/// the state of the attempt it carries (ADR 0030). Never replicated — the
/// state machine stores `Attempting(attempt)` and the attempt's own state,
/// and every UI surface that shows a single job status renders this join.
///
/// The lifecycle vocabulary, in order:
///
/// - `Queued` — waiting, unpinned; no attempt exists yet.
/// - `Accruing` — the current attempt holds a partially funded allocation;
///   it has a node but has not started. A **subset of queue depth**: these
///   jobs still wait for capacity, which is why [`QueueStats::depth`] counts
///   `Queued + Accruing` and [`QueueStats::accruing`] equals
///   `by_state[JobPhase::Accruing]` (kept as a separate field so depth's
///   composition is self-describing).
/// - `Preparing` — the current attempt is `Ready` or `Dispatching`: placed
///   and fully funded, awaiting the agent's start report. Distinct from
///   `Accruing` so "where is my job" never folds two different waits into
///   one label.
/// - `Running` — the current attempt is observed running.
/// - `Finalizing` — the attempt is `Finalizing` or already `Terminal` (the
///   resolution completes in the same apply, so this shows a beat longer).
/// - `Submitted`/`Accepted` — pre-admission, and `Succeeded`/`Failed`/
///   `Aborted` — terminal, all as named.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobPhase {
    Submitted,
    Accepted,
    Queued,
    Accruing,
    Preparing,
    Running,
    Finalizing,
    Succeeded,
    Failed,
    Aborted,
}

impl JobPhase {
    /// Every phase, in lifecycle order. [`QueueStats::by_state`] reports a
    /// count for each one, so a caller never has to tell "zero" from
    /// "absent"; `Ord` follows this order, so the map iterates in it.
    pub const ALL: [JobPhase; 10] = [
        JobPhase::Submitted,
        JobPhase::Accepted,
        JobPhase::Queued,
        JobPhase::Accruing,
        JobPhase::Preparing,
        JobPhase::Running,
        JobPhase::Finalizing,
        JobPhase::Succeeded,
        JobPhase::Failed,
        JobPhase::Aborted,
    ];
}

/// One point in the queue's recent history (for sparklines), oldest first:
/// one closed derived-stats bucket (ADR 0032, tier 3).
///
/// A missing instant is a missing *sample* — buckets that predate the
/// process or an event-stream gap are absent from the list (their `t`
/// simply never appears), never rendered as zeros.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct QueueSample {
    pub t: Timestamp,
    /// The depth sampled when the bucket closed, on the same
    /// `Queued` + accruing predicate as [`QueueStats::depth`] — the two are
    /// derived from one shared helper so the series and the headline can
    /// never disagree.
    pub depth: u32,
    pub drained_per_minute: f64,
    pub arrived_per_minute: f64,
}

/// Queue depth and composition. Point-in-time fields project from
/// replicated state; the rates and `history` are **derived** fields
/// (ADR 0032's per-field re-class of ADR 0031): served from this replica's
/// in-memory bucket window, coverage-annotated, replica-local.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueStats {
    /// Jobs waiting for capacity: those in `Queued` plus those whose current
    /// attempt is still `Accruing`. An accruing job has a node and a partial
    /// allocation but has not started, so counting only `Queued` would report
    /// a drained queue while work is still waiting — hence
    /// `by_state[JobPhase::Queued] + accruing`, not
    /// `by_state[JobPhase::Queued]`.
    pub depth: u32,
    /// The accruing part of [`depth`](Self::depth): jobs whose current attempt
    /// is `Accruing`. Exactly `by_state[JobPhase::Accruing]` — a separate
    /// field so the depth figure's composition is self-describing without a
    /// client having to know the phase breakdown.
    pub accruing: u32,
    /// Jobs leaving / entering the queue per minute over the recent window
    /// (the newest derived buckets).
    ///
    /// `null` when the window has no coverage — a freshly (re)started
    /// replica, or one that just lost the event stream — which is a gap,
    /// not the claim `0.0` would make ("nothing is draining").
    ///
    /// Known wart: these rates are still defined on `Queued` *transitions*
    /// only, while `depth` now spans `Queued` + accruing. A job opening an
    /// accrual therefore counts as a drain without lowering `depth`, so the
    /// rates and the depth series answer slightly different questions.
    pub drain_rate_per_minute: Option<f64>,
    pub arrival_rate_per_minute: Option<f64>,
    /// Age of the longest-waiting `Queued` job, measured at read time
    /// against the wall clock; `null` when nothing is queued.
    pub oldest_queued_age_seconds: Option<i64>,
    /// Job counts by displayed phase — every [`JobPhase`], zeros included.
    pub by_state: BTreeMap<JobPhase, u32>,
    /// Recent queue history, oldest first — the retained derived buckets.
    /// Empty exactly when the rates above are `null`.
    pub history: Vec<QueueSample>,
}

/// Node counts behind the cluster's capacity totals.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeCounts {
    pub total: u32,
    /// Open to any placement: neither drained by an operator nor announced
    /// draining by its agent, and not lost.
    pub open: u32,
    /// Nodes reported [`NodeHealth::Lost`]. Leader-local like the health it
    /// counts: a follower — with no heartbeat marks to judge by — reports 0,
    /// never a fabricated count.
    pub lost: u32,
}

/// Cluster-wide capacity, summed over the nodes in [`NodeCounts`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterCapacity {
    pub nodes: NodeCounts,
    /// Registered capacity, excluding lost nodes.
    pub capacity: Resources,
    /// Sum of funded resources across non-Released allocations.
    pub allocated: Resources,
    /// Sum of the [`NodeSummary::used`] readings that exist, `null` when no
    /// node is reporting at all (ADR 0039). A partial sum is still reported —
    /// `reporting_nodes` / `total_nodes` are what say how much of the cluster
    /// it actually covers, and a client that renders `used` without them is
    /// presenting a partial sum as a total.
    pub used: Option<Resources>,
    /// Nodes contributing a reading to `used` right now.
    pub reporting_nodes: u32,
    /// Nodes in the replicated state — the denominator `reporting_nodes` is
    /// partial against. Equal to `nodes.total`, repeated here so the coverage
    /// pair reads the same way as a `history[]` sample's.
    pub total_nodes: u32,
    /// The rolling capacity/allocated/used history, oldest first — the
    /// leader's in-memory usage window (ADR 0039). Empty on a follower and
    /// until the first bucket closes; missing coverage is a missing sample,
    /// never a zero.
    pub history: Vec<CapacitySample>,
}

/// One closed bucket of the cluster's capacity history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacitySample {
    /// Bucket start.
    pub t: Timestamp,
    pub capacity: Resources,
    pub allocated: Resources,
    /// Summed measured consumption over `reporting_nodes`; `null` when none
    /// of them reported in this bucket.
    pub used: Option<Resources>,
    /// Nodes that contributed a `used` reading to this bucket.
    pub reporting_nodes: u32,
    /// Nodes registered at bucket close — `reporting_nodes` out of this many
    /// is the honesty annotation on `used`.
    pub total_nodes: u32,
}

/// `GET /api/v1/nodes/{node}/utilization` — one node's rolling
/// allocated-vs-used history against its capacity (ADR 0039).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetNodeUtilizationResponse {
    /// The node's registered capacity now (not per-sample: capacity only
    /// changes on re-registration).
    pub capacity: Resources,
    /// Closed buckets, oldest first. Empty on a follower and until the first
    /// bucket closes.
    pub samples: Vec<UtilizationSample>,
}

/// One closed bucket of a node's utilization history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UtilizationSample {
    /// Bucket start.
    pub t: Timestamp,
    /// Funded resources across non-Released allocations at bucket close.
    pub allocated: Resources,
    /// Measured job-attributable consumption; `null` when the node reported
    /// nothing fresh in this bucket (a gap in the chart, never a zero).
    pub used: Option<Resources>,
}

/// A job's lifecycle state as event payloads render it — the raw
/// `coppice_core::job::JobState` union with `Attempting`'s attempt id
/// flattened away (the id travels on attempt-scoped events, not on a job
/// transition's `from`/`to`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStateKind {
    Submitted,
    Accepted,
    Queued,
    Attempting,
    Succeeded,
    Failed,
    Aborted,
}

impl From<coppice_core::job::JobState> for JobStateKind {
    fn from(s: coppice_core::job::JobState) -> Self {
        use coppice_core::job::JobState as S;
        match s {
            S::Submitted => JobStateKind::Submitted,
            S::Accepted => JobStateKind::Accepted,
            S::Queued => JobStateKind::Queued,
            S::Attempting(_) => JobStateKind::Attempting,
            S::Succeeded => JobStateKind::Succeeded,
            S::Failed => JobStateKind::Failed,
            S::Aborted => JobStateKind::Aborted,
        }
    }
}

/// ADR 0032's one timeline-event wire shape, shared by `GetJobTimeline`
/// and the ADR 0008 subscription payload — no endpoint invents its own.
///
/// `(index, ordinal)` is the event's identity: the ordering and
/// deduplication key everywhere. `at` is the advisory proposer stamp —
/// it may run backwards across proposers as the index advances, and no
/// consumer may reorder or "correct" by it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimelineEvent {
    /// The producing command's Raft log index.
    pub index: u64,
    /// The event's position within that command's full batch, assigned
    /// before any filtering — a scoped stream may show gaps, never renumber.
    pub ordinal: u32,
    /// When the proposer asserted this fact (ADR 0032's flattened
    /// semantics: sub-items inherit their command's stamp).
    pub at: Timestamp,
    #[serde(flatten)]
    pub body: TimelineEventBody,
}

/// The event payload: kind plus the scope keys stamped during apply
/// (mirrors `coppice_state::Event` arm for arm).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TimelineEventBody {
    JobSubmitted {
        job: JobId,
    },
    JobStateChanged {
        job: JobId,
        from: JobStateKind,
        to: JobStateKind,
    },
    AttemptStateChanged {
        attempt: AttemptId,
        job: JobId,
        node: NodeId,
        state: AttemptState,
    },
    AllocationFunded {
        allocation: AllocationId,
        job: JobId,
        node: NodeId,
    },
    StopRequested {
        node: NodeId,
        allocation: AllocationId,
        job: JobId,
    },
    /// The scheduler chose a running attempt as a victim (ADR 0044 §4): its
    /// termination record exists, unacknowledged until the agent reports
    /// the notice. `reason` and `for_job` are fixed at this moment, so they
    /// ride the event; the notice deadline is re-read from the attempt.
    PreemptRequested {
        attempt: AttemptId,
        allocation: AllocationId,
        job: JobId,
        node: NodeId,
        reason: PreemptReason,
        /// The job the victim makes room for.
        #[serde(skip_serializing_if = "Option::is_none", default)]
        for_job: Option<JobId>,
    },
    /// A running attempt's termination record was created or its deadline
    /// moved earlier (ADR 0044 §3); re-read the attempt for the record.
    AttemptNotified {
        attempt: AttemptId,
        job: JobId,
        node: NodeId,
    },
    NodeEpochBumped {
        node: NodeId,
        epoch: u64,
    },
    JobEvicted {
        job: JobId,
    },
    JobMetadataUpdated {
        job: JobId,
    },
    QuotaEntityConfigured {
        entity: QuotaEntityId,
    },
    PolicyUpdated,
    AuthorizationUpdated,
    ClusterVersionBumped {
        to: u32,
    },
}

impl From<&coppice_state::Event> for TimelineEventBody {
    fn from(e: &coppice_state::Event) -> Self {
        use coppice_state::Event as E;
        match e {
            E::JobSubmitted { job } => TimelineEventBody::JobSubmitted { job: *job },
            E::JobStateChanged { job, from, to } => TimelineEventBody::JobStateChanged {
                job: *job,
                from: (*from).into(),
                to: (*to).into(),
            },
            E::AttemptStateChanged {
                attempt,
                job,
                node,
                state,
            } => TimelineEventBody::AttemptStateChanged {
                attempt: *attempt,
                job: *job,
                node: *node,
                state: state.into(),
            },
            E::AllocationFunded {
                allocation,
                job,
                node,
            } => TimelineEventBody::AllocationFunded {
                allocation: *allocation,
                job: *job,
                node: *node,
            },
            E::StopRequested {
                node,
                allocation,
                job,
            } => TimelineEventBody::StopRequested {
                node: *node,
                allocation: *allocation,
                job: *job,
            },
            E::PreemptRequested {
                attempt,
                allocation,
                job,
                node,
                reason,
                notice: _,
            } => TimelineEventBody::PreemptRequested {
                attempt: *attempt,
                allocation: *allocation,
                job: *job,
                node: *node,
                reason: reason.into(),
                for_job: reason.for_job(),
            },
            E::AttemptNotified { attempt, job, node } => TimelineEventBody::AttemptNotified {
                attempt: *attempt,
                job: *job,
                node: *node,
            },
            E::NodeEpochBumped { node, epoch } => TimelineEventBody::NodeEpochBumped {
                node: *node,
                epoch: *epoch,
            },
            // The apply-stamped before-keys (ADR 0043) both variants carry
            // stay off the wire: the payload is thin by ADR 0032's one
            // timeline shape, and a client re-queries state for anything the
            // keys would have told it.
            E::JobEvicted { job, scope: _ } => TimelineEventBody::JobEvicted { job: *job },
            E::JobMetadataUpdated { job, previous: _ } => {
                TimelineEventBody::JobMetadataUpdated { job: *job }
            }
            E::QuotaEntityConfigured { entity } => {
                TimelineEventBody::QuotaEntityConfigured { entity: *entity }
            }
            E::PolicyUpdated => TimelineEventBody::PolicyUpdated,
            E::AuthorizationUpdated => TimelineEventBody::AuthorizationUpdated,
            E::ClusterVersionBumped { to } => TimelineEventBody::ClusterVersionBumped { to: *to },
        }
    }
}

/// The `event: batch` frame of `GET /api/v1/events` (ADR 0043): everything
/// one applied command produced that the subscription's filter admitted.
///
/// One frame per Raft index, **never split** — a command's events are one
/// unit on this stream (ADR 0008), and the frame's SSE event id is `index`,
/// which is exactly what a client hands back as `Last-Event-ID` to resume.
/// The events are the same ADR 0032 wire shape `GetJobTimeline` serves: thin,
/// identified by `(index, ordinal)`, with no job snapshot attached. A client
/// that needs the job's current state re-reads it with `?min_index=<index>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventBatchFrame {
    pub index: u64,
    /// The producing command's advisory proposer stamp (ADR 0032). It may run
    /// backwards as `index` advances; never reorder by it.
    pub at: Timestamp,
    /// Ascending by `ordinal`, with gaps wherever the filter excluded an
    /// event — ordinals are batch positions, never renumbered per
    /// subscription.
    pub events: Vec<TimelineEvent>,
}

/// The `event: progress` frame (ADR 0043): a bookmark saying everything
/// matching this subscription at or below `index` has been sent.
///
/// Sent when the subscription opens (or its catch-up completes) and then
/// periodically, which is also what keeps an idle connection alive. Carries
/// the same SSE event id as a batch would, so a client can reconnect from a
/// bookmark on a stream where nothing it cares about has happened — the whole
/// reason it exists, since without one such a client would resume from an
/// ever-staler cursor and re-read history it has already seen.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventProgressFrame {
    pub index: u64,
}

/// The `event: gap` frame (ADR 0043): delivery was discontinuous.
///
/// Deliberately carries **no** SSE event id. A gap is not a position anything
/// can resume from — that is what makes it a gap — so letting it set
/// `Last-Event-ID` would hand a reconnecting client a cursor whose coverage
/// claim is false. The client must instead re-query state with the same
/// filter (`ListJobs`, which is why the subscription filter is restricted to
/// leaves that query also accepts), take the `Coppice-Applied-Index` of that
/// read, and resubscribe from it. The stream stays open and continues live
/// meanwhile.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventGapFrame {
    /// The oldest index this replica could still have served — everything
    /// below it is gone from the reconnection ring (ADR 0008).
    pub earliest_available: u64,
}

/// `GET /api/v1/jobs/{job}/timeline` — one job's transition timeline
/// (ADR 0032), served from this replica's fanout ring (tier 1) and honestly
/// partial.
///
/// `events` are ascending by `(index, ordinal)` — the same identity and order
/// as every other timeline surface, never re-sorted by the advisory `at`.
/// `floor_index` is the **exclusive** coverage floor: nothing at or below it
/// is claimed, so the timeline is complete-from-submission exactly when it
/// contains the job's `job_submitted` event; an empty window with a high floor
/// is a truncated (aged-out) job, not a nonexistent one. `next_cursor` is the
/// opaque continuation token: non-null means "more may exist, continue from
/// it", null means "you have everything this replica currently holds".
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetJobTimelineResponse {
    pub events: Vec<TimelineEvent>,
    pub floor_index: u64,
    /// Opaque [`TimelineCursor`]; `null` iff the ring scan reached its newest
    /// retained event. A short page with a non-null cursor means "continue",
    /// never "done".
    pub next_cursor: Option<String>,
}

/// The timeline pagination cursor: the literal `v1:<index>:<ordinal>`.
///
/// Opaque by contract (the `v1:` tag lets the format change), so its
/// parse/format lives in exactly one place — mirroring [`JobCursor`]. It
/// encodes the event's `(index, ordinal)` **content coordinate** (the ADR
/// 0034 convention), not a row offset, so a cursor minted against the ring
/// today keeps resolving to the same position after the durable-store fusion
/// (ADR 0032 tier 2) lands beneath it. Not base64: already URL-safe and
/// human-legible.
pub struct TimelineCursor;

impl TimelineCursor {
    const PREFIX: &'static str = "v1:";

    /// The token for an `(index, ordinal)` content coordinate.
    pub fn format((index, ordinal): (u64, u32)) -> String {
        format!("{}{index}:{ordinal}", Self::PREFIX)
    }

    /// Parse a cursor token back to its `(index, ordinal)`; anything that is
    /// not `v1:` + two non-negative integers is a caller error.
    pub fn parse(token: &str) -> Result<(u64, u32), String> {
        let rest = token
            .strip_prefix(Self::PREFIX)
            .ok_or_else(|| format!("cursor must begin with `{}`", Self::PREFIX))?;
        let (index, ordinal) = rest
            .split_once(':')
            .ok_or_else(|| "cursor must be `v1:<index>:<ordinal>`".to_string())?;
        let index = index
            .parse::<u64>()
            .map_err(|e| format!("invalid cursor index: {e}"))?;
        let ordinal = ordinal
            .parse::<u32>()
            .map_err(|e| format!("invalid cursor ordinal: {e}"))?;
        Ok((index, ordinal))
    }
}

/// `GET /api/v1/overview` (mirrors `ClusterOverview` in `types.ts`).
///
/// Consistency is per-field (ADR 0032 amending ADR 0031): `queue.depth`,
/// `by_state`, and `capacity` are bounded reads of replicated state, while
/// the queue rates/history (derived buckets) are derived, replica-local, and
/// coverage-annotated.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetClusterOverviewResponse {
    /// The cluster this replica belongs to (node config, ADR 0020).
    pub cluster_id: ClusterId,
    pub queue: QueueStats,
    pub capacity: ClusterCapacity,
}

// ---------------------------------------------------------------------------
// Job list (GET /api/v1/jobs)
// ---------------------------------------------------------------------------

/// A job's summary row for the list view (mirrors `JobSummary` in
/// `types.ts`), the read-time join of a job with the attempt it carries
/// (ADR 0030).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobSummary {
    pub id: JobId,
    pub state: JobStateKind,
    /// The attempt the job is pursuing — `Some` exactly while `state` is
    /// `attempting` (the id `JobStateKind` flattened away).
    pub attempt: Option<AttemptId>,
    pub image: String,
    pub quota_entity: QuotaEntityId,
    /// The entity's path (ADR 0045), derived at read time — `""` if the
    /// entity is (impossibly) absent from the tree, never a fabricated path.
    pub quota_entity_path: String,
    pub priority: PriorityClass,
    pub submitted_at: Timestamp,
    /// The principal that submitted the job (ADR 0023); `null` for a job
    /// with no actor on its submit command.
    pub submitted_by: Option<String>,
    pub terminal_at: Option<Timestamp>,
    /// Node of the current attempt, when one exists.
    pub node: Option<NodeId>,
    /// State of the attempt `state` points at — lets a row derive its phase
    /// without a second fetch; `null` when there is no live attempt.
    pub attempt_state: Option<AttemptState>,
    /// Min funded/requested fraction across dimensions; only while the
    /// current attempt is `accruing`, `null` otherwise.
    pub funding_fraction: Option<f64>,
    /// What the job's charges come to now: each ended attempt at its settled
    /// cost (`AttemptView::settled_ucu`), a live attempt at its charge so far.
    /// Provisional until the job is terminal, when it equals the detail's
    /// `CostReport::actual_ucu`. `null` when an ended attempt's settlement was
    /// not retained: the cost is then unknown, not the gross.
    pub cost_ucu: Option<u64>,
    /// Outcome of the last attempt; only when the job is terminal.
    pub outcome: Option<AttemptOutcome>,
    /// User-owned annotations (ADR 0042) — always present, `{}` when empty.
    /// Carried on the summary so a list row can be titled by `metadata.name`
    /// without a second fetch per row.
    pub metadata: JobMetadata,
}

/// `GET /api/v1/jobs` — an envelope with the keyset-pagination cursor
/// (ADR 0031 as amended: JSON filter AST, no `total`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListJobsResponse {
    pub jobs: Vec<JobSummary>,
    /// Opaque continuation token ([`JobCursor`]); `null` iff the scan
    /// reached the low end of the map. A short page with a non-null cursor
    /// means "more may exist, continue", never "done".
    pub next_cursor: Option<String>,
}

// ---------------------------------------------------------------------------
// Batched job read (POST /api/v1/jobs/query)
// ---------------------------------------------------------------------------

/// `POST /api/v1/jobs/query` (ADR 0049): read up to
/// [`MAX_JOBS_PER_QUERY`](coppice_core::job::MAX_JOBS_PER_QUERY) jobs by id.
/// A read, carried in a `POST` body only because the ids do not fit in a
/// query string; the read options stay query parameters.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryJobsRequest {
    /// Non-empty and at most `MAX_JOBS_PER_QUERY`. An id named twice is
    /// answered twice.
    pub jobs: Vec<JobId>,
}

/// The answer to a batched read: one entry per requested id, in request
/// order, all from the one view at `applied_index` — up to the replica's
/// response byte budget. The ids past it are listed in `omitted`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryJobsResponse {
    /// The applied index of the view every entry was read from — the same
    /// value as the `Coppice-Applied-Index` header.
    pub applied_index: u64,
    /// Entries for a prefix of the requested ids, in request order. Never
    /// empty for a non-empty request: the first entry is always included.
    pub jobs: Vec<JobQueryEntry>,
    /// The requested ids past the response byte budget, in request order,
    /// with no entry above: not read for space, not missing. Query them
    /// again. Empty when every id was answered.
    #[serde(default)]
    pub omitted: Vec<JobId>,
}

/// One requested id's answer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobQueryEntry {
    /// The requested id, echoed.
    pub job: JobId,
    pub status: JobQueryStatus,
    /// For `found`: the job's row, exactly as `GET /api/v1/jobs` gives it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<JobSummary>,
    /// For `found`: the job's attempts, exactly as `JobDetail` gives them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempts: Option<Vec<AttemptView>>,
}

/// Whether a requested id names a job in the view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobQueryStatus {
    Found,
    /// The view has no such job: never submitted, evicted by retention, or
    /// (below `strong`) not yet applied on this replica.
    NotFound,
}

/// The keyset pagination cursor: the literal `v1:<job-id>`.
///
/// Opaque by contract (the `v1:` version tag lets the format change), so
/// its parse/format lives in exactly one place. Not base64 — the token is
/// already URL-safe and human-legible, and hiding a `job-<uuid>` behind an
/// encoding buys nothing.
pub struct JobCursor;

impl JobCursor {
    const PREFIX: &'static str = "v1:";

    /// The token for a job id.
    pub fn format(id: JobId) -> String {
        format!("{}{id}", Self::PREFIX)
    }

    /// Parse a cursor token back to its job id; anything that is not
    /// `v1:` + a valid [`JobId`] is a caller error.
    pub fn parse(token: &str) -> Result<JobId, String> {
        let rest = token
            .strip_prefix(Self::PREFIX)
            .ok_or_else(|| format!("cursor must begin with `{}`", Self::PREFIX))?;
        rest.parse::<JobId>()
            .map_err(|e| format!("invalid cursor: {e}"))
    }
}

/// Maximum nesting depth of a [`JobFilter`] tree (combinators deep).
pub const MAX_FILTER_DEPTH: usize = 8;
/// Maximum total nodes (combinators + leaves) in a [`JobFilter`] tree.
pub const MAX_FILTER_NODES: usize = 64;

/// The job-list filter AST (mirrors `JobFilter` in `types.ts`).
///
/// Externally tagged: every node is a JSON object with exactly one key, so
/// an unknown key or a two-key object is a deserialization error, surfaced
/// as `INVALID_ARGUMENT`. The remaining shape rules that serde cannot
/// express — non-empty combinator/`in` lists, depth and node caps,
/// at-least-one bound, ordered bounds, the metadata leaf's operand rules —
/// are checked in [`JobFilter::validate`].
///
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobFilter {
    /// AND over a non-empty list.
    All(Vec<JobFilter>),
    /// OR over a non-empty list.
    Any(Vec<JobFilter>),
    Not(Box<JobFilter>),
    Phase(PhaseFilter),
    Entity(EntityFilter),
    /// Current attempt's node; an unknown node matches nothing.
    Node(NodeId),
    Image(ImageFilter),
    Id(IdFilter),
    /// Case-insensitive substring over the job id string OR the image.
    Search(String),
    Submitted(SubmittedFilter),
    /// Exact match on the submitting principal (`Job.submitted_by`,
    /// ADR 0023). A job with no submitter (internal or pre-authz) matches
    /// nothing.
    SubmittedBy(String),
    Requests(RequestsFilter),
    /// The ADR 0042 metadata leaf, which replaces the `label` leaf ADR 0031
    /// reserved and never implemented.
    Metadata(MetadataFilter),
}

/// `{"metadata": {"key": "…"}}` — presence; plus `"equals"` for exact
/// string equality (ADR 0042). Nothing else: a pattern match is a further
/// leaf for a future ADR, not a shape this one carries.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataFilter {
    /// The metadata key, under the same charset and length rules as a stored
    /// key (ADR 0042): a key that could never be stored can never match, and
    /// refusing it names the typo.
    pub key: String,
    /// The exact value to compare against, byte for byte and
    /// case-sensitive. Absent is presence: the job has the key, whatever the
    /// value. `""` is an operand like any other — the empty string is a
    /// legal stored value.
    #[serde(default)]
    pub equals: Option<String>,
}

/// `{"phase": {"in": [...]}}` — matches the derived [`JobPhase`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhaseFilter {
    /// Non-empty (checked in [`JobFilter::validate`]).
    pub r#in: Vec<JobPhase>,
}

/// `{"entity": {"ref": "acme/eng", "scope": "subtree"}}` — `ref` is a
/// [`QuotaEntityRef`], an id or a path (ADR 0045).
///
/// A path is resolved against the read view before the filter runs
/// ([`JobFilter::resolve_entity_refs`]); an unresolvable path is
/// `INVALID_ARGUMENT`, while an unknown *id* matches nothing.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntityFilter {
    #[serde(rename = "ref")]
    pub entity: QuotaEntityRef,
    #[serde(default)]
    pub scope: EntityScope,
}

impl EntityFilter {
    /// The id this leaf matches — `None` only for a path the handler has not
    /// resolved, which matches nothing.
    pub fn id(&self) -> Option<QuotaEntityId> {
        self.entity.as_id()
    }
}

/// Entity match breadth. `Subtree` (the default) matches the entity and all
/// its descendants; `Exact` matches only the entity itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityScope {
    #[default]
    Subtree,
    Exact,
}

/// `{"image": {"contains": "…"}}` or `{"equals": "…"}` — exactly one op
/// (the single-key object enforces it).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ImageFilter {
    Contains(String),
    Equals(String),
}

/// `{"id": {"in": ["job-…", …]}}` — a malformed id fails to deserialize.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdFilter {
    /// Non-empty (checked in [`JobFilter::validate`]).
    pub r#in: Vec<JobId>,
}

/// `{"submitted": {"after": ISO8601, "before": ISO8601}}` — at least one
/// bound; `after` inclusive `≥`, `before` exclusive `<`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmittedFilter {
    #[serde(default)]
    pub after: Option<Timestamp>,
    #[serde(default)]
    pub before: Option<Timestamp>,
}

/// `{"requests": {"resource": …, "min": n, "max": n}}` — at least one
/// bound, both inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestsFilter {
    pub resource: RequestsResource,
    #[serde(default)]
    pub min: Option<u64>,
    #[serde(default)]
    pub max: Option<u64>,
}

/// The requested-resource dimension a [`RequestsFilter`] bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestsResource {
    CpuMillis,
    MemoryBytes,
    DiskBytes,
}

impl JobFilter {
    /// Enforce the shape rules serde cannot: non-empty combinator and `in`
    /// lists, the depth and node caps, and the at-least-one / ordered-bound
    /// rules on `submitted`/`requests`. Every violation names what was
    /// wrong so the handler can return it verbatim as `INVALID_ARGUMENT`.
    pub fn validate(&self) -> Result<(), String> {
        let mut nodes = 0usize;
        self.check(1, &mut nodes)
    }

    /// Rewrite every `entity` leaf's path to the id it names in `state`
    /// (ADR 0045), so the filter runs over ids alone.
    ///
    /// An id is left as it is, known or not — ids are client-minted and may
    /// name something not yet visible, so an unknown one matches nothing. An
    /// unresolvable *path* is an error: a path is a human-typed lookup, and a
    /// typo must not quietly return an empty result.
    pub fn resolve_entity_refs(
        &mut self,
        state: &coppice_state::StateMachine,
    ) -> Result<(), String> {
        match self {
            JobFilter::All(fs) | JobFilter::Any(fs) => {
                for f in fs {
                    f.resolve_entity_refs(state)?;
                }
                Ok(())
            }
            JobFilter::Not(f) => f.resolve_entity_refs(state),
            JobFilter::Entity(e) => {
                if let QuotaEntityRef::Path(path) = &e.entity {
                    let id = state
                        .resolve_quota_entity_path(path)
                        .ok_or_else(|| format!("no quota entity at path \"{path}\""))?;
                    e.entity = QuotaEntityRef::Id(id);
                }
                Ok(())
            }
            JobFilter::Phase(_)
            | JobFilter::Node(_)
            | JobFilter::Image(_)
            | JobFilter::Id(_)
            | JobFilter::Search(_)
            | JobFilter::Submitted(_)
            | JobFilter::SubmittedBy(_)
            | JobFilter::Requests(_)
            | JobFilter::Metadata(_) => Ok(()),
        }
    }

    fn check(&self, depth: usize, nodes: &mut usize) -> Result<(), String> {
        if depth > MAX_FILTER_DEPTH {
            return Err(format!(
                "filter nesting exceeds the maximum depth of {MAX_FILTER_DEPTH}"
            ));
        }
        *nodes += 1;
        if *nodes > MAX_FILTER_NODES {
            return Err(format!(
                "filter exceeds the maximum of {MAX_FILTER_NODES} nodes"
            ));
        }
        match self {
            JobFilter::All(fs) => {
                if fs.is_empty() {
                    return Err("`all` filter list must be non-empty".to_string());
                }
                for f in fs {
                    f.check(depth + 1, nodes)?;
                }
            }
            JobFilter::Any(fs) => {
                if fs.is_empty() {
                    return Err("`any` filter list must be non-empty".to_string());
                }
                for f in fs {
                    f.check(depth + 1, nodes)?;
                }
            }
            JobFilter::Not(f) => f.check(depth + 1, nodes)?,
            JobFilter::Phase(p) => {
                if p.r#in.is_empty() {
                    return Err("`phase.in` must be non-empty".to_string());
                }
            }
            JobFilter::Id(i) => {
                if i.r#in.is_empty() {
                    return Err("`id.in` must be non-empty".to_string());
                }
            }
            JobFilter::Submitted(s) => {
                if s.after.is_none() && s.before.is_none() {
                    return Err("`submitted` requires at least one of `after`/`before`".to_string());
                }
                if let (Some(after), Some(before)) = (s.after, s.before) {
                    if after > before {
                        return Err(
                            "`submitted.after` must not be later than `submitted.before`"
                                .to_string(),
                        );
                    }
                }
            }
            JobFilter::Requests(r) => {
                if r.min.is_none() && r.max.is_none() {
                    return Err("`requests` requires at least one of `min`/`max`".to_string());
                }
                if let (Some(min), Some(max)) = (r.min, r.max) {
                    if min > max {
                        return Err("`requests.min` must not exceed `requests.max`".to_string());
                    }
                }
            }
            // One node against the caps above, like every other leaf.
            JobFilter::Metadata(m) => m.check()?,
            JobFilter::Entity(_)
            | JobFilter::Node(_)
            | JobFilter::Image(_)
            | JobFilter::Search(_)
            | JobFilter::SubmittedBy(_) => {}
        }
        Ok(())
    }
}

impl MetadataFilter {
    /// The leaf's own rule (ADR 0042): a storable key.
    ///
    /// Read off the domain validator rather than restated here — one
    /// charset, one length bound, one error text, however the two surfaces
    /// grow. The `equals` operand needs no check: any UTF-8 string is a
    /// legal thing to compare against, and one too long to be stored simply
    /// matches nothing.
    fn check(&self) -> Result<(), String> {
        metadata::validate_key(&self.key).map_err(|e| format!("`metadata.key` is invalid: {e}"))?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Quota entities (GET /api/v1/quota-entities[/{entity}])
// ---------------------------------------------------------------------------

/// Deserialize a float that may arrive as `null`, mapping `null` to
/// [`f64::INFINITY`].
///
/// This is the exact inverse of the serialization side: JSON has no infinity,
/// so `serde_json` renders a non-finite float as `null`, and a plain `f64`
/// field then *fails* to read its own output back. The quota figures below
/// are legitimately infinite (an entity with zero quota and nonzero usage is
/// infinitely over — see `coppice_core::quota::over_quota_ratio`), so every
/// such field opts into this reader; without it a client that decodes these
/// DTOs (`coppice quota list`/`show`) errors on a valid cluster state.
///
/// Serialization is untouched — this only affects reading.
fn null_as_infinity<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<f64>::deserialize(deserializer)?.unwrap_or(f64::INFINITY))
}

/// How a quota entity came to exist (mirrors `QuotaEntityOrigin` in
/// `types.ts`).
///
/// `Sso` marks the auto-populated user tree `types.ts` sketches (an entity
/// minted the first time the coordinator sees an OIDC principal). No such
/// minting path exists yet, so today every entity is `Configured`; the
/// variant is declared so the wire vocabulary is stable when it lands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaEntityOrigin {
    Configured,
    Sso,
}

/// One node of the quota-entity tree for the list/detail views (mirrors
/// `QuotaEntityNode` in `types.ts`).
///
/// `origin`/`principal` are the ADR 0022 SSO provenance: replicated state
/// records no auto-minted entities yet, so `origin` is uniformly
/// `configured` and `principal` is `null` until that subsystem lands. `name`
/// is the entity's own stored segment and `path` the slash-joined names from
/// its root down to it (ADR 0045), derived at read time — no path is stored.
/// `usage_ucu`, `over_quota_ratio`, and
/// `penalty` are decayed to read time (the same lazy decay `score.rs`
/// applies), so they are read-time figures, not the stored accumulator.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotaEntityNode {
    pub id: QuotaEntityId,
    pub name: String,
    /// `acme/eng/platform` — derived at read time (ADR 0045).
    pub path: String,
    pub parent: Option<QuotaEntityId>,
    pub origin: QuotaEntityOrigin,
    /// OIDC `sub` the entity was auto-minted for; only on `sso` entities.
    pub principal: Option<String>,
    pub quota_ucu: u64,
    /// Decayed usage as of read time.
    pub usage_ucu: u64,
    /// How far over quota, as a ratio. Serializes as `null` when infinite
    /// (zero quota, nonzero usage) — JSON has no infinity, and serde renders
    /// non-finite floats as null; [`null_as_infinity`] reads that back.
    #[serde(deserialize_with = "null_as_infinity")]
    pub over_quota_ratio: f64,
    /// Multiplicative scheduling penalty ≥ 1 derived from the ratio (so also
    /// infinite, and `null` on the wire, when the ratio is).
    #[serde(deserialize_with = "null_as_infinity")]
    pub penalty: f64,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    /// The entity's own preemption switch (ADR 0044 §1); `false` switches
    /// preemption off for its whole subtree. Default `true`.
    pub preemptible: bool,
    /// Live job counts over this entity's **subtree** (itself + descendants),
    /// by displayed phase — a job under a descendant counts for every
    /// ancestor.
    pub queued_count: u32,
    pub running_count: u32,
}

/// A quota entity's core figures — no timestamps or counts — shared by the
/// ancestry chains: a job's `entity_chain` and the entity detail's `chain`
/// (mirrors `QuotaEntityView` in `types.ts`), with usage decayed to read
/// time.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotaEntityView {
    pub id: QuotaEntityId,
    pub name: String,
    /// `acme/eng/platform` — derived at read time (ADR 0045).
    pub path: String,
    pub parent: Option<QuotaEntityId>,
    pub quota_ucu: u64,
    /// Decayed usage as of the read's `now` (ADR 0019 integer decay).
    pub usage_ucu: u64,
    /// `null` on the wire when infinite; see [`null_as_infinity`].
    #[serde(deserialize_with = "null_as_infinity")]
    pub over_quota_ratio: f64,
    /// Multiplicative scheduling penalty ≥ 1 derived from the ratio (`null`
    /// on the wire when infinite).
    #[serde(deserialize_with = "null_as_infinity")]
    pub penalty: f64,
}

/// `GET /api/v1/quota-entities` — an object envelope, never a bare array.
///
/// `types.ts` types this endpoint as a bare `QuotaEntityNode[]`, but ADR
/// 0031's "every response is an object envelope so fields can be added
/// later" rule wins over the mirror (an explicit deviation the 2026-07-16
/// amendment allows); the web client unwraps `entities` at its boundary,
/// the same as every other list endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListQuotaEntitiesResponse {
    pub entities: Vec<QuotaEntityNode>,
}

/// One decayed-usage sample for an entity's sparkline (mirrors the anonymous
/// element of `QuotaEntityStats.usageHistory`). Unused today — no usage-series
/// sampler exists — so the list is always empty (see [`QuotaEntityStats`]).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct UsageSample {
    pub t: Timestamp,
    pub usage_ucu: u64,
}

/// Subtree-inclusive stats for one quota entity (mirrors `QuotaEntityStats`
/// in `types.ts`), tallied over the entity and all its descendants.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotaEntityStats {
    /// Subtree job counts by displayed phase — every [`JobPhase`], zeros
    /// included.
    pub by_state: BTreeMap<JobPhase, u32>,
    /// Age of the longest-waiting `Queued` job in the subtree, at read time;
    /// `null` when nothing is queued.
    pub oldest_queued_age_seconds: Option<i64>,
    /// Σ µCU/s of the currently running attempts in the subtree (each
    /// attempt's recorded charge rate).
    pub burn_rate_ucu_per_second: u64,
    /// µCU charged to the subtree in the trailing 24h. **`null`**: no charge
    /// ledger exists to measure it — a true-up settles against entity usage
    /// and retains no per-window total (decision to serve null, not a
    /// fabricated 0).
    pub charged_ucu_24h: Option<u64>,
    /// Recent decayed-usage samples, oldest first. **Always empty**: no
    /// usage-series sampler exists to produce them.
    pub usage_history: Vec<UsageSample>,
}

/// `GET /api/v1/quota-entities/{entity}` (mirrors `QuotaEntityDetail` in
/// `types.ts`): the entity node, its ancestry, its direct children, and its
/// subtree stats.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetQuotaEntityResponse {
    pub entity: QuotaEntityNode,
    /// Ancestry, root first, this entity last.
    pub chain: Vec<QuotaEntityView>,
    /// Direct children, in id order.
    pub children: Vec<QuotaEntityNode>,
    pub stats: QuotaEntityStats,
}

// ---------------------------------------------------------------------------
// Job detail (GET /api/v1/jobs/{job})
// ---------------------------------------------------------------------------

/// The immutable submitted spec (mirrors `JobSpec` in `types.ts`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobSpecView {
    pub image: String,
    pub command: Vec<String>,
    /// Entrypoint override; `null` runs the image's own entrypoint.
    pub entrypoint: Option<Vec<String>>,
    /// The environment overlay, always present — `{}` when the job set none.
    /// Fixed at submission; there is no update route (`coppice_core::env`).
    pub env: JobEnv,
    pub requests: Resources,
    pub priority: PriorityClass,
    /// Enforced runtime bound in whole seconds; `null` when unbounded.
    pub max_runtime_seconds: Option<i64>,
    pub quota_entity: QuotaEntityId,
    /// The entity's path as of the read (ADR 0045); `""` if the entity is
    /// (impossibly) absent from the tree.
    pub quota_entity_path: String,
    pub retry: RetryPolicy,
    /// The principal that submitted the job, stamped at apply from the
    /// command's verified actor (ADR 0023) — never client-supplied. `null`
    /// for a job whose submit command carried no actor.
    pub submitted_by: Option<String>,
    /// The job's `[preemption]` declarations as stored (ADR 0044 §1), with
    /// the notice resolved — a job that declared none shows the floor it was
    /// given.
    pub preemption: PreemptionView,
}

/// A stored job's `[preemption]` declarations (ADR 0044 §1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreemptionView {
    /// What the job declared. Whether a given attempt was actually
    /// preemptible is that attempt's `preemptible`, which also folds in the
    /// quota entities' switches.
    pub preemptible: bool,
    /// The notice the job is given, in whole seconds.
    pub notice_seconds: i64,
    /// The notice signal's name, `SIGUSR1` style.
    pub notice_signal: String,
}

/// A committed abort request on a job (mirrors the `abortRequested` field of
/// `JobDetail`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AbortRequestedView {
    pub reason: Option<String>,
    pub requested_at: Timestamp,
}

/// One entity's contribution to a queued job's penalty product (mirrors an
/// entry of `QueuePositionExplainer.penaltyChain` in `types.ts`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PenaltyLink {
    pub entity: QuotaEntityId,
    pub name: String,
    /// The entity's path as of the read (ADR 0045).
    pub path: String,
    pub usage_ucu: u64,
    pub quota_ucu: u64,
    /// `null` on the wire when infinite; see [`null_as_infinity`].
    #[serde(deserialize_with = "null_as_infinity")]
    pub over_quota_ratio: f64,
    /// `null` on the wire when infinite; see [`null_as_infinity`].
    #[serde(deserialize_with = "null_as_infinity")]
    pub penalty: f64,
}

/// The ADR 0021 priority-term inputs for a `Queued` job.
///
/// Deviation from `QueuePositionExplainer` in `types.ts`: `rank`,
/// `queueDepth`, `score`, `wAge`, `ageHorizonSeconds`, and `ageBonus` are
/// **absent, not null**. Ranking the queued set would cost an O(queue) scan
/// per read, and composing the score would duplicate scheduler-owned inputs
/// that drift; both were cut rather than served badly. If they return, the
/// intended source is a scheduler-published structure recording how the last
/// scheduling invocation's unplaced jobs fared against each other, read here
/// — never recomputed per request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuePositionExplainer {
    /// The job's priority multiplier `m(j)` as a real number.
    pub multiplier: f64,
    /// One entry per ancestor entity, leaf → root.
    pub penalty_chain: Vec<PenaltyLink>,
    /// Product of the chain penalties, `P(j)`. Infinite — hence `null` on the
    /// wire, see [`null_as_infinity`] — whenever any link in the chain is: the
    /// product is taken over the per-link penalties, and each is ≥ 1, so one
    /// infinite ancestor carries through (there is no `0 × ∞` NaN case).
    #[serde(deserialize_with = "null_as_infinity")]
    pub penalty_product: f64,
    pub age_seconds: i64,
}

/// Per-dimension split of the base cost rate (µCU/second), summing to
/// `CostReport::rate_ucu_per_second`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RateBreakdown {
    pub cpu: u64,
    pub memory: u64,
    pub disk: u64,
}

/// A true-up adjustment applied at finalization (mirrors the `trueUp` field of
/// `AttemptView` and `CostReport`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrueUpView {
    pub kind: TrueUpKind,
    pub amount_ucu: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrueUpKind {
    Refund,
    Surcharge,
}

impl From<TrueUp> for TrueUpView {
    fn from(t: TrueUp) -> Self {
        match t {
            TrueUp::Refund(c) => TrueUpView {
                kind: TrueUpKind::Refund,
                amount_ucu: c.0,
            },
            TrueUp::Surcharge(c) => TrueUpView {
                kind: TrueUpKind::Surcharge,
                amount_ucu: c.0,
            },
        }
    }
}

/// A job's cost breakdown (mirrors `CostReport` in `types.ts`), computed from
/// replicated policy and the job's charge records with the ADR 0019 quota
/// arithmetic — never re-derived here.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CostReport {
    /// Base µCU/second from cost weights × requested resources, before any
    /// multiplier. `rate_breakdown` sums to this.
    pub rate_ucu_per_second: u64,
    pub rate_breakdown: RateBreakdown,
    /// Priority-class multiplier (≥ 1) mapped from `spec.priority` by policy.
    pub priority_multiplier: f64,
    /// Runtime penalty folded in for a job with no declared `max_runtime`
    /// (ADR 0029); `1.0` when the job is bounded.
    pub unbounded_multiplier: f64,
    /// Preemptibility discount folded in for an effectively preemptible job
    /// (ADR 0044 §1); `1.0` when the job is not.
    pub preemptible_multiplier: f64,
    /// The µCU/second actually priced: rate × priority × unbounded ×
    /// preemptible.
    pub effective_rate_ucu_per_second: u64,
    /// Duration the upfront placement charge covers: the job's `max_runtime`.
    /// For an unbounded job it is the renewal interval (captured on the latest
    /// attempt's charge, else the current policy's
    /// `unbounded_charge_interval_s`; ADR 0046).
    pub charge_window_seconds: u64,
    /// True iff the job is unbounded, i.e. `charge_window_seconds` is the
    /// policy renewal interval rather than the job's own `max_runtime`.
    pub charge_window_is_default: bool,
    /// Upfront charge for one placement: effective_rate × charge_window. For
    /// an unbounded job this is the cost of one interval; later intervals are
    /// charged as the attempt keeps running (ADR 0046).
    pub estimated_ucu: u64,
    /// Gross µCU charged across attempts so far; 0 before the job is placed.
    pub charged_ucu: u64,
    /// Fraction (0..1) of the unused charge a true-up refunds (ADR 0029).
    pub refund_fraction: f64,
    /// Final settled cost: `charged_ucu` less the net refund (or plus the net
    /// surcharge) across the job's attempts — what its entity was left
    /// holding. `null` until the job is terminal, and `null` on a terminal
    /// job when any attempt's settlement was not retained (it finished before
    /// the field existed): the settled cost is then unknown, not the gross.
    pub actual_ucu: Option<u64>,
    /// The net finalization refund/surcharge across the job's attempts, read
    /// from each attempt's retained settlement. `null` whenever `actual_ucu`
    /// is, and `null` on a settled job whose adjustments net to nothing (it
    /// ran to its limit, was never placed, or its retries cancelled exactly).
    pub true_up: Option<TrueUpView>,
}

/// `GET /api/v1/jobs/{job}` (mirrors `JobDetail` in `types.ts`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobDetail {
    pub id: JobId,
    pub state: JobStateKind,
    pub spec: JobSpecView,
    pub submitted_at: Timestamp,
    /// When the job entered its current state. **Approximated, not
    /// event-derived**: no event-history store exists, so this is the best
    /// available proxy — `submitted_at` while queued, the current attempt's
    /// `started_at` (falling back to `submitted_at`) while running, and
    /// `terminal_at` once terminal. Drives "in this state for …" displays; do
    /// not treat it as an exact transition instant.
    pub state_since: Timestamp,
    pub terminal_at: Option<Timestamp>,
    pub retries_used: u32,
    pub abort_requested: Option<AbortRequestedView>,
    /// Quota-entity ancestry, root first, the owning entity last.
    pub entity_chain: Vec<QuotaEntityView>,
    pub attempts: Vec<AttemptView>,
    /// Present iff the job is `Queued`.
    pub queue: Option<QueuePositionExplainer>,
    /// Present iff the current attempt is accruing.
    pub accrual: Option<AccrualView>,
    pub cost: CostReport,
    /// User-owned annotations (ADR 0042) — always present, `{}` when empty.
    /// A sibling of `spec` rather than a field of it: the map is mutable
    /// after submission, and `JobSpecView` is the immutable submission.
    pub metadata: JobMetadata,
}

// ---------------------------------------------------------------------------
// Writes
// ---------------------------------------------------------------------------

/// Per-job retry policy (mirrors `coppice_core::job::RetryPolicy`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryPolicy {
    pub max_retries: u32,
    /// Opt-in to retrying user-error outcomes (nonzero exit, limit breaches).
    /// Never applies to aborts.
    pub retry_user_errors: bool,
}

impl From<RetryPolicy> for coppice_core::job::RetryPolicy {
    fn from(r: RetryPolicy) -> Self {
        coppice_core::job::RetryPolicy {
            max_retries: r.max_retries,
            retry_user_errors: r.retry_user_errors,
        }
    }
}

impl From<Resources> for coppice_core::resource::Resources {
    fn from(r: Resources) -> Self {
        coppice_core::resource::Resources {
            cpu_millis: r.cpu_millis,
            memory: ByteSize::from_bytes(r.memory_bytes),
            disk: ByteSize::from_bytes(r.disk_bytes),
        }
    }
}

/// `POST /api/v1/jobs` (ADR 0048): one submission of up to
/// [`MAX_JOBS_PER_SUBMISSION`](coppice_core::job::MAX_JOBS_PER_SUBMISSION)
/// jobs. A single job is a list of one.
///
/// **Not atomic.** Each job is judged on its own: the ones that pass are
/// submitted, and the response reports every job's outcome, refusals
/// included. Each job's client-minted id is its own idempotency identity
/// (ADR 0026), so resending a whole submission after an unknown outcome is
/// safe: committed jobs come back as `already_submitted`, and a refused job
/// is refused again.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitJobsRequest {
    /// Non-empty and at most `MAX_JOBS_PER_SUBMISSION`. A job id repeated
    /// within the list is refused after its first occurrence.
    pub jobs: Vec<JobSubmission>,
}

/// One job within a [`SubmitJobsRequest`].
///
/// The client-minted `job` id is the job's idempotency identity
/// (ADR 0026): retrying after a timeout, connection loss, or leader change
/// re-sends the identical job, and a repeat whose first attempt already
/// committed resolves to the same job — never a second one. Reusing an id
/// with a *different* payload is rejected.
///
/// `deny_unknown_fields`: on a write, an unrecognized key is a client bug
/// — a typo (`"max_runtme_seconds"`) or wrong casing
/// (`"maxRuntimeSeconds"`) would otherwise silently drop its field to the
/// default, turning e.g. a bounded job into a default-priced one.
///
/// `quota_entity` is a [`QuotaEntityRef`] (ADR 0045) all the way to the
/// leader: the HTTP layer and a forwarding follower pass it through
/// unresolved, and the leader resolves it as part of the write path it runs
/// for direct and forwarded requests alike (ADR 0038 — a follower forwards
/// the request, never a resolution of it).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobSubmission {
    /// Client-minted job identity (`job-<uuid>`, ADR 0024) — required.
    /// Mint a fresh id per logical submission; reuse it verbatim on every
    /// retry.
    pub job: JobId,
    pub image: String,
    /// The container command line, pre-tokenized (argv semantics, no shell
    /// parsing) — required and non-empty.
    pub command: Vec<String>,
    /// Entrypoint override; absent runs the image's own entrypoint. When
    /// present, must be non-empty.
    #[serde(default)]
    pub entrypoint: Option<Vec<String>>,
    /// Environment overlay for the container (`coppice_core::env`); absent is
    /// the empty map. Checked against the limits at admission, and again at
    /// apply; immutable after submission and part of the ADR 0026 submission
    /// identity. Not a secret channel — replicated and served through the
    /// API like the rest of the spec.
    #[serde(default)]
    pub env: JobEnv,
    /// Resources requested for scheduling and isolation.
    pub requests: Resources,
    /// Resolved through the replicated multiplier table; a priority with no
    /// configured multiplier is invalid.
    #[serde(default)]
    pub priority: PriorityClass,
    /// Enforced runtime bound, in whole seconds; absent = charged the policy
    /// default runtime. Must be positive when present.
    #[serde(default)]
    pub max_runtime_seconds: Option<i64>,
    /// The quota-entity leaf to charge: an id or a path (ADR 0045).
    pub quota_entity: QuotaEntityRef,
    /// Absent = the platform default policy.
    #[serde(default)]
    pub retry: Option<RetryPolicy>,
    /// User-owned annotations (ADR 0042); absent is the empty map. Checked
    /// against the ADR's limits at admission, and again at apply.
    #[serde(default)]
    pub metadata: JobMetadata,
    /// The `[preemption]` table (ADR 0044 §1); absent is all defaults. Fixed
    /// at submission and part of the ADR 0026 submission identity.
    #[serde(default)]
    pub preemption: Option<PreemptionRequest>,
}

/// A submission's `[preemption]` table (ADR 0044 §1).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreemptionRequest {
    /// Permission for the platform to choose this job as a victim and to
    /// place it on `preemptible_only` nodes. Default `false`.
    #[serde(default)]
    pub preemptible: bool,
    /// Notice in whole seconds, within the cluster's
    /// `preemption_notice_floor ..= preemption_notice_cap`; absent is the
    /// floor.
    #[serde(default)]
    pub notice_seconds: Option<i64>,
    /// One of `SIGHUP`, `SIGINT`, `SIGUSR1`, `SIGUSR2`, `SIGTERM`; absent is
    /// `SIGUSR1`.
    #[serde(default)]
    pub notice_signal: Option<String>,
}

/// The answer to a submission that was understood (ADR 0048): one outcome
/// per job, in request order. A refused job is an outcome here, not a request
/// error — whole-request errors are only for what is not about any one job
/// (a malformed body, one over the limits, no leader, unavailable).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitJobsResponse {
    /// A Raft log index at or after every job this submission committed.
    /// Pair it with `?min_index=` on a subsequent read for read-your-writes
    /// (ADR 0007). When nothing was committed it is the index the leader
    /// judged the submission at.
    pub log_index: u64,
    /// One per submitted job, in request order.
    pub jobs: Vec<JobOutcome>,
}

/// What became of one job of a submission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobOutcome {
    /// The job's client-minted id, echoed.
    pub job: JobId,
    pub status: JobStatus,
    /// For `refused` and `unknown`: the error code a whole request refused
    /// for the same reason would carry (`INVALID_ARGUMENT`,
    /// `PERMISSION_DENIED`, `REJECTED`; `UNAVAILABLE` for `unknown`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// For `refused` and `unknown`: why, for a human.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// The status of one job of a submission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    /// Newly submitted and queued.
    Submitted,
    /// An identical earlier submission of this id already committed
    /// (ADR 0026); nothing changed.
    AlreadySubmitted,
    /// Refused; nothing changed for this job. Resending it unchanged is
    /// refused again.
    Refused,
    /// The submission stopped before this job's outcome was known (a leader
    /// change or a timeout partway through). It may or may not have
    /// committed; resend it.
    Unknown,
}

impl JobOutcome {
    pub fn submitted(job: JobId) -> Self {
        JobOutcome {
            job,
            status: JobStatus::Submitted,
            code: None,
            message: None,
        }
    }

    pub fn already_submitted(job: JobId) -> Self {
        JobOutcome {
            job,
            status: JobStatus::AlreadySubmitted,
            code: None,
            message: None,
        }
    }

    /// Refused for `fault`, with the code a whole request refused the same
    /// way would carry.
    pub fn refused(job: JobId, fault: crate::ItemFault, message: impl Into<String>) -> Self {
        JobOutcome {
            job,
            status: JobStatus::Refused,
            code: Some(super::error::item_code(fault).as_str().to_string()),
            message: Some(message.into()),
        }
    }

    /// Unresolved: the submission stopped before this job's outcome was
    /// known.
    pub fn unknown(job: JobId, message: impl Into<String>) -> Self {
        JobOutcome {
            job,
            status: JobStatus::Unknown,
            code: Some(super::error::ErrorCode::Unavailable.as_str().to_string()),
            message: Some(message.into()),
        }
    }
}

/// `POST /api/v1/jobs/{job}/abort` — commits a desired-state transition;
/// it does not synchronously stop the container.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AbortJobRequest {
    /// The path segment is authoritative; the body's `job`, when present,
    /// must match it (`{}` aborts with no reason).
    #[serde(default)]
    pub job: Option<JobId>,
    /// Optional reason, recorded in job history and events.
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct AbortJobResponse {}

/// `POST /api/v1/jobs/abort` (ADR 0049): abort up to
/// [`MAX_JOBS_PER_ABORT`](coppice_core::job::MAX_JOBS_PER_ABORT) jobs.
///
/// **Not atomic.** Each job is judged on its own, and the response reports
/// every job's outcome. A repeated abort changes nothing, so resending a
/// whole request after an unknown outcome is safe.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AbortJobsRequest {
    /// Non-empty, at most `MAX_JOBS_PER_ABORT`, and no job twice: a request
    /// breaking any of these is malformed as a whole.
    pub jobs: Vec<JobAbortRequest>,
}

impl AbortJobsRequest {
    /// The whole-request rules (ADR 0049): at least one job, at most
    /// [`MAX_JOBS_PER_ABORT`](coppice_core::job::MAX_JOBS_PER_ABORT), and no
    /// job id twice. Run at the HTTP edge and again by the leader's write
    /// path, so a forwarded request is held to the same rules. A breach is
    /// the text of an `INVALID_ARGUMENT`.
    pub fn validate(&self) -> Result<(), String> {
        use coppice_core::job::MAX_JOBS_PER_ABORT;
        if self.jobs.is_empty() {
            return Err("an abort must name at least one job".into());
        }
        if self.jobs.len() > MAX_JOBS_PER_ABORT {
            return Err(format!(
                "an abort names {} jobs, more than the {MAX_JOBS_PER_ABORT} allowed; split the \
                 jobs into several aborts",
                self.jobs.len()
            ));
        }
        let mut seen = std::collections::BTreeSet::new();
        if let Some(repeat) = self.jobs.iter().find(|item| !seen.insert(item.job)) {
            return Err(format!(
                "job {} appears more than once in this abort; name each job once",
                repeat.job
            ));
        }
        Ok(())
    }
}

/// One job within an [`AbortJobsRequest`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobAbortRequest {
    pub job: JobId,
    /// Optional reason, recorded on the job, at most
    /// [`MAX_ABORT_REASON_BYTES`](coppice_core::job::MAX_ABORT_REASON_BYTES).
    #[serde(default)]
    pub reason: Option<String>,
}

/// The answer to an abort that was understood (ADR 0049): one outcome per
/// job, in request order.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AbortJobsResponse {
    /// A Raft log index at or after every abort this request committed; pair
    /// it with `?min_index=` for read-your-writes. When nothing was committed
    /// it is the index the leader judged the request at.
    pub log_index: u64,
    /// One per named job, in request order.
    pub jobs: Vec<AbortOutcome>,
}

/// What became of one job of an abort.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbortOutcome {
    /// The job's id, echoed.
    pub job: JobId,
    pub status: AbortStatus,
    /// For `refused` and `unknown`: the error code a whole request refused
    /// for the same reason would carry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// For `refused` and `unknown`: why, for a human.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// The status of one job of an abort.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AbortStatus {
    /// The job has a committed abort request: newly, or from an earlier
    /// abort still pending, which stands unchanged.
    Accepted,
    /// The job had already ended before this abort; nothing changed.
    AlreadyTerminal,
    /// No such job: never submitted, or evicted by retention. Nothing
    /// changed.
    NotFound,
    /// Refused; nothing changed for this job.
    Refused,
    /// The request stopped before this job's outcome was known. It may or
    /// may not have committed; resending is safe.
    Unknown,
}

impl AbortOutcome {
    fn bare(job: JobId, status: AbortStatus) -> Self {
        AbortOutcome {
            job,
            status,
            code: None,
            message: None,
        }
    }

    pub fn accepted(job: JobId) -> Self {
        Self::bare(job, AbortStatus::Accepted)
    }

    pub fn already_terminal(job: JobId) -> Self {
        Self::bare(job, AbortStatus::AlreadyTerminal)
    }

    pub fn not_found(job: JobId) -> Self {
        Self::bare(job, AbortStatus::NotFound)
    }

    /// Refused for `fault`, with the code a whole request refused the same
    /// way would carry.
    pub fn refused(job: JobId, fault: crate::ItemFault, message: impl Into<String>) -> Self {
        AbortOutcome {
            job,
            status: AbortStatus::Refused,
            code: Some(super::error::item_code(fault).as_str().to_string()),
            message: Some(message.into()),
        }
    }

    /// Unresolved: the request stopped before this job's outcome was known.
    pub fn unknown(job: JobId, message: impl Into<String>) -> Self {
        AbortOutcome {
            job,
            status: AbortStatus::Unknown,
            code: Some(super::error::ErrorCode::Unavailable.as_str().to_string()),
            message: Some(message.into()),
        }
    }

    /// The outcome an abort's refusal stands for: an unknown job is
    /// `not_found`, an ended one `already_terminal`, and anything else
    /// `refused` with the code the rejection carries.
    pub fn from_rejection(job: JobId, reason: &coppice_state::RejectionReason) -> Self {
        use coppice_state::RejectionReason as R;
        match reason {
            R::UnknownJob(_) => Self::not_found(job),
            R::JobTerminal(_) => Self::already_terminal(job),
            R::InvalidAbortReason(_) | R::DuplicateJobInAbort(_) => {
                Self::refused(job, crate::ItemFault::Invalid, reason.to_string())
            }
            other => Self::refused(
                job,
                crate::ItemFault::Rejected(crate::RejectionKind::of(other)),
                other.to_string(),
            ),
        }
    }
}

/// `PUT /api/v1/jobs/{job}/metadata` (ADR 0042) — the whole map, replacing
/// whatever is stored.
///
/// `metadata` is **required**, unlike the patch's two halves: the same
/// full-replacement shape as `PUT /api/v1/authorization`, and a body that
/// forgot the field would otherwise clear the map silently. Sending `{}`
/// explicitly still clears it, which is the point of the verb.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplaceJobMetadataRequest {
    pub metadata: JobMetadata,
}

/// `POST /api/v1/jobs/{job}/metadata` (ADR 0042) — the small patch for a
/// caller that owns only some keys: `set` merged over the stored map, then
/// `unset` keys removed.
///
/// Both halves default to empty, so `{}` is a legal no-op. A key in both, or
/// a duplicate in `unset`, is `INVALID_ARGUMENT` ([`Self::validate`]) — the
/// request is ambiguous about intent, and guessing an order would make the
/// answer depend on a rule nobody wrote down.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateJobMetadataRequest {
    #[serde(default)]
    pub set: JobMetadata,
    #[serde(default)]
    pub unset: Vec<String>,
}

impl UpdateJobMetadataRequest {
    /// The shape rules serde cannot express, plus the per-entry limits on
    /// `set`.
    ///
    /// What is deliberately **not** checked here is the *resulting* map: a
    /// patch is merged over state this replica may not have the latest copy
    /// of, so the key count and whole-map size of the result are apply's to
    /// judge — and apply does, rejecting `InvalidJobMetadata`. Every rule
    /// that is a property of the request alone is enforced here, where it
    /// costs no consensus round trip.
    pub fn validate(&self) -> Result<(), String> {
        for key in &self.unset {
            if key.is_empty() {
                return Err("`unset` must not contain an empty key".to_string());
            }
        }
        let mut seen = std::collections::BTreeSet::new();
        for key in &self.unset {
            if !seen.insert(key.as_str()) {
                return Err(format!("`unset` names {key:?} more than once"));
            }
            if self.set.contains_key(key) {
                return Err(format!(
                    "metadata key {key:?} appears in both `set` and `unset`"
                ));
            }
        }
        Ok(())
    }
}

/// The answer to either metadata write: the job, and the index its command
/// applied at, for a read-your-writes `?min_index=` (ADR 0007).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplaceJobMetadataResponse {
    pub job: JobId,
    pub log_index: u64,
}

/// The patch's answer. Identical in shape to
/// [`ReplaceJobMetadataResponse`] and deliberately a separate type: the two
/// routes are two message pairs in ADR 0031's table, and a client generating
/// from that table gets the name it expects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateJobMetadataResponse {
    pub job: JobId,
    pub log_index: u64,
}

/// `POST /api/v1/nodes/{node}/drain` and `POST /api/v1/nodes/{node}/undrain`
/// (ADR 0044 §5) — the operator's drain, as the `SetNodeDrain` command spells
/// it.
///
/// **Not a request body.** This is the argument type of the
/// [`ControlPlane`](crate::ControlPlane) seam the two handlers share,
/// serde-derived only so a test can build and compare one. The drain route's
/// optional wire body is [`DrainNodeBody`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetNodeDrainRequest {
    pub node: NodeId,
    /// `true` drains the node — only bounded backfill is admitted, running
    /// work continues; `false` undrains it. The control plane stamps the
    /// drain's `requested_at`; a node already draining keeps its own.
    pub drain: bool,
    /// A deadline drain's deadline (ADR 0044 §5); `None` is a regular drain,
    /// and always `None` for an undrain.
    pub deadline: Option<Timestamp>,
}

/// The optional body of `POST /api/v1/nodes/{node}/drain`: absent or `{}` is
/// a regular drain, `{"deadline": <timestamp>}` a deadline drain.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrainNodeBody {
    #[serde(default)]
    pub deadline: Option<Timestamp>,
}

/// The answer to a drain or an undrain: empty, like an abort's.
///
/// One type for both directions because one command backs both, and the
/// node's resulting state is read back from `GET /api/v1/nodes/{node}` rather
/// than echoed here — a write that resolved is a write that applied, and
/// anything this body claimed about the node would already be a snapshot of
/// the past.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct DrainNodeResponse {}

/// `POST /api/v1/nodes/{node}/remove` (ADR 0041) — the decommission verb,
/// one node's record evicted from replicated state.
///
/// Bodyless like the two above, and the same seam-argument type rather than a
/// wire body. Singular where the `EvictNodes` command is plural: the
/// retention GC proposes batches, an operator removes the node they named.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvictNodeRequest {
    pub node: NodeId,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct RemoveNodeResponse {}

/// `POST /api/v1/quota-entities` — the create-or-update upsert of the
/// `ConfigureQuotaEntity` command (no delete in v1).
///
/// The client mints `entity` and it is **required**, mirroring
/// `JobSubmission.job` (ADR 0026): the id is the upsert's idempotency
/// identity, so a retry after an unknown outcome re-sends the same request
/// and lands on the same entity rather than creating a second one. This
/// deviates deliberately from `types.ts`'s nullable `entity` (which sketched
/// a server-mint-on-create path): the replicated `ConfigureQuotaEntity`
/// command has no server-minting path — its `entity` is always required —
/// and matching `SubmitJobs` keeps id minting uniformly client-side.
///
/// `entity` stays an id even under ADR 0045: it is the upsert's idempotency
/// identity. `parent` is a [`QuotaEntityRef`], carried unresolved to the
/// leader exactly as [`JobSubmission`]'s entity is.
///
/// `deny_unknown_fields`: like every write body, a typo must be
/// `INVALID_ARGUMENT`, not a silently defaulted field.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigureQuotaEntityRequest {
    /// Client-minted entity id (`quota-<uuid>`, ADR 0024) — required. The
    /// upsert target: an existing id updates, a fresh one creates.
    pub entity: QuotaEntityId,
    /// Parent in the quota tree, by id or path; `null` roots the entity. A
    /// parent that does not exist is rejected. Fixed at creation (ADR 0045):
    /// an update must repeat the stored parent, or it is rejected.
    #[serde(default)]
    pub parent: Option<QuotaEntityRef>,
    /// One path segment (ADR 0045): 1–63 of `[A-Za-z0-9._-]`, the first
    /// alphanumeric, never an id — a violation is `INVALID_ARGUMENT` — and
    /// unique among the entity's siblings, a clash being `REJECTED` (409).
    /// Fixed at creation like `parent`: an update repeating a different name
    /// is `REJECTED` (409), never a rename.
    pub name: String,
    /// Soft quota as a stock in µCU (ADR 0019); the caller converts human
    /// rates.
    pub quota_ucu: u64,
    /// The entity's preemption switch (ADR 0044 §1); `false` switches
    /// preemption off for its subtree. Absent leaves an existing entity's
    /// switch as it is and creates a new entity switched on.
    #[serde(default)]
    pub preemptible: Option<bool>,
}

/// `POST /api/v1/quota-entities` response — the echoed entity id plus the
/// apply's `log_index`, shaped like [`SubmitJobsResponse`], plus the entity's
/// `path`.
///
/// `types.ts` sketches a full `QuotaEntityNode` here, but the write path
/// (propose → committed decision) returns only the log index, not a fresh
/// projected view; echoing the id + `log_index` lets the caller pair the
/// write with a strong `GET /api/v1/quota-entities/{entity}?min_index=…`
/// for read-your-writes (ADR 0007), the same pattern `SubmitJobs` uses.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigureQuotaEntityResponse {
    /// Echo of the client-minted id from the request.
    pub entity: QuotaEntityId,
    /// The entity's path (ADR 0045): the resolved parent's path and the
    /// request's `name`, computed by the leader where it resolves the parent,
    /// before proposing (a follower relays it from the forwarded write's
    /// answer). Exact, and for good —
    /// an entity's name and parent are fixed at creation, so a create lands
    /// at exactly this path or is refused, and an update must match it.
    pub path: String,
    /// Raft log index at which this upsert applied; pair with `?min_index=`
    /// on a subsequent read for read-your-writes (ADR 0007).
    pub log_index: u64,
}

// ---------------------------------------------------------------------------
// Coordinators (GET /api/v1/coordinators)
// ---------------------------------------------------------------------------

/// `GET /api/v1/coordinators` (ADR 0031, local read) — this replica's view of
/// the raft cluster: leader/term/indexes, replicated-state counts, and the
/// per-member roster. Mirrors `CoordinatorStatus` in `web/src/api/types.ts`.
///
/// Read locally off the consensus metrics and a replica-local state snapshot,
/// so every figure is "as this replica sees it" — a follower answers from its
/// own applied position, not the leader's.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetCoordinatorStatusResponse {
    /// The cluster this replica belongs to (node config, ADR 0020).
    pub cluster_id: ClusterId,
    /// The current leader's raft id, when one is known. A decimal string:
    /// ids are random 64-bit values and browsers parse JSON numbers as f64,
    /// which silently corrupts anything above 2^53 (Number.MAX_SAFE_INTEGER).
    pub leader: Option<String>,
    /// The current raft term.
    pub term: u64,
    /// Highest committed log index known to the serving replica.
    pub known_committed: u64,
    /// Highest applied log index on the serving replica.
    pub last_applied: u64,
    /// Applied-command count on the serving replica
    /// (`StateMachine::version`) — a state coordinate, distinct from the raft
    /// log index.
    pub state_version: u64,
    /// The last snapshot's coverage, or `null` when this replica has taken no
    /// snapshot yet. `size_bytes` and `taken_at` inside it are always null:
    /// `SnapshotMeta` (snapshot.proto) records neither.
    pub snapshot: Option<CoordinatorSnapshot>,
    /// Object counts in the replicated state machine.
    pub state_counts: CoordinatorStateCounts,
    /// One entry per configured cluster member.
    pub members: Vec<CoordinatorMember>,
    // `host` per-member and any cluster-wide health rollup are deliberately
    // omitted: no inter-coordinator reporting exists (openraft metrics carry
    // no host stats — the web mock invents them). Out of scope until an
    // inter-coordinator reporting channel exists.
}

/// The serving replica's last snapshot, as far as it is knowable from
/// openraft metrics. Only the covered log index is real today.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct CoordinatorSnapshot {
    /// Snapshot size on disk. Always `null`: `SnapshotMeta` carries no size,
    /// and computing one would mean stat-ing snapshot files on a read path.
    pub size_bytes: Option<u64>,
    /// Log index the last snapshot covers (openraft's snapshot metric).
    pub last_included_index: u64,
    /// When the snapshot was taken. Always `null`: `SnapshotMeta` records no
    /// timestamp.
    pub taken_at: Option<Timestamp>,
    /// Applied entries since the snapshot: `last_applied − last_included_index`.
    pub entries_since_snapshot: u64,
}

/// Object counts in the replicated state machine (`StateMachine` map lengths).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct CoordinatorStateCounts {
    pub jobs: u64,
    pub attempts: u64,
    pub allocations: u64,
    pub nodes: u64,
    pub quota_entities: u64,
}

/// A coordinator's role in the raft cluster, derived from the leader id and
/// its voter flag (ADR 0031): leader if it is the current leader, learner if
/// it is a non-voter, follower otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoordinatorRole {
    Leader,
    Follower,
    Learner,
}

/// One cluster member in a [`GetCoordinatorStatusResponse`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoordinatorMember {
    /// The member's raft id. A decimal string — see [`
    /// GetCoordinatorStatusResponse::leader`] for why it is not a JSON number.
    pub id: String,
    /// The address peers dial (host:port).
    pub addr: String,
    /// Derived role (see [`CoordinatorRole`]).
    pub role: CoordinatorRole,
    /// Whether the member is a voter (vs a learner).
    pub voter: bool,
    /// Highest applied index on this member: the serving replica reports its
    /// own exactly; peers are `null` (their apply progress is not tracked
    /// here — the leader observes only their *replicated* index, which
    /// feeds `replication_lag_entries` instead).
    pub last_applied: Option<u64>,
    /// Entries this member is behind the leader's committed index
    /// (`known_committed − matched`), leader-only; `null` on followers or for
    /// a member the leader has no replication entry for.
    pub replication_lag_entries: Option<u64>,
    // `host` (cpu/memory/disk fractions) and `last_seen` are omitted: neither
    // has any source (no inter-coordinator host reporting; coordinator
    // liveness is not tracked — liveness follows compute nodes). The web mock
    // invents both. Out of scope.
}

// ---------------------------------------------------------------------------
// Job logs (GET /api/v1/jobs/{job}/logs) — ADR 0034
// ---------------------------------------------------------------------------

/// The scan direction, shared by the `order=` parameter and the cursor.
/// `Desc` (the default) is newest-first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogOrder {
    Asc,
    Desc,
}

impl LogOrder {
    /// The token spelling used inside a [`LogCursor`].
    pub fn as_str(self) -> &'static str {
        match self {
            LogOrder::Asc => "asc",
            LogOrder::Desc => "desc",
        }
    }

    /// Parse the `order=` value (and the cursor's order segment); anything
    /// else is a caller error.
    pub fn parse(raw: &str) -> Result<LogOrder, String> {
        match raw {
            "asc" => Ok(LogOrder::Asc),
            "desc" => Ok(LogOrder::Desc),
            other => Err(format!("order must be `asc` or `desc`, got `{other}`")),
        }
    }

    /// The RPC's `ascending` flag: ascending exactly when the order is `asc`.
    pub fn ascending(self) -> bool {
        matches!(self, LogOrder::Asc)
    }
}

/// One of an attempt's two output streams, on both an entry and the `stream=`
/// filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogStreamName {
    Stdout,
    Stderr,
}

impl LogStreamName {
    /// Parse the `stream=` filter value.
    pub fn parse(raw: &str) -> Result<LogStreamName, String> {
        match raw {
            "stdout" => Ok(LogStreamName::Stdout),
            "stderr" => Ok(LogStreamName::Stderr),
            other => Err(format!(
                "stream must be `stdout` or `stderr`, got `{other}`"
            )),
        }
    }
}

/// Why a node deleted an attempt's logs or usage samples.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReclaimCause {
    /// They reached the end of the node's retention.
    Age,
    /// They were deleted before then, to free disk space.
    DiskSpace,
}

impl From<crate::ReclaimCause> for ReclaimCause {
    fn from(cause: crate::ReclaimCause) -> ReclaimCause {
        match cause {
            crate::ReclaimCause::Age => ReclaimCause::Age,
            crate::ReclaimCause::DiskSpace => ReclaimCause::DiskSpace,
        }
    }
}

/// The availability verdict for one attempt — the join of replicated state
/// (which attempts exist and where they ran) with the agent's answer (what
/// data still exists), per ADR 0034's honesty semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogAvailability {
    /// Chunks returned (possibly zero within the range). See `truncated`.
    Available,
    /// The node answered `UnknownAttempt`: replicated state proves the attempt
    /// ran there, so its telemetry was deleted or never written. The source
    /// record's `reclaimed` says why it was deleted, when the node knows.
    Expired,
    /// No advertised endpoint, a dial/deadline failure, or the node record is
    /// gone (decommissioned / autoscaled away). `reason` carries the detail.
    Unreachable,
    /// The attempt never reached `Running`; no RPC was made.
    NotStarted,
}

/// One captured log chunk for the client. Bytes are decoded UTF-8-lossily
/// into `text`; raw bytes are not recoverable through this API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    /// Stable identity; distinct repeated writes remain distinct entries.
    pub id: String,
    pub attempt: AttemptId,
    pub at: Timestamp,
    pub stream: LogStreamName,
    pub text: String,
    /// True when this entry's `text` was cut to fit the page's byte budget —
    /// the underlying chunk alone exceeded it, so the store served a prefix and
    /// advanced the cursor past the whole chunk (the dropped tail is not
    /// retrievable through this API). Distinct from `sources[].truncated`, which
    /// reports that older *lines* were pruned from the store.
    pub truncated: bool,
}

/// One per attempt this page covered, in page order — the per-attempt
/// availability accounting that makes a best-effort answer honest.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogSourceRecord {
    pub attempt: AttemptId,
    /// The node the attempt ran on; `null` only when the attempt record
    /// itself is missing from replicated state, so no node is known.
    pub node: Option<NodeId>,
    pub availability: LogAvailability,
    /// True when older lines the client asked for have been deleted: the store
    /// has lost the start of this attempt's, and this page reaches back to it. A
    /// walk over several pages is truncated if any of them is.
    pub truncated: bool,
    /// The store's oldest retained instant for this attempt, when known;
    /// advisory.
    pub earliest_available_at: Option<Timestamp>,
    /// Why the node deleted this attempt's data. `null` unless `expired`, and
    /// then `null` when the node has no record of deleting any: it was never
    /// written, or was deleted too long ago to remember.
    pub reclaimed: Option<ReclaimCause>,
    /// Human-readable detail for an `expired`/`unreachable`/`not_started`
    /// verdict; `null` for a plain `available`.
    pub reason: Option<String>,
}

// A nullable field must still be present in the response contract.
fn required_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

/// `GET /api/v1/jobs/{job}/logs` — the never-bare-array envelope (ADR 0031).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetJobLogsResponse {
    /// Ascending high-water mark, valid even when this page exhausts current output.
    #[serde(deserialize_with = "required_option")]
    pub resume_cursor: Option<String>,
    /// Whether the job can still produce output (polling is best effort).
    pub live: bool,
    pub entries: Vec<LogEntry>,
    pub sources: Vec<LogSourceRecord>,
    /// Opaque continuation token ([`LogCursor`]); `null` iff the walk is truly
    /// complete. A short page with a non-null cursor means "continue"
    /// (ListJobs precedent).
    pub next_cursor: Option<String>,
}

/// The log pagination cursor: `v1:<order>:<attempt-id>:<at_us>:<skip>`.
///
/// A content coordinate — `(attempt, at_us, skip)` — not a storage coordinate,
/// so a token minted against a live agent read stays valid if the same range
/// is one day served from a durable store (ADR 0034's forward-compatibility
/// commitment). Formatted and parsed in exactly one place, like [`JobCursor`];
/// a cursor whose `order` disagrees with the request's `order=` is a caller
/// error, checked by the handler.
///
/// `at_us` may be the walk edge sentinel ([`LogCursor::EDGE_ASC`] /
/// [`LogCursor::EDGE_DESC`]) meaning "resume `attempt` from its beginning" —
/// the coordinator maps that to an absent RPC resume before dialing, so the
/// sentinel never crosses the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogCursor {
    pub order: LogOrder,
    pub attempt: AttemptId,
    pub at_us: i64,
    pub skip: u64,
}

impl LogCursor {
    const PREFIX: &'static str = "v1:";
    /// Sentinel `at_us` for "the ascending edge" (oldest): resume from the start.
    pub const EDGE_ASC: i64 = i64::MIN;
    /// Sentinel `at_us` for "the descending edge" (newest): resume from the start.
    pub const EDGE_DESC: i64 = i64::MAX;

    /// The token for a resume position.
    pub fn format(&self) -> String {
        format!(
            "{}{}:{}:{}:{}",
            Self::PREFIX,
            self.order.as_str(),
            self.attempt,
            self.at_us,
            self.skip,
        )
    }

    /// A cursor at the walk edge of `attempt` (resume from the beginning).
    pub fn edge(order: LogOrder, attempt: AttemptId) -> LogCursor {
        LogCursor {
            order,
            attempt,
            at_us: match order {
                LogOrder::Asc => Self::EDGE_ASC,
                LogOrder::Desc => Self::EDGE_DESC,
            },
            skip: 0,
        }
    }

    /// True when this cursor addresses an attempt's edge (no resume position),
    /// rather than a chunk coordinate within it.
    pub fn is_edge(&self) -> bool {
        self.skip == 0
            && self.at_us
                == match self.order {
                    LogOrder::Asc => Self::EDGE_ASC,
                    LogOrder::Desc => Self::EDGE_DESC,
                }
    }

    /// Parse a token; anything that is not `v1:<order>:<attempt-id>:<i64>:<u64>`
    /// is a caller error.
    pub fn parse(token: &str) -> Result<LogCursor, String> {
        let rest = token
            .strip_prefix(Self::PREFIX)
            .ok_or_else(|| format!("cursor must begin with `{}`", Self::PREFIX))?;
        // `splitn(4, ':')` keeps the attempt id whole — a typed id has no `:`,
        // but pinning the field count rejects a token with extra segments.
        let mut parts = rest.splitn(4, ':');
        let order = parts
            .next()
            .ok_or_else(|| "cursor is missing its order segment".to_string())?;
        let order = LogOrder::parse(order)?;
        let attempt = parts
            .next()
            .ok_or_else(|| "cursor is missing its attempt segment".to_string())?;
        let attempt = attempt
            .parse::<AttemptId>()
            .map_err(|e| format!("invalid cursor attempt id: {e}"))?;
        let at_us = parts
            .next()
            .ok_or_else(|| "cursor is missing its at_us segment".to_string())?;
        let at_us = at_us
            .parse::<i64>()
            .map_err(|e| format!("invalid cursor at_us: {e}"))?;
        let skip = parts
            .next()
            .ok_or_else(|| "cursor is missing its skip segment".to_string())?;
        let skip = skip
            .parse::<u64>()
            .map_err(|e| format!("invalid cursor skip: {e}"))?;
        Ok(LogCursor {
            order,
            attempt,
            at_us,
            skip,
        })
    }
}

// ---------------------------------------------------------------------------
// Job usage metrics (GET /api/v1/jobs/{job}/usage) — ADR 0031's reserved
// GetJobUsage, the metrics twin of the job-logs pipeline (ADR 0034)
// ---------------------------------------------------------------------------
//
// The response mirrors GetJobLogs shape-for-shape — a samples list plus the
// same per-attempt `sources` availability accounting — because the underlying
// pipeline is identical: resolve the job's attempts from replicated state, walk
// them under a 4-RPC budget, join "where it ran" with "what data survives" into
// a per-attempt verdict. The scan direction reuses [`LogOrder`] (asc/desc), and
// the exclusive resume coordinate is the same `(at_us, skip)`; only the cursor
// type is distinct ([`UsageCursor`]), and the default `order` is `asc` (a
// chart-ordered time series, not newest-first like logs — see [`UsageCursor`]).
//
// Supersedes the invented `JobUsage`/`UsageSample` proposal in
// `web/src/api/types.ts`, exactly as the log DTOs superseded that file's
// invented `LogChunk`.

/// The availability verdict for one attempt's samples — the metrics twin of
/// [`LogAvailability`], with the identical four verdicts and semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageAvailability {
    /// Samples returned (possibly zero within the range). See `truncated`.
    Available,
    /// The node answered `UnknownAttempt`: replicated state proves the attempt
    /// ran there, so its telemetry was deleted or never written. The source
    /// record's `reclaimed` says why it was deleted, when the node knows.
    Expired,
    /// No advertised endpoint, a dial/deadline failure, or the node record is
    /// gone (decommissioned / autoscaled away). `reason` carries the detail.
    Unreachable,
    /// The attempt never reached `Running`; no RPC was made.
    NotStarted,
}

/// One resource sample for the client, mirroring the agent's stored row
/// field-for-field. Counters are cumulative — a client derives rates by
/// differencing consecutive samples, so a dropped sample loses resolution,
/// never mass.
///
/// The CPU counters carry an `_us` (microsecond-integer) suffix, a deliberate
/// divergence from the `_seconds` whole-second duration convention: these are
/// cumulative CPU-time totals a reader differences to derive utilisation, and
/// whole-second quantisation would erase sub-second deltas between adjacent
/// samples. They are integers, not instants, so the string-instant rule does
/// not apply.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct UsagePoint {
    pub attempt: AttemptId,
    pub at: Timestamp,
    /// Cumulative CPU time consumed, µs.
    pub cpu_usage_total_us: u64,
    /// Cumulative CPU time the container was throttled, µs.
    pub cpu_throttled_total_us: u64,
    /// Current resident memory.
    pub memory_used_bytes: u64,
    /// Peak resident memory over the attempt so far.
    pub memory_peak_bytes: u64,
    /// Writable-layer bytes from the disk poller's last reading.
    pub disk_writable_bytes: u64,
    /// Image bytes — constant per attempt; writable + image = disk usage.
    pub disk_image_bytes: u64,
    /// Cumulative bytes received on the container network.
    pub net_rx_bytes_total: u64,
    /// Cumulative bytes transmitted on the container network.
    pub net_tx_bytes_total: u64,
    /// Cumulative block-I/O bytes read.
    pub blkio_read_bytes_total: u64,
    /// Cumulative block-I/O bytes written.
    pub blkio_write_bytes_total: u64,
}

/// One per attempt this page covered, in page order — the metrics twin of
/// [`LogSourceRecord`], with identical fields and semantics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageSourceRecord {
    pub attempt: AttemptId,
    /// The node the attempt ran on; `null` only when the attempt record itself
    /// is missing from replicated state, so no node is known.
    pub node: Option<NodeId>,
    pub availability: UsageAvailability,
    /// True when older samples the client asked for have been deleted: the store
    /// has lost the start of this attempt's, and this page reaches back to it. A
    /// walk over several pages is truncated if any of them is.
    pub truncated: bool,
    /// The store's oldest retained instant for this attempt, when known;
    /// advisory.
    pub earliest_available_at: Option<Timestamp>,
    /// Why the node deleted this attempt's data. `null` unless `expired`, and
    /// then `null` when the node has no record of deleting any: it was never
    /// written, or was deleted too long ago to remember.
    pub reclaimed: Option<ReclaimCause>,
    /// Human-readable detail for an `expired`/`unreachable`/`not_started`
    /// verdict; `null` for a plain `available`.
    pub reason: Option<String>,
}

/// `GET /api/v1/jobs/{job}/usage` — the never-bare-array envelope (ADR 0031),
/// the metrics twin of [`GetJobLogsResponse`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetJobUsageResponse {
    pub samples: Vec<UsagePoint>,
    pub sources: Vec<UsageSourceRecord>,
    /// Opaque continuation token ([`UsageCursor`]); `null` iff the walk is
    /// truly complete. A short page with a non-null cursor means "continue"
    /// (ListJobs precedent).
    pub next_cursor: Option<String>,
}

/// The usage pagination cursor: `v1:<order>:<attempt-id>:<at_us>:<skip>`.
///
/// A distinct type from [`LogCursor`] with the same wire format and the same
/// content-coordinate `(attempt, at_us, skip)` design: a token minted against a
/// live agent read stays valid if the same range is one day served from a
/// durable store. Formatted and parsed in exactly one place; a cursor whose
/// `order` disagrees with the request's `order=` is a caller error, checked by
/// the handler.
///
/// `at_us` may be the walk edge sentinel ([`UsageCursor::EDGE_ASC`] /
/// [`UsageCursor::EDGE_DESC`]) meaning "resume `attempt` from its beginning" —
/// the coordinator maps that to an absent RPC resume before dialing, so the
/// sentinel never crosses the wire. The `order` segment reuses [`LogOrder`],
/// the shared scan direction; only the endpoint's *default* differs (usage
/// defaults `asc`, logs `desc`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageCursor {
    pub order: LogOrder,
    pub attempt: AttemptId,
    pub at_us: i64,
    pub skip: u64,
}

impl UsageCursor {
    const PREFIX: &'static str = "v1:";
    /// Sentinel `at_us` for "the ascending edge" (oldest): resume from the start.
    pub const EDGE_ASC: i64 = i64::MIN;
    /// Sentinel `at_us` for "the descending edge" (newest): resume from the start.
    pub const EDGE_DESC: i64 = i64::MAX;

    /// The token for a resume position.
    pub fn format(&self) -> String {
        format!(
            "{}{}:{}:{}:{}",
            Self::PREFIX,
            self.order.as_str(),
            self.attempt,
            self.at_us,
            self.skip,
        )
    }

    /// A cursor at the walk edge of `attempt` (resume from the beginning).
    pub fn edge(order: LogOrder, attempt: AttemptId) -> UsageCursor {
        UsageCursor {
            order,
            attempt,
            at_us: match order {
                LogOrder::Asc => Self::EDGE_ASC,
                LogOrder::Desc => Self::EDGE_DESC,
            },
            skip: 0,
        }
    }

    /// True when this cursor addresses an attempt's edge (no resume position),
    /// rather than a sample coordinate within it.
    pub fn is_edge(&self) -> bool {
        self.skip == 0
            && self.at_us
                == match self.order {
                    LogOrder::Asc => Self::EDGE_ASC,
                    LogOrder::Desc => Self::EDGE_DESC,
                }
    }

    /// Parse a token; anything that is not `v1:<order>:<attempt-id>:<i64>:<u64>`
    /// is a caller error.
    pub fn parse(token: &str) -> Result<UsageCursor, String> {
        let rest = token
            .strip_prefix(Self::PREFIX)
            .ok_or_else(|| format!("cursor must begin with `{}`", Self::PREFIX))?;
        // `splitn(4, ':')` keeps the attempt id whole — a typed id has no `:`,
        // but pinning the field count rejects a token with extra segments.
        let mut parts = rest.splitn(4, ':');
        let order = parts
            .next()
            .ok_or_else(|| "cursor is missing its order segment".to_string())?;
        let order = LogOrder::parse(order)?;
        let attempt = parts
            .next()
            .ok_or_else(|| "cursor is missing its attempt segment".to_string())?;
        let attempt = attempt
            .parse::<AttemptId>()
            .map_err(|e| format!("invalid cursor attempt id: {e}"))?;
        let at_us = parts
            .next()
            .ok_or_else(|| "cursor is missing its at_us segment".to_string())?;
        let at_us = at_us
            .parse::<i64>()
            .map_err(|e| format!("invalid cursor at_us: {e}"))?;
        let skip = parts
            .next()
            .ok_or_else(|| "cursor is missing its skip segment".to_string())?;
        let skip = skip
            .parse::<u64>()
            .map_err(|e| format!("invalid cursor skip: {e}"))?;
        Ok(UsageCursor {
            order,
            attempt,
            at_us,
            skip,
        })
    }
}

// ---------------------------------------------------------------------------
// Session and auth configuration (GET /api/v1/session, /api/v1/auth/config)
// ---------------------------------------------------------------------------

/// `GET /api/v1/auth/config` (ADR 0022) — the **public**, pre-authentication
/// description of this deployment's auth posture. A client cannot obtain a
/// credential without it: the web UI bootstraps its authorization-code + PKCE
/// login from `issuer`/`client_id`/`audience`, and a CLI learns from `mode`
/// alone whether a token is wanted at all.
///
/// The OIDC fields are **omitted**, not null, in open mode — the one place
/// this module departs from its "absent optionals as explicit null" rule, and
/// deliberately: `{"mode":"open"}` says there is no OIDC configuration, where
/// three nulls would invite a client to render an empty login form. Nothing
/// secret is exposed either way; every field here is public IdP metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetAuthConfigResponse {
    /// `"oidc"` or `"open"`.
    pub mode: String,
    /// The OIDC issuer URL; OIDC mode only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    /// The client id the UI logs in with; OIDC mode only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    /// The audience this cluster requires in an access token — the effective
    /// one (node config's `audience`, or `client_id` when it is unset), so a
    /// client never has to re-derive the default. OIDC mode only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
}

/// `GET /api/v1/session` (ADR 0022) — the resolved identity of the calling
/// request, echoed back. Authenticated like every other protected route: this
/// endpoint reports *who the credential proved you are*, so it cannot be
/// reached without one.
///
/// `bindings` + `implicit_admin` are the ADR 0023 resolved-authority
/// summary: the replicated bindings whose subject matches this actor's
/// principal or groups, reported faithfully (role + scope each, one entry
/// per matching binding). The server does not collapse them into a single
/// effective role — union semantics belong to `authz::evaluate`, and a
/// client that wants a headline can derive one.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetSessionResponse {
    /// The principal: an OIDC `sub`, `cert:<CN>` for an operator certificate,
    /// or `anonymous` in open mode. Opaque — there is no user table behind it.
    pub principal: String,
    /// Groups from the token's groups claim; `[]` for the mechanisms that
    /// carry none.
    pub groups: Vec<String>,
    /// How the principal proved itself: `"bearer"`, `"operator_cert"`, or
    /// `"open"`.
    pub auth_method: String,
    /// Display name from the token's `name` claim (ADR 0022
    /// presentation-only: read from the verified token per request, never
    /// stored, never on the replicated actor). `null` when the claim is
    /// absent or not a non-empty string, and always `null` for the
    /// operator-cert and open mechanisms.
    pub name: Option<String>,
    /// As `name`, for the token's `email` claim.
    pub email: Option<String>,
    /// The replicated bindings matching this actor, in stored order.
    pub bindings: Vec<SessionBinding>,
    /// `true` when the actor is an unscoped admin outside the bindings
    /// list: an operator certificate, or the open (auth-disabled) posture.
    pub implicit_admin: bool,
}

/// One matching binding in the session's resolved-authority summary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionBinding {
    pub role: BindingRole,
    /// Subtree root the role is scoped to; `null` = cluster-wide.
    pub scope: Option<QuotaEntityId>,
    /// The scope's path as of the read (ADR 0045); `null` when unscoped, or
    /// when the scope names an entity absent from the tree.
    pub scope_path: Option<String>,
}

/// The closed ADR 0023 role set, in wire form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BindingRole {
    Submitter,
    Operator,
    Admin,
}

// ---------------------------------------------------------------------------
// Authorization policy (GET/PUT /api/v1/authorization, ADR 0023)
// ---------------------------------------------------------------------------

/// One role binding on the wire (mirrors the `Binding` payload of
/// `UpdateAuthorization` in the command catalog).
///
/// Flat subject: exactly one of `group` / `principal` must be present —
/// serde cannot express "exactly one", so [`BindingDto::subject`] checks it
/// and the handler surfaces a violation as `INVALID_ARGUMENT`.
///
/// The write form: `scope` is a [`QuotaEntityRef`] (ADR 0045), carried
/// unresolved to the leader, which resolves it into a
/// `BindingDto<QuotaEntityId>` before proposing. Reads answer with
/// [`BindingView`], which adds the scope's path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingDto<S = QuotaEntityRef> {
    /// Group-claim subject; exactly one of `group`/`principal`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// Principal (`sub`) subject; exactly one of `group`/`principal`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
    pub role: BindingRole,
    /// Subtree root the role is scoped to, by id or path; absent = unscoped
    /// (cluster-wide).
    #[serde(default = "no_scope", skip_serializing_if = "Option::is_none")]
    pub scope: Option<S>,
}

fn no_scope<S>() -> Option<S> {
    None
}

impl<S> BindingDto<S> {
    /// The same binding scoped to `scope` — the leader's resolved id, in
    /// place of the wire reference.
    pub fn with_scope<T>(self, scope: Option<T>) -> BindingDto<T> {
        BindingDto {
            group: self.group,
            principal: self.principal,
            role: self.role,
            scope,
        }
    }
}

/// One binding as `GET /api/v1/authorization` reports it: the stored id
/// scope plus its path as of the read (ADR 0045).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindingView {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
    pub role: BindingRole,
    /// Subtree root the role is scoped to; absent = unscoped (cluster-wide).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<QuotaEntityId>,
    /// `scope`'s path as of the read; absent when unscoped, or when the scope
    /// names an entity absent from the tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_path: Option<String>,
}

impl BindingView {
    /// Project a stored binding, deriving its scope's path from `state`.
    pub fn of(b: &coppice_state::authz::Binding, state: &coppice_state::StateMachine) -> Self {
        let BindingDto {
            group,
            principal,
            role,
            scope,
        } = BindingDto::from(b);
        BindingView {
            group,
            principal,
            role,
            scope,
            scope_path: scope.and_then(|id| state.quota_entity_path(id)),
        }
    }
}

/// `GET /api/v1/authorization` — the current replicated authorization
/// policy: the full bindings list plus the groups-claim name (which lives in
/// `PolicyConfig`, not the bindings list, but travels here because the two
/// are edited as one document by `coppice-cli policy authz`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetAuthorizationResponse {
    /// The token claim group names are read from (replicated policy,
    /// ADR 0022).
    pub groups_claim: String,
    pub bindings: Vec<BindingView>,
}

/// `PUT /api/v1/authorization` — the full-replacement `UpdateAuthorization`
/// command (ADR 0023): the body's `bindings` wholly replace the replicated
/// list. `groups_claim`, when present, rides the same command and is
/// installed by the same apply, so a rename and a binding swap can never be
/// half-applied; last-writer-wins against `UpdatePolicy` like every policy
/// edit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateAuthorizationRequest {
    /// Absent = leave the current groups-claim name unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub groups_claim: Option<String>,
    pub bindings: Vec<BindingDto>,
}

/// `PUT /api/v1/authorization` response.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct UpdateAuthorizationResponse {
    /// Raft log index at which the `UpdateAuthorization` applied — bindings
    /// and any `groups_claim` rename together, since one command carries
    /// both; pair with `?min_index=` on a subsequent read for
    /// read-your-writes (ADR 0007).
    pub log_index: u64,
}

impl From<&coppice_state::authz::Role> for BindingRole {
    fn from(r: &coppice_state::authz::Role) -> Self {
        use coppice_state::authz::Role as R;
        match r {
            R::Submitter => BindingRole::Submitter,
            R::Operator => BindingRole::Operator,
            R::Admin => BindingRole::Admin,
        }
    }
}

impl From<BindingRole> for coppice_state::authz::Role {
    fn from(r: BindingRole) -> Self {
        use coppice_state::authz::Role as R;
        match r {
            BindingRole::Submitter => R::Submitter,
            BindingRole::Operator => R::Operator,
            BindingRole::Admin => R::Admin,
        }
    }
}

impl From<&coppice_state::authz::Binding> for BindingDto<QuotaEntityId> {
    fn from(b: &coppice_state::authz::Binding) -> Self {
        use coppice_state::authz::Subject;
        let (group, principal) = match &b.subject {
            Subject::Group(name) => (Some(name.clone()), None),
            Subject::Principal(sub) => (None, Some(sub.clone())),
        };
        BindingDto {
            group,
            principal,
            role: (&b.role).into(),
            scope: b.scope,
        }
    }
}

impl TryFrom<&BindingDto<QuotaEntityId>> for coppice_state::authz::Binding {
    type Error = String;

    /// Wire → domain, enforcing the exactly-one subject rule serde cannot.
    /// Empty subject strings pass through: apply owns that rejection
    /// (`InvalidAuthorization`), and pre-empting it here would fork the
    /// error vocabulary.
    fn try_from(b: &BindingDto<QuotaEntityId>) -> Result<Self, String> {
        use coppice_state::authz::{Binding, Subject};
        let subject = match (&b.group, &b.principal) {
            (Some(name), None) => Subject::Group(name.clone()),
            (None, Some(sub)) => Subject::Principal(sub.clone()),
            (Some(_), Some(_)) => {
                return Err("a binding names exactly one of `group`/`principal`, not both".into())
            }
            (None, None) => return Err("a binding names exactly one of `group`/`principal`".into()),
        };
        Ok(Binding {
            subject,
            role: b.role.into(),
            scope: b.scope,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fixture instants are seconds from the epoch, so the range check
    /// cannot fire.
    fn ts(micros: i64) -> Timestamp {
        Timestamp::from_micros(micros).expect("fixture timestamps are in range")
    }

    #[test]
    fn node_summary_serializes_to_the_contract_shape() {
        let id: NodeId = "node-00000000-0000-0000-0000-000000000001".parse().unwrap();
        let summary = NodeSummary {
            id,
            capacity: Resources {
                cpu_millis: 4000,
                memory_bytes: 8_000_000_000,
                disk_bytes: 0,
            },
            allocated: Resources {
                cpu_millis: 1000,
                memory_bytes: 1_000_000,
                disk_bytes: 0,
            },
            used: Some(Resources {
                cpu_millis: 2_500,
                memory_bytes: 3_000_000_000,
                disk_bytes: 0,
            }),
            labels: BTreeMap::from([("zone".to_string(), "a".to_string())]),
            drain: None,
            agent_draining: false,
            health: NodeHealth::Unknown,
            epoch: 3,
            last_heartbeat: None,
            running_count: 2,
            accruing_count: 1,
            preemptible_only: false,
            interruption_deadline: None,
        };

        let json = serde_json::to_value(&summary).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "id": "node-00000000-0000-0000-0000-000000000001",
                "capacity": { "cpu_millis": 4000, "memory_bytes": 8_000_000_000u64, "disk_bytes": 0 },
                "allocated": { "cpu_millis": 1000, "memory_bytes": 1_000_000, "disk_bytes": 0 },
                "used": { "cpu_millis": 2500, "memory_bytes": 3_000_000_000u64, "disk_bytes": 0 },
                "labels": { "zone": "a" },
                "drain": null,
                "agent_draining": false,
                "preemptible_only": false,
                "interruption_deadline": null,
                "health": "unknown",
                "epoch": 3,
                "last_heartbeat": null,
                "running_count": 2,
                "accruing_count": 1,
            })
        );
    }

    #[test]
    fn empty_list_serializes_as_an_empty_array() {
        let json = serde_json::to_value(ListNodesResponse { nodes: vec![] }).unwrap();
        assert_eq!(json, serde_json::json!({ "nodes": [] }));
    }

    #[test]
    fn overview_serializes_to_the_contract_shape() {
        let cluster: ClusterId = "cluster-00000000-0000-0000-0000-000000000001"
            .parse()
            .unwrap();
        let response = GetClusterOverviewResponse {
            cluster_id: cluster,
            queue: QueueStats {
                depth: 2,
                accruing: 1,
                drain_rate_per_minute: None,
                arrival_rate_per_minute: None,
                oldest_queued_age_seconds: Some(5),
                by_state: JobPhase::ALL
                    .iter()
                    .map(|phase| {
                        let count = u32::from(matches!(
                            phase,
                            JobPhase::Queued | JobPhase::Accruing | JobPhase::Preparing
                        ));
                        (*phase, count)
                    })
                    .collect(),
                history: vec![QueueSample {
                    t: ts(10),
                    depth: 1,
                    drained_per_minute: 2.0,
                    arrived_per_minute: 4.0,
                }],
            },
            capacity: ClusterCapacity {
                nodes: NodeCounts {
                    total: 1,
                    open: 1,
                    lost: 0,
                },
                capacity: Resources {
                    cpu_millis: 4000,
                    memory_bytes: 0,
                    disk_bytes: 0,
                },
                allocated: Resources {
                    cpu_millis: 0,
                    memory_bytes: 0,
                    disk_bytes: 0,
                },
                // Nothing reported: `used` is absent, never a zero vector
                // (ADR 0039), and the coverage pair says so.
                used: None,
                reporting_nodes: 0,
                total_nodes: 1,
                history: vec![CapacitySample {
                    t: ts(4_970_000),
                    capacity: Resources {
                        cpu_millis: 4000,
                        memory_bytes: 0,
                        disk_bytes: 0,
                    },
                    allocated: Resources {
                        cpu_millis: 0,
                        memory_bytes: 0,
                        disk_bytes: 0,
                    },
                    used: None,
                    reporting_nodes: 0,
                    total_nodes: 1,
                }],
            },
        };

        let json = serde_json::to_value(&response).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "cluster_id": "cluster-00000000-0000-0000-0000-000000000001",
                "queue": {
                    // One queued job plus one accruing: `depth` spans both.
                    "depth": 2,
                    "accruing": 1,
                    // A window with no coverage keeps `null` rates — never a
                    // fabricated 0.0 (see `QueueStats`).
                    "drain_rate_per_minute": null,
                    "arrival_rate_per_minute": null,
                    "oldest_queued_age_seconds": 5,
                    // Every phase is present, zeros included, in lifecycle order.
                    "by_state": {
                        "submitted": 0,
                        "accepted": 0,
                        "queued": 1,
                        "accruing": 1,
                        "preparing": 1,
                        "running": 0,
                        "finalizing": 0,
                        "succeeded": 0,
                        "failed": 0,
                        "aborted": 0,
                    },
                    "history": [{
                        "t": "1970-01-01T00:00:00.000010Z",
                        "depth": 1,
                        "drained_per_minute": 2.0,
                        "arrived_per_minute": 4.0,
                    }],
                },
                "capacity": {
                    "nodes": { "total": 1, "open": 1, "lost": 0 },
                    "capacity": { "cpu_millis": 4000, "memory_bytes": 0, "disk_bytes": 0 },
                    "allocated": { "cpu_millis": 0, "memory_bytes": 0, "disk_bytes": 0 },
                    // Absence, not zero: no node is reporting usage (ADR 0039),
                    // and the current figure carries its coverage the same way
                    // a history sample does.
                    "used": null,
                    "reporting_nodes": 0,
                    "total_nodes": 1,
                    "history": [{
                        "t": "1970-01-01T00:00:04.970000Z",
                        "capacity": { "cpu_millis": 4000, "memory_bytes": 0, "disk_bytes": 0 },
                        "allocated": { "cpu_millis": 0, "memory_bytes": 0, "disk_bytes": 0 },
                        "used": null,
                        "reporting_nodes": 0,
                        "total_nodes": 1,
                    }],
                },
            })
        );
    }

    /// The flattened tag: a payload-free kind serializes to just the
    /// identity triple plus `kind`, and unit variants round-trip.
    #[test]
    fn timeline_event_kinds_flatten_without_payload_noise() {
        let event = TimelineEvent {
            index: 9,
            ordinal: 0,
            at: ts(42),
            body: TimelineEventBody::PolicyUpdated,
        };
        let json = serde_json::to_value(&event).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "index": 9,
                "ordinal": 0,
                "at": "1970-01-01T00:00:00.000042Z",
                "kind": "policy_updated",
            })
        );
        let back: TimelineEvent = serde_json::from_value(json).unwrap();
        assert_eq!(back.body, TimelineEventBody::PolicyUpdated);
    }

    #[test]
    fn minimal_submit_request_deserializes_with_defaults() {
        let job = JobId::new();
        let entity = QuotaEntityId::new();
        let req: JobSubmission = serde_json::from_value(serde_json::json!({
            "job": job.to_string(),
            "image": "busybox",
            "command": ["run"],
            "requests": { "cpu_millis": 1000, "memory_bytes": 0, "disk_bytes": 0 },
            "quota_entity": entity.to_string(),
        }))
        .expect("minimal request");

        assert_eq!(req.job, job);
        assert_eq!(req.quota_entity, QuotaEntityRef::Id(entity));
        assert_eq!(req.priority, PriorityClass(0));
        assert_eq!(req.max_runtime_seconds, None);
        assert!(req.entrypoint.is_none());
        assert!(req.retry.is_none());
        assert!(req.env.is_empty());
    }

    #[test]
    fn submit_request_carries_an_explicit_env_map() {
        let req: JobSubmission = serde_json::from_value(serde_json::json!({
            "job": JobId::new().to_string(),
            "image": "busybox",
            "command": ["run"],
            "requests": { "cpu_millis": 1000, "memory_bytes": 0, "disk_bytes": 0 },
            "quota_entity": QuotaEntityId::new().to_string(),
            "env": { "RUST_LOG": "info", "EMPTY": "" },
        }))
        .expect("request with env");

        assert_eq!(
            req.env,
            JobEnv::from([
                ("EMPTY".to_string(), String::new()),
                ("RUST_LOG".to_string(), "info".to_string()),
            ])
        );
    }

    #[test]
    fn submit_request_requires_its_core_fields() {
        // Omitting a required field (here `requests`) is a deserialization
        // error, not a silent default — the DTO owns required-ness, unlike
        // proto3 JSON where every field is optional on the wire.
        let result: Result<JobSubmission, _> = serde_json::from_value(serde_json::json!({
            "job": JobId::new().to_string(),
            "image": "busybox",
            "command": ["run"],
            "quota_entity": QuotaEntityId::new().to_string(),
        }));
        assert!(result.is_err());
    }

    #[test]
    fn submit_request_rejects_unknown_fields_at_every_level() {
        let base = serde_json::json!({
            "job": JobId::new().to_string(),
            "image": "busybox",
            "command": ["run"],
            "requests": { "cpu_millis": 1000, "memory_bytes": 0, "disk_bytes": 0 },
            "quota_entity": QuotaEntityId::new().to_string(),
        });

        // A top-level typo would otherwise silently default the real field.
        let mut typo = base.clone();
        typo["max_runtme_seconds"] = serde_json::json!(3_600);
        assert!(serde_json::from_value::<JobSubmission>(typo).is_err());

        // Wrong casing is the same failure mode, not an alias.
        let mut cased = base.clone();
        cased["maxRuntimeSeconds"] = serde_json::json!(3_600);
        assert!(serde_json::from_value::<JobSubmission>(cased).is_err());

        // Nested request objects are strict too.
        let mut nested = base;
        nested["requests"]["cpu_milis"] = serde_json::json!(1);
        assert!(serde_json::from_value::<JobSubmission>(nested).is_err());
    }

    #[test]
    fn a_submission_is_a_list_of_jobs_and_nothing_else() {
        let job = serde_json::json!({
            "job": JobId::new().to_string(),
            "image": "busybox",
            "command": ["run"],
            "requests": { "cpu_millis": 1000, "memory_bytes": 0, "disk_bytes": 0 },
            "quota_entity": QuotaEntityId::new().to_string(),
        });
        let req: SubmitJobsRequest =
            serde_json::from_value(serde_json::json!({ "jobs": [job.clone(), job.clone()] }))
                .expect("a list of jobs");
        assert_eq!(req.jobs.len(), 2);

        // A bare job — the pre-ADR 0048 body — is not a submission.
        assert!(serde_json::from_value::<SubmitJobsRequest>(job.clone()).is_err());
        // Nor is a submission with a stray top-level key.
        assert!(serde_json::from_value::<SubmitJobsRequest>(
            serde_json::json!({ "jobs": [job], "defaults": {} })
        )
        .is_err());
    }

    #[test]
    fn submit_response_serializes_ids_bare_and_ints_as_numbers() {
        let job: JobId = "job-00000000-0000-0000-0000-000000000001".parse().unwrap();
        let json = serde_json::to_value(SubmitJobsResponse {
            jobs: vec![
                JobOutcome::submitted(job),
                JobOutcome::already_submitted(job),
                JobOutcome::refused(job, crate::ItemFault::Invalid, "missing command"),
                JobOutcome::unknown(job, "leader lost"),
            ],
            log_index: 7,
        })
        .unwrap();
        let id = "job-00000000-0000-0000-0000-000000000001";
        assert_eq!(
            json,
            serde_json::json!({
                "jobs": [
                    { "job": id, "status": "submitted" },
                    { "job": id, "status": "already_submitted" },
                    { "job": id, "status": "refused", "code": "INVALID_ARGUMENT",
                      "message": "missing command" },
                    { "job": id, "status": "unknown", "code": "UNAVAILABLE",
                      "message": "leader lost" },
                ],
                "log_index": 7,
            })
        );
    }

    // ---- job list ---------------------------------------------------------

    fn parse_filter(json: serde_json::Value) -> Result<JobFilter, serde_json::Error> {
        serde_json::from_value(json)
    }

    #[test]
    fn every_leaf_deserializes_from_the_contract_json() {
        let job = JobId::new().to_string();
        let entity = QuotaEntityId::new().to_string();
        let node = NodeId::new().to_string();
        let cases = serde_json::json!([
            {"all": [{"phase": {"in": ["queued"]}}]},
            {"any": [{"search": "x"}]},
            {"not": {"search": "x"}},
            {"phase": {"in": ["queued", "running"]}},
            {"entity": {"ref": entity, "scope": "subtree"}},
            {"entity": {"ref": entity}},
            {"entity": {"ref": "acme/eng", "scope": "exact"}},
            {"node": node},
            {"image": {"contains": "alpine"}},
            {"image": {"equals": "alpine:3"}},
            {"id": {"in": [job]}},
            {"search": "needle"},
            {"submitted": {"after": "2026-07-16T00:00:00.000000Z"}},
            {"requests": {"resource": "cpu_millis", "min": 1000}},
        ]);
        for case in cases.as_array().unwrap() {
            let filter = parse_filter(case.clone()).expect("leaf parses");
            filter.validate().expect("leaf validates");
        }
    }

    #[test]
    fn entity_scope_defaults_to_subtree() {
        let entity = QuotaEntityId::new().to_string();
        let filter = parse_filter(serde_json::json!({"entity": {"ref": entity}})).unwrap();
        match filter {
            JobFilter::Entity(e) => assert_eq!(e.scope, EntityScope::Subtree),
            other => panic!("expected entity, got {other:?}"),
        }
    }

    /// ADR 0045: the leaf's key is `ref`, which takes an id or a path; the old
    /// `id` key and a malformed path are both parse errors.
    #[test]
    fn the_entity_leaf_takes_a_ref_and_refuses_the_old_key() {
        let id = QuotaEntityId::new();
        let by_id = parse_filter(serde_json::json!({"entity": {"ref": id.to_string()}})).unwrap();
        let JobFilter::Entity(by_id) = by_id else {
            panic!("expected entity");
        };
        assert_eq!(by_id.id(), Some(id));
        let by_path = parse_filter(serde_json::json!({"entity": {"ref": "acme/eng"}})).unwrap();
        let JobFilter::Entity(by_path) = by_path else {
            panic!("expected entity");
        };
        assert_eq!(by_path.entity.as_path().unwrap().as_str(), "acme/eng");
        assert_eq!(by_path.id(), None);
        assert!(parse_filter(serde_json::json!({"entity": {"id": id.to_string()}})).is_err());
        assert!(parse_filter(serde_json::json!({"entity": {"ref": "acme//eng"}})).is_err());
    }

    /// Paths resolve against the view to ids; an unknown id is left alone
    /// (it matches nothing), an unresolvable path is an error.
    #[test]
    fn resolving_entity_refs_rewrites_paths_and_refuses_unknown_ones() {
        let mut state = coppice_state::StateMachine::default();
        let (acme, eng) = (QuotaEntityId::new(), QuotaEntityId::new());
        for (entity, parent, name) in [(acme, None, "acme"), (eng, Some(acme), "eng")] {
            state
                .apply(&coppice_state::Command::ConfigureQuotaEntity(
                    coppice_state::command::ConfigureQuotaEntity {
                        entity,
                        parent,
                        name: name.into(),
                        quota: coppice_core::quota::CostUnits(1),
                        actor: None,
                        updated_at: ts(1),
                        preemptible: None,
                    },
                ))
                .unwrap();
        }
        let unknown = QuotaEntityId::new();
        let mut filter = parse_filter(serde_json::json!({"any": [
            {"entity": {"ref": "acme/eng"}},
            {"not": {"entity": {"ref": unknown.to_string(), "scope": "exact"}}},
        ]}))
        .unwrap();
        filter.resolve_entity_refs(&state).unwrap();
        let JobFilter::Any(leaves) = &filter else {
            panic!("expected any");
        };
        let JobFilter::Entity(first) = &leaves[0] else {
            panic!("expected entity");
        };
        assert_eq!(first.id(), Some(eng));
        let JobFilter::Not(inner) = &leaves[1] else {
            panic!("expected not");
        };
        let JobFilter::Entity(second) = inner.as_ref() else {
            panic!("expected entity");
        };
        assert_eq!(second.id(), Some(unknown));

        let mut typo = parse_filter(serde_json::json!({"entity": {"ref": "acme/eng/x"}})).unwrap();
        let err = typo.resolve_entity_refs(&state).unwrap_err();
        assert!(err.contains("acme/eng/x"), "{err}");
    }

    #[test]
    fn a_metadata_leaf_is_presence_or_exact_equality() {
        let presence = parse_filter(serde_json::json!({"metadata": {"key": "k"}})).unwrap();
        let JobFilter::Metadata(presence) = presence else {
            panic!("expected a metadata leaf");
        };
        assert_eq!(presence.equals, None);

        let equality =
            parse_filter(serde_json::json!({"metadata": {"key": "k", "equals": ""}})).unwrap();
        let JobFilter::Metadata(equality) = equality else {
            panic!("expected a metadata leaf");
        };
        // The empty string is an operand, not an absent one: `""` is a legal
        // stored value, so asking for it must stay distinct from presence.
        assert_eq!(equality.equals, Some(String::new()));

        assert_eq!(JobFilter::Metadata(presence).validate(), Ok(()));
        assert_eq!(JobFilter::Metadata(equality).validate(), Ok(()));

        // Nothing but a string is an operand.
        assert!(parse_filter(serde_json::json!({"metadata": {"key": "k", "equals": 1}})).is_err());
        // A literal `null` is the absent operand, i.e. presence — there is
        // no null value to ask for any more.
        let null_operand =
            parse_filter(serde_json::json!({"metadata": {"key": "k", "equals": null}})).unwrap();
        let JobFilter::Metadata(null_operand) = null_operand else {
            panic!("expected a metadata leaf");
        };
        assert_eq!(null_operand.equals, None);
        // And no other operator exists.
        assert!(
            parse_filter(serde_json::json!({"metadata": {"key": "k", "matches": "^x"}})).is_err()
        );
    }

    #[test]
    fn a_metadata_leaf_key_is_checked_against_the_stored_key_rules() {
        let bad = parse_filter(serde_json::json!({"metadata": {"key": "has space"}})).unwrap();
        let err = bad.validate().unwrap_err();
        assert!(err.contains("`metadata.key` is invalid"), "{err}");
        assert!(err.contains("outside the allowed set"), "{err}");
    }

    #[test]
    fn a_metadata_leaf_counts_as_one_node_against_the_cap() {
        // Whatever it carries, the leaf is one node — the operand is
        // bounded, so nothing about it scales with the tree.
        let leaves: Vec<serde_json::Value> = (0..MAX_FILTER_NODES - 1)
            .map(|_| serde_json::json!({"metadata": {"key": "k", "equals": "x"}}))
            .collect();
        let at_cap = parse_filter(serde_json::json!({ "all": leaves.clone() })).unwrap();
        assert_eq!(at_cap.validate(), Ok(()));

        let mut over = leaves;
        over.push(serde_json::json!({"metadata": {"key": "k"}}));
        let over = parse_filter(serde_json::json!({ "all": over })).unwrap();
        assert!(over.validate().is_err());
    }

    #[test]
    fn a_metadata_patch_body_defaults_both_halves_and_catches_contradictions() {
        let empty: UpdateJobMetadataRequest = serde_json::from_str("{}").unwrap();
        assert_eq!(empty, UpdateJobMetadataRequest::default());
        assert_eq!(empty.validate(), Ok(()));

        let contradictory: UpdateJobMetadataRequest =
            serde_json::from_str(r#"{"set":{"k":"v"},"unset":["k"]}"#).unwrap();
        assert!(contradictory
            .validate()
            .unwrap_err()
            .contains("both `set` and `unset`"));

        let repeated: UpdateJobMetadataRequest =
            serde_json::from_str(r#"{"unset":["k","k"]}"#).unwrap();
        assert!(repeated.validate().unwrap_err().contains("more than once"));

        // `deny_unknown_fields`, like every other write body here.
        assert!(serde_json::from_str::<UpdateJobMetadataRequest>(r#"{"sett":{}}"#).is_err());
        // The replacement's `metadata` is required, so an empty body fails.
        assert!(serde_json::from_str::<ReplaceJobMetadataRequest>("{}").is_err());
    }

    #[test]
    fn unknown_keys_and_variants_are_rejected() {
        // An unknown top-level variant (the `label` ADR 0031 reserved and
        // ADR 0042 replaced with `metadata`, or a typo).
        assert!(parse_filter(serde_json::json!({"label": "x"})).is_err());
        // A two-key object is not a single externally-tagged variant.
        assert!(parse_filter(serde_json::json!({"any": [], "all": []})).is_err());
        // An unknown field inside a leaf struct.
        assert!(parse_filter(serde_json::json!({"phase": {"in": ["queued"], "x": 1}})).is_err());
        // An unknown phase value.
        assert!(parse_filter(serde_json::json!({"phase": {"in": ["nope"]}})).is_err());
        // A malformed id.
        assert!(parse_filter(serde_json::json!({"id": {"in": ["not-a-job"]}})).is_err());
    }

    #[test]
    fn image_requires_exactly_one_op() {
        // Two ops in one object → not a single-variant enum.
        assert!(
            parse_filter(serde_json::json!({"image": {"contains": "a", "equals": "b"}})).is_err()
        );
    }

    #[test]
    fn validate_rejects_empty_lists() {
        assert!(parse_filter(serde_json::json!({"all": []}))
            .unwrap()
            .validate()
            .is_err());
        assert!(parse_filter(serde_json::json!({"any": []}))
            .unwrap()
            .validate()
            .is_err());
        assert!(parse_filter(serde_json::json!({"phase": {"in": []}}))
            .unwrap()
            .validate()
            .is_err());
        assert!(parse_filter(serde_json::json!({"id": {"in": []}}))
            .unwrap()
            .validate()
            .is_err());
    }

    #[test]
    fn validate_enforces_the_depth_cap() {
        // 8 `not`s wrapping a leaf = depth 9 > 8.
        let mut inner = JobFilter::Search("x".to_string());
        for _ in 0..8 {
            inner = JobFilter::Not(Box::new(inner));
        }
        assert!(inner.validate().is_err());
        // One fewer is exactly at the cap.
        let mut ok = JobFilter::Search("x".to_string());
        for _ in 0..7 {
            ok = JobFilter::Not(Box::new(ok));
        }
        assert!(ok.validate().is_ok());
    }

    #[test]
    fn validate_enforces_the_node_cap() {
        // `all` (1 node) + 64 leaves = 65 > 64.
        let leaves = (0..64)
            .map(|_| JobFilter::Search("x".to_string()))
            .collect();
        assert!(JobFilter::All(leaves).validate().is_err());
        // 63 leaves = 64 nodes, exactly the cap.
        let leaves = (0..63)
            .map(|_| JobFilter::Search("x".to_string()))
            .collect();
        assert!(JobFilter::All(leaves).validate().is_ok());
    }

    #[test]
    fn validate_enforces_bound_rules() {
        // submitted needs at least one bound.
        assert!(parse_filter(serde_json::json!({"submitted": {}}))
            .unwrap()
            .validate()
            .is_err());
        // after must not be later than before.
        assert!(parse_filter(serde_json::json!({
            "submitted": {"after": "2026-07-16T02:00:00.000000Z", "before": "2026-07-16T01:00:00.000000Z"}
        }))
        .unwrap()
        .validate()
        .is_err());
        // requests needs at least one bound.
        assert!(
            parse_filter(serde_json::json!({"requests": {"resource": "disk_bytes"}}))
                .unwrap()
                .validate()
                .is_err()
        );
        // min must not exceed max.
        assert!(parse_filter(serde_json::json!({
            "requests": {"resource": "memory_bytes", "min": 10, "max": 5}
        }))
        .unwrap()
        .validate()
        .is_err());
    }

    #[test]
    fn cursor_round_trips_and_rejects_garbage() {
        let id: JobId = "job-00000000-0000-0000-0000-000000000007".parse().unwrap();
        let token = JobCursor::format(id);
        assert_eq!(token, "v1:job-00000000-0000-0000-0000-000000000007");
        assert_eq!(JobCursor::parse(&token).unwrap(), id);
        // Missing version prefix.
        assert!(JobCursor::parse("job-00000000-0000-0000-0000-000000000007").is_err());
        // Right prefix, unparseable id.
        assert!(JobCursor::parse("v1:not-a-job").is_err());
    }

    #[test]
    fn timeline_cursor_round_trips_and_rejects_garbage() {
        let token = TimelineCursor::format((42, 3));
        assert_eq!(token, "v1:42:3");
        assert_eq!(TimelineCursor::parse(&token).unwrap(), (42, 3));
        // Missing version prefix.
        assert!(TimelineCursor::parse("42:3").is_err());
        // Right prefix, missing the ordinal separator.
        assert!(TimelineCursor::parse("v1:42").is_err());
        // Right shape, non-numeric components.
        assert!(TimelineCursor::parse("v1:foo:3").is_err());
        assert!(TimelineCursor::parse("v1:42:bar").is_err());
        // A negative ordinal is not a u32.
        assert!(TimelineCursor::parse("v1:42:-1").is_err());
    }

    #[test]
    fn job_summary_serializes_to_the_contract_shape() {
        let id: JobId = "job-00000000-0000-0000-0000-000000000001".parse().unwrap();
        let attempt: AttemptId = "attempt-00000000-0000-0000-0000-000000000002"
            .parse()
            .unwrap();
        let node: NodeId = "node-00000000-0000-0000-0000-000000000003".parse().unwrap();
        let entity: QuotaEntityId = "quota-00000000-0000-0000-0000-000000000004"
            .parse()
            .unwrap();
        let summary = JobSummary {
            id,
            state: JobStateKind::Attempting,
            attempt: Some(attempt),
            image: "alpine:3".to_string(),
            quota_entity: entity,
            quota_entity_path: "acme/team-a".to_string(),
            priority: PriorityClass(1),
            submitted_at: ts(9_500_000),
            submitted_by: Some("user-42".to_string()),
            terminal_at: None,
            node: Some(node),
            attempt_state: Some(AttemptState::Accruing),
            funding_fraction: Some(0.5),
            cost_ucu: Some(42),
            outcome: None,
            metadata: JobMetadata::from([
                ("name".to_string(), "nightly-train".to_string()),
                ("attempt.count".to_string(), "3".to_string()),
            ]),
        };
        let json = serde_json::to_value(&summary).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "id": "job-00000000-0000-0000-0000-000000000001",
                "state": "attempting",
                "attempt": "attempt-00000000-0000-0000-0000-000000000002",
                "image": "alpine:3",
                "quota_entity": "quota-00000000-0000-0000-0000-000000000004",
                "quota_entity_path": "acme/team-a",
                "priority": 1,
                "submitted_at": "1970-01-01T00:00:09.500000Z",
                "submitted_by": "user-42",
                // Absent optionals are explicit null, never omitted.
                "terminal_at": null,
                "node": "node-00000000-0000-0000-0000-000000000003",
                "attempt_state": "accruing",
                "funding_fraction": 0.5,
                "cost_ucu": 42,
                "outcome": null,
                // ADR 0042: always present, an object, key-ordered.
                "metadata": { "attempt.count": "3", "name": "nightly-train" },
            })
        );
    }

    #[test]
    fn list_jobs_response_carries_an_explicit_null_cursor() {
        let json = serde_json::to_value(ListJobsResponse {
            jobs: vec![],
            next_cursor: None,
        })
        .unwrap();
        assert_eq!(json, serde_json::json!({ "jobs": [], "next_cursor": null }));
    }

    // ---- quota entities ---------------------------------------------------

    #[test]
    fn quota_entity_node_serializes_to_the_contract_shape() {
        let id: QuotaEntityId = "quota-00000000-0000-0000-0000-000000000001"
            .parse()
            .unwrap();
        let parent: QuotaEntityId = "quota-00000000-0000-0000-0000-000000000002"
            .parse()
            .unwrap();
        let node = QuotaEntityNode {
            id,
            name: "platform".to_string(),
            path: "acme/platform".to_string(),
            parent: Some(parent),
            origin: QuotaEntityOrigin::Configured,
            principal: None,
            quota_ucu: 1_000_000,
            usage_ucu: 500_000,
            over_quota_ratio: 0.5,
            penalty: 1.0,
            created_at: ts(1_000_000),
            updated_at: ts(9_000_000),
            queued_count: 3,
            running_count: 2,
            preemptible: true,
        };
        let json = serde_json::to_value(&node).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "id": "quota-00000000-0000-0000-0000-000000000001",
                "name": "platform",
                "path": "acme/platform",
                "parent": "quota-00000000-0000-0000-0000-000000000002",
                "preemptible": true,
                "origin": "configured",
                "principal": null,
                "quota_ucu": 1_000_000,
                "usage_ucu": 500_000,
                "over_quota_ratio": 0.5,
                "penalty": 1.0,
                "created_at": "1970-01-01T00:00:01.000000Z",
                "updated_at": "1970-01-01T00:00:09.000000Z",
                "queued_count": 3,
                "running_count": 2,
            })
        );
    }

    #[test]
    fn infinite_over_quota_ratio_serializes_as_null() {
        // Zero quota with nonzero usage is infinitely over — JSON has no
        // infinity, and serde renders a non-finite float as null.
        let id: QuotaEntityId = "quota-00000000-0000-0000-0000-000000000001"
            .parse()
            .unwrap();
        let view = QuotaEntityView {
            id,
            name: "root".to_string(),
            path: "root".to_string(),
            parent: None,
            quota_ucu: 0,
            usage_ucu: 1,
            over_quota_ratio: f64::INFINITY,
            penalty: f64::INFINITY,
        };
        let json = serde_json::to_value(&view).unwrap();
        assert_eq!(json["over_quota_ratio"], serde_json::Value::Null);
        assert_eq!(json["penalty"], serde_json::Value::Null);
        assert_eq!(json["parent"], serde_json::Value::Null);
    }

    #[test]
    fn null_quota_floats_round_trip_back_to_infinity() {
        // The wire `null` must read back as infinity, or a client decoding
        // these DTOs (`coppice quota list`/`show`) fails on a perfectly valid
        // cluster state: a zero-quota entity with nonzero usage.
        let id: QuotaEntityId = "quota-00000000-0000-0000-0000-000000000001"
            .parse()
            .unwrap();
        let node = QuotaEntityNode {
            id,
            name: "root".to_string(),
            path: "root".to_string(),
            parent: None,
            origin: QuotaEntityOrigin::Configured,
            principal: None,
            quota_ucu: 0,
            usage_ucu: 1,
            over_quota_ratio: f64::INFINITY,
            penalty: f64::INFINITY,
            created_at: ts(1_000_000),
            updated_at: ts(2_000_000),
            queued_count: 1,
            running_count: 0,
            preemptible: true,
        };
        let json = serde_json::to_value(&node).unwrap();
        assert_eq!(json["over_quota_ratio"], serde_json::Value::Null);
        assert_eq!(json["penalty"], serde_json::Value::Null);
        let back: QuotaEntityNode = serde_json::from_value(json).unwrap();
        assert_eq!(back.over_quota_ratio, f64::INFINITY);
        assert_eq!(back.penalty, f64::INFINITY);

        // A finite value is untouched by the same reader.
        let finite = QuotaEntityNode {
            over_quota_ratio: 2.5,
            penalty: 6.25,
            ..node
        };
        let json = serde_json::to_value(&finite).unwrap();
        assert_eq!(json["over_quota_ratio"], serde_json::json!(2.5));
        let back: QuotaEntityNode = serde_json::from_value(json).unwrap();
        assert_eq!(back.over_quota_ratio, 2.5);
        assert_eq!(back.penalty, 6.25);

        // The same on the chain view and the penalty-chain link/product.
        let view: QuotaEntityView = serde_json::from_value(serde_json::json!({
            "id": id.to_string(),
            "name": "root",
            "path": "root",
            "parent": null,
            "quota_ucu": 0,
            "usage_ucu": 1,
            "over_quota_ratio": null,
            "penalty": null,
        }))
        .unwrap();
        assert_eq!(view.over_quota_ratio, f64::INFINITY);
        assert_eq!(view.penalty, f64::INFINITY);

        let queue: QueuePositionExplainer = serde_json::from_value(serde_json::json!({
            "multiplier": 1.0,
            "penalty_chain": [{
                "entity": id.to_string(),
                "name": "root",
                "path": "root",
                "usage_ucu": 1,
                "quota_ucu": 0,
                "over_quota_ratio": null,
                "penalty": null,
            }],
            "penalty_product": null,
            "age_seconds": 12,
        }))
        .unwrap();
        assert_eq!(queue.penalty_chain[0].over_quota_ratio, f64::INFINITY);
        assert_eq!(queue.penalty_chain[0].penalty, f64::INFINITY);
        assert_eq!(queue.penalty_product, f64::INFINITY);
    }

    #[test]
    fn list_quota_entities_is_an_object_envelope() {
        // ADR 0031: a list response is an object, never a bare array, even
        // though `types.ts` types this one as `QuotaEntityNode[]`.
        let json = serde_json::to_value(ListQuotaEntitiesResponse { entities: vec![] }).unwrap();
        assert_eq!(json, serde_json::json!({ "entities": [] }));
    }

    #[test]
    fn quota_entity_stats_serve_unbacked_fields_as_null_and_empty() {
        let stats = QuotaEntityStats {
            by_state: JobPhase::ALL.iter().map(|p| (*p, 0)).collect(),
            oldest_queued_age_seconds: None,
            burn_rate_ucu_per_second: 0,
            charged_ucu_24h: None,
            usage_history: vec![],
        };
        let json = serde_json::to_value(&stats).unwrap();
        // Unbacked stats are honest null / empty, never a fabricated 0.
        assert_eq!(json["charged_ucu_24h"], serde_json::Value::Null);
        assert_eq!(json["usage_history"], serde_json::json!([]));
        assert_eq!(json["oldest_queued_age_seconds"], serde_json::Value::Null);
    }

    #[test]
    fn configure_request_requires_entity_and_rejects_unknown_fields() {
        let entity = QuotaEntityId::new();
        // Minimal body: entity + name + quota_ucu; parent defaults to null.
        let req: ConfigureQuotaEntityRequest = serde_json::from_value(serde_json::json!({
            "entity": entity.to_string(),
            "name": "team",
            "quota_ucu": 1000,
        }))
        .expect("minimal configure request");
        assert_eq!(req.entity, entity);
        assert!(req.parent.is_none());
        assert_eq!(req.quota_ucu, 1000);

        // `parent` takes a ref: an id or a path (ADR 0045).
        let under: ConfigureQuotaEntityRequest = serde_json::from_value(serde_json::json!({
            "entity": entity.to_string(),
            "parent": "acme/eng",
            "name": "team",
            "quota_ucu": 1000,
        }))
        .expect("parent by path");
        assert_eq!(
            under.parent.unwrap().as_path().unwrap().as_str(),
            "acme/eng"
        );

        // The client-minted id is required (ADR 0026 idempotency identity),
        // unlike `types.ts`'s nullable `entity`.
        let missing_entity: Result<ConfigureQuotaEntityRequest, _> =
            serde_json::from_value(serde_json::json!({ "name": "team", "quota_ucu": 1000 }));
        assert!(missing_entity.is_err());

        // A typo must be INVALID_ARGUMENT, not a silent default.
        let typo: Result<ConfigureQuotaEntityRequest, _> = serde_json::from_value(
            serde_json::json!({ "entity": entity.to_string(), "name": "t", "quota_ucu": 1, "quotaUcu": 2 }),
        );
        assert!(typo.is_err());
    }

    #[test]
    fn configure_response_serializes_id_bare_and_index_as_number() {
        let entity: QuotaEntityId = "quota-00000000-0000-0000-0000-000000000001"
            .parse()
            .unwrap();
        let json = serde_json::to_value(ConfigureQuotaEntityResponse {
            entity,
            path: "acme/eng".to_string(),
            log_index: 7,
        })
        .unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "entity": "quota-00000000-0000-0000-0000-000000000001",
                "path": "acme/eng",
                "log_index": 7,
            })
        );
    }

    #[test]
    fn cost_report_serializes_snake_case_with_explicit_nulls() {
        let report = CostReport {
            rate_ucu_per_second: 1_000_000,
            rate_breakdown: RateBreakdown {
                cpu: 1_000_000,
                memory: 0,
                disk: 0,
            },
            priority_multiplier: 2.0,
            unbounded_multiplier: 1.0,
            effective_rate_ucu_per_second: 2_000_000,
            charge_window_seconds: 3600,
            charge_window_is_default: false,
            estimated_ucu: 7_200_000_000,
            charged_ucu: 0,
            refund_fraction: 0.75,
            actual_ucu: None,
            true_up: None,
            preemptible_multiplier: 1.0,
        };
        let json = serde_json::to_value(&report).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "rate_ucu_per_second": 1_000_000,
                "rate_breakdown": { "cpu": 1_000_000, "memory": 0, "disk": 0 },
                "priority_multiplier": 2.0,
                "unbounded_multiplier": 1.0,
                "preemptible_multiplier": 1.0,
                "effective_rate_ucu_per_second": 2_000_000,
                "charge_window_seconds": 3600,
                "charge_window_is_default": false,
                "estimated_ucu": 7_200_000_000u64,
                "charged_ucu": 0,
                "refund_fraction": 0.75,
                // Absent-data fields are explicit null, never omitted.
                "actual_ucu": null,
                "true_up": null,
            })
        );
    }

    #[test]
    fn true_up_view_renders_its_kind_snake_case() {
        let json = serde_json::to_value(TrueUpView {
            kind: TrueUpKind::Refund,
            amount_ucu: 42,
        })
        .unwrap();
        assert_eq!(
            json,
            serde_json::json!({ "kind": "refund", "amount_ucu": 42 })
        );
    }

    #[test]
    fn terminal_outcome_carries_kind_class_and_exit_code() {
        let outcome: AttemptOutcome = (&attempt::AttemptOutcome::Exited { code: 3 }).into();
        let json = serde_json::to_value(outcome).unwrap();
        assert_eq!(
            json,
            serde_json::json!({ "kind": "exited", "exit_code": 3, "class": "user_error" })
        );

        // `exit_code` is an optional property, omitted — not null — when
        // the kind has none.
        let json =
            serde_json::to_value(AttemptOutcome::from(&attempt::AttemptOutcome::NodeLost)).unwrap();
        assert_eq!(
            json,
            serde_json::json!({ "kind": "node_lost", "class": "platform" })
        );
    }
    #[test]
    fn log_contract_requires_identity_liveness_and_nullable_resume_field() {
        let entry = serde_json::json!({
            "id": "segment:1", "attempt": AttemptId::new(),
            "at": "2026-01-01T00:00:00.000000Z", "stream": "stdout", "text": "line", "truncated": false
        });
        assert!(serde_json::from_value::<LogEntry>(entry.clone()).is_ok());
        let mut missing_id = entry.clone();
        missing_id.as_object_mut().unwrap().remove("id");
        assert!(serde_json::from_value::<LogEntry>(missing_id).is_err());
        let response = serde_json::json!({ "entries": [entry], "sources": [], "next_cursor": null, "resume_cursor": null, "live": false });
        assert!(serde_json::from_value::<GetJobLogsResponse>(response.clone()).is_ok());
        for field in ["live", "resume_cursor"] {
            let mut missing = response.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(
                serde_json::from_value::<GetJobLogsResponse>(missing).is_err(),
                "{field} must be present"
            );
        }
    }
}
