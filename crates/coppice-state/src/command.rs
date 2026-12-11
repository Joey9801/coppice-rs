//! Commands that mutate the replicated state machine.
//!
//! Commands are the only entries in the Raft log that change authoritative
//! state. Each carries everything needed for deterministic application:
//! proposer-minted ids, proposer-stamped timestamps (`*_at`), and
//! decisions rather than computations. The catalog — proposer, payload,
//! validation, apply effects, and rejections per command — lives in
//! `docs/architecture/command-catalog.md`; the protobuf schema
//! (`coppice.command.v1`, ADR 0003) is frozen from that document, and these
//! domain types mirror it field for field — `coppice_proto::convert` maps
//! between the two at the wire boundary.
//!
//! # Actor-carrying commands
//!
//! Nine commands — [`SubmitJobs`], [`AbortJobs`], [`UpdateJobMetadata`],
//! [`SetNodeDrain`], [`EvictNodes`], [`ConfigureQuotaEntity`],
//! [`UpdatePolicy`], [`UpdateAuthorization`], and
//! [`BumpClusterVersion`] — carry an
//! `actor: Option<Actor>` (ADR 0023). They
//! are exactly the commands reachable through the public API, and the
//! `Option` is the structural distinction between the two kinds of proposer:
//!
//! - `Some(actor)` — API-originated. The API transcribed the actor from a
//!   *verified* credential and already rejected unauthorized requests with a
//!   403; apply re-evaluates the identical decision against the replicated
//!   bindings **at this command's log position**, so a revocation racing an
//!   in-flight command resolves in log order on every replica
//!   ([`crate::authz::evaluate`]).
//! - `None` — an internal proposal (scheduler, ingestion, node lifecycle,
//!   housekeeping) carrying the system's own authority. Apply skips the
//!   check entirely, so these commands behave exactly as they did before
//!   authorization existed.

use std::collections::{BTreeMap, BTreeSet};

use coppice_core::attempt::{AttemptOutcome, PreemptReason};
use coppice_core::id::{
    AllocationId, AttemptId, EnrollTokenId, GroupId, JobId, MachineId, NodeId, QuotaEntityId,
};
use coppice_core::job::Job;
use coppice_core::metadata::JobMetadata;
use coppice_core::node::{Drain, HostFacts};
use coppice_core::quota::{CostUnits, PriorityMultiplier};
use coppice_core::resource::Resources;
use coppice_core::time::{Duration, Timestamp};

use crate::authz::{Actor, Binding};
use crate::{CaCertBundle, EnrollRole, PolicyConfig, RevokedIdentity};

/// A committed mutation to the authoritative state. One arm of the versioned
/// proto envelope; every command here is cluster-version 1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    // API-proposed.
    SubmitJobs(SubmitJobs),
    AbortJobs(AbortJobs),
    UpdateJobMetadata(UpdateJobMetadata),
    // Scheduler-proposed.
    CommitPlacements(CommitPlacements),
    DispatchAttempt(DispatchAttempt),
    // Agent ingestion: leader-normalized observed facts, never raw reports.
    RecordAttemptStarted(RecordAttemptStarted),
    RecordAttemptExited(RecordAttemptExited),
    RecordAttemptOutcome(RecordAttemptOutcome),
    ReconcileNode(ReconcileNode),
    RecordAttemptNotified(RecordAttemptNotified),
    // Node lifecycle.
    RegisterNode(RegisterNode),
    DeclareNodeLost(DeclareNodeLost),
    SetNodeDrain(SetNodeDrain),
    SetNodeDraining(SetNodeDraining),
    // Housekeeping.
    EvictTerminalJobs(EvictTerminalJobs),
    EvictNodes(EvictNodes),
    RenewIntervalCharges(RenewIntervalCharges),
    // Admin / policy.
    ConfigureQuotaEntity(ConfigureQuotaEntity),
    UpdatePolicy(UpdatePolicy),
    UpdateAuthorization(UpdateAuthorization),
    BumpClusterVersion(BumpClusterVersion),
    // Cluster PKI / identity (ADR 0037).
    RecordCaCertificate(RecordCaCertificate),
    BindMachineIdentity(BindMachineIdentity),
    MintEnrollToken(MintEnrollToken),
    RevokeEnrollToken(RevokeEnrollToken),
    RevokeIdentity(RevokeIdentity),
    ConfirmKeyPossession(ConfirmKeyPossession),
    RecordEnrolledIdentity(RecordEnrolledIdentity),
    RebindMachineAddress(RebindMachineAddress),
    RetireMachineBinding(RetireMachineBinding),
    RecordKeyTransferIntent(RecordKeyTransferIntent),
    RecordStagedKeyTransferIntent(RecordStagedKeyTransferIntent),
    ConfirmStagedKeyPossession(ConfirmStagedKeyPossession),
}

impl Command {
    /// The proposer stamp this command carries — every variant has exactly
    /// one `*_at` field (ADR 0032).
    ///
    /// The apply loop copies it onto the command's `EventBatch` as the
    /// batch's advisory timestamp: "when the proposer asserted this fact,"
    /// never an ordering key, and never read back by apply. No wildcard arm,
    /// so a future command without a timestamp fails to compile here instead
    /// of silently emitting unstamped events.
    pub fn stamped_at(&self) -> Timestamp {
        match self {
            Command::SubmitJobs(c) => c.submitted_at,
            Command::AbortJobs(c) => c.requested_at,
            Command::UpdateJobMetadata(c) => c.updated_at,
            Command::CommitPlacements(c) => c.proposed_at,
            Command::DispatchAttempt(c) => c.dispatched_at,
            Command::RecordAttemptStarted(c) => c.observed_at,
            Command::RecordAttemptExited(c) => c.observed_at,
            Command::RecordAttemptOutcome(c) => c.observed_at,
            Command::ReconcileNode(c) => c.observed_at,
            Command::RecordAttemptNotified(c) => c.observed_at,
            Command::RegisterNode(c) => c.registered_at,
            Command::DeclareNodeLost(c) => c.declared_at,
            Command::SetNodeDrain(c) => c.updated_at,
            Command::SetNodeDraining(c) => c.at,
            Command::EvictTerminalJobs(c) => c.evicted_at,
            Command::EvictNodes(c) => c.evicted_at,
            Command::RenewIntervalCharges(c) => c.proposed_at,
            Command::ConfigureQuotaEntity(c) => c.updated_at,
            Command::UpdatePolicy(c) => c.updated_at,
            Command::UpdateAuthorization(c) => c.updated_at,
            Command::BumpClusterVersion(c) => c.bumped_at,
            Command::RecordCaCertificate(c) => c.recorded_at,
            Command::BindMachineIdentity(c) => c.bound_at,
            Command::MintEnrollToken(c) => c.minted_at,
            Command::RevokeEnrollToken(c) => c.revoked_at,
            Command::RevokeIdentity(c) => c.revoked_at,
            Command::ConfirmKeyPossession(c) => c.confirmed_at,
            Command::RecordEnrolledIdentity(c) => c.recorded_at,
            Command::RebindMachineAddress(c) => c.rebound_at,
            Command::RetireMachineBinding(c) => c.retired_at,
            Command::RecordKeyTransferIntent(c) => c.intended_at,
            Command::RecordStagedKeyTransferIntent(c) => c.intended_at,
            Command::ConfirmStagedKeyPossession(c) => c.confirmed_at,
        }
    }
}

/// Record a chunk of one submission of jobs (ADR 0048).
///
/// Each job is judged on its own: those that pass are inserted in payload
/// order, and every job gets a [`JobOutcome`](crate::JobOutcome) in
/// [`Applied::jobs`](crate::Applied::jobs). A refused job has zero effects;
/// only an empty command or one over the per-command cap rejects as a whole.
/// Admission is synchronous in v1, so one apply walks each fresh job
/// `Submitted → Accepted → Queued`. No quota charge here — cost is charged at
/// placement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitJobs {
    /// In request order. Non-empty and at most
    /// [`MAX_JOBS_PER_COMMAND`](coppice_core::job::MAX_JOBS_PER_COMMAND) —
    /// apply checks both, and refuses any job id after its first occurrence.
    pub jobs: Vec<JobSubmission>,
    /// Who asked — see the module note on actor-carrying commands. One actor
    /// for the whole submission.
    pub actor: Option<Actor>,
    /// One stamp for the whole submission: every fresh id's admission window
    /// (ADR 0026 as amended) is judged against it.
    pub submitted_at: Timestamp,
}

/// One job within a [`SubmitJobs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSubmission {
    pub job: Job,
    /// Resolved by the API from the replicated multiplier table; apply never
    /// sees the raw `PriorityClass` in arithmetic (ADR 0019). Per job, since
    /// classes may differ within one submission.
    pub multiplier: PriorityMultiplier,
}

/// Request aborts of a chunk of jobs (ADR 0049): for each job, set
/// `abort_requested`, terminate immediately when no agent interaction is
/// needed, otherwise emit `StopRequested` and let the outcome arrive through
/// ingestion.
///
/// Each job is judged on its own, legal in every non-terminal state; a
/// refused job has zero effects. Only an empty command, or one over
/// [`MAX_ABORTS_PER_COMMAND`](coppice_core::job::MAX_ABORTS_PER_COMMAND), is
/// rejected as a whole.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbortJobs {
    /// In request order.
    pub jobs: Vec<JobAbort>,
    /// Who asked — see the module note on actor-carrying commands.
    pub actor: Option<Actor>,
    pub requested_at: Timestamp,
}

/// One job within an [`AbortJobs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobAbort {
    pub job: JobId,
    /// At most [`MAX_ABORT_REASON_BYTES`](coppice_core::job::MAX_ABORT_REASON_BYTES).
    pub reason: Option<String>,
}

/// Replace or patch a job's metadata map (ADR 0042).
///
/// Legal in every state, terminal included: annotating a finished job
/// ("root cause: OOM", a link to the incident) is a primary use, and the
/// record stays until retention evicts it. An update that leaves the map
/// unchanged is an accepted no-op, so a retried forward is safe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateJobMetadata {
    pub job: JobId,
    pub update: JobMetadataUpdate,
    /// Who asked — see the module note on actor-carrying commands.
    pub actor: Option<Actor>,
    pub updated_at: Timestamp,
}

/// The edit an [`UpdateJobMetadata`] carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobMetadataUpdate {
    /// The whole map, replacing whatever is stored — the shape for a caller
    /// that owns the map.
    Replace(JobMetadata),
    /// A partial edit for a caller that owns only some keys: `set` merged
    /// over the stored map, then `unset` keys removed. A key in both is
    /// refused at the API, before the command is proposed; apply applies
    /// them in that order regardless, so the outcome is deterministic even
    /// for a command that slipped past the edge.
    Patch {
        set: JobMetadata,
        unset: BTreeSet<String>,
    },
}

/// One scheduler pass's atomic batch of placements and revocations.
///
/// All-or-nothing: any invalid item rejects the whole batch with per-item
/// diagnostics, and the scheduler recomputes — failed proposals are normal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitPlacements {
    /// The state version the scheduler's snapshot was taken at.
    ///
    /// Audit record: semantic re-validation of each item is what actually
    /// gates the batch (see the apply contract).
    pub expected_version: u64,
    /// Accruing allocations to revoke (attempt outcome `Revoked`, requeued
    /// free of retry budget).
    ///
    /// Applied before placements so freed capacity pledges onward in commit
    /// order first.
    pub revocations: Vec<AllocationId>,
    pub placements: Vec<Placement>,
    /// Charge timestamp for the batch's quota charges and refunds.
    pub proposed_at: Timestamp,
}

/// One job seated on one or more nodes.
///
/// `allocations` is plural for the gang-scheduling seam; v1 writers emit
/// exactly one and set `group` to the job's id, and apply rejects other
/// shapes (`UnsupportedPlacementShape`) — a committed multi-allocation
/// placement must be representable so every replica computes the identical
/// rejection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placement {
    pub job: JobId,
    pub attempt: AttemptId,
    pub group: GroupId,
    pub allocations: Vec<AllocationSpec>,
    /// Running allocations on the placement's node to terminate so this job
    /// can run there (ADR 0044 §4): the eviction group the placement enables,
    /// each victim named with the rule the scheduler's pass chose it under.
    /// Empty for every placement but a scheduler preemption. The job is then
    /// committed accruing, and each victim's attempt gets a termination
    /// record — carrying the named rule as its reason — that dispatch turns
    /// into `PreemptJob`.
    pub preemptions: Vec<Eviction>,
}

/// One victim of a preempting placement, and the rule it is evicted under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Eviction {
    pub allocation: AllocationId,
    pub rule: EvictionRule,
}

/// The rule a preempting placement names a victim under (ADR 0044 §4).
/// Apply validates the named rule and records it as the victim's
/// `PreemptReason`; it never substitutes the other one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictionRule {
    /// The beneficiary outranks the victim: the class rule (apply's check)
    /// and the score rule (the proposer's alone — it depends on the
    /// scheduler-local `w_age` and `age_weights`).
    Priority,
    /// The victim moves off a persistent node to make room for a
    /// non-preemptible beneficiary, and spot capacity is free for it now.
    Relocation,
}

/// The allocation a placement creates.
///
/// Whether it starts `Funded` or `Accruing` is decided by apply from actual
/// free capacity, not by the proposer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocationSpec {
    pub id: AllocationId,
    pub node: NodeId,
    pub requested: Resources,
}

/// Commit `Ready → Dispatching` **before** `StartJob` is sent: the
/// replicated dispatching/running set is the "intended" side of the
/// ObservedSet diff, so a crash between commit and send reconciles as lost,
/// never as an untracked container.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchAttempt {
    pub attempt: AttemptId,
    pub dispatched_at: Timestamp,
}

/// Container observed running.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordAttemptStarted {
    pub attempt: AttemptId,
    pub observed_at: Timestamp,
}

/// Exit observed; agent-side finalization still in flight.
///
/// Skippable — the terminal edge exists from every non-terminal state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordAttemptExited {
    pub attempt: AttemptId,
    pub observed_at: Timestamp,
}

/// Terminal outcome for an attempt.
///
/// Runs the full terminal path: release + funding cascade, quota true-up,
/// and job resolution (retry policy, abort-wins-over-retry,
/// truth-wins-the-race) in one apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordAttemptOutcome {
    pub attempt: AttemptId,
    /// Any outcome except `Revoked`, which only `CommitPlacements` produces.
    pub outcome: AttemptOutcome,
    /// Normalizer-computed; ignored for true-up when the attempt never
    /// reached `Running` (actual cost is zero by rule).
    pub actual_runtime: Duration,
    pub observed_at: Timestamp,
}

/// A notice was delivered to a running attempt (ADR 0044 §3), normalized by
/// the leader from the agent's `AttemptNotice` or an `ObservedSet`'s repeated
/// mark. Creates or acknowledges the termination record; a no-op unless the
/// attempt is `Running`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordAttemptNotified {
    pub attempt: AttemptId,
    pub reason: PreemptReason,
    /// Time from the agent's report to its stop time. The deadline is
    /// `observed_at + remaining`, so no agent wall-clock time reaches state.
    pub remaining: Duration,
    /// Declared notice minus notice actually given.
    pub shortfall: Duration,
    /// The leader's receive time.
    pub observed_at: Timestamp,
}

/// Verdicts from the leader's ObservedSet diff (ADR 0009).
///
/// "Stop" verdicts never appear: an unknown running container has nothing
/// in state to mutate; the leader sends `StopJob` directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileNode {
    pub node: NodeId,
    /// The epoch the set was observed under; must match the node's current
    /// epoch or the whole set predates a re-registration.
    pub node_epoch: u64,
    /// Intended and running: confirm `Running`.
    pub adopted: Vec<AttemptId>,
    /// Intended but absent: attempt failure, retry policy applies.
    pub lost: Vec<LostAttempt>,
    pub observed_at: Timestamp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LostAttempt {
    pub attempt: AttemptId,
    /// Normalizer-picked, typically `AgentError`; never `Revoked`.
    pub outcome: AttemptOutcome,
    pub actual_runtime: Duration,
}

/// Node (re)registration.
///
/// Re-registration bumps the node epoch, fencing all commands issued under
/// earlier epochs; the operator's drain survives (an agent restart must not undo
/// an admin's drain), while the agent's own `draining` announcement is
/// rewritten from this report (ADR 0041).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterNode {
    pub node: NodeId,
    pub capacity: Resources,
    pub labels: BTreeMap<String, String>,
    pub registered_at: Timestamp,
    /// Advertised `host:port` of the agent's `NodeService` listener
    /// (ADR 0034), normalized from `Register.service_addr`. `None` when the
    /// agent hosts no service; re-registration overwrites it.
    pub service_addr: Option<String>,
    /// What the agent's host looks like (display-only). Overwritten by
    /// re-registration like capacity and labels.
    pub host_facts: Option<HostFacts>,
    /// What capacity detection read on that host before the agent's
    /// `[capacity]` overrides, so a reader can explain an advertised capacity
    /// that differs from the hardware.
    pub detected_capacity: Option<Resources>,
    /// Whether the registering agent is shutting down (ADR 0041), from its
    /// `Register` report. Written to [`crate::NodeRecord::draining`] on every
    /// registration, so an agent that comes back clears the announcement at
    /// the same log position that bumps the epoch.
    pub draining: bool,
    /// The agent's `[preemption] preemptible_only` (ADR 0044 §4), written to
    /// [`Node::preemptible_only`](coppice_core::node::Node::preemptible_only)
    /// on every registration.
    pub preemptible_only: bool,
    /// The provider's interruption deadline from the agent's `Register`
    /// (ADR 0044 §5), display-only. Written to
    /// [`crate::NodeRecord::interruption_deadline`] with `draining`.
    pub interruption_deadline: Option<Timestamp>,
}

/// Node missed the replicated heartbeat deadline: epoch bump, a regular drain
/// stamped `declared_at` (an existing drain is kept), and every live attempt on it terminates `NodeLost` (platform outcome —
/// retry policy applies).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclareNodeLost {
    pub node: NodeId,
    pub declared_at: Timestamp,
}

/// Admin drain / undrain (ADR 0044 §5).
///
/// `Some` drains the node; on a node already draining it is a no-op that
/// keeps the original drain, so a repeated drain never moves
/// `requested_at`. `None` undrains. A drain gates admission only: running
/// work and existing accrual funding continue, and only bounded backfill is
/// admitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetNodeDrain {
    pub node: NodeId,
    pub drain: Option<Drain>,
    /// Who asked — see the module note on actor-carrying commands.
    pub actor: Option<Actor>,
    pub updated_at: Timestamp,
}

/// The agent's own shutdown announcement, from its reports (ADR 0041).
///
/// Machine-proposed like [`DeclareNodeLost`]: the leader's ingestion turns a
/// `Heartbeat` whose `draining` differs from the replicated record into one
/// of these. Distinct from [`SetNodeDrain`], the operator's drain: this
/// one never carries an actor and never writes `Node::drain`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetNodeDraining {
    pub node: NodeId,
    pub draining: bool,
    /// The provider's interruption deadline the agent reported (ADR 0044
    /// §5), display-only; `None` clears it.
    pub interruption_deadline: Option<Timestamp>,
    pub at: Timestamp,
}

/// Remove terminal jobs from replicated state (ADR 0012).
///
/// Proposed by leader housekeeping **only after** the history-store write
/// is durable; the apply itself just deletes. Missing ids are skipped
/// (duplicate proposals across leader changes must be idempotent); a live
/// listed job rejects the batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvictTerminalJobs {
    pub jobs: Vec<JobId>,
    pub evicted_at: Timestamp,
}

/// Remove node records from replicated state (ADR 0041).
///
/// Proposed from two places and applied identically: the leader's retention
/// GC, for nodes silent longer than `PolicyConfig::node_retention`, and the
/// admin API's explicit `node remove`. Missing ids are skipped (duplicate
/// proposals across leader changes must be idempotent); a listed node that
/// is not draining or still holds a live allocation is a proposer
/// bug and rejects the whole command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvictNodes {
    pub nodes: Vec<NodeId>,
    /// Who asked — see the module note on actor-carrying commands. `None`
    /// for the retention GC's own proposals.
    pub actor: Option<Actor>,
    pub evicted_at: Timestamp,
}

/// Charge running unbounded attempts for the runtime they are about to
/// consume (ADR 0046).
///
/// Proposed by leader housekeeping for every `Running` attempt whose charge
/// is interval-based and whose runtime has reached the end of the intervals
/// it has paid for. Each item names the paid count the proposer observed, a
/// compare-and-set token: apply charges only when the record still shows that
/// count, so a duplicate proposal across a leader change is a no-op. Items
/// for attempts that are gone, terminal, not running, already renewed, or
/// not yet due are skipped silently; an item naming a bounded attempt is a
/// proposer bug and rejects the whole command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenewIntervalCharges {
    pub renewals: Vec<IntervalRenewal>,
    /// Charge timestamp for every renewal in the batch, and the instant
    /// apply measures each attempt's runtime against to decide how many
    /// intervals are due.
    pub proposed_at: Timestamp,
}

/// One attempt's interval renewal within [`RenewIntervalCharges`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IntervalRenewal {
    pub attempt: AttemptId,
    /// The `ChargeInterval::paid` count the proposer observed.
    pub paid: u32,
}

/// Create or update one quota entity.
///
/// Updates preserve accumulated usage — reconfiguration is not an amnesty.
/// No delete in v1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigureQuotaEntity {
    pub entity: QuotaEntityId,
    pub parent: Option<QuotaEntityId>,
    pub name: String,
    /// A stock in µCU; the CLI converts human rates (ADR 0019).
    pub quota: CostUnits,
    /// The entity's preemption switch (ADR 0044 §1). `None` leaves an
    /// existing entity's switch as it is and creates a new entity switched
    /// on, so a quota-only update never silently re-enables preemption.
    pub preemptible: Option<bool>,
    /// Who asked — see the module note on actor-carrying commands.
    pub actor: Option<Actor>,
    pub updated_at: Timestamp,
}

/// Full replacement of the replicated policy.
///
/// Human-facing forms (half-life, rates) are converted by tooling before
/// proposal; in-flight charge records keep their recorded rate and
/// multiplier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatePolicy {
    pub policy: PolicyConfig,
    /// Who asked — see the module note on actor-carrying commands.
    pub actor: Option<Actor>,
    pub updated_at: Timestamp,
}

/// Full replacement of the replicated role-binding list (ADR 0023).
///
/// Mirrors [`UpdatePolicy`]: the CLI reads, edits, and writes the whole
/// list, and concurrent edits resolve last-writer-wins in log order. Takes
/// effect for every command ordered after this one, so a revocation racing
/// an in-flight command resolves deterministically at that command's own log
/// position. Operator certificates are an implicit unscoped admin outside
/// this list and cannot be revoked through it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateAuthorization {
    pub bindings: Vec<Binding>,
    /// Who asked — see the module note on actor-carrying commands.
    pub actor: Option<Actor>,
    pub updated_at: Timestamp,
    /// Optional rename of [`PolicyConfig::groups_claim`], installed by the
    /// same apply as the bindings above. `None` leaves the field alone.
    ///
    /// It rides this command rather than a follow-up `UpdatePolicy` because
    /// the two edits are only safe together: a rename that also swaps the
    /// admin group would otherwise have its second command authorized at its
    /// own log position, against the *new* bindings, with groups read under
    /// the *old* claim name — locking out the very admin making the change.
    /// One command, one log position, one authorization decision.
    pub groups_claim: Option<String>,
}

/// Bump the semantic feature gate (ADR 0003).
///
/// The leader refuses to propose past the minimum version supported by
/// voting members; apply enforces monotonicity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BumpClusterVersion {
    pub to: u32,
    /// Who asked — see the module note on actor-carrying commands.
    pub actor: Option<Actor>,
    pub bumped_at: Timestamp,
}

/// Set or replace the replicated CA certificate bundle (ADR 0037 §4).
///
/// PUBLIC material only — the CA private key never rides a command: the
/// [`CaCertBundle`] newtype refuses anything but `CERTIFICATE` PEM blocks at
/// construction, so a key cannot even enter the Raft log. Replacement is
/// re-rooting (the §4 re-root runbook).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordCaCertificate {
    pub bundle: CaCertBundle,
    /// When `Some`, this bundle STAGES the root with that serial: it must be a
    /// certificate of `bundle` at a position other than 0 (a staged root is
    /// never the active signing root — that is the whole invariant). `None`
    /// means the bundle carries no pending root: a single-root steady state, a
    /// completed rotation, or the ACTIVATION commit that promotes a previously
    /// staged root to position 0.
    pub staged_root_serial: Option<String>,
    pub recorded_at: Timestamp,
}

/// Bind a coordinator machine identity to a raft seat (ADR 0037 §7).
///
/// One machine identity ↔ at most one raft node id, ever; apply rejects a
/// machine already bound to a different node id and a node id already bound to
/// a different machine. An exact same `(machine, raft_node_id, address)`
/// replay is an accepted no-op; the same pair at a different address is
/// refused — address changes go through the operator set-address path
/// (ADR 0037 §7), never re-admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindMachineIdentity {
    pub machine: MachineId,
    /// The u64 openraft node id (distinct from a compute [`NodeId`]).
    pub raft_node_id: u64,
    pub address: String,
    pub bound_at: Timestamp,
}

/// Mint an enrollment token (ADR 0037 §5).
///
/// `hash` is the opaque PHC string produced by `coppice-tls::pki::token`; the
/// secret is never replicated. Apply rejects a duplicate token id or an empty
/// hash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MintEnrollToken {
    pub token: EnrollTokenId,
    pub hash: String,
    pub role: EnrollRole,
    pub label: String,
    pub expires_at: Option<Timestamp>,
    pub minted_at: Timestamp,
}

/// Revoke an enrollment token (ADR 0037 §5).
///
/// Unknown token rejects; an already-revoked token is an accepted no-op (first
/// revocation wins, mirroring an abort's idempotency).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokeEnrollToken {
    pub token: EnrollTokenId,
    pub revoked_at: Timestamp,
}

/// Revoke an identity — renewal-refusal input for the §5 eviction path.
///
/// Set insert; an already-revoked identity is an accepted no-op.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokeIdentity {
    pub identity: RevokedIdentity,
    pub revoked_at: Timestamp,
}

/// Record the replicated fact that a node confirmed durable receipt of the CA
/// key (ADR 0037 §4).
///
/// The key itself is never replicated; re-confirmation overwrites the
/// timestamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfirmKeyPossession {
    pub raft_node_id: u64,
    pub confirmed_at: Timestamp,
}

/// Record the replicated fact that a coordinator machine identity enrolled
/// and received a leaf (ADR 0037 §4).
///
/// First write wins: a re-enrollment (or a replayed command) keeps the
/// earliest `recorded_at`, so the record dates the identity's first
/// admission rather than its latest certificate — unlike
/// [`ConfirmKeyPossession`], where the freshest confirmation is the useful
/// one. Re-apply is an accepted no-op.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordEnrolledIdentity {
    pub machine: MachineId,
    pub recorded_at: Timestamp,
}

/// Repoint the bound address of an *existing* machine-identity binding
/// (ADR 0037 §6).
///
/// The replicated half of the operator-only `set-address` break-glass. It is
/// deliberately keyed on the raft seat, not the machine identity: the
/// operator names a seat, and the binding invariant guarantees at most one
/// identity holds it. Apply refuses a seat with no binding — this verb
/// repoints, it never creates — and an exact replay is an accepted no-op
/// (`bound_at` keeps the original admission instant, because the fact it
/// dates is the binding, not its latest address).
///
/// This command must never be reachable from a machine self-service path:
/// re-admission never repoints a seat (`BindMachineIdentity` rejects an
/// address change), and only the leader proposes this, after dial-back
/// verification of the new endpoint (ADR 0037 §6/§7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebindMachineAddress {
    /// The u64 openraft node id whose binding to repoint (distinct from a
    /// compute [`NodeId`]).
    pub raft_node_id: u64,
    pub address: String,
    pub rebound_at: Timestamp,
}

/// Mark a machine-identity binding retired (ADR 0037 §7 stale-learner GC).
///
/// Proposed by the leader's learner-GC task before it removes the learner's
/// raft seat — order matters, so a re-arriving installation is refused, not
/// re-admitted, even if the seat removal has not yet landed. A mark, never a
/// delete: the binding invariant extends past retirement, so the record must
/// survive to keep refusing a retired identity forever (one-seat-ever). An
/// already-retired binding is an accepted no-op; an unknown machine is
/// refused (this verb marks an existing binding, it never creates one).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetireMachineBinding {
    pub machine: MachineId,
    pub retired_at: Timestamp,
}

/// Record the replicated fact that the leader committed an intent to
/// transfer the CA key to a node, before the key ever leaves the leader's
/// disk (ADR 0037 §4).
///
/// Closes the crash window between a candidate's durable receipt of the key
/// (its `ConfirmKeyPossession` ack) and the leader's confirmation proposal:
/// with the intent committed first, a leader crash mid-transfer still leaves
/// a replicated record that the disk may hold a root-equivalent key, so
/// custody accounting can treat it conservatively as a possible key holder.
///
/// First write wins: an existing intent keeps its original timestamp — the
/// earliest moment the key could have left a leader's disk — and a repeat
/// proposal (e.g. a retried transfer) is an accepted no-op. Never a
/// rejection: unlike [`RebindMachineAddress`] or [`RetireMachineBinding`],
/// this verb does not need an existing binding to make sense of, since the
/// intent is about the CA key, not a machine identity.
///
/// [`ConfirmKeyPossession`] resolves (removes) the matching entry when the
/// transfer completes successfully.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordKeyTransferIntent {
    pub raft_node_id: u64,
    pub intended_at: Timestamp,
}

/// Record the replicated fact that the leader committed an intent to
/// transfer the *staged (pending)* root's key to a node, before the key ever
/// leaves the leader's disk (ADR 0037 §4) — the staged-phase counterpart of
/// [`RecordKeyTransferIntent`].
///
/// Closes the same crash window as [`RecordKeyTransferIntent`], scoped to the
/// staged root instead of the active one.
///
/// First write wins: an existing intent keeps its original timestamp, and a
/// repeat proposal is an accepted no-op. Rejected — unlike
/// [`RecordKeyTransferIntent`] — when there is no staged root in scope, or
/// the staged root's serial differs from `root_serial`: an intent for any
/// other serial is stale (a re-run of `begin` on a new leader may have
/// replaced the pending root) and must not be miscounted against the wrong
/// root.
///
/// [`ConfirmStagedKeyPossession`] resolves (removes) the matching entry when
/// the transfer completes successfully.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordStagedKeyTransferIntent {
    pub raft_node_id: u64,
    /// The staged root this intent is scoped to; an intent for any other
    /// serial is stale (a re-run of `begin` on a new leader may have replaced
    /// the pending root) and is rejected rather than miscounted.
    pub root_serial: String,
    pub intended_at: Timestamp,
}

/// Record the replicated fact that a node confirmed durable receipt of the
/// *staged (pending)* root's key (ADR 0037 §4) — the staged-phase counterpart
/// of [`ConfirmKeyPossession`].
///
/// The key itself is never replicated; re-confirmation overwrites the
/// timestamp. Rejected when there is no staged root in scope, or the staged
/// root's serial differs from `root_serial` (same staleness guard as
/// [`RecordStagedKeyTransferIntent`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfirmStagedKeyPossession {
    pub raft_node_id: u64,
    pub root_serial: String,
    pub confirmed_at: Timestamp,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The accessor's exhaustive `match` is the real guard (a stampless new
    /// command fails to compile); this pins that it reads the *right* field
    /// where a command carries more than one plausible candidate.
    #[test]
    fn stamped_at_reads_the_proposer_stamp() {
        let ts = |micros| Timestamp::from_micros(micros).expect("in range");

        let abort = Command::AbortJobs(AbortJobs {
            jobs: vec![JobAbort {
                job: JobId::new(),
                reason: None,
            }],
            requested_at: ts(7),
            actor: None,
        });
        assert_eq!(abort.stamped_at(), ts(7));

        let reconcile = Command::ReconcileNode(ReconcileNode {
            node: NodeId::new(),
            node_epoch: 1,
            adopted: vec![],
            // Sub-items carry no stamp of their own: every LostAttempt in
            // this report inherits the report's observed_at (ADR 0032).
            lost: vec![LostAttempt {
                attempt: AttemptId::new(),
                outcome: AttemptOutcome::AgentError,
                actual_runtime: Duration::from_micros(99),
            }],
            observed_at: ts(11),
        });
        assert_eq!(reconcile.stamped_at(), ts(11));

        let bump = Command::BumpClusterVersion(BumpClusterVersion {
            to: 2,
            bumped_at: ts(13),
            actor: None,
        });
        assert_eq!(bump.stamped_at(), ts(13));
    }

    /// The PKI/identity commands each carry exactly one proposer stamp; pin
    /// that `stamped_at` reads it for every new variant (ADR 0032/0037).
    #[test]
    fn stamped_at_reads_the_pki_command_stamps() {
        let ts = |micros| Timestamp::from_micros(micros).expect("in range");

        let ca_pem = {
            use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
            let key = KeyPair::generate().unwrap();
            let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.self_signed(&key).unwrap().pem()
        };
        let ca = Command::RecordCaCertificate(RecordCaCertificate {
            bundle: CaCertBundle::parse(ca_pem).unwrap(),
            staged_root_serial: None,
            recorded_at: ts(21),
        });
        assert_eq!(ca.stamped_at(), ts(21));

        let bind = Command::BindMachineIdentity(BindMachineIdentity {
            machine: MachineId::new(),
            raft_node_id: 7,
            address: "10.0.0.1:9000".into(),
            bound_at: ts(23),
        });
        assert_eq!(bind.stamped_at(), ts(23));

        let mint = Command::MintEnrollToken(MintEnrollToken {
            token: EnrollTokenId::new(),
            hash: "$argon2id$...".into(),
            role: EnrollRole::Agent,
            label: "fleet".into(),
            expires_at: Some(ts(99)),
            minted_at: ts(25),
        });
        assert_eq!(mint.stamped_at(), ts(25));

        let revoke_token = Command::RevokeEnrollToken(RevokeEnrollToken {
            token: EnrollTokenId::new(),
            revoked_at: ts(27),
        });
        assert_eq!(revoke_token.stamped_at(), ts(27));

        let revoke_id = Command::RevokeIdentity(RevokeIdentity {
            identity: RevokedIdentity::Node(NodeId::new()),
            revoked_at: ts(29),
        });
        assert_eq!(revoke_id.stamped_at(), ts(29));

        let confirm = Command::ConfirmKeyPossession(ConfirmKeyPossession {
            raft_node_id: 7,
            confirmed_at: ts(31),
        });
        assert_eq!(confirm.stamped_at(), ts(31));

        let enrolled = Command::RecordEnrolledIdentity(RecordEnrolledIdentity {
            machine: MachineId::new(),
            recorded_at: ts(33),
        });
        assert_eq!(enrolled.stamped_at(), ts(33));

        let rebind = Command::RebindMachineAddress(RebindMachineAddress {
            raft_node_id: 7,
            address: "10.0.0.2:9000".into(),
            rebound_at: ts(35),
        });
        assert_eq!(rebind.stamped_at(), ts(35));

        let retire = Command::RetireMachineBinding(RetireMachineBinding {
            machine: MachineId::new(),
            retired_at: ts(37),
        });
        assert_eq!(retire.stamped_at(), ts(37));

        let intent = Command::RecordKeyTransferIntent(RecordKeyTransferIntent {
            raft_node_id: 7,
            intended_at: ts(39),
        });
        assert_eq!(intent.stamped_at(), ts(39));

        let staged_intent = Command::RecordStagedKeyTransferIntent(RecordStagedKeyTransferIntent {
            raft_node_id: 7,
            root_serial: "ab12".into(),
            intended_at: ts(41),
        });
        assert_eq!(staged_intent.stamped_at(), ts(41));

        let staged_confirm = Command::ConfirmStagedKeyPossession(ConfirmStagedKeyPossession {
            raft_node_id: 7,
            root_serial: "ab12".into(),
            confirmed_at: ts(43),
        });
        assert_eq!(staged_confirm.stamped_at(), ts(43));
    }
}
