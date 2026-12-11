//! Ingestion / normalizer (leader-only).
//!
//! The boundary of `docs/architecture/command-catalog.md#the-agent-report-ingestion-boundary`:
//! fencing check, dedupe by `(AttemptId, attempt_state)`, timestamping, and
//! the ObservedSet diff, then `propose` (`RecordAttempt*`, `ReconcileNode`,
//! `RegisterNode`, `DeclareNodeLost` from the health monitor). Benign apply
//! rejections (`StaleAttemptState` and the like) are ignored rather than
//! treated as failures — see `docs/architecture/coordinator-runtime.md`,
//! "Ingestion / normalizer".
//!
//! Raw agent reports are never Raft commands (the ingestion boundary). This
//! layer turns each report into a [`Normalized`] verdict: the log commands to
//! propose, the `StopJob`s to route directly (a "stop" verdict has nothing in
//! state to mutate, so it never enters the log — command-catalog.md), whether
//! the report was a `Register` (so a `RegisterAccepted` follows once the epoch
//! bump is applied), and whether it counts as liveness for the node.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tokio::sync::{mpsc, watch};

use coppice_consensus::{Consensus, ConsensusStatus, StateView, StateViews};
use coppice_core::allocation::AllocationState;
use coppice_core::attempt::{AttemptOutcome, AttemptState, PreemptReason};
use coppice_core::id::{AllocationId, AttemptId, NodeId};
use coppice_core::resource::Resources;
use coppice_core::time::{Duration, Timestamp};
use coppice_state::command::{
    LostAttempt, ReconcileNode, RecordAttemptExited, RecordAttemptNotified, RecordAttemptOutcome,
    RecordAttemptStarted, RegisterNode, SetNodeDraining,
};
use coppice_state::{AttemptRecord, Command};

use crate::leadership;
use crate::liveness::NodeLiveness;
use crate::tasks::agent_gateway::{InboundReport, RouteCommand, RouterHandle};
use crate::tasks::dispatch::{
    attempt_has_pending_abort, drain_command_for, pending_preempt_command,
    register_accepted_command, stop_job_command,
};
use crate::usage::NodeUsage;

use coppice_proto::pb::agent::v1::agent_report::Body;
use coppice_proto::pb::agent::v1::AgentCommand;

/// The verdict of normalizing one agent report.
struct Normalized {
    /// Log commands to propose, in order.
    commands: Vec<Command>,
    /// `StopJob` targets to route directly to this node — never a log command
    /// (command-catalog.md: a running container with no replicated intent has
    /// nothing in state to mutate).
    stops: Vec<AllocationId>,
    /// `PreemptJob`s re-derived from state for this node (ADR 0044 §4), routed
    /// directly like the stops: the termination record is already replicated.
    preempts: Vec<AgentCommand>,
    /// Other agent commands to route directly to this node, never log
    /// commands: the deadline drain's reconciliation (ADR 0044 §5).
    agent_commands: Vec<AgentCommand>,
    /// The report was a `Register`: send `RegisterAccepted` once the
    /// `RegisterNode` apply bumps the epoch (ADR 0009 step 2).
    register: bool,
    /// Any report shape counts as liveness for this node.
    liveness: bool,
}

impl Normalized {
    fn empty() -> Self {
        Normalized {
            commands: Vec::new(),
            stops: Vec::new(),
            preempts: Vec::new(),
            agent_commands: Vec::new(),
            register: false,
            liveness: true,
        }
    }
}

/// Run the ingestion loop until shutdown.
#[allow(clippy::too_many_arguments)]
pub async fn run<C: Consensus>(
    consensus: Arc<C>,
    views: StateViews,
    router: RouterHandle,
    liveness: NodeLiveness,
    usage: NodeUsage,
    mut inbound: mpsc::Receiver<InboundReport>,
    mut status: watch::Receiver<ConsensusStatus>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        let Some(term) = leadership::wait_for_leadership(&mut status, &mut shutdown).await else {
            return;
        };
        tracing::debug!(
            term,
            "ingestion: gained leadership, draining inbound reports"
        );

        let lost_leadership = drain(
            &consensus,
            &views,
            &router,
            &liveness,
            &usage,
            &mut inbound,
            &mut status,
            term,
            &mut shutdown,
        )
        .await;
        if !lost_leadership {
            // The inbound sender side is gone (agent gateway shut down)
            // rather than leadership having moved; nothing left to ingest.
            return;
        }
    }
}

/// Drain inbound reports until leadership is lost or shutdown.
///
/// Returns `true` when it stopped because leadership was lost (the caller should
/// re-gate), `false` when the inbound channel closed for good.
#[allow(clippy::too_many_arguments)]
async fn drain<C: Consensus>(
    consensus: &Arc<C>,
    views: &StateViews,
    router: &RouterHandle,
    liveness: &NodeLiveness,
    usage: &NodeUsage,
    inbound: &mut mpsc::Receiver<InboundReport>,
    status: &mut watch::Receiver<ConsensusStatus>,
    term: u64,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    loop {
        tokio::select! {
            biased;
            _ = leadership::until_leadership_lost(status, term, shutdown) => {
                return true;
            }
            report = inbound.recv() => {
                let Some(report) = report else { return false };
                if let Some(lost) =
                    ingest(consensus, views, router, liveness, usage, term, &report).await
                {
                    return lost;
                }
            }
        }
    }
}

/// Normalize and act on one report under leadership of `term`. Returns
/// `Some(lost_leadership)` if the drain loop should stop, `None` to keep
/// draining.
#[allow(clippy::too_many_arguments)]
async fn ingest<C: Consensus>(
    consensus: &Arc<C>,
    views: &StateViews,
    router: &RouterHandle,
    liveness: &NodeLiveness,
    usage: &NodeUsage,
    term: u64,
    report: &InboundReport,
) -> Option<bool> {
    let node = report.node;
    let now = Timestamp::now();
    let view = views.latest();
    let normalized = normalize(&view, report, now);

    if normalized.liveness {
        // Scoped to the term this drain runs under: a report that lands
        // after leadership moved is not evidence for whoever leads now.
        liveness.mark(term, node);
    }
    record_usage(usage, report);

    // Propose every log command; remember a successful RegisterNode's index so
    // we can read-our-writes before stamping RegisterAccepted.
    let mut register_index: Option<u64> = None;
    for command in normalized.commands {
        let is_register = matches!(command, Command::RegisterNode(_));
        match consensus.propose(command).await {
            Ok(applied) => match applied.outcome {
                Ok(_) => {
                    if is_register {
                        register_index = Some(applied.log_index);
                    }
                }
                Err(reason) => {
                    tracing::debug!(?reason, "ingestion: benign rejection");
                }
            },
            Err(e) if e.is_retryable() => {
                tracing::info!(
                    error = %e,
                    "ingestion: retryable propose error, re-gating on leadership"
                );
                return Some(true);
            }
            Err(e) => {
                tracing::error!(error = %e, "ingestion: fatal propose error");
                return Some(false);
            }
        }
    }

    // Route stops directly (never log commands, command-catalog.md).
    if !normalized.stops.is_empty() {
        let grace = view.state().policy.abort_grace;
        for allocation in normalized.stops {
            let command = stop_job_command(allocation, grace);
            if router.send(RouteCommand { node, command }).await.is_err() {
                tracing::warn!(?allocation, "ingestion: router closed routing StopJob");
            }
        }
    }
    for command in normalized.preempts {
        if router.send(RouteCommand { node, command }).await.is_err() {
            tracing::warn!(%node, "ingestion: router closed routing PreemptJob");
        }
    }

    // Route the re-derived agent commands the same way (ADR 0044 §5).
    for command in normalized.agent_commands {
        if router.send(RouteCommand { node, command }).await.is_err() {
            tracing::warn!(%node, "ingestion: router closed routing an agent command");
        }
    }

    // After a RegisterNode applies, wait until the manager's view carries the
    // bumped epoch (read-your-writes), then route RegisterAccepted so its
    // stamped token carries the fresh epoch (ADR 0009 step 2).
    if normalized.register {
        if let Some(index) = register_index {
            if views.at_least(index).await.is_ok() {
                let command = register_accepted_command();
                if router.send(RouteCommand { node, command }).await.is_err() {
                    tracing::warn!(%node, "ingestion: router closed routing RegisterAccepted");
                }
            }
        } else {
            // Unreachable today — apply never rejects RegisterNode — but a
            // rejection would otherwise strand the agent silently: no
            // RegisterAccepted means it retries registration forever.
            tracing::warn!(
                %node,
                "ingestion: RegisterNode was rejected, not routing RegisterAccepted"
            );
        }
    }

    None
}

/// Peel a heartbeat's `used` reading off into the leader's usage sink (ADR
/// 0039) — beside `liveness.mark`, and deliberately outside [`normalize`].
///
/// Structurally, not just by convention: `normalize` returns a [`Normalized`]
/// whose only outputs are log commands and stop routes, so a field read here
/// has nowhere to become a command even by mistake. Usage is observed-only —
/// it is never replicated, never snapshotted, and never priced.
///
/// Best-effort like liveness: no epoch check (a stale-epoch heartbeat is still
/// this node reporting its own containers), and a malformed `NodeUsage` is
/// dropped with a debug line rather than failing the report.
fn record_usage(usage: &NodeUsage, report: &InboundReport) {
    let Some(Body::Heartbeat(hb)) = report.report.body.as_ref() else {
        return;
    };
    let Some(reported) = hb.used.clone() else {
        // Absent = "not measured" (agent.proto). Nothing is recorded, so the
        // node's previous reading ages out rather than being overwritten with
        // a zero.
        return;
    };
    match coppice_proto::convert::node_usage_from_pb(reported) {
        // The sink stamps its own receipt time: `sampled_at` is the agent's
        // clock and stays advisory (ADR 0039).
        Ok((used, sampled_at)) => usage.record(report.node, used, sampled_at),
        Err(e) => {
            tracing::debug!(%report.node, error = %e, "ingestion: malformed heartbeat usage, dropping");
        }
    }
}

/// Normalize one agent report into a [`Normalized`] verdict.
///
/// Fencing (ADR 0009), view-based dedupe, timestamping, and the ObservedSet /
/// heartbeat diffs. See
/// `docs/architecture/command-catalog.md#the-agent-report-ingestion-boundary`.
fn normalize(view: &StateView, report: &InboundReport, now: Timestamp) -> Normalized {
    let node = report.node;
    let report_epoch = report.report.node_epoch;
    let mut out = Normalized::empty();

    let Some(body) = report.report.body.as_ref() else {
        tracing::debug!(%node, "ingestion: empty report body");
        return out;
    };

    match body {
        // Registration is always legal — no fencing check (command-catalog.md
        // #registernode).
        Body::Register(reg) => {
            out.register = true;
            let capacity = match reg
                .capacity
                .clone()
                .and_then(|c| Resources::try_from(c).ok())
            {
                Some(c) => c,
                None => {
                    tracing::warn!(%node, "ingestion: Register with bad capacity, dropping");
                    out.register = false;
                    return out;
                }
            };
            // Labels: the agent sends canonical (ascending, unique) key/value
            // pairs; a duplicate key here is benign (last wins).
            let mut labels = BTreeMap::new();
            for label in &reg.labels {
                labels.insert(label.key.clone(), label.value.clone());
            }
            // Advertised NodeService address (ADR 0034); an empty string is a
            // second spelling of "no service", canonicalized to None.
            let service_addr = reg.service_addr.clone().filter(|addr| !addr.is_empty());
            // Host facts are display-only, so a malformed reading is never
            // worth dropping a registration over: unknown fields are already
            // the zero value, and a `detected_capacity` that fails to convert
            // simply reads as "not detected".
            let host_facts = reg.host_facts.clone().map(Into::into);
            let detected_capacity = reg
                .detected_capacity
                .clone()
                .and_then(|c| Resources::try_from(c).ok());
            out.commands.push(Command::RegisterNode(RegisterNode {
                node,
                capacity,
                labels,
                registered_at: now,
                service_addr,
                host_facts,
                detected_capacity,
                // The agent's own shutdown announcement (ADR 0041). Rides
                // `RegisterNode` itself, so a re-registration that omits it
                // clears the flag at the same log position that bumps the
                // epoch.
                draining: reg.draining,
                // ADR 0044 §4: the agent's `[preemption] preemptible_only`,
                // rewritten by every registration like capacity and labels.
                preemptible_only: reg.preemptible_only,
                // ADR 0044 §5, display-only: rewritten with `draining`.
                interruption_deadline: reported_instant(reg.interruption_deadline_us),
            }));
        }

        // Periodic liveness + running-set invariant check (ADR 0009 last
        // paragraph). ImageCacheInventory is observed-only soft-scoring input
        // (ADR 0010) — never a command; ignored in v1. `used` is likewise
        // observed-only and must never reach a command: it is deliberately not
        // read here, and the consumer that will peel it off lives beside
        // `liveness.mark`, outside the normalizer.
        Body::Heartbeat(hb) => {
            let Some(node_record) = view.state().nodes.get(&node) else {
                tracing::debug!(%node, "ingestion: heartbeat for unknown node, dropping");
                return out;
            };
            if report_epoch != node_record.epoch {
                // Stale epoch: still counts for liveness, but produces no
                // commands or diff (ADR 0009).
                return out;
            }
            heartbeat_diff(view, node, report_epoch, hb, now, &mut out);
        }

        Body::AttemptStatus(status) => {
            let Some(node_record) = view.state().nodes.get(&node) else {
                tracing::debug!(%node, "ingestion: attempt status for unknown node, dropping");
                return out;
            };
            if report_epoch != node_record.epoch {
                // Stale epoch: AttemptStatus is dropped entirely (ADR 0009).
                tracing::debug!(%node, "ingestion: stale-epoch attempt status dropped");
                return out;
            }
            attempt_status_diff(view, status, now, &mut out);
        }

        Body::ObservedSet(set) => {
            let Some(node_record) = view.state().nodes.get(&node) else {
                tracing::debug!(%node, "ingestion: observed set for unknown node, dropping");
                return out;
            };
            let stale = report_epoch != node_record.epoch;
            observed_set_diff(view, node, report_epoch, set, now, stale, &mut out);
        }

        // A delivered notice (ADR 0044 §3), fenced like an attempt status: a
        // stale-epoch notice describes work the re-registration's
        // ObservedSet will report again, with its mark, under the new epoch.
        Body::AttemptNotice(notice) => {
            let Some(node_record) = view.state().nodes.get(&node) else {
                tracing::debug!(%node, "ingestion: attempt notice for unknown node, dropping");
                return out;
            };
            if report_epoch != node_record.epoch {
                tracing::debug!(%node, "ingestion: stale-epoch attempt notice dropped");
                return out;
            }
            let Some(attempt_id) = notice
                .attempt
                .clone()
                .and_then(|a| AttemptId::try_from(a).ok())
            else {
                tracing::debug!("ingestion: attempt notice with malformed attempt id, dropping");
                return out;
            };
            let Some(reason) = notice
                .reason
                .clone()
                .and_then(|r| PreemptReason::try_from(r).ok())
            else {
                tracing::debug!(
                    ?attempt_id,
                    "ingestion: attempt notice with bad reason, dropping"
                );
                return out;
            };
            let mark = Notice {
                reason,
                remaining: reported_runtime(notice.remaining_us),
                shortfall: reported_runtime(notice.shortfall_us),
            };
            notice_diff(view, node, attempt_id, mark, now, &mut out.commands);
        }
    }

    out
}

/// A display-only agent wall-clock instant (`int64` µs): out-of-range reads
/// as absent rather than failing the report it rides.
fn reported_instant(micros: Option<i64>) -> Option<Timestamp> {
    micros.and_then(Timestamp::from_micros)
}

/// A delivered notice as the agent reported it, from either an
/// `AttemptNotice` or a mark repeated in an `ObservedSet`.
#[derive(Debug, Clone, Copy)]
struct Notice {
    reason: PreemptReason,
    remaining: Duration,
    shortfall: Duration,
}

/// Whether `RecordAttemptNotified` would change the attempt's record. Deduping
/// keeps the post-reconnect ObservedSet repeat from writing a log entry per
/// reconnect.
fn notice_changes_record(record: &AttemptRecord, notice: &Notice, now: Timestamp) -> bool {
    let deadline = now.saturating_add(notice.remaining);
    match record.preemption.and_then(|p| p.acknowledged) {
        Some(ack) => deadline < ack.deadline,
        None => true,
    }
}

/// Normalize a delivered notice (ADR 0044 §3) into `RecordAttemptNotified`,
/// stamped with the leader's receive time.
///
/// A notice for a `Dispatching` attempt proves the container is running (the
/// agent only signals running containers), so `RecordAttemptStarted` is
/// proposed first: apply only records a notice for a `Running` attempt.
fn notice_diff(
    view: &StateView,
    node: NodeId,
    attempt_id: AttemptId,
    notice: Notice,
    now: Timestamp,
    commands: &mut Vec<Command>,
) {
    let Some(record) = view.state().attempts.get(&attempt_id) else {
        tracing::debug!(?attempt_id, "ingestion: attempt notice for unknown attempt");
        return;
    };
    if record.attempt.node != node {
        tracing::warn!(?attempt_id, %node, "ingestion: attempt notice from a node the attempt is not on, dropping");
        return;
    }
    match record.attempt.state {
        AttemptState::Dispatching => {
            commands.push(Command::RecordAttemptStarted(RecordAttemptStarted {
                attempt: attempt_id,
                observed_at: now,
            }));
        }
        AttemptState::Running => {
            if !notice_changes_record(record, &notice, now) {
                return;
            }
        }
        // Exited, ended, or never started: nothing a notice can still change.
        _ => return,
    }
    commands.push(notice_command(attempt_id, notice, now));
}

fn notice_command(attempt: AttemptId, notice: Notice, now: Timestamp) -> Command {
    Command::RecordAttemptNotified(RecordAttemptNotified {
        attempt,
        reason: notice.reason,
        remaining: notice.remaining,
        shortfall: notice.shortfall,
        observed_at: now,
    })
}

/// Whether an agent may report `Revoked` for this attempt: only for a launch
/// it refused at the door — a drain backfill past its launch bound (ADR 0044
/// §5), which never started. Every other `Revoked` is `CommitPlacements`'
/// outcome alone (command-catalog.md), and apply's `RecordAttemptOutcome`
/// rejects it. Shared by the `AttemptStatus` and ObservedSet paths, so a
/// refusal that only reaches the coordinator through a reconnect resolves
/// the same way as one reported live.
fn agent_may_report_revoked(record: &coppice_state::AttemptRecord) -> bool {
    record.drain_cutoff.is_some()
        && record.started_at.is_none()
        && phase_rank(&record.attempt.state) < phase_rank(&AttemptState::Running)
}

/// Linear rank of an attempt phase, for the monotonic dedupe checks.
fn phase_rank(state: &AttemptState) -> u8 {
    match state {
        AttemptState::Accruing => 0,
        AttemptState::Ready => 1,
        AttemptState::Dispatching => 2,
        AttemptState::Running => 3,
        AttemptState::Finalizing => 4,
        AttemptState::Terminal(_) => 5,
    }
}

/// Runtime since the attempt reached `Running`, clamped at zero: the
/// reporting node's clock can legitimately be behind the stamp that recorded
/// the start.
fn runtime_since(started_at: Option<Timestamp>, now: Timestamp) -> Duration {
    match started_at {
        Some(started) => (now - started).max(Duration::ZERO),
        None => Duration::ZERO,
    }
}

/// An agent-reported runtime (`uint64` µs on the agent wire) as a domain
/// span, saturating: the domain type is signed, so a report past `i64::MAX`
/// µs — ~292 000 years, only reachable from a corrupt or hostile agent —
/// pins at the maximum rather than wrapping negative and pricing as zero.
fn reported_runtime(runtime_us: u64) -> Duration {
    Duration::from_micros(i64::try_from(runtime_us).unwrap_or(i64::MAX))
}

/// An `AttemptStatus` report (fresh epoch): dedupe by `(attempt, state)`
/// against the view and emit at most one attempt-progress command
/// (command-catalog.md).
fn attempt_status_diff(
    view: &StateView,
    status: &coppice_proto::pb::agent::v1::AttemptStatus,
    now: Timestamp,
    out: &mut Normalized,
) {
    let Some(attempt_id) = status
        .attempt
        .clone()
        .and_then(|a| AttemptId::try_from(a).ok())
    else {
        tracing::debug!("ingestion: attempt status with malformed attempt id, dropping");
        return;
    };
    let observed = match status
        .observed
        .clone()
        .and_then(|o| AttemptState::try_from(o).ok())
    {
        Some(o) => o,
        None => {
            tracing::debug!(
                ?attempt_id,
                "ingestion: attempt status with bad observed state"
            );
            return;
        }
    };
    let Some(record) = view.state().attempts.get(&attempt_id) else {
        // Unknown attempt: stale report (apply would reject `UnknownAttempt`).
        tracing::debug!(?attempt_id, "ingestion: attempt status for unknown attempt");
        return;
    };
    let current_rank = phase_rank(&record.attempt.state);

    match observed {
        AttemptState::Running => {
            // Skip if already Running/Finalizing/Terminal.
            if current_rank < phase_rank(&AttemptState::Running) {
                out.commands
                    .push(Command::RecordAttemptStarted(RecordAttemptStarted {
                        attempt: attempt_id,
                        observed_at: now,
                    }));
            }
        }
        AttemptState::Finalizing => {
            // Skip if already >= Finalizing.
            if current_rank < phase_rank(&AttemptState::Finalizing) {
                out.commands
                    .push(Command::RecordAttemptExited(RecordAttemptExited {
                        attempt: attempt_id,
                        observed_at: now,
                    }));
            }
        }
        AttemptState::Terminal(outcome) => {
            if record.attempt.state.is_terminal() {
                return; // already terminal (dedupe)
            }
            // A Revoked other than a refused backfill launch is dropped, as
            // apply would reject it.
            if matches!(outcome, AttemptOutcome::Revoked) && !agent_may_report_revoked(record) {
                tracing::warn!(?attempt_id, "ingestion: agent reported Revoked, dropping");
                return;
            }
            out.commands
                .push(Command::RecordAttemptOutcome(RecordAttemptOutcome {
                    attempt: attempt_id,
                    outcome,
                    actual_runtime: reported_runtime(status.runtime_us),
                    observed_at: now,
                }));
        }
        // Agents cannot observe pre-dispatch phases.
        AttemptState::Accruing | AttemptState::Ready | AttemptState::Dispatching => {
            tracing::warn!(
                ?attempt_id,
                "ingestion: agent reported an unobservable attempt state, dropping"
            );
        }
    }
}

/// The heartbeat running-set diff (fresh epoch): adopt Dispatching containers
/// the agent confirms running, stop containers with no live intent, and mark
/// `Running` attempts absent from the set as lost. A `Dispatching` attempt
/// absent from the set is NOT lost — the `StartJob` may still be in flight
/// (ADR 0009).
fn heartbeat_diff(
    view: &StateView,
    node: NodeId,
    report_epoch: u64,
    hb: &coppice_proto::pb::agent::v1::Heartbeat,
    now: Timestamp,
    out: &mut Normalized,
) {
    // The agent's shutdown announcement (ADR 0041), diffed against the
    // replicated record: only a *change* becomes a command, so a steady
    // stream of draining heartbeats proposes nothing. The caller already
    // established that the node is known and the epoch is current, so a
    // `SetNodeDraining` here can never write a record the agent no longer
    // owns. The diff reads the latest applied view like every other
    // ingestion dedupe; apply is idempotent, so losing a proposal race
    // under latency costs at most one redundant log entry.
    //
    // The provider's interruption deadline (ADR 0044 §5) is the same
    // announcement's display-only companion, diffed the same way.
    let interruption_deadline = reported_instant(hb.interruption_deadline_us);
    if view.state().nodes.get(&node).is_some_and(|record| {
        record.draining != hb.draining || record.interruption_deadline != interruption_deadline
    }) {
        out.commands.push(Command::SetNodeDraining(SetNodeDraining {
            node,
            draining: hb.draining,
            interruption_deadline,
            at: now,
        }));
    }

    // The operator's deadline drain (ADR 0044 §5, "Durability"): reconcile
    // the replicated record against the agent's echo of the target it last
    // accepted, and re-send the `Drain` (or its withdrawal) on any mismatch.
    // The rule itself lives beside the abort rule in dispatch.
    let echo = reported_instant(hb.drain_target_us);
    out.agent_commands
        .extend(drain_command_for(view.state(), node, echo));

    let running: BTreeSet<AllocationId> = hb
        .running
        .iter()
        .filter_map(|a| AllocationId::try_from(a.clone()).ok())
        .collect();

    let mut adopted: Vec<AttemptId> = Vec::new();
    let mut lost: Vec<LostAttempt> = Vec::new();

    // Forward: each reported-running allocation.
    for allocation in &running {
        match view.state().allocations.get(allocation) {
            None => out.stops.push(*allocation), // unknown allocation
            Some(alloc) if alloc.allocation.state == AllocationState::Released => {
                out.stops.push(*allocation);
            }
            Some(alloc) => {
                let attempt_id = alloc.allocation.attempt;
                match view.state().attempts.get(&attempt_id) {
                    None => out.stops.push(*allocation),
                    Some(att) if att.attempt.state.is_terminal() => out.stops.push(*allocation),
                    Some(att) if att.attempt.state == AttemptState::Dispatching => {
                        adopted.push(attempt_id);
                    }
                    Some(_) => {} // Running (normal) or otherwise: nothing
                }
            }
        }
    }

    // Reverse: `Running` attempts on this node absent from the running set are
    // lost. `Dispatching` (StartJob may be in flight) and `Finalizing`
    // (naturally absent from a running list) are NOT lost.
    for (attempt_id, att) in view.state().attempts.iter() {
        if att.attempt.node != node {
            continue;
        }
        if att.attempt.state == AttemptState::Running && !running.contains(&att.attempt.allocation)
        {
            lost.push(LostAttempt {
                attempt: *attempt_id,
                outcome: AttemptOutcome::AgentError,
                actual_runtime: runtime_since(att.started_at, now),
            });
        }
    }

    // Don't spam the log with empty reconciles (command-catalog.md).
    if !adopted.is_empty() || !lost.is_empty() {
        out.commands.push(Command::ReconcileNode(ReconcileNode {
            node,
            node_epoch: report_epoch,
            adopted,
            lost,
            observed_at: now,
        }));
    }
}

/// The full ObservedSet restart diff (ADR 0009 step 3). Under a stale epoch it
/// is demoted to reconciliation input: only the stop verdicts survive (they
/// depend on current state alone), never a `ReconcileNode` or attempt-outcome
/// command.
fn observed_set_diff(
    view: &StateView,
    node: NodeId,
    report_epoch: u64,
    set: &coppice_proto::pb::agent::v1::ObservedSet,
    now: Timestamp,
    stale: bool,
    out: &mut Normalized,
) {
    let mut adopted: Vec<AttemptId> = Vec::new();
    // Notice marks repeated for running work (ADR 0044 §3), proposed after
    // the `ReconcileNode` so an adopted attempt is `Running` by then.
    let mut notices: Vec<Command> = Vec::new();
    let mut mentioned_alloc: BTreeSet<AllocationId> = BTreeSet::new();
    let mut mentioned_attempt: BTreeSet<AttemptId> = BTreeSet::new();

    for obs in &set.allocations {
        let Some(alloc_id) = obs
            .allocation
            .clone()
            .and_then(|a| AllocationId::try_from(a).ok())
        else {
            tracing::debug!("ingestion: observed allocation with malformed id, skipping");
            continue;
        };
        mentioned_alloc.insert(alloc_id);
        if let Some(attempt_id) = obs
            .attempt
            .clone()
            .and_then(|a| AttemptId::try_from(a).ok())
        {
            mentioned_attempt.insert(attempt_id);
        }

        // Live intent = the allocation exists and is not Released, and its
        // attempt exists and is non-terminal.
        let live = view
            .state()
            .allocations
            .get(&alloc_id)
            .filter(|a| a.allocation.state != AllocationState::Released)
            .and_then(|a| view.state().attempts.get(&a.allocation.attempt))
            .filter(|att| !att.attempt.state.is_terminal())
            .map(|att| {
                (
                    att.attempt.id,
                    att.attempt.state.clone(),
                    attempt_has_pending_abort(view.state(), att),
                    pending_preempt_command(view.state(), att),
                    agent_may_report_revoked(att),
                )
            });

        let Some((attempt_id, attempt_state, abort_pending, preempt, revoked_ok)) = live else {
            // No live intent: a running container is orphaned → stop; an
            // exited one is already settled → ignore.
            if obs.running {
                out.stops.push(alloc_id);
            }
            continue;
        };

        // A pending abort's StopJob was routed once, when AbortJobs applied,
        // and is dropped if this node had no session then. Re-derive it from
        // state on every session open. Like the orphan stop it depends only on
        // current state, so it survives a stale epoch. The ObservedSet follows
        // RegisterAccepted on the same ordered report path, so the session is
        // live when this routes. A Dispatching attempt is still adopted below;
        // the agent then reports Aborted after the stop. An unresolved
        // allocation (a start still in flight) gets it too: the agent queues
        // the stop until the start returns, and no later report re-derives it.
        let unresolved = !obs.running && obs.outcome.is_none();
        if (obs.running || unresolved) && abort_pending {
            out.stops.push(alloc_id);
        }
        // A pending scheduler preemption (ADR 0044 §4) is re-derived the same
        // way, but only for a container the agent reports running: an
        // unresolved one is a start or stop still in flight, and the start
        // cannot be (the coordinator saw it running) while a stop in flight
        // ends it anyway. An agent that already acted re-reports its mark.
        if obs.running {
            if let Some(command) = preempt {
                out.preempts.push(command);
            }
        }

        if stale {
            // Demoted: stops (handled above) are the only safe verdict.
            continue;
        }

        if obs.running {
            if let Some(mark) = obs.notice.as_ref() {
                match observed_notice(mark) {
                    Some(notice) => match attempt_state {
                        AttemptState::Dispatching => {
                            notices.push(notice_command(attempt_id, notice, now));
                        }
                        AttemptState::Running => {
                            let changes = view
                                .state()
                                .attempts
                                .get(&attempt_id)
                                .is_some_and(|r| notice_changes_record(r, &notice, now));
                            if changes {
                                notices.push(notice_command(attempt_id, notice, now));
                            }
                        }
                        _ => {}
                    },
                    None => tracing::debug!(
                        ?attempt_id,
                        "ingestion: observed notice with bad reason, ignoring"
                    ),
                }
            }
            match attempt_state {
                AttemptState::Dispatching => adopted.push(attempt_id),
                AttemptState::Running => {} // already running, benign
                AttemptState::Finalizing => {
                    tracing::debug!(?attempt_id, "ingestion: observed running but finalizing");
                }
                _ => {} // Accruing/Ready with a live container: leave it
            }
        } else if obs.outcome.is_none() {
            // Unresolved (agent.proto): mentioned, so not lost below; not
            // running, so not adopted. The agent's AttemptStatus resolves it.
            tracing::debug!(
                ?attempt_id,
                "ingestion: observed allocation unresolved (start or stop in flight)"
            );
        } else {
            // Observed exit: record the outcome (attempt is non-terminal here).
            // A journaled launch refusal whose terminal status never landed
            // keeps its Revoked (a free requeue); any other Revoked becomes
            // AgentError.
            let outcome = obs
                .outcome
                .clone()
                .and_then(|o| AttemptOutcome::try_from(o).ok())
                .filter(|o| revoked_ok || !matches!(o, AttemptOutcome::Revoked))
                .unwrap_or_else(|| {
                    tracing::warn!(
                        ?attempt_id,
                        "ingestion: observed exit with missing/Revoked outcome, using AgentError"
                    );
                    AttemptOutcome::AgentError
                });
            out.commands
                .push(Command::RecordAttemptOutcome(RecordAttemptOutcome {
                    attempt: attempt_id,
                    outcome,
                    actual_runtime: reported_runtime(obs.runtime_us),
                    observed_at: now,
                }));
        }
    }

    if stale {
        return;
    }

    // Reverse: every Dispatching/Running/Finalizing attempt on this node not
    // mentioned anywhere in the set is lost. Dispatching-absent IS lost here
    // (unlike heartbeats) because the ObservedSet follows a re-registration
    // whose epoch bump already fenced any in-flight StartJob (ADR 0009).
    let mut lost: Vec<LostAttempt> = Vec::new();
    for (attempt_id, att) in view.state().attempts.iter() {
        if att.attempt.node != node {
            continue;
        }
        let live = matches!(
            att.attempt.state,
            AttemptState::Dispatching | AttemptState::Running | AttemptState::Finalizing
        );
        if live
            && !mentioned_attempt.contains(attempt_id)
            && !mentioned_alloc.contains(&att.attempt.allocation)
        {
            lost.push(LostAttempt {
                attempt: *attempt_id,
                outcome: AttemptOutcome::AgentError,
                actual_runtime: runtime_since(att.started_at, now),
            });
        }
    }

    if !adopted.is_empty() || !lost.is_empty() {
        out.commands.push(Command::ReconcileNode(ReconcileNode {
            node,
            node_epoch: report_epoch,
            adopted,
            lost,
            observed_at: now,
        }));
    }
    out.commands.extend(notices);
}

/// An `ObservedSet`'s repeated notice mark, or `None` with a bad reason.
fn observed_notice(mark: &coppice_proto::pb::agent::v1::ObservedNotice) -> Option<Notice> {
    let reason = PreemptReason::try_from(mark.reason.clone()?).ok()?;
    Some(Notice {
        reason,
        remaining: reported_runtime(mark.remaining_us),
        shortfall: reported_runtime(mark.shortfall_us),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use coppice_core::bytes::ByteSize;
    use coppice_core::id::JobId;
    use coppice_state::StateMachine;

    use coppice_proto::pb::agent::v1::{
        AgentReport, AttemptStatus, Heartbeat, ObservedAllocation, ObservedSet, Register,
    };
    use coppice_proto::pb::core::v1::{HostFacts, Label};

    use crate::test_support::{
        allocation_record, attempt_record, job_record, node_record, view_of,
    };

    /// The fixture "now", one second past the epoch. A function rather than
    /// a const because `Timestamp`'s range check is a runtime one.
    fn now() -> Timestamp {
        Timestamp::UNIX_EPOCH + Duration::from_secs(1)
    }

    fn requested() -> Resources {
        Resources {
            cpu_millis: 250,
            memory: ByteSize::from_mib(1),
            disk: ByteSize::ZERO,
        }
    }

    fn report(node: NodeId, epoch: u64, body: Body) -> InboundReport {
        InboundReport {
            node,
            report: AgentReport {
                node: Some(node.into()),
                node_epoch: epoch,
                body: Some(body),
            },
        }
    }

    fn heartbeat(running: &[AllocationId]) -> Body {
        Body::Heartbeat(Heartbeat {
            capacity: None,
            running: running.iter().map(|a| (*a).into()).collect(),
            image_cache: None,
            used: None,
            draining: false,
            interruption_deadline_us: None,
            drain_target_us: None,
        })
    }

    /// A heartbeat carrying the agent's shutdown announcement (ADR 0041).
    fn draining_heartbeat(draining: bool) -> Body {
        Body::Heartbeat(Heartbeat {
            capacity: None,
            running: Vec::new(),
            image_cache: None,
            used: None,
            draining,
            interruption_deadline_us: None,
            drain_target_us: None,
        })
    }

    /// A heartbeat carrying a `used` reading (ADR 0039).
    fn heartbeat_with_usage(used: &Resources, sampled_at: Timestamp) -> Body {
        Body::Heartbeat(Heartbeat {
            capacity: None,
            running: Vec::new(),
            image_cache: None,
            used: Some(coppice_proto::convert::node_usage_to_pb(used, sampled_at)),
            draining: false,
            interruption_deadline_us: None,
            drain_target_us: None,
        })
    }

    fn attempt_status(attempt: AttemptId, observed: &AttemptState, runtime_us: u64) -> Body {
        Body::AttemptStatus(AttemptStatus {
            allocation: Some(AllocationId::new().into()),
            attempt: Some(attempt.into()),
            job: Some(JobId::new().into()),
            observed: Some(observed.into()),
            runtime_us,
        })
    }

    fn observed(
        alloc: AllocationId,
        attempt: AttemptId,
        running: bool,
        outcome: Option<&AttemptOutcome>,
        runtime_us: u64,
    ) -> ObservedAllocation {
        ObservedAllocation {
            allocation: Some(alloc.into()),
            attempt: Some(attempt.into()),
            job: Some(JobId::new().into()),
            running,
            outcome: outcome.map(|o| o.into()),
            runtime_us,
            notice: None,
        }
    }

    #[test]
    fn register_emits_register_node_no_fencing() {
        let node = NodeId::new();
        let view = view_of(StateMachine::default());
        let reg = Body::Register(Register {
            capacity: Some((&requested()).into()),
            labels: vec![Label {
                key: "zone".into(),
                value: "a".into(),
            }],
            service_addr: Some("10.0.0.7:9443".into()),
            host_facts: Some(HostFacts {
                os: "linux".into(),
                cpu_model: "AMD EPYC 7763 64-Core Processor".into(),
                physical_cores: 8,
                ..Default::default()
            }),
            detected_capacity: Some((&requested()).into()),
            draining: false,
            preemptible_only: false,
            interruption_deadline_us: None,
        });

        let out = normalize(&view, &report(node, 0, reg), now());

        assert!(out.register);
        assert!(out.liveness);
        assert_eq!(out.commands.len(), 1);
        match &out.commands[0] {
            Command::RegisterNode(rn) => {
                assert_eq!(rn.node, node);
                assert_eq!(rn.capacity, requested());
                assert_eq!(rn.labels.get("zone").map(String::as_str), Some("a"));
                assert_eq!(rn.registered_at, now());
                assert_eq!(rn.service_addr.as_deref(), Some("10.0.0.7:9443"));
                // Display-only facts ride the same command, unread by apply.
                let facts = rn.host_facts.as_ref().expect("host facts carried");
                assert_eq!(facts.cpu_model, "AMD EPYC 7763 64-Core Processor");
                assert_eq!(facts.physical_cores, 8);
                assert_eq!(rn.detected_capacity, Some(requested()));
            }
            other => panic!("expected RegisterNode, got {other:?}"),
        }
    }

    /// The agent's announcement rides `RegisterNode` itself, so the same log
    /// position that bumps the epoch settles the flag (ADR 0041).
    #[test]
    fn register_carries_the_agents_draining_announcement() {
        let node = NodeId::new();
        let view = view_of(StateMachine::default());
        let reg = |draining| {
            Body::Register(Register {
                capacity: Some((&requested()).into()),
                labels: Vec::new(),
                service_addr: None,
                host_facts: None,
                detected_capacity: None,
                draining,
                preemptible_only: false,
                interruption_deadline_us: None,
            })
        };

        for draining in [true, false] {
            let out = normalize(&view, &report(node, 0, reg(draining)), now());
            match &out.commands[..] {
                [Command::RegisterNode(rn)] => assert_eq!(rn.draining, draining),
                other => panic!("expected one RegisterNode, got {other:?}"),
            }
        }
    }

    /// A heartbeat whose announcement differs from the record proposes the
    /// change; one that agrees proposes nothing, so a draining agent's steady
    /// heartbeats do not spam the log (ADR 0041).
    #[test]
    fn a_heartbeat_proposes_set_node_draining_only_on_a_change() {
        let node = NodeId::new();
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 1, true));
        let view = view_of(sm.clone());

        // false -> true: the flip.
        let out = normalize(&view, &report(node, 1, draining_heartbeat(true)), now());
        match &out.commands[..] {
            [Command::SetNodeDraining(c)] => {
                assert_eq!(c.node, node);
                assert!(c.draining);
                assert_eq!(c.at, now());
            }
            other => panic!("expected one SetNodeDraining, got {other:?}"),
        }

        // Agreeing with the record: nothing.
        let out = normalize(&view, &report(node, 1, draining_heartbeat(false)), now());
        assert!(out.commands.is_empty());

        // And symmetrically, once the record carries the announcement, a
        // heartbeat that still carries it proposes nothing while one that has
        // dropped it retracts.
        sm.nodes.get_mut(&node).expect("node").draining = true;
        let drained_view = view_of(sm);
        let out = normalize(
            &drained_view,
            &report(node, 1, draining_heartbeat(true)),
            now(),
        );
        assert!(out.commands.is_empty());
        let out = normalize(
            &drained_view,
            &report(node, 1, draining_heartbeat(false)),
            now(),
        );
        match &out.commands[..] {
            [Command::SetNodeDraining(c)] => assert!(!c.draining),
            other => panic!("expected one SetNodeDraining, got {other:?}"),
        }
    }

    #[test]
    fn heartbeat_stale_epoch_is_liveness_only() {
        let node = NodeId::new();
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 2, true));
        let view = view_of(sm);

        // Report epoch 1 != current 2.
        let out = normalize(&view, &report(node, 1, heartbeat(&[])), now());
        assert!(out.commands.is_empty());
        assert!(out.stops.is_empty());
        assert!(out.liveness);
    }

    #[test]
    fn attempt_status_stale_epoch_is_dropped() {
        let node = NodeId::new();
        let attempt = AttemptId::new();
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 2, true));
        sm.attempts.insert(
            attempt,
            attempt_record(
                attempt,
                JobId::new(),
                AllocationId::new(),
                node,
                AttemptState::Dispatching,
                None,
            ),
        );
        let view = view_of(sm);

        let out = normalize(
            &view,
            &report(node, 1, attempt_status(attempt, &AttemptState::Running, 0)),
            now(),
        );
        assert!(out.commands.is_empty());
    }

    #[test]
    fn attempt_status_running_dedupes_on_view_state() {
        let node = NodeId::new();
        let attempt = AttemptId::new();
        let job = JobId::new();

        // Dispatching -> Running produces RecordAttemptStarted.
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 5, true));
        sm.attempts.insert(
            attempt,
            attempt_record(
                attempt,
                job,
                AllocationId::new(),
                node,
                AttemptState::Dispatching,
                None,
            ),
        );
        let out = normalize(
            &view_of(sm),
            &report(node, 5, attempt_status(attempt, &AttemptState::Running, 0)),
            now(),
        );
        assert_eq!(out.commands.len(), 1);
        assert!(matches!(out.commands[0], Command::RecordAttemptStarted(_)));

        // Already Running -> the duplicate produces nothing (view-based dedupe).
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 5, true));
        sm.attempts.insert(
            attempt,
            attempt_record(
                attempt,
                job,
                AllocationId::new(),
                node,
                AttemptState::Running,
                Some(now()),
            ),
        );
        let out = normalize(
            &view_of(sm),
            &report(node, 5, attempt_status(attempt, &AttemptState::Running, 0)),
            now(),
        );
        assert!(out.commands.is_empty());
    }

    #[test]
    fn attempt_status_terminal_revoked_is_dropped() {
        let node = NodeId::new();
        let attempt = AttemptId::new();
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 5, true));
        sm.attempts.insert(
            attempt,
            attempt_record(
                attempt,
                JobId::new(),
                AllocationId::new(),
                node,
                AttemptState::Running,
                Some(now()),
            ),
        );
        let out = normalize(
            &view_of(sm),
            &report(
                node,
                5,
                attempt_status(attempt, &AttemptState::Terminal(AttemptOutcome::Revoked), 0),
            ),
            now(),
        );
        assert!(out.commands.is_empty());
    }

    /// ADR 0044 §5: a drain backfill whose launch the agent refused at the
    /// door (never started) reports Revoked, and that one is accepted. A
    /// backfill that did start, or an ordinary attempt, still drops it.
    #[test]
    fn attempt_status_revoked_is_accepted_only_for_a_refused_backfill_launch() {
        let node = NodeId::new();
        let revoked = |state: AttemptState,
                       started: Option<Timestamp>,
                       cutoff: Option<Timestamp>| {
            let attempt = AttemptId::new();
            let mut sm = StateMachine::default();
            sm.nodes.insert(node, node_record(node, 5, true));
            let mut record = attempt_record(
                attempt,
                JobId::new(),
                AllocationId::new(),
                node,
                state,
                started,
            );
            record.drain_cutoff = cutoff;
            sm.attempts.insert(attempt, record);
            normalize(
                &view_of(sm),
                &report(
                    node,
                    5,
                    attempt_status(attempt, &AttemptState::Terminal(AttemptOutcome::Revoked), 0),
                ),
                now(),
            )
            .commands
        };
        let cutoff = Some(now());
        let accepted = revoked(AttemptState::Dispatching, None, cutoff);
        assert!(
            matches!(
                accepted.as_slice(),
                [Command::RecordAttemptOutcome(RecordAttemptOutcome {
                    outcome: AttemptOutcome::Revoked,
                    ..
                })]
            ),
            "{accepted:?}"
        );
        assert!(revoked(AttemptState::Running, Some(now()), cutoff).is_empty());
        assert!(revoked(AttemptState::Dispatching, None, None).is_empty());
    }

    #[test]
    fn heartbeat_diff_adopts_stops_and_loses() {
        let node = NodeId::new();
        let job = JobId::new();
        let (att_adopt, att_run, att_lost, att_disp) = (
            AttemptId::new(),
            AttemptId::new(),
            AttemptId::new(),
            AttemptId::new(),
        );
        let (a_adopt, a_run, a_lost, a_disp, a_ghost) = (
            AllocationId::new(),
            AllocationId::new(),
            AllocationId::new(),
            AllocationId::new(),
            AllocationId::new(),
        );

        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 5, true));
        for (att, alloc, state, started) in [
            (att_adopt, a_adopt, AttemptState::Dispatching, None),
            (att_run, a_run, AttemptState::Running, Some(now())),
            (
                att_lost,
                a_lost,
                AttemptState::Running,
                Some(now() - Duration::from_micros(1_000)),
            ),
            (att_disp, a_disp, AttemptState::Dispatching, None),
        ] {
            sm.attempts
                .insert(att, attempt_record(att, job, alloc, node, state, started));
            sm.allocations.insert(
                alloc,
                allocation_record(alloc, job, att, node, requested(), AllocationState::Active),
            );
        }
        let view = view_of(sm);

        // Reported running: adopt (Dispatching), normal (Running), unknown (ghost -> stop).
        let out = normalize(
            &view,
            &report(node, 5, heartbeat(&[a_adopt, a_run, a_ghost])),
            now(),
        );

        assert_eq!(out.stops, vec![a_ghost]);
        assert_eq!(out.commands.len(), 1);
        let Command::ReconcileNode(rn) = &out.commands[0] else {
            panic!("expected ReconcileNode");
        };
        assert_eq!(rn.node, node);
        assert_eq!(rn.node_epoch, 5);
        assert_eq!(rn.adopted, vec![att_adopt]);
        assert_eq!(rn.lost.len(), 1);
        assert_eq!(rn.lost[0].attempt, att_lost);
        assert_eq!(rn.lost[0].outcome, AttemptOutcome::AgentError);
        assert_eq!(rn.lost[0].actual_runtime, Duration::from_micros(1_000));
        // att_disp (Dispatching, absent from running) is NOT lost.
        assert!(!rn.lost.iter().any(|l| l.attempt == att_disp));
    }

    /// Regression for the heartbeat-exit race: once an attempt's terminal
    /// report has been applied, a heartbeat that omits its allocation from
    /// `running` must not mark it lost. The agent reports the exit before
    /// reaping the container (session `pending_reaps`), and ingestion is
    /// serial — each report's commands are applied before the next report is
    /// normalized — so by the time the post-exit heartbeat arrives the attempt
    /// has left `Running` and its absence is benign, even while the exited
    /// container still awaits its reap behind the telemetry drain barrier.
    #[test]
    fn heartbeat_absence_after_terminal_report_is_not_lost() {
        let node = NodeId::new();
        let job = JobId::new();

        for state in [
            AttemptState::Finalizing,
            AttemptState::Terminal(AttemptOutcome::Exited { code: 0 }),
        ] {
            let attempt = AttemptId::new();
            let alloc = AllocationId::new();
            let mut sm = StateMachine::default();
            sm.nodes.insert(node, node_record(node, 5, true));
            sm.attempts.insert(
                attempt,
                attempt_record(attempt, job, alloc, node, state.clone(), Some(now())),
            );
            sm.allocations.insert(
                alloc,
                allocation_record(
                    alloc,
                    job,
                    attempt,
                    node,
                    requested(),
                    AllocationState::Active,
                ),
            );

            let out = normalize(&view_of(sm), &report(node, 5, heartbeat(&[])), now());
            assert!(
                out.commands.is_empty(),
                "an exited-but-unreaped allocation absent from the heartbeat \
                 must not be reconciled as lost (state {state:?})"
            );
            assert!(out.stops.is_empty());
        }
    }

    #[test]
    fn observed_set_diff_adopts_stops_loses_and_records_exits() {
        let node = NodeId::new();
        let job = JobId::new();
        let (att_adopt, att_disp_lost, att_exit, att_rev) = (
            AttemptId::new(),
            AttemptId::new(),
            AttemptId::new(),
            AttemptId::new(),
        );
        let (a_adopt, a_disp_lost, a_exit, a_rev, a_stop) = (
            AllocationId::new(),
            AllocationId::new(),
            AllocationId::new(),
            AllocationId::new(),
            AllocationId::new(),
        );

        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 5, true));
        for (att, alloc, state) in [
            (att_adopt, a_adopt, AttemptState::Dispatching),
            (att_disp_lost, a_disp_lost, AttemptState::Dispatching),
            (att_exit, a_exit, AttemptState::Running),
            (att_rev, a_rev, AttemptState::Running),
        ] {
            sm.attempts.insert(
                att,
                attempt_record(
                    att,
                    job,
                    alloc,
                    node,
                    state,
                    Some(now() - Duration::from_micros(500)),
                ),
            );
            sm.allocations.insert(
                alloc,
                allocation_record(alloc, job, att, node, requested(), AllocationState::Active),
            );
        }
        let view = view_of(sm);

        let set = Body::ObservedSet(ObservedSet {
            allocations: vec![
                observed(a_adopt, att_adopt, true, None, 0),
                observed(a_stop, AttemptId::new(), true, None, 0), // no live intent
                observed(
                    a_exit,
                    att_exit,
                    false,
                    Some(&AttemptOutcome::Exited { code: 0 }),
                    7,
                ),
                observed(a_rev, att_rev, false, Some(&AttemptOutcome::Revoked), 3),
            ],
        });

        let out = normalize(&view, &report(node, 5, set), now());

        // Orphaned running container -> stop.
        assert_eq!(out.stops, vec![a_stop]);

        // Observed exit for att_exit records its real outcome.
        assert!(out.commands.iter().any(|c| matches!(
            c,
            Command::RecordAttemptOutcome(o)
                if o.attempt == att_exit
                    && o.outcome == AttemptOutcome::Exited { code: 0 }
                    && o.actual_runtime == Duration::from_micros(7)
        )));
        // Revoked from an agent is substituted with AgentError.
        assert!(out.commands.iter().any(|c| matches!(
            c,
            Command::RecordAttemptOutcome(o)
                if o.attempt == att_rev && o.outcome == AttemptOutcome::AgentError
        )));
        // ReconcileNode: adopt att_adopt, lose the Dispatching attempt absent
        // from the set (Dispatching-absent IS lost for an ObservedSet).
        let rn = out
            .commands
            .iter()
            .find_map(|c| match c {
                Command::ReconcileNode(rn) => Some(rn),
                _ => None,
            })
            .expect("a ReconcileNode");
        assert_eq!(rn.adopted, vec![att_adopt]);
        assert_eq!(rn.lost.len(), 1);
        assert_eq!(rn.lost[0].attempt, att_disp_lost);
    }

    /// An allocation the agent reports unresolved (not running, no outcome:
    /// its start or its own stop still in flight) is neither adopted, lost,
    /// nor given an outcome — whether its attempt is Dispatching or Running.
    #[test]
    fn observed_set_leaves_unresolved_allocations_alone() {
        let node = NodeId::new();
        let job = JobId::new();
        let (att_starting, att_stopping) = (AttemptId::new(), AttemptId::new());
        let (a_starting, a_stopping) = (AllocationId::new(), AllocationId::new());
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 5, true));
        for (att, alloc, state) in [
            (att_starting, a_starting, AttemptState::Dispatching),
            (att_stopping, a_stopping, AttemptState::Running),
        ] {
            sm.attempts.insert(
                att,
                attempt_record(att, job, alloc, node, state, Some(now())),
            );
            sm.allocations.insert(
                alloc,
                allocation_record(alloc, job, att, node, requested(), AllocationState::Active),
            );
        }
        let view = view_of(sm);
        let set = Body::ObservedSet(ObservedSet {
            allocations: vec![
                observed(a_starting, att_starting, false, None, 0),
                observed(a_stopping, att_stopping, false, None, 0),
            ],
        });
        let out = normalize(&view, &report(node, 5, set), now());
        assert!(out.stops.is_empty());
        assert!(
            out.commands.is_empty(),
            "no outcome, adoption or loss for unresolved work: {:?}",
            out.commands
        );
    }

    /// ADR 0044 §5: an agent that journaled a refused backfill launch and lost
    /// its session before the terminal status committed reports the refusal
    /// in the reconnect's ObservedSet. That Revoked is kept (a free requeue),
    /// under the same rule as the live `AttemptStatus`; any other observed
    /// Revoked still becomes AgentError.
    #[test]
    fn observed_set_keeps_revoked_only_for_a_refused_backfill_launch() {
        let node = NodeId::new();
        let job = JobId::new();
        let observed_outcome =
            |state: AttemptState, started: Option<Timestamp>, cutoff: Option<Timestamp>| {
                let (attempt, alloc) = (AttemptId::new(), AllocationId::new());
                let mut sm = StateMachine::default();
                sm.nodes.insert(node, node_record(node, 5, true));
                let mut record = attempt_record(attempt, job, alloc, node, state, started);
                record.drain_cutoff = cutoff;
                sm.attempts.insert(attempt, record);
                sm.allocations.insert(
                    alloc,
                    allocation_record(
                        alloc,
                        job,
                        attempt,
                        node,
                        requested(),
                        AllocationState::Active,
                    ),
                );
                let set = Body::ObservedSet(ObservedSet {
                    allocations: vec![observed(
                        alloc,
                        attempt,
                        false,
                        Some(&AttemptOutcome::Revoked),
                        0,
                    )],
                });
                normalize(&view_of(sm), &report(node, 5, set), now())
                    .commands
                    .into_iter()
                    .find_map(|c| match c {
                        Command::RecordAttemptOutcome(o) if o.attempt == attempt => Some(o.outcome),
                        _ => None,
                    })
            };
        let cutoff = Some(now());
        assert_eq!(
            observed_outcome(AttemptState::Dispatching, None, cutoff),
            Some(AttemptOutcome::Revoked),
            "a refused backfill launch keeps its Revoked"
        );
        assert_eq!(
            observed_outcome(AttemptState::Running, Some(now()), cutoff),
            Some(AttemptOutcome::AgentError),
            "a backfill that started cannot be revoked by its agent"
        );
        assert_eq!(
            observed_outcome(AttemptState::Dispatching, None, None),
            Some(AttemptOutcome::AgentError),
            "an ordinary attempt cannot be revoked by its agent"
        );
    }

    #[test]
    fn observed_set_stale_epoch_emits_stops_only() {
        let node = NodeId::new();
        let job = JobId::new();
        let att_disp = AttemptId::new();
        let (a_live, a_stop) = (AllocationId::new(), AllocationId::new());

        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 5, true));
        sm.attempts.insert(
            att_disp,
            attempt_record(att_disp, job, a_live, node, AttemptState::Dispatching, None),
        );
        sm.allocations.insert(
            a_live,
            allocation_record(
                a_live,
                job,
                att_disp,
                node,
                requested(),
                AllocationState::Active,
            ),
        );
        let view = view_of(sm);

        // Stale epoch (report 4 != current 5).
        let set = Body::ObservedSet(ObservedSet {
            allocations: vec![
                observed(a_live, att_disp, true, None, 0), // live intent -> ignored under stale
                observed(a_stop, AttemptId::new(), true, None, 0), // no intent -> stop
            ],
        });
        let out = normalize(&view, &report(node, 4, set), now());

        assert_eq!(out.stops, vec![a_stop]);
        assert!(
            out.commands.is_empty(),
            "stale ObservedSet emits no commands"
        );
    }

    /// Fixture: one attempt in `state` on a node at epoch 5, its job
    /// `Attempting` it, with `abort_requested` set iff `abort`.
    fn abort_fixture(
        state: AttemptState,
        abort: bool,
    ) -> (StateMachine, NodeId, AttemptId, AllocationId) {
        use coppice_core::job::{AbortRequest, JobState};
        let (node, job, att, alloc) = (
            NodeId::new(),
            JobId::new(),
            AttemptId::new(),
            AllocationId::new(),
        );
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 5, true));
        let mut record = job_record(job, "img", requested(), None);
        record.state = JobState::Attempting(att);
        if abort {
            record.spec.abort_requested = Some(AbortRequest {
                reason: None,
                requested_at: now(),
            });
        }
        sm.jobs.insert(job, record);
        sm.attempts
            .insert(att, attempt_record(att, job, alloc, node, state, None));
        sm.allocations.insert(
            alloc,
            allocation_record(alloc, job, att, node, requested(), AllocationState::Active),
        );
        (sm, node, att, alloc)
    }

    /// ObservedSet for the fixture's single allocation, sent at `epoch`.
    fn abort_diff(
        sm: StateMachine,
        node: NodeId,
        att: AttemptId,
        alloc: AllocationId,
        running: bool,
        epoch: u64,
    ) -> Normalized {
        let outcome = (!running).then_some(AttemptOutcome::Exited { code: 0 });
        let set = Body::ObservedSet(ObservedSet {
            allocations: vec![observed(alloc, att, running, outcome.as_ref(), 0)],
        });
        normalize(&view_of(sm), &report(node, epoch, set), now())
    }

    /// `abort_fixture`'s running attempt, made a scheduler victim (ADR 0044
    /// §4) with the record acknowledged or not.
    fn preempt_fixture(
        acknowledged: bool,
    ) -> (StateMachine, NodeId, AttemptId, AllocationId, JobId) {
        use coppice_core::attempt::{Acknowledged, Preemption};
        let (mut sm, node, att, alloc) = abort_fixture(AttemptState::Running, false);
        let for_job = JobId::new();
        let record = sm.attempts.get_mut(&att).unwrap();
        record.preemption = Some(Preemption {
            reason: PreemptReason::Priority { for_job },
            requested_at: now(),
            acknowledged: acknowledged.then(|| Acknowledged {
                notified_at: now(),
                deadline: now() + Duration::from_secs(60),
                notice_shortfall: Duration::ZERO,
            }),
        });
        (sm, node, att, alloc, for_job)
    }

    /// `PreemptJob` is routed once, at `PreemptRequested`, and dropped for a
    /// node with no session; the reconnect ObservedSet re-derives it while
    /// the record is unacknowledged.
    #[test]
    fn observed_set_resends_a_pending_preempt_job() {
        let (sm, node, att, alloc, for_job) = preempt_fixture(false);
        let out = abort_diff(sm, node, att, alloc, true, 5);
        assert!(out.stops.is_empty());
        let [command] = out.preempts.as_slice() else {
            panic!("expected one PreemptJob, got {:?}", out.preempts);
        };
        let Some(coppice_proto::pb::agent::v1::agent_command::Body::PreemptJob(pj)) = &command.body
        else {
            panic!("expected PreemptJob, got {command:?}");
        };
        assert_eq!(
            AllocationId::try_from(pj.allocation.clone().unwrap()).unwrap(),
            alloc
        );
        assert_eq!(
            PreemptReason::try_from(pj.reason.clone().unwrap()).unwrap(),
            PreemptReason::Priority { for_job }
        );
    }

    #[test]
    fn observed_set_no_preempt_job_once_acknowledged_or_not_running() {
        let (sm, node, att, alloc, _) = preempt_fixture(true);
        let out = abort_diff(sm, node, att, alloc, true, 5);
        assert!(out.preempts.is_empty(), "the mark already landed");

        // Unresolved (a stop in flight): left alone.
        let (sm, node, att, alloc, _) = preempt_fixture(false);
        let set = Body::ObservedSet(ObservedSet {
            allocations: vec![observed(alloc, att, false, None, 0)],
        });
        let out = normalize(&view_of(sm), &report(node, 5, set), now());
        assert!(out.preempts.is_empty());
    }

    /// The StopJob for a pending abort is dropped when the node has no
    /// session; the reconnect ObservedSet re-derives it (issue #167).
    #[test]
    fn observed_set_resends_pending_abort_stop() {
        for state in [AttemptState::Running, AttemptState::Dispatching] {
            let dispatching = state == AttemptState::Dispatching;
            let (sm, node, att, alloc) = abort_fixture(state, true);
            let out = abort_diff(sm, node, att, alloc, true, 5);
            assert_eq!(out.stops, vec![alloc]);
            // A Dispatching attempt is still adopted alongside the stop.
            let adopted = out.commands.iter().find_map(|c| match c {
                Command::ReconcileNode(rn) => Some(rn.adopted.clone()),
                _ => None,
            });
            if dispatching {
                assert_eq!(adopted, Some(vec![att]));
            } else {
                assert_eq!(adopted, None);
            }
        }
    }

    /// An abort requested while the node was away from a start still in
    /// flight (an image pull): the reconnect reports the allocation
    /// unresolved, and its StopJob must still be re-derived.
    #[test]
    fn observed_set_resends_pending_abort_stop_for_an_unresolved_start() {
        let (sm, node, att, alloc) = abort_fixture(AttemptState::Dispatching, true);
        let set = Body::ObservedSet(ObservedSet {
            allocations: vec![observed(alloc, att, false, None, 0)],
        });
        let out = normalize(&view_of(sm), &report(node, 5, set), now());
        assert_eq!(out.stops, vec![alloc]);
        assert!(
            out.commands.is_empty(),
            "no adoption or outcome: {:?}",
            out.commands
        );
    }

    #[test]
    fn observed_set_no_stop_without_abort_requested() {
        let (sm, node, att, alloc) = abort_fixture(AttemptState::Running, false);
        let out = abort_diff(sm, node, att, alloc, true, 5);
        assert!(out.stops.is_empty());
    }

    /// Like the orphan stop, the verdict depends on current state alone, so
    /// it survives a stale epoch (while commands stay suppressed).
    #[test]
    fn observed_set_pending_abort_stop_survives_stale_epoch() {
        let (sm, node, att, alloc) = abort_fixture(AttemptState::Dispatching, true);
        let out = abort_diff(sm, node, att, alloc, true, 4);
        assert_eq!(out.stops, vec![alloc]);
        assert!(out.commands.is_empty());
    }

    #[test]
    fn observed_set_exited_allocation_with_pending_abort_not_stopped() {
        let (sm, node, att, alloc) = abort_fixture(AttemptState::Running, true);
        let out = abort_diff(sm, node, att, alloc, false, 5);
        assert!(out.stops.is_empty());
    }

    #[test]
    fn unknown_node_heartbeat_is_dropped() {
        let node = NodeId::new();
        let view = view_of(StateMachine::default());
        let out = normalize(&view, &report(node, 1, heartbeat(&[])), now());
        assert!(out.commands.is_empty());
        assert!(out.stops.is_empty());
        assert!(out.liveness);
    }

    #[test]
    fn attempt_status_unknown_attempt_is_dropped() {
        let node = NodeId::new();
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 5, true));
        let view = view_of(sm);
        let out = normalize(
            &view,
            &report(
                node,
                5,
                attempt_status(AttemptId::new(), &AttemptState::Running, 0),
            ),
            now(),
        );
        assert!(out.commands.is_empty());
    }

    /// ADR 0039's structural rule: `used` reaches the usage sink and **never**
    /// the log. The normalizer does not read the field, so a heartbeat
    /// carrying one produces exactly the commands it would have produced
    /// without it — here, none.
    #[test]
    fn heartbeat_usage_reaches_the_sink_and_never_a_command() {
        let node = NodeId::new();
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 5, true));
        let view = view_of(sm);

        let used = requested();
        let report = report(node, 5, heartbeat_with_usage(&used, now()));

        let out = normalize(&view, &report, now());
        assert!(
            out.commands.is_empty(),
            "a heartbeat's usage must never become a command"
        );
        assert!(out.stops.is_empty());

        let usage = NodeUsage::new();
        record_usage(&usage, &report);
        let snapshot = usage.snapshot(now(), std::time::Duration::from_secs(90));
        assert_eq!(snapshot[&node].used, used);
        assert_eq!(snapshot[&node].sampled_at, now());
    }

    /// A heartbeat with no `used` records nothing: absence means "not
    /// measured", so the node's previous reading is left to age out rather
    /// than being overwritten (with a zero or anything else).
    #[test]
    fn a_heartbeat_without_usage_leaves_the_previous_reading_alone() {
        let node = NodeId::new();
        let usage = NodeUsage::new();
        record_usage(
            &usage,
            &report(node, 5, heartbeat_with_usage(&requested(), now())),
        );
        record_usage(&usage, &report(node, 5, heartbeat(&[])));

        let snapshot = usage.snapshot(now(), std::time::Duration::from_secs(90));
        assert_eq!(snapshot[&node].used, requested());
    }

    /// Usage is best-effort, not fenced: a stale-epoch heartbeat produces no
    /// commands (as it always has) but its reading is still this node
    /// describing its own containers, so it is recorded.
    #[test]
    fn a_stale_epoch_heartbeat_still_reports_usage() {
        let node = NodeId::new();
        let usage = NodeUsage::new();
        record_usage(
            &usage,
            &report(node, 1, heartbeat_with_usage(&requested(), now())),
        );
        assert!(usage
            .snapshot(now(), std::time::Duration::from_secs(90))
            .contains_key(&node));
    }

    #[tokio::test]
    async fn register_routes_accepted_after_view_catches_up() {
        use coppice_consensus::Consensus;

        use crate::test_support::{FakeConsensus, ProposeOutcome};

        let node = NodeId::new();
        let (consensus, mut publisher) = FakeConsensus::new(ProposeOutcome::Accepted);
        let consensus = Arc::new(consensus);
        let views = consensus.views();
        let liveness = NodeLiveness::new();
        let usage = NodeUsage::new();
        let (router, mut router_rx) = RouterHandle::channel_for_test();

        let reg = Body::Register(Register {
            capacity: Some((&requested()).into()),
            labels: vec![],
            service_addr: None,
            host_facts: None,
            detected_capacity: None,
            draining: false,
            preemptible_only: false,
            interruption_deadline_us: None,
        });
        let inbound = report(node, 0, reg);

        let task = {
            let consensus = Arc::clone(&consensus);
            let views = views.clone();
            let router = router.clone();
            let liveness = liveness.clone();
            let usage = usage.clone();
            tokio::spawn(async move {
                ingest(&consensus, &views, &router, &liveness, &usage, 1, &inbound).await
            })
        };

        // Let the task propose (FakeConsensus assigns the RegisterNode log
        // index 1), then publish a view at that index so read-your-writes
        // resolves and RegisterAccepted is routed.
        tokio::task::yield_now().await;
        publisher.publish_now(&StateMachine::default(), 1);

        assert_eq!(task.await.unwrap(), None);
        assert!(liveness.last_seen(node).is_some());
        let routed = router_rx.recv().await.expect("RegisterAccepted routed");
        assert_eq!(routed.node, node);
        assert!(matches!(
            routed.command.body,
            Some(coppice_proto::pb::agent::v1::agent_command::Body::RegisterAccepted(_))
        ));
    }

    // ---- Delivered notices (ADR 0044 §3) ----

    /// One attempt in `state` on a node at epoch 3, with its allocation and
    /// job, and an optional termination record already in the view.
    fn notice_fixture(
        state: AttemptState,
        preemption: Option<coppice_core::attempt::Preemption>,
    ) -> (StateView, NodeId, AllocationId, AttemptId) {
        let node = NodeId::new();
        let job = JobId::new();
        let alloc = AllocationId::new();
        let attempt = AttemptId::new();
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 3, true));
        sm.jobs
            .insert(job, job_record(job, "img", requested(), None));
        sm.allocations.insert(
            alloc,
            allocation_record(
                alloc,
                job,
                attempt,
                node,
                requested(),
                AllocationState::Active,
            ),
        );
        let started = (state == AttemptState::Running).then_some(Timestamp::UNIX_EPOCH);
        let mut record = attempt_record(attempt, job, alloc, node, state, started);
        record.preemption = preemption;
        sm.attempts.insert(attempt, record);
        (view_of(sm), node, alloc, attempt)
    }

    fn attempt_notice(
        alloc: AllocationId,
        attempt: AttemptId,
        remaining_s: i64,
        shortfall_s: i64,
    ) -> Body {
        Body::AttemptNotice(coppice_proto::pb::agent::v1::AttemptNotice {
            allocation: Some(alloc.into()),
            attempt: Some(attempt.into()),
            job: Some(JobId::new().into()),
            reason: Some(PreemptReason::Interruption.into()),
            remaining_us: Duration::from_secs(remaining_s).as_micros() as u64,
            shortfall_us: Duration::from_secs(shortfall_s).as_micros() as u64,
        })
    }

    fn acknowledged(deadline: Timestamp) -> coppice_core::attempt::Preemption {
        coppice_core::attempt::Preemption {
            reason: PreemptReason::Interruption,
            requested_at: Timestamp::UNIX_EPOCH,
            acknowledged: Some(coppice_core::attempt::Acknowledged {
                notified_at: Timestamp::UNIX_EPOCH,
                deadline,
                notice_shortfall: Duration::ZERO,
            }),
        }
    }

    fn running_with_notice(
        alloc: AllocationId,
        attempt: AttemptId,
        remaining_s: i64,
    ) -> ObservedAllocation {
        ObservedAllocation {
            notice: Some(coppice_proto::pb::agent::v1::ObservedNotice {
                reason: Some(PreemptReason::Drain.into()),
                remaining_us: Duration::from_secs(remaining_s).as_micros() as u64,
                shortfall_us: 0,
            }),
            ..observed(alloc, attempt, true, None, 0)
        }
    }

    #[test]
    fn an_attempt_notice_becomes_record_attempt_notified_stamped_now() {
        let (view, node, alloc, attempt) = notice_fixture(AttemptState::Running, None);
        let out = normalize(
            &view,
            &report(node, 3, attempt_notice(alloc, attempt, 90, 4)),
            now(),
        );
        match &out.commands[..] {
            [Command::RecordAttemptNotified(c)] => {
                assert_eq!(c.attempt, attempt);
                assert_eq!(c.reason, PreemptReason::Interruption);
                assert_eq!(c.remaining, Duration::from_secs(90));
                assert_eq!(c.shortfall, Duration::from_secs(4));
                // The leader's receive time, never an agent clock.
                assert_eq!(c.observed_at, now());
            }
            other => panic!("expected one RecordAttemptNotified, got {other:?}"),
        }
        assert!(out.liveness);
    }

    /// A mark that cannot move the acknowledged deadline earlier proposes
    /// nothing; one that can still does.
    #[test]
    fn an_attempt_notice_is_deduped_against_the_acknowledged_deadline() {
        let deadline = now() + Duration::from_secs(60);
        let (view, node, alloc, attempt) =
            notice_fixture(AttemptState::Running, Some(acknowledged(deadline)));
        for remaining in [60, 600] {
            let out = normalize(
                &view,
                &report(node, 3, attempt_notice(alloc, attempt, remaining, 0)),
                now(),
            );
            assert!(
                out.commands.is_empty(),
                "remaining {remaining}s is not earlier"
            );
        }
        let out = normalize(
            &view,
            &report(node, 3, attempt_notice(alloc, attempt, 59, 1)),
            now(),
        );
        assert!(matches!(
            &out.commands[..],
            [Command::RecordAttemptNotified(c)] if c.remaining == Duration::from_secs(59)
        ));

        // An unacknowledged request is always acknowledged.
        let requested = coppice_core::attempt::Preemption {
            acknowledged: None,
            ..acknowledged(deadline)
        };
        let (view, node, alloc, attempt) = notice_fixture(AttemptState::Running, Some(requested));
        let out = normalize(
            &view,
            &report(node, 3, attempt_notice(alloc, attempt, 600, 0)),
            now(),
        );
        assert!(matches!(
            &out.commands[..],
            [Command::RecordAttemptNotified(_)]
        ));
    }

    /// A notice for an attempt the view still has `Dispatching` proves it is
    /// running: the `Running` transition is proposed first, in order.
    #[test]
    fn a_notice_for_a_dispatching_attempt_follows_its_start() {
        let (view, node, alloc, attempt) = notice_fixture(AttemptState::Dispatching, None);
        let out = normalize(
            &view,
            &report(node, 3, attempt_notice(alloc, attempt, 30, 0)),
            now(),
        );
        match &out.commands[..] {
            [Command::RecordAttemptStarted(s), Command::RecordAttemptNotified(n)] => {
                assert_eq!(s.attempt, attempt);
                assert_eq!(n.attempt, attempt);
            }
            other => panic!("expected started then notified, got {other:?}"),
        }
    }

    #[test]
    fn stale_or_misdirected_notices_propose_nothing() {
        // Stale epoch.
        let (view, node, alloc, attempt) = notice_fixture(AttemptState::Running, None);
        let out = normalize(
            &view,
            &report(node, 2, attempt_notice(alloc, attempt, 30, 0)),
            now(),
        );
        assert!(out.commands.is_empty());

        // From a node the attempt is not on.
        let other = NodeId::new();
        let mut sm = view.state().clone();
        sm.nodes.insert(other, node_record(other, 1, true));
        let out = normalize(
            &view_of(sm),
            &report(other, 1, attempt_notice(alloc, attempt, 30, 0)),
            now(),
        );
        assert!(out.commands.is_empty());

        // Already ended, or exited and finalizing.
        for state in [
            AttemptState::Finalizing,
            AttemptState::Terminal(AttemptOutcome::Exited { code: 0 }),
        ] {
            let (view, node, alloc, attempt) = notice_fixture(state, None);
            let out = normalize(
                &view,
                &report(node, 3, attempt_notice(alloc, attempt, 30, 0)),
                now(),
            );
            assert!(out.commands.is_empty());
        }
    }

    /// The ObservedSet repeat of a mark (after a reconnect) is the same
    /// command, deduped the same way, and follows the adoption that makes a
    /// `Dispatching` attempt `Running`.
    #[test]
    fn an_observed_notice_is_recorded_after_the_adoption() {
        let (view, node, alloc, attempt) = notice_fixture(AttemptState::Dispatching, None);
        let set = Body::ObservedSet(ObservedSet {
            allocations: vec![running_with_notice(alloc, attempt, 45)],
        });
        let out = normalize(&view, &report(node, 3, set), now());
        match &out.commands[..] {
            [Command::ReconcileNode(rn), Command::RecordAttemptNotified(n)] => {
                assert_eq!(rn.adopted, vec![attempt]);
                assert_eq!(n.attempt, attempt);
                assert_eq!(n.reason, PreemptReason::Drain);
                assert_eq!(n.remaining, Duration::from_secs(45));
                assert_eq!(n.observed_at, now());
            }
            other => panic!("expected adopt then notified, got {other:?}"),
        }

        // Running and already acknowledged no later than this: nothing.
        let (view, node, alloc, attempt) = notice_fixture(
            AttemptState::Running,
            Some(acknowledged(now() + Duration::from_secs(45))),
        );
        let set = Body::ObservedSet(ObservedSet {
            allocations: vec![running_with_notice(alloc, attempt, 45)],
        });
        let out = normalize(&view, &report(node, 3, set), now());
        assert!(out.commands.is_empty(), "got {:?}", out.commands);

        // Under a stale epoch the repeat is demoted with everything else.
        let (view, node, alloc, attempt) = notice_fixture(AttemptState::Running, None);
        let set = Body::ObservedSet(ObservedSet {
            allocations: vec![running_with_notice(alloc, attempt, 45)],
        });
        let out = normalize(&view, &report(node, 2, set), now());
        assert!(out.commands.is_empty());
    }

    /// The agent classifies a platform kill as `Preempted`, and ingestion
    /// passes it through like `Aborted` (only `Revoked` is filtered).
    #[test]
    fn a_reported_preempted_outcome_passes_through() {
        // From Running, and from Dispatching: a start the agent refused under
        // its drain plan never ran (ADR 0044 §5).
        for (state, reason) in [
            (AttemptState::Running, PreemptReason::Interruption),
            (AttemptState::Dispatching, PreemptReason::Drain),
            (AttemptState::Dispatching, PreemptReason::Interruption),
        ] {
            a_reported_preempted_outcome_passes_through_from(state, reason);
        }
    }

    fn a_reported_preempted_outcome_passes_through_from(
        state: AttemptState,
        reason: PreemptReason,
    ) {
        let (view, node, alloc, attempt) = notice_fixture(state, None);
        let outcome = AttemptOutcome::Preempted { reason };
        let out = normalize(
            &view,
            &report(
                node,
                3,
                attempt_status(attempt, &AttemptState::Terminal(outcome.clone()), 5),
            ),
            now(),
        );
        assert!(matches!(
            &out.commands[..],
            [Command::RecordAttemptOutcome(o)] if o.outcome == outcome
        ));

        let set = Body::ObservedSet(ObservedSet {
            allocations: vec![observed(alloc, attempt, false, Some(&outcome), 5)],
        });
        let out = normalize(&view, &report(node, 3, set), now());
        assert!(out.commands.iter().any(|c| matches!(
            c,
            Command::RecordAttemptOutcome(o) if o.outcome == outcome
        )));
    }

    /// The provider's interruption deadline rides the draining announcement:
    /// a heartbeat proposes `SetNodeDraining` when either differs, and a
    /// registration carries it outright.
    #[test]
    fn the_interruption_deadline_rides_the_draining_announcement() {
        let node = NodeId::new();
        let mut sm = StateMachine::default();
        sm.nodes.insert(node, node_record(node, 1, true));
        let view = view_of(sm.clone());
        let deadline = now() + Duration::from_secs(120);
        let hb = |deadline: Option<Timestamp>| {
            Body::Heartbeat(Heartbeat {
                capacity: None,
                running: Vec::new(),
                image_cache: None,
                used: None,
                draining: true,
                interruption_deadline_us: deadline.map(Timestamp::as_micros),
                drain_target_us: None,
            })
        };

        let out = normalize(&view, &report(node, 1, hb(Some(deadline))), now());
        match &out.commands[..] {
            [Command::SetNodeDraining(c)] => {
                assert!(c.draining);
                assert_eq!(c.interruption_deadline, Some(deadline));
            }
            other => panic!("expected one SetNodeDraining, got {other:?}"),
        }

        // Draining already recorded, deadline new: still a change.
        sm.nodes.get_mut(&node).unwrap().draining = true;
        let view = view_of(sm.clone());
        let out = normalize(&view, &report(node, 1, hb(Some(deadline))), now());
        assert!(matches!(
            &out.commands[..],
            [Command::SetNodeDraining(c)] if c.interruption_deadline == Some(deadline)
        ));

        // Both agree with the record: nothing.
        sm.nodes.get_mut(&node).unwrap().interruption_deadline = Some(deadline);
        let view = view_of(sm);
        let out = normalize(&view, &report(node, 1, hb(Some(deadline))), now());
        assert!(out.commands.is_empty());

        let reg = Body::Register(Register {
            capacity: Some((&requested()).into()),
            labels: Vec::new(),
            service_addr: None,
            host_facts: None,
            detected_capacity: None,
            draining: true,
            preemptible_only: true,
            interruption_deadline_us: Some(deadline.as_micros()),
        });
        let out = normalize(
            &view_of(StateMachine::default()),
            &report(node, 0, reg),
            now(),
        );
        assert!(matches!(
            &out.commands[..],
            [Command::RegisterNode(rn)] if rn.interruption_deadline == Some(deadline)
        ));
    }

    /// ADR 0044 §5, "Durability": every current-epoch heartbeat reconciles
    /// the node's drain record against the agent's echo; a mismatch routes a
    /// `Drain` (or its withdrawal) straight to the node, a match routes
    /// nothing, and neither is ever a log command.
    #[test]
    fn a_heartbeat_echo_mismatch_routes_the_drain_and_a_match_routes_nothing() {
        let node = NodeId::new();
        let deadline = Timestamp::UNIX_EPOCH + Duration::from_hours(1);
        let mut sm = StateMachine::default();
        let mut record = node_record(node, 1, true);
        record.node.drain = Some(coppice_core::node::Drain {
            requested_at: Timestamp::UNIX_EPOCH,
            deadline: Some(deadline),
        });
        sm.nodes.insert(node, record);
        let view = view_of(sm.clone());
        let echoing = |echo: Option<Timestamp>| {
            Body::Heartbeat(Heartbeat {
                drain_target_us: echo.map(Timestamp::as_micros),
                ..Heartbeat::default()
            })
        };
        let routed = |out: &Normalized| -> Vec<Option<i64>> {
            out.agent_commands
                .iter()
                .map(|c| match &c.body {
                    Some(coppice_proto::pb::agent::v1::agent_command::Body::Drain(d)) => {
                        d.deadline_us
                    }
                    other => panic!("expected a Drain, got {other:?}"),
                })
                .collect()
        };

        // Not yet echoed: the deadline is (re-)sent.
        let out = normalize(&view, &report(node, 1, echoing(None)), now());
        assert_eq!(routed(&out), vec![Some(deadline.as_micros())]);
        assert!(out.commands.is_empty(), "never a log command");
        // Echoed: nothing.
        let out = normalize(&view, &report(node, 1, echoing(Some(deadline))), now());
        assert!(out.agent_commands.is_empty());
        // A stale epoch is liveness only.
        let out = normalize(&view, &report(node, 0, echoing(None)), now());
        assert!(out.agent_commands.is_empty());

        // Undrained while the agent still holds the target: the withdrawal.
        sm.nodes.get_mut(&node).unwrap().node.drain = None;
        let view = view_of(sm);
        let out = normalize(&view, &report(node, 1, echoing(Some(deadline))), now());
        assert_eq!(routed(&out), vec![None]);
        let out = normalize(&view, &report(node, 1, echoing(None)), now());
        assert!(out.agent_commands.is_empty());
    }
}
