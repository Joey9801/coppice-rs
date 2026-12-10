//! The agent session: fencing, command handling, reporting, and the live
//! bidirectional stream to the coordinator (ADR 0009,
//! `docs/protocols/agent-coordinator.md`).
//!
//! The [`Session`] core holds every correctness-bearing decision — fencing
//! acceptance, sequence dedup, StartJob idempotency and the tombstone rule,
//! truth-wins classification — as plain `async` methods over the journal and
//! the executor, with no transport in sight. That is what makes fencing,
//! dedup, and idempotency unit-testable without a live server; [`run`] wraps
//! the core in the tonic stream and the reconnect/backoff loop.
//!
//! # Reporting model (ADR 0013, command catalog)
//!
//! The agent has no finalization phase in v1: it reports `Running` when a
//! container is observed started and `Terminal{outcome}` directly when it
//! ends. Skipping `Finalizing` is explicitly legal — `RecordAttemptExited` is
//! a skippable command. Delivery is at-least-once by construction: the stream
//! is reliable, and every reconnect re-registers and re-sends the full
//! ObservedSet, so an outcome observed while the coordinator was unreachable
//! survives to the next resync (it is durable in the journal until then).

use coppice_consensus::fs::Fs;
use coppice_core::attempt::{AttemptOutcome, AttemptState, PreemptReason};
use coppice_core::id::{AllocationId, AttemptId, JobId, NodeId};
use coppice_core::node::HostFacts;
use coppice_core::resource::Resources;
use coppice_core::time::{Duration, Timestamp};
use coppice_proto::pb::agent::v1 as pb;
use coppice_proto::pb::core::v1 as pbcore;

use crate::executor::{
    classify_exit, Attribution, Executor, ExitCause, ExitInfo, ObservedContainer, StartSpec,
    StopOutcome,
};
use crate::journal::{ExitRec, IntentRec, Journal, JournalState, TombstoneReason, Watermark};
use crate::observed::{build_observed_set, build_observed_set_unobserved, ObservedAllocation};

/// The outcome of the fencing check for one inbound command (ADR 0009).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Admit {
    /// Stale term or epoch: silently dropped (logged), no nack on the wire.
    Reject,
    /// An already-processed `command_seq`: acknowledged without re-acting.
    Duplicate,
    /// A fresh command to process.
    Fresh,
}

/// A runtime watchdog armed by a successful start or by a registration that
/// found the container already running: the allocation to kill and how long
/// from now it may keep running.
///
/// `fires_after` is the *remaining* budget (ADR 0014's `max_runtime` minus the
/// time the container has already run) measured from `measured_at`, a
/// monotonic instant taken no later than the runtime reading it came from —
/// not a wall-clock deadline. The live loop converts the pair to a timer when
/// it drains these via [`Session::take_armed_watchdogs`], so time spent between
/// the measurement and the drain (an `observe()`, sending the ObservedSet) is
/// never granted again. A fresh start arms with the full bound; a registration
/// re-arms with `max_runtime - observed runtime`, saturating at zero (fires at
/// once). Re-arming an allocation that already has a timer keeps the earlier
/// of the two deadlines, so repeated reconnects can never postpone it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArmedWatchdog {
    /// The allocation whose container the timer will stop.
    pub allocation: AllocationId,
    /// How long after `measured_at` the watchdog fires.
    pub fires_after: Duration,
    /// When the budget was measured: the anchor `fires_after` counts from.
    pub measured_at: tokio::time::Instant,
}

/// How long the agent keeps vouching for its journaled work while the container
/// runtime cannot be enumerated at all (issue #195).
///
/// A failed `observe` proves nothing about any container — a daemon restart, a
/// socket-activated Podman service respawning, or one slow request all look
/// the same from here, and the containers usually outlive them. So for this
/// long the heartbeat keeps claiming every allocation the journal says is
/// still ours, and the first observe that works settles what really happened.
/// Past it, the runtime is treated as gone: the heartbeat stops claiming
/// anything, and the coordinator recovers the work elsewhere as lost.
///
/// Generous on purpose. Vouching too long only delays noticing a real loss;
/// giving up too soon fails healthy work, which is the bug this exists to fix.
pub const RUNTIME_BLIND_GRACE: std::time::Duration = std::time::Duration::from_secs(300);

/// The transport-free session core. Generic over the filesystem seam (for the
/// journal) and the executor.
pub struct Session<F: Fs, E: Executor> {
    node: NodeId,
    capacity: Resources,
    labels: Vec<pbcore::Label>,
    journal: Journal<F>,
    state: JournalState,
    executor: E,
    /// The node epoch we are currently operating under; echoed on every
    /// report. Recovered from the journal watermark, raised by each accepted
    /// fencing update.
    epoch: u64,
    /// Highest processed `command_seq` this session; `None` until the first
    /// command or after an epoch raise (which retires the sequence space).
    last_seq: Option<u64>,
    /// Whether registration completed and the ObservedSet was sent — the gate
    /// before any non-`RegisterAccepted` command is honored (fail closed).
    registered: bool,
    /// Our own shutdown announcement (ADR 0041), carried on every `Register`
    /// and `Heartbeat` from the moment shutdown begins. Distinct from the
    /// operator's deadline drain the coordinator's `Drain` command carries
    /// (the journaled plan): this one is agent-local intent, so it is **not** cleared by
    /// [`Session::reset_session`] — a drain that begins while the stream is
    /// down lands as soon as the agent registers again.
    draining: bool,
    /// Watchdogs armed by successful starts with a `max_runtime`, drained
    /// by the live loop which owns the timers.
    armed_watchdogs: Vec<ArmedWatchdog>,
    /// Allocations whose journaled exits still need a runtime reap, drained by
    /// the live loop which reaps only *after* the reports have gone out. A
    /// reap waits on the telemetry drain barrier (§8.2) — seconds under a slow
    /// daemon — and a heartbeat sent while the terminal report waits behind it
    /// omits the allocation from `running`, so the coordinator would
    /// misclassify the exit as an `AgentError` loss. Report first, reap after.
    pending_reaps: Vec<AllocationId>,
    /// The advertised `NodeService` address (ADR 0034), echoed in every
    /// `Register` so coordinators can dial this node for job logs. `None` when
    /// no `[listen]` listener is configured — the node hosts no service.
    service_addr: Option<String>,
    /// Static description of this host, echoed in every `Register` for the
    /// node detail view (`hostinfo.rs`). `None` for sessions that were never
    /// given any — every test session, and nothing else.
    host_facts: Option<HostFacts>,
    /// What capacity detection read before `[capacity]` overrides applied, so
    /// a reader can see why `capacity` above differs from the hardware. `None`
    /// when no dimension could be detected.
    detected_capacity: Option<Resources>,
    /// The `[preemption] preemptible_only` switch (ADR 0044 §4), echoed in
    /// every `Register`: this node takes only effectively preemptible work.
    preemptible_only: bool,
    /// The shared snapshot behind the daemon's `/readyz` (ADR 0041), written
    /// here and read by the operational listener. `None` for a session that was
    /// never given one — every unit test, and `coppice dev`. Nothing in the
    /// session's own decisions reads it back: it is a report, not state.
    health: Option<crate::health::AgentHealth>,
    /// Starts handed to the live loop and not yet finished.
    starting: std::collections::BTreeSet<AllocationId>,
    /// The launch bound of each start in flight, re-set whenever the drain
    /// plan changes (ADR 0044 §5): a container still starting at its plan
    /// `T_stop` never starts.
    launch_bounds: std::collections::BTreeMap<AllocationId, notice::StartBound>,
    pending_starts: Vec<StartSpec>,
    /// Stops handed to the live loop and not yet finished, so a stop is never
    /// spawned twice. Not durable: a restart finds the journaled tombstone and
    /// runs the stop again.
    stopping: std::collections::BTreeSet<AllocationId>,
    pending_stops: Vec<notice::StopRequest>,
    /// Natural exits observed while our stop of the same allocation was in
    /// flight, held for the stop's result (see [`Session::finish_stop`]).
    deferred_exits: std::collections::BTreeMap<AllocationId, ExitInfo>,
    /// Stops that found no container: never retried this session.
    stop_abandoned: std::collections::BTreeSet<AllocationId>,
    stop_retry_at: std::collections::BTreeMap<AllocationId, Timestamp>,
    /// Whether an interruption source is configured; gates the sizing warning.
    interruption_source: bool,
    /// The `(notice, abort_grace)` pairs already warned about.
    sizing_warned: std::collections::BTreeSet<(Duration, Duration, Duration)>,
    /// When `observe` started failing outright, cleared by the next one that
    /// succeeds. While set, the runtime is *unobservable* — not empty — and
    /// reports vouch for journaled work for up to [`RUNTIME_BLIND_GRACE`].
    runtime_blind_since: Option<tokio::time::Instant>,
    /// Allocations the last registration ObservedSet reported *unresolved*
    /// because the runtime could not show them (unobservable, or their
    /// container unreadable) rather than because a start or stop was in
    /// flight. Nothing else will report on them, so the agent owes the
    /// coordinator an `AttemptStatus` for each once a heartbeat's observe can
    /// see it (agent.proto's unresolved contract).
    owed_resolutions: std::collections::BTreeSet<AllocationId>,
}

impl<F: Fs, E: Executor> Session<F, E> {
    /// Build a session core over a freshly recovered journal.
    pub fn new(
        node: NodeId,
        capacity: Resources,
        labels: Vec<pbcore::Label>,
        journal: Journal<F>,
        state: JournalState,
        executor: E,
    ) -> Session<F, E> {
        let epoch = state.watermark.node_epoch;
        Session {
            node,
            capacity,
            labels,
            journal,
            state,
            executor,
            epoch,
            last_seq: None,
            registered: false,
            draining: false,
            armed_watchdogs: Vec::new(),
            pending_reaps: Vec::new(),
            service_addr: None,
            host_facts: None,
            detected_capacity: None,
            preemptible_only: false,
            health: None,
            starting: Default::default(),
            launch_bounds: Default::default(),
            pending_starts: Vec::new(),
            stopping: Default::default(),
            pending_stops: Vec::new(),
            deferred_exits: Default::default(),
            stop_abandoned: Default::default(),
            stop_retry_at: Default::default(),
            interruption_source: false,
            sizing_warned: Default::default(),
            runtime_blind_since: None,
            owed_resolutions: Default::default(),
        }
    }

    /// Publish this session's state to the daemon's health snapshot (ADR 0041).
    /// A builder setter like the others: only the daemon serves probes, so only
    /// the daemon supplies one.
    pub fn with_health(mut self, health: crate::health::AgentHealth) -> Session<F, E> {
        health.set_draining(self.draining);
        health.set_interrupted(self.interruption_deadline().is_some());
        health.set_running(self.outstanding_live_work().len());
        self.health = Some(health);
        self
    }

    /// Enables the StartJob notice-sizing warning; the source itself is
    /// driven by the live loop.
    pub fn with_interruption_source(mut self, enabled: bool) -> Session<F, E> {
        self.interruption_source = enabled;
        self
    }

    /// Set the advertised `NodeService` address (ADR 0034) echoed in every
    /// `Register`. A builder setter so the many call sites that host no service
    /// need not thread a `None` through [`Session::new`].
    pub fn with_service_addr(mut self, service_addr: Option<String>) -> Session<F, E> {
        self.service_addr = service_addr;
        self
    }

    /// Mark the node as accepting only effectively preemptible work
    /// (ADR 0044 §4), echoed in every `Register`. A builder setter like the
    /// others: off unless the agent's `[preemption]` table turns it on.
    pub fn with_preemptible_only(mut self, preemptible_only: bool) -> Session<F, E> {
        self.preemptible_only = preemptible_only;
        self
    }

    /// Set the host description and the pre-override detection reading echoed
    /// in every `Register` (`hostinfo.rs`). A builder setter like
    /// [`Session::with_service_addr`]: the many test sessions describe no host,
    /// and display-only fields are not worth threading through every one.
    pub fn with_host_facts(
        mut self,
        host_facts: HostFacts,
        detected_capacity: Option<Resources>,
    ) -> Session<F, E> {
        self.host_facts = Some(host_facts);
        self.detected_capacity = detected_capacity;
        self
    }

    /// Publish this session's executor as the process's node-usage source, so
    /// the `/metrics` scrape can fold usage on demand
    /// ([`usage`](crate::usage) explains why that handle is a static). A
    /// builder setter like [`Session::with_service_addr`], and opt-in for the
    /// same reason: the many test sessions have no recorder to publish into.
    ///
    /// The extra `Clone + Send + Sync + 'static` bounds live on this method
    /// rather than the type: only this one path needs an executor handle that
    /// outlives the session's own borrow.
    pub fn with_usage_metrics(self) -> Session<F, E>
    where
        E: Clone + Send + Sync + 'static,
    {
        let executor = self.executor.clone();
        crate::usage::install_sampler(Box::new(move || executor.sample_usage()));
        self
    }

    // ---- test / loop accessors ----

    pub fn state(&self) -> &JournalState {
        &self.state
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn is_registered(&self) -> bool {
        self.registered
    }
    /// Announce (or retract) this agent's own shutdown on every subsequent
    /// report (ADR 0041). The shutdown path sets it and then heartbeats
    /// immediately rather than waiting for the tick.
    pub fn set_draining(&mut self, draining: bool) {
        self.draining = draining;
        if let Some(health) = &self.health {
            health.set_draining(draining);
        }
    }
    pub fn is_draining(&self) -> bool {
        self.draining
    }
    /// This session's accountable live work — see [`outstanding_live_work`],
    /// which is where the rule is stated. The drain loop's exit condition.
    pub fn outstanding_live_work(&self) -> Vec<AllocationId> {
        outstanding_live_work(&self.state)
    }
    pub fn executor(&self) -> &E {
        &self.executor
    }

    /// Clear session-scoped state on reconnect: registration must be redone
    /// and the sequence space is re-established under the fresh epoch. The
    /// durable watermark and epoch persist across the gap.
    pub fn reset_session(&mut self) {
        self.registered = false;
        self.last_seq = None;
        if let Some(health) = &self.health {
            // Not registered any more: `/readyz` reports `reconnecting` from
            // here, since this session registered at least once (ADR 0041).
            health.set_registered(false);
        }
    }

    /// Re-publish the parts of the health snapshot that track the journal
    /// (ADR 0041). Called by the live loop after every event it handles, which
    /// is the only place that knows an event finished; a no-op for a session
    /// with no snapshot.
    pub fn refresh_health(&self) {
        if let Some(health) = &self.health {
            health.set_running(self.outstanding_live_work().len());
        }
    }

    /// Drain the watchdogs armed since the last call — the [`ArmedWatchdog`]s
    /// the loop must set timers for.
    pub fn take_armed_watchdogs(&mut self) -> Vec<ArmedWatchdog> {
        std::mem::take(&mut self.armed_watchdogs)
    }

    /// Drain the queued starts, for the loop to run on their own tasks; each
    /// result comes back through [`Session::finish_start`].
    pub fn take_pending_starts(&mut self) -> Vec<StartSpec> {
        std::mem::take(&mut self.pending_starts)
    }

    /// Drain the queued stops; each result comes back through
    /// [`Session::finish_stop`].
    pub fn take_pending_stops(&mut self) -> Vec<notice::StopRequest> {
        std::mem::take(&mut self.pending_stops)
    }

    /// Drain the reaps queued since the last call — journaled exits whose
    /// containers are debris the loop should remove once the accompanying
    /// reports are on the wire (see [`Session::pending_reaps`]). The janitor
    /// sweep backstops any reap the loop never gets to.
    pub fn take_pending_reaps(&mut self) -> Vec<AllocationId> {
        std::mem::take(&mut self.pending_reaps)
    }

    // ---- fencing (ADR 0009) ----

    /// Run one command header through the fencing check, journaling a raised
    /// watermark (fsynced) *before* the command is acted on.
    fn admit(&mut self, header: &pb::CommandHeader) -> std::io::Result<Admit> {
        let token = header.token.unwrap_or_default();
        let wm = self.state.watermark;
        if token.leader_term < wm.leader_term || token.node_epoch < wm.node_epoch {
            tracing::warn!(
                node = %self.node,
                token_term = token.leader_term,
                token_epoch = token.node_epoch,
                wm_term = wm.leader_term,
                wm_epoch = wm.node_epoch,
                "rejecting stale command (deposed leader or superseded epoch)"
            );
            return Ok(Admit::Reject);
        }
        if token.leader_term > wm.leader_term || token.node_epoch > wm.node_epoch {
            let raised = Watermark {
                leader_term: token.leader_term.max(wm.leader_term),
                node_epoch: token.node_epoch.max(wm.node_epoch),
            };
            // Durable BEFORE acting: a restarted agent never regresses to
            // obeying a deposed leader.
            self.journal.journal_fencing(raised)?;
            self.state.watermark = raised;
            self.epoch = raised.node_epoch;
            self.last_seq = None;
        }
        if let Some(last) = self.last_seq {
            if header.command_seq <= last {
                return Ok(Admit::Duplicate);
            }
        }
        self.last_seq = Some(header.command_seq);
        Ok(Admit::Fresh)
    }

    // ---- command dispatch ----

    /// Handle one inbound command, returning the reports to send. Fencing,
    /// dedup, and idempotency are all applied here.
    pub async fn handle_command(
        &mut self,
        cmd: pb::AgentCommand,
    ) -> std::io::Result<Vec<pb::AgentReport>> {
        let Some(header) = cmd.header else {
            tracing::warn!(node = %self.node, "dropping command without a header");
            return Ok(Vec::new());
        };
        let Some(body) = cmd.body else {
            tracing::warn!(node = %self.node, "dropping command without a body");
            return Ok(Vec::new());
        };

        // RegisterAccepted establishes registration; it must pass fencing (it
        // raises the epoch) but is not gated on `registered`.
        if let pb::agent_command::Body::RegisterAccepted(_) = &body {
            return match self.admit(&header)? {
                Admit::Reject => Ok(Vec::new()),
                Admit::Duplicate | Admit::Fresh => self.on_register_accepted().await,
            };
        }

        // Every other command requires an established registration. An inbound
        // non-RegisterAccepted command before the ObservedSet was sent can't
        // happen under the coordinator's seq ordering, but we fail closed.
        if !self.registered {
            tracing::warn!(node = %self.node, "dropping command received before ObservedSet was sent");
            return Ok(Vec::new());
        }

        match self.admit(&header)? {
            Admit::Reject => Ok(Vec::new()),
            Admit::Duplicate => self.handle_duplicate(body),
            Admit::Fresh => self.handle_fresh(body).await,
        }
    }

    /// Registration applied: build and send the full ObservedSet from journal
    /// + runtime *before* accepting any new work (ADR 0009 restart step 3).
    async fn on_register_accepted(&mut self) -> std::io::Result<Vec<pb::AgentReport>> {
        self.registered = true;
        if let Some(health) = &self.health {
            health.set_registered(true);
        }
        // Taken before the observation, so a budget derived from its runtime
        // readings is anchored no later than the reading itself.
        let observed_at = tokio::time::Instant::now();
        // `None` when the runtime could not be enumerated: then no intent is
        // reported lost for want of a container (issue #195).
        let runtime = match self.executor.observe().await {
            Ok(runtime) => {
                self.note_observation(true);
                Some(runtime)
            }
            Err(e) => {
                tracing::warn!(node = %self.node, error = %e, "executor.observe failed; ObservedSet reports journaled work unresolved");
                self.note_observation(false);
                None
            }
        };
        let mut observed = match &runtime {
            Some(runtime) => build_observed_set(&self.state, runtime),
            None => build_observed_set_unobserved(&self.state),
        };
        // A start or stop in flight is unresolved, not terminal (a start has
        // no container yet; an exit during our stop is the stop's to
        // classify). Reported with no outcome, which the coordinator neither
        // adopts nor loses; the AttemptStatus from `finish_start` /
        // `finish_stop` follows.
        //
        // Any other unresolved entry is one the runtime could not show; the
        // agent owes its resolution (see `owed_resolutions`).
        self.owed_resolutions.clear();
        for o in &mut observed {
            let in_flight =
                self.starting.contains(&o.allocation) || self.stopping.contains(&o.allocation);
            if in_flight && !o.running && !self.state.exits.contains_key(&o.allocation) {
                o.outcome = None;
            } else if !o.running && o.outcome.is_none() {
                self.owed_resolutions.insert(o.allocation);
            }
        }
        let now = Timestamp::now();
        let allocations = observed
            .iter()
            .map(|o| self.observed_to_pb(o, now))
            .collect();

        // Recovery reap (§5): an exited container whose exit is already
        // journaled is spent evidence — remove it. Exited containers with no
        // journaled exit are left intact; their evidence is still needed.
        use crate::executor::ContainerState;
        for c in runtime.iter().flatten() {
            if matches!(c.state, ContainerState::Exited(_))
                && self.state.exits.contains_key(&c.allocation)
            {
                self.pending_reaps.push(c.allocation);
            }
        }

        // Re-arm the max-runtime watchdog (issue #166) for every container that
        // is running under a bounded intent with no journaled exit. Run on
        // every session open, after a reconnect and after a restart alike, it
        // re-derives each deadline from durable state (the journaled bound)
        // plus runtime evidence (how long the container has run): a restart
        // has no timers left at all. An overrun saturates to zero and fires at
        // once.
        //
        // Where the runtime cannot say how long a container has run (it is
        // unresolved, or the runtime unobservable), the full bound is armed:
        // a late kill, never a missing one. The stop it triggers is a no-op
        // if the container turns out to be gone.
        let ran: std::collections::BTreeMap<AllocationId, Option<Duration>> = match &runtime {
            Some(runtime) => runtime
                .iter()
                .filter_map(|c| match c.state {
                    ContainerState::Running { runtime } => Some((c.allocation, Some(runtime))),
                    ContainerState::Unresolved => Some((c.allocation, None)),
                    ContainerState::Exited(_) => None,
                })
                .collect(),
            None => self.state.intents.keys().map(|a| (*a, None)).collect(),
        };
        for (allocation, ran) in ran {
            if self.state.exits.contains_key(&allocation) {
                continue;
            }
            let Some(max) = self
                .state
                .intents
                .get(&allocation)
                .and_then(|i| i.max_runtime)
            else {
                continue;
            };
            let fires_after = match ran {
                Some(ran) => max.saturating_sub(ran).max(Duration::ZERO),
                None => max,
            };
            self.armed_watchdogs.push(ArmedWatchdog {
                allocation,
                fires_after,
                measured_at: observed_at,
            });
        }

        Ok(vec![self.report(pb::agent_report::Body::ObservedSet(
            pb::ObservedSet { allocations },
        ))])
    }

    /// A duplicate (already-seen seq): acknowledge without acting. A duplicate
    /// StartJob re-reports the attempt's current status instead of
    /// re-executing (ADR 0009); other commands are simply idempotent no-ops.
    fn handle_duplicate(
        &mut self,
        body: pb::agent_command::Body,
    ) -> std::io::Result<Vec<pb::AgentReport>> {
        if let pb::agent_command::Body::StartJob(sj) = body {
            if let Some(StartIds {
                allocation: alloc,
                attempt,
                job,
            }) = start_ids(&sj)
            {
                // A start still in flight reports when it finishes.
                if self.starting.contains(&alloc) {
                    return Ok(Vec::new());
                }
                return Ok(self.report_current_status(alloc, attempt, job));
            }
        }
        Ok(Vec::new())
    }

    async fn handle_fresh(
        &mut self,
        body: pb::agent_command::Body,
    ) -> std::io::Result<Vec<pb::AgentReport>> {
        use pb::agent_command::Body;
        match body {
            Body::StartJob(sj) => self.start_job(sj).await,
            Body::StopJob(sp) => self.stop_job(sp).await,
            Body::PreemptJob(pj) => self.preempt_job(pj, Timestamp::now()).await,
            // The operator's deadline drain, or its withdrawal (ADR 0044 §5).
            Body::Drain(d) => self.on_drain(d, Timestamp::now()).await,
            Body::PrepareCache(pc) => {
                // Forwarded to the cache manager as an advisory warm pull (ADR
                // 0010, §7): still freely ignorable — dropped under high disk
                // pressure, and the fire-and-forget fetch may just fail.
                tracing::debug!(node = %self.node, image = %pc.image, "forwarding prepare-cache hint to the executor (ADR 0010)");
                self.executor.prepare_cache(pc.image);
                Ok(Vec::new())
            }
            Body::EvictImageHint(e) => {
                // Forwarded as an advisory evict-if-unpinned (ADR 0010, §7):
                // ignored when the digest is pinned or unknown.
                tracing::debug!(node = %self.node, digest = %e.image_digest, "forwarding evict-image hint to the executor (ADR 0010)");
                self.executor.evict_image(e.image_digest);
                Ok(Vec::new())
            }
            // Handled before fencing dispatch; unreachable here.
            Body::RegisterAccepted(_) => Ok(Vec::new()),
        }
    }

    // ---- StartJob ----

    /// Why a StartJob with this `abort_grace` and `cleanup_margin`, arriving
    /// at `now`, is refused at the door, if it is (ADR 0044 §5: an agent that
    /// has announced `draining`, including for an interruption, admits
    /// nothing). In order: an interruption plan is active; the agent's own
    /// shutdown drain (ADR 0041) is under way; or an operator deadline drain
    /// closed admission at this attempt's `T_notice`. A refused start resolves
    /// as the drain would have stopped it — `Preempted { reason }`, runtime 0,
    /// a free retry — and its journaled tombstone makes a re-delivered
    /// StartJob answer the same.
    fn door_refusal(
        &self,
        abort_grace: Duration,
        cleanup_margin: Duration,
        now: Timestamp,
    ) -> Option<DoorRefusal> {
        if self.state.plan.interruption.is_some() {
            return Some(DoorRefusal::Interruption);
        }
        if self.draining {
            return Some(DoorRefusal::ShutdownDrain);
        }
        self.operator_notice_at(abort_grace, cleanup_margin)
            .filter(|notice_at| now >= *notice_at)
            .map(|notice_at| DoorRefusal::DeadlineDrain { notice_at })
    }

    async fn start_job(&mut self, sj: pb::StartJob) -> std::io::Result<Vec<pb::AgentReport>> {
        let Some(StartIds {
            allocation: alloc,
            attempt,
            job,
        }) = start_ids(&sj)
        else {
            tracing::warn!(node = %self.node, "dropping malformed StartJob (missing ids)");
            return Ok(Vec::new());
        };

        // Tombstone → refuse and report, unless a journaled exit records the
        // honest outcome (truth wins over the tombstone-abort, ADR 0013).
        if self.state.tombstones.contains_key(&alloc) {
            if let Some(exit) = self.state.exits.get(&alloc) {
                return Ok(vec![self.terminal_status(
                    alloc,
                    exit.attempt,
                    exit.job,
                    exit.outcome.clone(),
                    exit.runtime,
                )]);
            }
            // Refused: resolves as the command that wrote the tombstone — an
            // abort, or the agent's own preemption stop (ADR 0044 §3).
            let outcome = self.state.tombstones[&alloc].outcome();
            return Ok(vec![self.terminal_status(
                alloc,
                attempt,
                job,
                outcome,
                Duration::ZERO,
            )]);
        }

        // Already journaled → idempotent: re-report current status, never
        // re-execute (ADR 0009). A start still in flight reports when it
        // finishes.
        if self.state.intents.contains_key(&alloc) {
            if self.starting.contains(&alloc) {
                return Ok(Vec::new());
            }
            return Ok(self.report_current_status(alloc, attempt, job));
        }

        // Parsed and validated BEFORE the journal write: a malformed env
        // (duplicate or empty name) must never leave a journaled intent
        // behind for a container that will never start.
        let Some(mut env) = start_env(&sj) else {
            tracing::warn!(node = %self.node, %alloc, "dropping malformed StartJob (duplicate or empty env name)");
            return Ok(Vec::new());
        };
        // The reserved resumption-identity block (ADR 0044 §2), laid over the
        // job's own env — which apply guarantees holds no `COPPICE_` name, so
        // nothing is shadowed — under the same before-the-journal rule.
        let Some(identity) = resumption_env(&sj) else {
            tracing::warn!(node = %self.node, %alloc, "dropping malformed StartJob (resumption identity)");
            return Ok(Vec::new());
        };
        env.extend(
            identity
                .into_iter()
                .map(|(name, value)| (name.to_string(), value)),
        );

        // Drain backfill's launch bound (ADR 0044 §5), under the same rule: a
        // bound outside the timestamp range is a malformed command.
        let latest_start = match sj.latest_start_us {
            None => None,
            Some(us) => match Timestamp::from_micros(us) {
                Some(at) => Some(at),
                None => {
                    tracing::warn!(node = %self.node, %alloc, "dropping malformed StartJob (latest_start out of range)");
                    return Ok(Vec::new());
                }
            },
        };

        let abort_grace = runtime_bound(sj.abort_grace_us);
        let cleanup_margin = runtime_bound(sj.drain_cleanup_margin_us);
        // Clock read at the edge (workspace convention), once for both of the
        // door's checks.
        let now = Timestamp::now();
        let launch_bound_passed = latest_start.is_some_and(|latest| now > latest);
        // A launch bound already passed answers `Revoked` first, below.
        if !launch_bound_passed {
            if let Some(refusal) = self.door_refusal(abort_grace, cleanup_margin, now) {
                let tombstone = TombstoneReason::Preempt {
                    reason: refusal.reason(),
                };
                self.journal.journal_tombstone(alloc, tombstone)?;
                self.state.tombstones.insert(alloc, tombstone);
                tracing::info!(
                    node = %self.node,
                    %alloc,
                    refused_by = %refusal,
                    "refusing a StartJob at the door: this agent admits nothing new"
                );
                return Ok(vec![self.terminal_status(
                    alloc,
                    attempt,
                    job,
                    tombstone.outcome(),
                    Duration::ZERO,
                )]);
            }
        }

        // Already validated by `resumption_env` above, which drops a StartJob
        // whose signal is outside the allowlist.
        let notice_signal = coppice_proto::convert::notice_signal_from_pb(
            sj.notice_signal,
            "StartJob.notice_signal",
        )
        .unwrap_or_default();

        // Journal the intent and fsync BEFORE starting the container: a
        // running container always has durable intent behind it (ADR 0009).
        let intent = IntentRec {
            allocation: alloc,
            attempt,
            job,
            node_epoch: self.epoch,
            max_runtime: sj.max_runtime_us.map(runtime_bound),
            notice_signal,
            notice: runtime_bound(sj.notice_us),
            abort_grace,
            cleanup_margin,
        };
        self.journal.journal_intent(&intent)?;
        self.state.intents.insert(alloc, intent);
        self.warn_notice_sizing(&intent);

        let max_runtime = intent.max_runtime;
        let spec = StartSpec {
            allocation: alloc,
            attempt,
            job,
            image: sj.image,
            command: sj.command,
            entrypoint: sj.entrypoint.map(|e| e.argv),
            env,
            limits: sj
                .limits
                .and_then(|r| r.try_into().ok())
                .unwrap_or(Resources::ZERO),
            max_runtime,
            launch_bound: self.open_launch_bound(&intent, latest_start, now),
        };
        // The intent is durable; the start itself (an image pull can take
        // minutes) runs on the loop's own task, and its result comes back
        // through `finish_start`.
        self.starting.insert(alloc);
        // Already past the launch bound on arrival: refuse at the door
        // without pulling. Otherwise the executor contract bounds the start:
        // it stops waiting on the pull once `latest_start` passes and checks
        // again just before the container starts.
        if let (true, Some(latest_start)) = (launch_bound_passed, latest_start) {
            let refused = Err(crate::executor::StartError::LaunchBoundPassed { latest_start });
            return self.finish_start(alloc, refused, now).await;
        }
        self.pending_starts.push(spec);
        Ok(Vec::new())
    }

    /// A spawned `executor.start` finished: report `Running` (arming the
    /// max-runtime watchdog), or journal and report the start failure.
    ///
    /// A tombstone written while the start was in flight gets its stop now.
    /// Under an active plan the attempt is notified only now: a signal before
    /// the container exists would be lost, and a mark without it would claim
    /// a notice that was never given.
    pub async fn finish_start(
        &mut self,
        alloc: AllocationId,
        result: Result<(), crate::executor::StartError>,
        now: Timestamp,
    ) -> std::io::Result<Vec<pb::AgentReport>> {
        let bound = self.launch_bounds.remove(&alloc);
        if !self.starting.remove(&alloc) {
            return Ok(Vec::new());
        }
        let Some(intent) = self.state.intents.get(&alloc).copied() else {
            return Ok(Vec::new());
        };
        let (attempt, job) = (intent.attempt, intent.job);
        if self.state.exits.contains_key(&alloc) {
            return Ok(Vec::new());
        }
        match result {
            Ok(()) => {
                if let Some(max) = intent.max_runtime {
                    self.armed_watchdogs.push(ArmedWatchdog {
                        allocation: alloc,
                        fires_after: max,
                        measured_at: tokio::time::Instant::now(),
                    });
                }
                let mut reports = vec![self.running_status(alloc, attempt, job)];
                if self.state.tombstones.contains_key(&alloc) {
                    self.queue_stop(alloc, intent.abort_grace);
                } else if !self.state.plan.is_empty() {
                    reports.extend(self.notify_under_plan(alloc, now).await?);
                }
                Ok(reports)
            }
            Err(e) => {
                // A refused launch takes this path too, journaled and reported
                // with runtime zero like any start that never ran: `Revoked`
                // past a drain backfill's own bound, or — past the bound the
                // drain plan set — the plan's `Preempted { reason }`, its
                // tombstone journaled first so the stop path and a
                // re-delivered StartJob both read it that way (ADR 0044 §5).
                let outcome = match bound.and_then(|b| b.plan_refusal(&e)) {
                    Some(reason) => {
                        let tombstone = TombstoneReason::Preempt { reason };
                        self.journal.journal_tombstone(alloc, tombstone)?;
                        self.state.tombstones.insert(alloc, tombstone);
                        tombstone.outcome()
                    }
                    None => e.outcome(),
                };
                tracing::warn!(node = %self.node, %alloc, error = %e, "container start failed");
                self.record_exit(alloc, attempt, job, outcome.clone(), Duration::ZERO)?;
                Ok(vec![self.terminal_status(
                    alloc,
                    attempt,
                    job,
                    outcome,
                    Duration::ZERO,
                )])
            }
        }
    }

    // ---- StopJob ----

    async fn stop_job(&mut self, sp: pb::StopJob) -> std::io::Result<Vec<pb::AgentReport>> {
        let Some(alloc) = sp.allocation.and_then(|a| a.try_into().ok()) else {
            tracing::warn!(node = %self.node, "dropping malformed StopJob (missing allocation)");
            return Ok(Vec::new());
        };
        let grace = Duration::from_micros(sp.grace_us).max(Duration::ZERO);

        // Tombstone first, fsynced, valid even for an unknown allocation: a
        // racing or re-delivered StartJob is refused even across a restart
        // (ADR 0013).
        self.journal
            .journal_tombstone(alloc, TombstoneReason::Abort)?;
        self.state.tombstones.insert(alloc, TombstoneReason::Abort);

        // Already ended → report the honest outcome (truth wins).
        if let Some(exit) = self.state.exits.get(&alloc) {
            return Ok(vec![self.terminal_status(
                alloc,
                exit.attempt,
                exit.job,
                exit.outcome.clone(),
                exit.runtime,
            )]);
        }

        // We believe it is running (intent, no exit) → stop it on the loop's
        // own task; `finish_stop` classifies with the tombstone's `Aborted`.
        // A start still in flight gets its stop when it finishes, and a stop
        // already in flight (a preemption's) now resolves as the abort.
        if self.state.intents.contains_key(&alloc) {
            if !self.starting.contains(&alloc) && !self.stopping.contains(&alloc) {
                self.queue_stop(alloc, grace);
            }
            return Ok(Vec::new());
        }

        tracing::info!(node = %self.node, %alloc, "stop for unknown allocation; tombstone journaled, nothing running");
        Ok(Vec::new())
    }

    /// Stop a container inline and classify per truth-wins-the-race (ADR
    /// 0013) — the max-runtime watchdog's zero-grace kill, the one stop still
    /// awaited in place: `kill_outcome` applies only if *our*
    /// stop terminated it; if it had already exited, the natural outcome wins.
    async fn stop_and_classify(
        &mut self,
        alloc: AllocationId,
        attempt: AttemptId,
        job: JobId,
        grace: Duration,
        kill_outcome: AttemptOutcome,
    ) -> std::io::Result<Vec<pb::AgentReport>> {
        match self.executor.stop(alloc, grace).await {
            Ok(stopped @ (StopOutcome::Stopped(_) | StopOutcome::AlreadyExited(_))) => {
                let attribution = self.state.attribution(&alloc);
                let (outcome, runtime) = classify_stop(&stopped, kill_outcome, attribution)
                    .expect("a stopped or already-exited outcome always classifies");
                self.record_exit(alloc, attempt, job, outcome.clone(), runtime)?;
                self.pending_reaps.push(alloc);
                Ok(vec![
                    self.terminal_status(alloc, attempt, job, outcome, runtime)
                ])
            }
            Ok(StopOutcome::Unknown) => {
                tracing::warn!(node = %self.node, %alloc, "stop: executor has no record of the container");
                Ok(Vec::new())
            }
            Err(e) => {
                tracing::warn!(node = %self.node, %alloc, error = %e, "stop failed");
                Ok(Vec::new())
            }
        }
    }

    // ---- watchdog and natural exits (driven by the live loop) ----

    /// The max-runtime watchdog fired for `alloc`: stop it and classify
    /// `RuntimeLimitExceeded` (kill-reason tracking distinguishes it from an
    /// abort). A no-op if the container already exited.
    pub async fn trigger_max_runtime(
        &mut self,
        alloc: AllocationId,
    ) -> std::io::Result<Vec<pb::AgentReport>> {
        if self.state.exits.contains_key(&alloc) {
            return Ok(Vec::new());
        }
        // A stop already in flight (an abort's or a preemption's) got there
        // first: it will classify the end (ADR 0044 §2, "breaches max_runtime
        // first"). A start still in flight has no container to kill yet; its
        // watchdog is armed only once it has one.
        if self.stopping.contains(&alloc) || self.starting.contains(&alloc) {
            return Ok(Vec::new());
        }
        let Some(intent) = self.state.intents.get(&alloc).copied() else {
            return Ok(Vec::new());
        };
        self.stop_and_classify(
            alloc,
            intent.attempt,
            intent.job,
            Duration::ZERO,
            AttemptOutcome::RuntimeLimitExceeded,
        )
        .await
    }

    /// A natural exit was observed by the executor's watcher: journal it (if
    /// not already recorded) and report the terminal status.
    pub async fn handle_observed_exit(
        &mut self,
        alloc: AllocationId,
        exit: ExitInfo,
    ) -> std::io::Result<Vec<pb::AgentReport>> {
        if self.state.exits.contains_key(&alloc) {
            return Ok(Vec::new()); // already recorded (e.g. via a stop)
        }
        let Some(intent) = self.state.intents.get(&alloc).copied() else {
            tracing::warn!(node = %self.node, %alloc, "observed exit for an allocation with no intent; ignoring");
            return Ok(Vec::new());
        };
        // Our stop is in flight: an exit now is one our SIGTERM may have
        // caused, and the stop's own answer decides it (ADR 0013). Held for
        // `finish_stop`, which falls back to it only if the stop cannot say.
        if self.stopping.contains(&alloc) {
            self.deferred_exits.insert(alloc, exit);
            return Ok(Vec::new());
        }
        let outcome = classify_exit(&exit, &self.state.attribution(&alloc));
        self.stop_retry_at.remove(&alloc);
        self.record_exit(
            alloc,
            intent.attempt,
            intent.job,
            outcome.clone(),
            exit.runtime,
        )?;
        // Exit is durable → the container is now just debris (§5); queue the
        // reap for after the terminal report is out (see `pending_reaps`).
        self.pending_reaps.push(alloc);
        Ok(vec![self.terminal_status(
            alloc,
            intent.attempt,
            intent.job,
            outcome,
            exit.runtime,
        )])
    }

    /// Backstop reap sweep (§5): diff `observe()` against the journaled exits
    /// and reap every exited container whose exit is journaled and whose age
    /// (`now − finished_at`) exceeds `bound`. Running containers, unjournaled
    /// exits, and young exits are all left untouched. Non-fatal throughout —
    /// an observe or reap failure is logged and the next tick retries.
    pub async fn janitor_sweep(&mut self, now: Timestamp, bound: Duration) -> std::io::Result<()> {
        use crate::executor::ContainerState;
        let containers = match self.executor.observe().await {
            Ok(containers) => containers,
            Err(e) => {
                tracing::warn!(node = %self.node, error = %e, "executor.observe failed during janitor sweep; skipping");
                return Ok(());
            }
        };
        for c in containers {
            let ContainerState::Exited(info) = c.state else {
                continue; // never reap a running container
            };
            if !self.state.exits.contains_key(&c.allocation) {
                continue; // exit not journaled: evidence still needed
            }
            if now.duration_since(info.finished_at) > bound {
                self.reap_journaled(c.allocation).await;
            }
        }
        Ok(())
    }

    // ---- reports ----

    /// The registration report: capacity and labels, `node_epoch = 0` (zero
    /// before (re)registration, ADR 0009).
    pub fn register_report(&self) -> pb::AgentReport {
        pb::AgentReport {
            node: Some(self.node.into()),
            node_epoch: 0,
            body: Some(pb::agent_report::Body::Register(pb::Register {
                capacity: Some((&self.capacity).into()),
                labels: self.labels.clone(),
                // The advertised NodeService endpoint (ADR 0034), from the agent
                // `[listen]` config; `None` when the node hosts no service.
                service_addr: self.service_addr.clone(),
                // Display-only host description and the reading capacity
                // detection took before `[capacity]` overrides; both ride
                // registration so re-registration heals a re-imaged machine.
                host_facts: self.host_facts.as_ref().map(Into::into),
                detected_capacity: self.detected_capacity.as_ref().map(Into::into),
                // Registration rewrites the replicated flag, so a session that
                // is not draining clears a stale announcement here (ADR 0041).
                // An interruption is a drain too (ADR 0044 §5); an operator
                // deadline plan alone is not — admission stays the
                // coordinator's to close, at T_notice.
                draining: self.announces_draining(),
                // Spot-only (ADR 0044 §4); registration rewrites the
                // replicated flag, so a config change takes effect on restart.
                preemptible_only: self.preemptible_only,
                // Display-only (the coordinator plans against marks, never
                // this); rewritten by registration like `draining`.
                interruption_deadline_us: self.interruption_deadline().map(Timestamp::as_micros),
            })),
        }
    }

    /// Record the outcome of an `observe()` call: in the health snapshot (the
    /// agent's only continuous evidence that its container runtime is still
    /// there, and what `/readyz` reports as `docker-unavailable`, ADR 0041),
    /// and in the blind clock behind [`RUNTIME_BLIND_GRACE`].
    fn note_observation(&mut self, ok: bool) {
        if let Some(health) = &self.health {
            health.set_docker_ok(ok);
        }
        if ok {
            if let Some(since) = self.runtime_blind_since.take() {
                tracing::info!(node = %self.node, blind_for = ?since.elapsed(), "container runtime observable again");
            }
        } else {
            self.runtime_blind_since
                .get_or_insert_with(tokio::time::Instant::now);
        }
    }

    /// Whether `allocation` is still this agent's to account for: the
    /// per-allocation form of [`outstanding_live_work`]. The claim the
    /// heartbeat makes for any container the runtime cannot show has ended.
    fn accountable(&self, allocation: &AllocationId) -> bool {
        self.state.intents.contains_key(allocation) && !self.state.exits.contains_key(allocation)
    }

    /// A periodic heartbeat: capacity, the currently-running allocation set,
    /// the (v1-empty) image-cache inventory, and this node's best-effort
    /// job-attributable usage.
    ///
    /// The `running` set is the agent's *accountability* set, not the raw
    /// runtime state: a container observed `Exited` under a journaled intent
    /// whose exit is not yet journaled is still claimed — the exit event is in
    /// flight (docker events delivery lags the daemon's own view by hundreds
    /// of ms on slow daemons) and its terminal report will follow within the
    /// same cycle. Disclaiming it here would make the coordinator's reverse
    /// reconciliation misclassify the clean exit as an `AgentError` loss. A
    /// genuinely lost container is absent from `observe()` entirely, so loss
    /// detection is unaffected.
    ///
    /// The journaled-intent requirement keeps the claim off runtime-only
    /// recovery survivors (containers with no intent record, observed.rs):
    /// those were already reported terminal in the registration ObservedSet,
    /// and claiming them would draw a `StopJob` the stop path cannot resolve
    /// (no intent to classify, nothing to journal) — a permanent loop. An
    /// *intent-holding* survivor whose exit went unjournaled is claimed, and
    /// self-heals in one cycle: the resulting stop lands `AlreadyExited`,
    /// journaling the exit and dropping the claim.
    ///
    /// The coordinator reads an allocation missing from `running` as lost, so
    /// the set must never shrink for want of *evidence* — only on evidence of
    /// absence (issue #195). A container the runtime lists but cannot read
    /// ([`ContainerState::Unresolved`]) is claimed on the same journal terms
    /// as an exited one. When the runtime cannot be enumerated at all, the
    /// claim falls back to the journal alone (see [`Self::blind_running_set`]).
    ///
    /// The heartbeat is the first report; any `AttemptStatus` the agent owes
    /// from a registration it made half-blind ([`Self::resolve_owed`]) follows
    /// it, from the same observation.
    pub async fn heartbeat_reports(&mut self) -> Vec<pb::AgentReport> {
        use crate::executor::ContainerState;
        let mut resolutions = Vec::new();
        let running = match self.executor.observe().await {
            Ok(containers) => {
                self.note_observation(true);
                resolutions = self.resolve_owed(&containers);
                containers
                    .into_iter()
                    .filter(|c| match c.state {
                        ContainerState::Running { .. } => true,
                        ContainerState::Exited(_) | ContainerState::Unresolved => {
                            self.accountable(&c.allocation)
                        }
                    })
                    .map(|c| c.allocation.into())
                    .collect()
            }
            Err(e) => {
                self.note_observation(false);
                self.blind_running_set(&e)
            }
        };
        // Best-effort job-attributable usage, folded from samples the executor
        // already holds. `None` is "not measured" and rides as an absent field
        // — never a zero vector (agent.proto's `Heartbeat.used`).
        let used = self
            .executor
            .sample_usage()
            .map(|used| coppice_proto::convert::node_usage_to_pb(&used, Timestamp::now()));
        let heartbeat = self.report(pb::agent_report::Body::Heartbeat(pb::Heartbeat {
            capacity: Some((&self.capacity).into()),
            running,
            image_cache: Some(self.executor.cache_inventory()),
            used,
            draining: self.announces_draining(),
            interruption_deadline_us: self.interruption_deadline().map(Timestamp::as_micros),
            // The operator deadline this agent accepted (ADR 0044 §5): the
            // echo the leader reconciles the node's drain record against.
            drain_target_us: self.drain_target().map(Timestamp::as_micros),
        }));
        std::iter::once(heartbeat).chain(resolutions).collect()
    }

    /// Settle what the last registration could not: for each allocation in
    /// `owed_resolutions` that this observation can now show, the
    /// `AttemptStatus` the ObservedSet would have carried — running, or the
    /// outcome its runtime evidence or journal gives, or `AgentError` if its
    /// container is gone. The same rules as registration (`observed.rs`),
    /// applied late. One still unreadable stays owed; one whose stop has
    /// since begun is left to the stop's own report.
    ///
    /// Deliberately per-allocation `AttemptStatus`, not a second ObservedSet:
    /// the coordinator reads an ObservedSet's silence about an attempt as loss,
    /// which is only sound right after a registration fenced every in-flight
    /// `StartJob` (ADR 0009) — no longer true by the time this runs.
    fn resolve_owed(&mut self, containers: &[ObservedContainer]) -> Vec<pb::AgentReport> {
        if self.owed_resolutions.is_empty() {
            return Vec::new();
        }
        let set = build_observed_set(&self.state, containers);
        // Anything owed that the set no longer names (nothing in the journal
        // or the runtime) has nothing left to resolve.
        self.owed_resolutions
            .retain(|a| set.iter().any(|o| o.allocation == *a));
        let mut reports = Vec::new();
        for o in set {
            if !self.owed_resolutions.contains(&o.allocation) {
                continue;
            }
            if self.stopping.contains(&o.allocation) {
                self.owed_resolutions.remove(&o.allocation);
                continue;
            }
            let report = if o.running {
                self.running_status(o.allocation, o.attempt, o.job)
            } else if let Some(outcome) = o.outcome {
                self.terminal_status(o.allocation, o.attempt, o.job, outcome, o.runtime)
            } else {
                continue; // still unreadable: stays owed
            };
            tracing::info!(node = %self.node, allocation = %o.allocation, "resolved an allocation registration reported unresolved");
            self.owed_resolutions.remove(&o.allocation);
            reports.push(report);
        }
        reports
    }

    /// The heartbeat's running set while the runtime cannot be enumerated: the
    /// journal's accountable allocations, for up to [`RUNTIME_BLIND_GRACE`]
    /// since observation first failed, then nothing.
    ///
    /// Starts still in flight are left out, as a working observe would leave
    /// them out (they have no running container yet). So are stops that
    /// already found no container: those are known gone.
    fn blind_running_set(&self, err: &crate::executor::ExecutorError) -> Vec<pbcore::AllocationId> {
        let blind_for = self
            .runtime_blind_since
            .map(|since| since.elapsed())
            .unwrap_or_default();
        if blind_for > RUNTIME_BLIND_GRACE {
            tracing::error!(
                node = %self.node,
                error = %err,
                ?blind_for,
                "container runtime unobservable past the grace; no longer vouching for running work"
            );
            return Vec::new();
        }
        let running: Vec<pbcore::AllocationId> = self
            .outstanding_live_work()
            .into_iter()
            .filter(|a| !self.starting.contains(a) && !self.stop_abandoned.contains(a))
            .map(Into::into)
            .collect();
        tracing::warn!(
            node = %self.node,
            error = %err,
            ?blind_for,
            claimed = running.len(),
            "executor.observe failed for heartbeat; vouching for journaled work"
        );
        running
    }

    /// Re-report the current known status of an allocation without acting.
    fn report_current_status(
        &self,
        alloc: AllocationId,
        attempt: AttemptId,
        job: JobId,
    ) -> Vec<pb::AgentReport> {
        if let Some(exit) = self.state.exits.get(&alloc) {
            return vec![self.terminal_status(
                alloc,
                exit.attempt,
                exit.job,
                exit.outcome.clone(),
                exit.runtime,
            )];
        }
        if let Some(reason) = self.state.tombstones.get(&alloc) {
            return vec![self.terminal_status(
                alloc,
                attempt,
                job,
                reason.outcome(),
                Duration::ZERO,
            )];
        }
        // Intent present (or best-effort): believed running.
        vec![self.running_status(alloc, attempt, job)]
    }

    /// Reap an exited container whose exit is already durably journaled (§5).
    /// Non-fatal: a reap failure is logged and swallowed — the janitor sweep is
    /// the backstop, and the exited container is harmless evidence until then.
    async fn reap_journaled(&self, alloc: AllocationId) {
        if let Err(e) = self.executor.reap(alloc).await {
            tracing::warn!(node = %self.node, %alloc, error = %e, "reap failed after journaled exit; janitor will retry");
        }
    }

    fn record_exit(
        &mut self,
        alloc: AllocationId,
        attempt: AttemptId,
        job: JobId,
        outcome: AttemptOutcome,
        runtime: Duration,
    ) -> std::io::Result<()> {
        let exit = ExitRec {
            allocation: alloc,
            attempt,
            job,
            outcome,
            runtime,
        };
        self.journal.journal_exit(&exit)?;
        self.state.exits.insert(alloc, exit);
        Ok(())
    }

    /// [`Session::handle_command`] with every start and stop it queued run to
    /// completion in place — the unit suite's stand-in for the live loop,
    /// which spawns them. Clock read at the edge, as the loop does.
    #[cfg(test)]
    pub(crate) async fn handle_command_settled(
        &mut self,
        cmd: pb::AgentCommand,
    ) -> std::io::Result<Vec<pb::AgentReport>> {
        let mut reports = self.handle_command(cmd).await?;
        reports.extend(self.settle().await?);
        Ok(reports)
    }

    /// Run every queued start and stop in place until none is left (a
    /// finished start can queue a stop).
    #[cfg(test)]
    pub(crate) async fn settle(&mut self) -> std::io::Result<Vec<pb::AgentReport>> {
        let mut reports = Vec::new();
        loop {
            let starts = self.take_pending_starts();
            let stops = self.take_pending_stops();
            if starts.is_empty() && stops.is_empty() {
                return Ok(reports);
            }
            for spec in starts {
                let alloc = spec.allocation;
                let result = self.executor.start(spec).await;
                reports.extend(self.finish_start(alloc, result, Timestamp::now()).await?);
            }
            for stop in stops {
                let result = self.executor.stop(stop.allocation, stop.grace).await;
                reports.extend(self.finish_stop(stop.allocation, result, Timestamp::now())?);
            }
        }
    }

    fn report(&self, body: pb::agent_report::Body) -> pb::AgentReport {
        pb::AgentReport {
            node: Some(self.node.into()),
            node_epoch: self.epoch,
            body: Some(body),
        }
    }

    fn running_status(
        &self,
        alloc: AllocationId,
        attempt: AttemptId,
        job: JobId,
    ) -> pb::AgentReport {
        self.report(pb::agent_report::Body::AttemptStatus(pb::AttemptStatus {
            allocation: Some(alloc.into()),
            attempt: Some(attempt.into()),
            job: Some(job.into()),
            observed: Some((&AttemptState::Running).into()),
            runtime_us: 0,
        }))
    }

    fn terminal_status(
        &self,
        alloc: AllocationId,
        attempt: AttemptId,
        job: JobId,
        outcome: AttemptOutcome,
        runtime: Duration,
    ) -> pb::AgentReport {
        self.report(pb::agent_report::Body::AttemptStatus(pb::AttemptStatus {
            allocation: Some(alloc.into()),
            attempt: Some(attempt.into()),
            job: Some(job.into()),
            observed: Some((&AttemptState::Terminal(outcome)).into()),
            runtime_us: runtime.as_micros() as u64,
        }))
    }
}

/// The three identifiers naming the work in a `StartJob`, parsed from its proto
/// ids. `None` if any is missing or malformed (a StartJob we must drop).
struct StartIds {
    /// The allocation the executor runs.
    allocation: AllocationId,
    /// The attempt this run records against.
    attempt: AttemptId,
    /// The job the attempt belongs to.
    job: JobId,
}

/// The condition that refuses a StartJob at the door
/// ([`Session::door_refusal`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DoorRefusal {
    /// An interruption plan is active (ADR 0044 §5).
    Interruption,
    /// The agent's own shutdown drain is under way (ADR 0041).
    ShutdownDrain,
    /// The operator's deadline drain closed admission at this attempt's
    /// `T_notice` (ADR 0044 §5).
    DeadlineDrain { notice_at: Timestamp },
}

impl DoorRefusal {
    /// The preemption reason the refused start resolves under.
    fn reason(self) -> PreemptReason {
        match self {
            DoorRefusal::Interruption => PreemptReason::Interruption,
            DoorRefusal::ShutdownDrain | DoorRefusal::DeadlineDrain { .. } => PreemptReason::Drain,
        }
    }
}

impl std::fmt::Display for DoorRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DoorRefusal::Interruption => f.write_str("an active interruption"),
            DoorRefusal::ShutdownDrain => f.write_str("the agent's shutdown drain"),
            DoorRefusal::DeadlineDrain { notice_at } => {
                write!(f, "the deadline drain's notice time {notice_at}")
            }
        }
    }
}

/// The runtime bound a `StartJob` carries, as a span. The wire field is
/// unsigned and so reaches past [`Duration`]'s range; a bound that far out
/// saturates, which is indistinguishable from the unbounded case it means.
fn runtime_bound(micros: u64) -> Duration {
    Duration::from_micros(i64::try_from(micros).unwrap_or(i64::MAX))
}

fn start_ids(sj: &pb::StartJob) -> Option<StartIds> {
    let allocation = sj.allocation.clone()?.try_into().ok()?;
    let attempt = sj.attempt.clone()?.try_into().ok()?;
    let job = sj.job.clone()?.try_into().ok()?;
    Some(StartIds {
        allocation,
        attempt,
        job,
    })
}

/// A `StartJob`'s `env` overlay as a map, or `None` if it is malformed. The
/// wire form is already validated at the API edge and re-checked at apply
/// (`coppice_core::env`), so a duplicate or empty name here means a StartJob
/// we must drop rather than a case worth repairing.
fn start_env(sj: &pb::StartJob) -> Option<std::collections::BTreeMap<String, String>> {
    let mut env = std::collections::BTreeMap::new();
    for var in &sj.env {
        if var.name.is_empty() || env.insert(var.name.clone(), var.value.clone()).is_some() {
            return None;
        }
    }
    Some(env)
}

/// The reserved `COPPICE_*` environment block of ADR 0044 §2 — the
/// *resumption identity* — built from a `StartJob`'s identity fields, in
/// ascending name order.
///
/// `COPPICE_PREVIOUS_ATTEMPT_ID` and `_OUTCOME` are set together or not at
/// all. `None` for a malformed command: an id that does not parse, a
/// previous id without its outcome (or the reverse), or a notice signal
/// outside the closed allowlist — the caller drops such a `StartJob` before
/// journaling anything, as it does a malformed env.
pub fn resumption_env(sj: &pb::StartJob) -> Option<Vec<(&'static str, String)>> {
    use coppice_core::env::reserved;
    let job: JobId = sj.job.clone()?.try_into().ok()?;
    let attempt: AttemptId = sj.attempt.clone()?.try_into().ok()?;
    let signal =
        coppice_proto::convert::notice_signal_from_pb(sj.notice_signal, "StartJob.notice_signal")
            .ok()?;
    let previous = match (&sj.previous_attempt, &sj.previous_attempt_outcome) {
        (None, None) => None,
        (Some(id), Some(outcome)) => {
            let id: AttemptId = id.clone().try_into().ok()?;
            let outcome: AttemptOutcome = outcome.clone().try_into().ok()?;
            Some((id, outcome))
        }
        _ => return None,
    };
    let mut block = vec![
        (reserved::ATTEMPT_ID, attempt.to_string()),
        (reserved::ATTEMPT_INDEX, sj.attempt_index.to_string()),
        (reserved::JOB_ID, job.to_string()),
        (reserved::NOTICE_S, (sj.notice_us / 1_000_000).to_string()),
        (reserved::NOTICE_SIGNAL, signal.name().to_string()),
        (
            reserved::PREEMPTIBLE,
            if sj.preemptible { "1" } else { "0" }.to_string(),
        ),
    ];
    if let Some((id, outcome)) = previous {
        block.push((reserved::PREVIOUS_ATTEMPT_ID, id.to_string()));
        block.push((
            reserved::PREVIOUS_ATTEMPT_OUTCOME,
            outcome.name().to_string(),
        ));
    }
    block.sort_unstable_by_key(|(name, _)| *name);
    Some(block)
}

/// The agent's **accountable live work** over a recovered journal state
/// (ADR 0041, "Agent shutdown is a drain, then a bounded wait"): every
/// allocation with a journaled start intent and no journaled exit.
///
/// Deliberately the same accountability rule the heartbeat's `running` set
/// follows ([`Session::heartbeat_report`]) rather than a runtime query: a
/// container the daemon already reports `Exited` is still ours until its exit
/// is journaled and reported, so the two can never disagree about whether this
/// agent still owes a terminal report. Tombstones need no arm: a tombstoned
/// allocation with an intent (a `StopJob` or preemption stop under way) is
/// still live until its exit is journaled, and one without an intent never
/// started here.
///
/// A list rather than a count: the drain names the allocations it gave up on.
pub fn outstanding_live_work(state: &JournalState) -> Vec<AllocationId> {
    state
        .intents
        .keys()
        .filter(|alloc| !state.exits.contains_key(alloc))
        .copied()
        .collect()
}

impl<F: Fs, E: Executor> Session<F, E> {
    /// One ObservedSet entry on the wire. A running allocation with a notice
    /// mark in force repeats it (ADR 0044 §3), `remaining` recomputed from now.
    fn observed_to_pb(&self, o: &ObservedAllocation, now: Timestamp) -> pb::ObservedAllocation {
        let notice = if o.running {
            self.notice_payload(o.allocation, now)
                .map(|(reason, remaining, shortfall)| pb::ObservedNotice {
                    reason: Some(reason.into()),
                    remaining_us: remaining,
                    shortfall_us: shortfall,
                })
        } else {
            None
        };
        pb::ObservedAllocation {
            allocation: Some(o.allocation.into()),
            attempt: Some(o.attempt.into()),
            job: Some(o.job.into()),
            running: o.running,
            outcome: o.outcome.as_ref().map(|oc| oc.into()),
            runtime_us: o.runtime.as_micros() as u64,
            notice,
        }
    }
}

/// Classify the end of a stop the agent ran (ADR 0013's *truth wins the race*),
/// with the outcome and runtime to journal; `None` for an
/// [`StopOutcome::Unknown`], which has nothing to classify.
///
/// `kill_outcome` (`Aborted`, `RuntimeLimitExceeded`, or `Preempted`) applies
/// only if *our* stop terminated the container. On the stopped path a limit
/// kill in the evidence (kernel OOM, disk enforcer) still wins — the terminal
/// state must never claim our stop terminated a container policy had already
/// killed (docker-executor.md §4's carve-out). A container that had already
/// exited is classified from its evidence and the journal's [`Attribution`]: a
/// tombstone resolves an unattributable SIGKILL even when Docker observed the
/// kill just before our stop (the same trade as a process exiting during TERM
/// grace), and a notice intent makes a non-zero exit `Preempted`.
pub(crate) fn classify_stop(
    stopped: &StopOutcome,
    kill_outcome: AttemptOutcome,
    attribution: Attribution,
) -> Option<(AttemptOutcome, Duration)> {
    match stopped {
        StopOutcome::Stopped(exit) => {
            let outcome = match exit.cause {
                // `Killed` cannot reach this arm today — the stop's
                // post-inspect is deliberately not settled (§4), and only a
                // settle produces it — but if it ever did, our stop is still
                // the best attribution we hold: an unattributable SIGKILL
                // landing as our own stop takes effect is exactly the
                // TERM-grace window ADR 0013 assigns to the stop.
                ExitCause::Natural | ExitCause::Killed => kill_outcome,
                ExitCause::OomKilled | ExitCause::DiskKilled => {
                    classify_exit(exit, &Attribution::default())
                }
            };
            Some((outcome, exit.runtime))
        }
        StopOutcome::AlreadyExited(exit) => Some((classify_exit(exit, &attribution), exit.runtime)),
        StopOutcome::Unknown => None,
    }
}

mod notice;
pub use notice::StopRequest;

/// The drain plan as `Register`/`Heartbeat` announce it: the interruption
/// deadline and the operator target (ADR 0044 §5).
pub type PlanAnnouncement = (Option<Timestamp>, Option<Timestamp>);

#[cfg(test)]
mod tests;

pub mod renewal;

mod runner;
pub use runner::run;
