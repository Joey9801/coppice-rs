//! Deterministic application of committed commands.
//!
//! Every handler is organized as a read-only validation phase that either
//! rejects or yields to an infallible effects phase — a rejected command has
//! zero effects beyond the `version` bump, because it was already committed
//! to the log on every replica and refusing it must be exactly as
//! reproducible as applying it. The per-command contract lives in
//! `docs/architecture/command-catalog.md`.

use std::collections::{BTreeMap, BTreeSet};

use coppice_core::allocation::{Allocation, AllocationState};
use coppice_core::attempt::{
    Acknowledged, Attempt, AttemptOutcome, AttemptState, OutcomeClass, PreemptReason, Preemption,
};
use coppice_core::entity_ref;
use coppice_core::env;
use coppice_core::id::{AllocationId, AttemptId, JobId, NodeId, QuotaEntityId};
use coppice_core::job::{
    AbortRequest, Job, JobState, MAX_ABORTS_PER_COMMAND, MAX_ABORT_REASON_BYTES,
    MAX_JOBS_PER_COMMAND,
};
use coppice_core::metadata::{self, JobMetadata};
use coppice_core::node::{Drain, Node};
use coppice_core::preemption;
use coppice_core::quota::{
    self, ChargeInterval, ChargeRecord, CostUnits, Settlement, TrueUp, UsageState,
};
use coppice_core::resource::Resources;
use coppice_core::time::{Duration, Timestamp};

use crate::authz::{self, Actor, Role, Subject, Verb};
use crate::command::{
    AbortJobs, BindMachineIdentity, BumpClusterVersion, CommitPlacements, ConfigureQuotaEntity,
    ConfirmKeyPossession, ConfirmStagedKeyPossession, DeclareNodeLost, DispatchAttempt, EvictNodes,
    EvictTerminalJobs, MintEnrollToken, Placement, RebindMachineAddress, ReconcileNode,
    RecordAttemptExited, RecordAttemptNotified, RecordAttemptOutcome, RecordAttemptStarted,
    RecordCaCertificate, RecordEnrolledIdentity, RecordKeyTransferIntent,
    RecordStagedKeyTransferIntent, RegisterNode, RenewIntervalCharges, RetireMachineBinding,
    RevokeEnrollToken, RevokeIdentity, SetNodeDrain, SetNodeDraining, SubmitJobs,
    UpdateAuthorization, UpdateJobMetadata, UpdatePolicy,
};
use crate::command::{JobAbort, JobMetadataUpdate, JobSubmission};
use crate::preempt::PreemptCheck;
use crate::{
    Admission, AllocationRecord, Applied, AttemptRecord, CaCertificate, Command, EnrollToken,
    Event, JobOutcome, JobRecord, MachineBinding, NodeHorizon, NodeRecord, QuotaEntity, Rejection,
    RejectionReason, StagedRoot, StateMachine, QUOTA_TREE_DEPTH_CAP,
};

type ApplyResult = Result<Applied, RejectionReason>;

impl StateMachine {
    /// Deterministically apply a committed command.
    ///
    /// The only entry point that mutates authoritative state, invoked on
    /// every replica from the Raft apply loop. `version` bumps whether the
    /// command is accepted or rejected: it counts applied log entries, and a
    /// rejection is itself a (no-op) applied entry.
    pub fn apply(&mut self, command: &Command) -> Result<Applied, RejectionReason> {
        let result = match command {
            Command::SubmitJobs(c) => self.submit_jobs(c),
            Command::AbortJobs(c) => self.abort_jobs(c),
            Command::UpdateJobMetadata(c) => self.update_job_metadata(c),
            Command::CommitPlacements(c) => self.commit_placements(c),
            Command::DispatchAttempt(c) => self.dispatch_attempt(c),
            Command::RecordAttemptStarted(c) => self.record_attempt_started(c),
            Command::RecordAttemptExited(c) => self.record_attempt_exited(c),
            Command::RecordAttemptOutcome(c) => self.record_attempt_outcome(c),
            Command::ReconcileNode(c) => self.reconcile_node(c),
            Command::RecordAttemptNotified(c) => self.record_attempt_notified(c),
            Command::RegisterNode(c) => self.register_node(c),
            Command::DeclareNodeLost(c) => self.declare_node_lost(c),
            Command::SetNodeDrain(c) => self.set_node_drain(c),
            Command::SetNodeDraining(c) => self.set_node_draining(c),
            Command::EvictTerminalJobs(c) => self.evict_terminal_jobs(c),
            Command::EvictNodes(c) => self.evict_nodes(c),
            Command::RenewIntervalCharges(c) => self.renew_interval_charges(c),
            Command::ConfigureQuotaEntity(c) => self.configure_quota_entity(c),
            Command::UpdatePolicy(c) => self.update_policy(c),
            Command::UpdateAuthorization(c) => self.update_authorization(c),
            Command::BumpClusterVersion(c) => self.bump_cluster_version(c),
            Command::RecordCaCertificate(c) => self.record_ca_certificate(c),
            Command::BindMachineIdentity(c) => self.bind_machine_identity(c),
            Command::MintEnrollToken(c) => self.mint_enroll_token(c),
            Command::RevokeEnrollToken(c) => self.revoke_enroll_token(c),
            Command::RevokeIdentity(c) => self.revoke_identity(c),
            Command::ConfirmKeyPossession(c) => self.confirm_key_possession(c),
            Command::RecordEnrolledIdentity(c) => self.record_enrolled_identity(c),
            Command::RebindMachineAddress(c) => self.rebind_machine_address(c),
            Command::RetireMachineBinding(c) => self.retire_machine_binding(c),
            Command::RecordKeyTransferIntent(c) => self.record_key_transfer_intent(c),
            Command::RecordStagedKeyTransferIntent(c) => self.record_staged_key_transfer_intent(c),
            Command::ConfirmStagedKeyPossession(c) => self.confirm_staged_key_possession(c),
        };
        self.version += 1;
        result
    }

    /// Re-evaluate an API-originated command's authorization against the
    /// bindings *at this log position* (ADR 0023) — the deterministic
    /// backstop behind the API layer's synchronous 403, and what makes a
    /// revocation racing an in-flight command resolve in log order.
    ///
    /// A command with no actor is an internal proposal carrying the system's
    /// own authority: it applies exactly as it did before authorization
    /// existed.
    fn authorize(&self, actor: Option<&Actor>, verb: Verb<'_>) -> Result<(), RejectionReason> {
        let Some(actor) = actor else { return Ok(()) };
        authz::evaluate(&self.bindings, &self.quota_entities, actor, verb)
            .map_err(|denial| RejectionReason::PermissionDenied(denial.to_string()))
    }

    // ---- API-proposed ----

    /// Apply one submission command (ADR 0048): judge each job on its own,
    /// insert every job that passes in payload order, and report a
    /// [`JobOutcome`] per job. A refused job has zero effects; the others
    /// still apply. Only the command's shape — empty, or over the per-command
    /// cap — rejects it as a whole.
    fn submit_jobs(&mut self, c: &SubmitJobs) -> ApplyResult {
        // Whole-command shape, the one thing not about any single job. The
        // leader never proposes either; this is the deterministic backstop,
        // judged against a constant so every replica agrees.
        if c.jobs.is_empty() {
            return Err(RejectionReason::InvalidCommand(
                "a submission must carry at least one job".into(),
            ));
        }
        if c.jobs.len() > MAX_JOBS_PER_COMMAND {
            return Err(RejectionReason::InvalidCommand(format!(
                "a submission command carries {} jobs, more than the {MAX_JOBS_PER_COMMAND} allowed",
                c.jobs.len()
            )));
        }

        // Each job is judged against the state as left by the jobs before it.
        // No id may appear twice, so in practice no verdict depends on an
        // earlier job's insert; a repeated id is refused rather than read as
        // a retry of the job one line up.
        let mut seen = BTreeSet::new();
        let mut outcomes = Vec::with_capacity(c.jobs.len());
        let mut events = Vec::new();
        for item in &c.jobs {
            let verdict = if seen.insert(item.job.id) {
                self.check_submission(item, c.actor.as_ref(), c.submitted_at)
            } else {
                Err(RejectionReason::DuplicateJobInSubmission(item.job.id))
            };
            outcomes.push(match verdict {
                // Admission is synchronous in v1, so one apply walks a fresh
                // job Submitted → Accepted → Queued; the intermediate states
                // surface as events only.
                Ok(Some(record)) => {
                    let job = record.spec.id;
                    self.jobs.insert(job, record);
                    events.extend([
                        Event::JobSubmitted { job },
                        Event::JobStateChanged {
                            job,
                            from: JobState::Submitted,
                            to: JobState::Accepted,
                        },
                        Event::JobStateChanged {
                            job,
                            from: JobState::Accepted,
                            to: JobState::Queued,
                        },
                    ]);
                    JobOutcome::Submitted
                }
                // An idempotent repeat of a committed submission: the
                // original commit stands, and this job changes nothing.
                Ok(None) => JobOutcome::AlreadySubmitted,
                Err(reason) => JobOutcome::Refused(reason),
            });
        }
        Ok(Applied {
            events,
            jobs: outcomes,
        })
    }

    /// Judge one item of a submission against the current state, read-only.
    ///
    /// `Ok(Some(record))` is a fresh job, ready to insert; `Ok(None)` is an
    /// accepted idempotent repeat of a committed submission (ADR 0026);
    /// `Err` is this item's refusal.
    fn check_submission(
        &self,
        item: &JobSubmission,
        actor: Option<&Actor>,
        submitted_at: Timestamp,
    ) -> Result<Option<JobRecord>, RejectionReason> {
        if item.job.abort_requested.is_some() {
            return Err(RejectionReason::InvalidCommand(
                "submitted job carries a pre-set abort flag".into(),
            ));
        }
        // The same re-check `update_job_metadata` makes (ADR 0042): the API
        // validated this at admission, but replicated state must not depend
        // on the proposer having done so.
        metadata::validate(&item.job.metadata)
            .map_err(|e| RejectionReason::InvalidJobMetadata(e.to_string()))?;
        // The same re-check for the environment overlay: it is fixed at
        // submission and never edited afterwards, so this one place is
        // enough to keep replicated state inside the limits whatever the
        // proposer did.
        env::validate(&item.job.env).map_err(|e| RejectionReason::InvalidJobEnv(e.to_string()))?;
        // ADR 0044 §1: a job that declares no notice is given the policy
        // floor, resolved here from the replicated policy at this command's
        // log position so every replica stores the same concrete value.
        let mut submitted = item.job.clone();
        if let Some(existing) = self.jobs.get(&item.job.id) {
            // The job id is the submission's idempotency identity (ADR 0026):
            // a client retry after an unknown outcome, or a re-proposal across
            // a leader change, re-commits the same client-minted id. When the
            // spec matches the committed record the original commit stands —
            // an accepted no-op with no events, so the retrying client gets
            // success and the original JobId. An id reused with a different
            // payload is a distinct intent and rejects.
            //
            // A retry that leaves the notice unset means "whatever it was
            // given", so it is compared with the stored job's resolved notice
            // — not the current floor, which may have moved since. An
            // explicit notice is compared as written.
            //
            // The id's age is deliberately not checked here: a retry of a
            // committed submission is resolved by identity however long the
            // client took to get through. Identity includes *who* submitted:
            // another principal resending the same id and spec is a
            // different submission, not a retry, and must not be told it
            // owns this job.
            if submitted.preemption.notice.is_none() {
                submitted.preemption.notice = existing.spec.preemption.notice;
            }
            if !same_submission(&existing.spec, &submitted) {
                return Err(RejectionReason::SubmitSpecMismatch(item.job.id));
            }
            // Even the accepted no-op re-checks authority at its own log
            // position (ADR 0023): a retry racing a revocation rejects rather
            // than silently succeeding. It runs before the submitter check so
            // a principal with no submit authority is refused as such and
            // learns nothing about whose job the id names.
            self.authorize(
                actor,
                Verb::Submit {
                    entity: &item.job.quota_entity,
                },
            )?;
            // The original commit — and its `submitted_by` — stands either way.
            let same_submitter = actor.is_none_or(|actor| {
                existing.spec.submitted_by.as_deref() == Some(actor.principal.as_str())
            });
            return if same_submitter {
                Ok(None)
            } else {
                Err(RejectionReason::SubmitSpecMismatch(item.job.id))
            };
        }
        // A fresh submission's id must be a UUIDv7 minted within the
        // admission window around this command's own `submitted_at`
        // (ADR 0026 as amended). Judged against the stamp the command
        // carries, never a clock, so every replica reaches the same verdict.
        // The API checks the same rule at admission; this is the backstop
        // for a proposer that skipped it.
        item.job
            .id
            .check_fresh(submitted_at)
            .map_err(RejectionReason::InvalidJobId)?;
        // A fresh submission resolves an unset notice to the current floor.
        let notice = preemption::resolve_notice(
            submitted.preemption.notice,
            self.policy.preemption_notice_floor,
        );
        submitted.preemption.notice = Some(notice);
        // A fresh submission's notice is re-checked against the bounds: the
        // API checked them against its own view, but the policy may have
        // moved since. (A retry above is judged on identity alone — the
        // original commit already passed this check.)
        preemption::validate_notice(
            notice,
            self.policy.preemption_notice_floor,
            self.policy.preemption_notice_cap,
        )
        .map_err(|e| RejectionReason::InvalidJobPreemption(e.to_string()))?;
        if !self.quota_entities.contains_key(&item.job.quota_entity) {
            return Err(RejectionReason::UnknownQuotaEntity(item.job.quota_entity));
        }
        self.authorize(
            actor,
            Verb::Submit {
                entity: &item.job.quota_entity,
            },
        )?;
        let mut spec = submitted;
        // Ownership is stamped from the *verified* actor, never from what the
        // client put in the payload (ADR 0023).
        if let Some(actor) = actor {
            spec.submitted_by = Some(actor.principal.clone());
        }
        Ok(Some(JobRecord {
            spec,
            state: JobState::Queued,
            multiplier: item.multiplier,
            submitted_at,
            terminal_at: None,
            retries_used: 0,
            attempts: Vec::new(),
        }))
    }

    /// Apply one abort command (ADR 0049): judge each job on its own, abort
    /// every job that passes in payload order, and report a [`JobOutcome`]
    /// per job. A refused job has zero effects; the others still apply. Only
    /// the command's shape — empty, or over the per-command cap — rejects it
    /// as a whole.
    fn abort_jobs(&mut self, c: &AbortJobs) -> ApplyResult {
        // Whole-command shape, judged against constants so every replica
        // agrees; the leader never proposes either.
        if c.jobs.is_empty() {
            return Err(RejectionReason::InvalidCommand(
                "an abort must name at least one job".into(),
            ));
        }
        if c.jobs.len() > MAX_ABORTS_PER_COMMAND {
            return Err(RejectionReason::InvalidCommand(format!(
                "an abort command names {} jobs, more than the {MAX_ABORTS_PER_COMMAND} allowed",
                c.jobs.len()
            )));
        }
        let mut seen = BTreeSet::new();
        let mut outcomes = Vec::with_capacity(c.jobs.len());
        let mut events = Vec::new();
        // The per-node funded-hold memo, built on the first abort that
        // releases capacity and threaded through every later one, so the
        // whole command costs one allocation scan rather than one per job
        // (the KOI-5 shape `commit_placements` already avoids).
        let mut used = None;
        for item in &c.jobs {
            // A job named again in the same command is refused, as in a
            // submission: the API never proposes one, and judging the repeat
            // against the state its first occurrence left would report a
            // verdict that belongs to neither (an accepted abort for a job
            // the first occurrence was refused on, or `JobTerminal` for one
            // it just ended).
            if !seen.insert(item.job) {
                outcomes.push(JobOutcome::Refused(RejectionReason::DuplicateJobInAbort(
                    item.job,
                )));
                continue;
            }
            outcomes.push(
                match self.abort_one(
                    item,
                    c.actor.as_ref(),
                    c.requested_at,
                    &mut events,
                    &mut used,
                ) {
                    Ok(()) => JobOutcome::AbortAccepted,
                    Err(reason) => JobOutcome::Refused(reason),
                },
            );
        }
        Ok(Applied {
            events,
            jobs: outcomes,
        })
    }

    /// Abort one job of an `AbortJobs`: every check runs before the first
    /// effect, so a refusal leaves the state untouched.
    fn abort_one(
        &mut self,
        item: &JobAbort,
        actor: Option<&Actor>,
        requested_at: Timestamp,
        events: &mut Vec<Event>,
        used: &mut Option<BTreeMap<NodeId, Resources>>,
    ) -> Result<(), RejectionReason> {
        // The API checked the bound at admission; replicated state must not
        // depend on the proposer having done so.
        if let Some(reason) = &item.reason {
            if reason.len() > MAX_ABORT_REASON_BYTES {
                return Err(RejectionReason::InvalidAbortReason(format!(
                    "the reason is {} bytes, more than the {MAX_ABORT_REASON_BYTES} allowed",
                    reason.len()
                )));
            }
        }
        let (state, entity, submitted_by) = match self.jobs.get(&item.job) {
            None => return Err(RejectionReason::UnknownJob(item.job)),
            Some(r) if r.state.is_terminal() => return Err(RejectionReason::JobTerminal(item.job)),
            Some(r) => (r.state, r.spec.quota_entity, r.spec.submitted_by.clone()),
        };
        // Ownership comes from state, so it is re-derived here rather than
        // trusted from the proposer.
        self.authorize(
            actor,
            Verb::Abort {
                entity: &entity,
                submitted_by: submitted_by.as_deref(),
            },
        )?;
        let job = item.job;
        if let Some(r) = self.jobs.get_mut(&job) {
            // A repeated abort is an accepted no-op: the first request wins.
            if r.spec.abort_requested.is_none() {
                r.spec.abort_requested = Some(AbortRequest {
                    reason: item.reason.clone(),
                    requested_at,
                });
            }
        }
        match state {
            // No live attempt: abort is immediate.
            JobState::Submitted | JobState::Accepted | JobState::Queued => {
                self.job_terminal_transition(job, JobState::Aborted, requested_at, events);
            }
            // An attempt is in flight; the state carries its id (ADR 0030), so
            // steer on that attempt's own state directly.
            JobState::Attempting(id) => {
                match self.attempts.get(&id).map(|a| a.attempt.state.clone()) {
                    // Not yet dispatched: no agent interaction, terminate now.
                    Some(AttemptState::Accruing | AttemptState::Ready) => {
                        let memo = used.get_or_insert_with(|| self.used_capacity_memo());
                        self.terminate_attempt(
                            id,
                            AttemptOutcome::Aborted,
                            Duration::ZERO,
                            requested_at,
                            true,
                            events,
                            Some(memo),
                        );
                    }
                    // In the agent's hands: signal a StopJob; the outcome
                    // arrives through ingestion and truth wins the race.
                    Some(AttemptState::Dispatching | AttemptState::Running) => {
                        if let Some(a) = self.attempts.get(&id) {
                            events.push(Event::StopRequested {
                                node: a.attempt.node,
                                allocation: a.attempt.allocation,
                                job: a.attempt.job,
                            });
                        }
                    }
                    // Attempt already Finalizing or Terminal: resolution is
                    // imminent and honors abort-wins-over-retry from the flag.
                    _ => {}
                }
            }
            // Terminal jobs already returned above.
            _ => {}
        }
        Ok(())
    }

    /// Replace or patch a job's metadata (ADR 0042).
    ///
    /// Fixed order, because each step depends on the one before: the job
    /// must exist for ownership to be re-derived, ownership must be checked
    /// before the command's payload has any effect, and the *resulting* map
    /// — not the patch — is what the limits apply to.
    ///
    /// Terminal jobs are accepted on purpose: annotating a finished job is
    /// a primary use. An update computing to the map already stored is an
    /// accepted no-op that emits **no** event — it still authorizes first,
    /// so a retried forward racing a revocation rejects rather than
    /// silently succeeding, exactly as an idempotent resubmission does.
    fn update_job_metadata(&mut self, c: &UpdateJobMetadata) -> ApplyResult {
        let (entity, submitted_by, current) = match self.jobs.get(&c.job) {
            None => return Err(RejectionReason::UnknownJob(c.job)),
            Some(r) => (
                r.spec.quota_entity,
                r.spec.submitted_by.clone(),
                // Borrowed for the patch fold and the no-op comparison below;
                // the stored map itself is *moved* out at the write, which is
                // what gives the event its before-keys for free.
                &r.spec.metadata,
            ),
        };
        // Ownership comes from state, so it is re-derived here rather than
        // trusted from the proposer.
        self.authorize(
            c.actor.as_ref(),
            Verb::UpdateJobMetadata {
                entity: &entity,
                submitted_by: submitted_by.as_deref(),
            },
        )?;
        let next = match &c.update {
            JobMetadataUpdate::Replace(metadata) => metadata.clone(),
            JobMetadataUpdate::Patch { set, unset } => {
                let mut next: JobMetadata = current.clone();
                for (key, value) in set {
                    next.insert(key.clone(), value.clone());
                }
                for key in unset {
                    next.remove(key);
                }
                next
            }
        };
        // The re-check that makes the limits real: whatever the proposer
        // sent, replicated state never holds an oversized map.
        metadata::validate(&next)
            .map_err(|e| RejectionReason::InvalidJobMetadata(e.to_string()))?;
        if next == *current {
            return Ok(Applied::default());
        }
        // The job was present above and nothing since could have removed it.
        let Some(record) = self.jobs.get_mut(&c.job) else {
            return Err(RejectionReason::UnknownJob(c.job));
        };
        // Swap rather than assign: the displaced map is the event's before-key
        // (ADR 0043), so the subscription filter can see a job that matched on
        // a key this very update removed. No extra clone — the old map is
        // moved straight onto the event.
        let previous = std::mem::replace(&mut record.spec.metadata, next);
        Ok(Applied {
            jobs: Vec::new(),
            events: vec![Event::JobMetadataUpdated {
                job: c.job,
                previous,
            }],
        })
    }

    // ---- Scheduler-proposed ----

    fn commit_placements(&mut self, c: &CommitPlacements) -> ApplyResult {
        // Validation. All-or-nothing with per-item diagnostics; item indices
        // cover revocations first, then placements. `expected_version` is an
        // audit record — semantic re-validation is what gates the batch.
        let mut items: Vec<Rejection> = Vec::new();
        let mut idx: u32 = 0;
        let mut revoked: BTreeSet<AllocationId> = BTreeSet::new();
        for alloc_id in &c.revocations {
            match self.allocations.get(alloc_id) {
                None => items.push(Rejection {
                    item_index: idx,
                    reason: RejectionReason::UnknownAllocation(*alloc_id),
                }),
                Some(r)
                    if r.allocation.state != AllocationState::Accruing
                        || revoked.contains(alloc_id) =>
                {
                    items.push(Rejection {
                        item_index: idx,
                        reason: RejectionReason::AllocationNotAccruing(*alloc_id),
                    });
                }
                Some(_) => {
                    revoked.insert(*alloc_id);
                }
            }
            idx += 1;
        }
        // One allocation scan builds the per-node funded-hold memo; every
        // free-capacity read in this batch consults it instead of rescanning,
        // and the batch keeps it current as it frees and seats capacity. This
        // is what makes a target-scale apply O(batch) rather than
        // O(batch × allocations) (KOI-5). Built before validation because
        // drain backfill's fit check reads the pre-batch free capacity.
        let mut used = self.used_capacity_memo();
        // The horizon of every regularly drained node the batch places onto (a
        // deadline drain's cutoff is its T_notice, not the horizon), in one
        // more allocation scan, only when there is one (ADR 0044 §5). A
        // handler-scoped memo: backfill's cutoff is the horizon itself, so
        // seating it never moves the horizon and one value serves the batch.
        let drained_targets: BTreeSet<NodeId> = c
            .placements
            .iter()
            .flat_map(|p| p.allocations.iter().map(|a| a.node))
            .filter(|n| {
                self.nodes.get(n).is_some_and(|r| {
                    r.node.drain.is_some_and(|d| d.deadline.is_none()) && !r.draining
                })
            })
            .collect();
        let mut backfill = BackfillCheck {
            now: c.proposed_at,
            horizons: self.node_horizons(&drained_targets),
            used: &used,
            seated: BTreeMap::new(),
        };
        let mut seen_jobs: BTreeSet<JobId> = BTreeSet::new();
        let mut seen_attempts: BTreeSet<AttemptId> = BTreeSet::new();
        let mut seen_allocs: BTreeSet<AllocationId> = BTreeSet::new();
        let mut cutoffs: Vec<Option<Timestamp>> = Vec::with_capacity(c.placements.len());
        // Eviction groups (ADR 0044 §4), re-validated against a ledger and
        // per-node allocation memo built only when the batch preempts.
        let mut preempt = PreemptCheck::for_batch(self, c);
        let mut victims: Vec<Vec<(AllocationId, PreemptReason)>> =
            Vec::with_capacity(c.placements.len());
        for p in &c.placements {
            let verdict = self
                .validate_placement(
                    p,
                    &revoked,
                    &seen_jobs,
                    &seen_attempts,
                    &seen_allocs,
                    &mut backfill,
                )
                .and_then(|cutoff| match preempt.as_mut() {
                    Some(check) => self
                        .validate_preemptions(p, &revoked, &used, check)
                        .map(|group| (cutoff, group)),
                    None => Ok((cutoff, Vec::new())),
                });
            match verdict {
                Err(reason) => items.push(Rejection {
                    item_index: idx,
                    reason,
                }),
                Ok((cutoff, group)) => {
                    seen_jobs.insert(p.job);
                    seen_attempts.insert(p.attempt);
                    // Validation guarantees exactly one allocation (v1 shape).
                    if let Some(spec) = p.allocations.first() {
                        seen_allocs.insert(spec.id);
                    }
                    cutoffs.push(cutoff);
                    victims.push(group);
                }
            }
            idx += 1;
        }
        if !items.is_empty() {
            return Err(RejectionReason::InvalidBatch(items));
        }

        if let Some(reason) = self.check_accrual_limit(c, &revoked, &used) {
            return Err(reason);
        }

        // Effects.
        let mut events = Vec::new();
        // Revocations first: freed capacity pledges onward in commit order
        // before any new placement sees it.
        for alloc_id in &c.revocations {
            if let Some(attempt) = self.allocations.get(alloc_id).map(|r| r.allocation.attempt) {
                self.terminate_attempt(
                    attempt,
                    AttemptOutcome::Revoked,
                    Duration::ZERO,
                    c.proposed_at,
                    true,
                    &mut events,
                    Some(&mut used),
                );
            }
        }
        for ((p, drain_cutoff), group) in c.placements.iter().zip(cutoffs).zip(victims) {
            // Validation guarantees exactly one allocation (v1 shape).
            let Some(spec) = p.allocations.first() else {
                continue;
            };
            let Some((entity, multiplier, max_runtime, requests, preemptible)) =
                self.jobs.get(&p.job).map(|j| {
                    (
                        j.spec.quota_entity,
                        j.multiplier,
                        j.spec.max_runtime,
                        j.spec.requests,
                        // ADR 0044 §1: resolved now, at placement, and
                        // recorded on the attempt below.
                        self.effective_preemptible(&j.spec),
                    )
                })
            else {
                continue;
            };
            // A bounded job pays for its whole declared runtime up front. A job
            // with no declared bound pays for one interval now and renews as it
            // runs (ADR 0046); it prices at the elevated rate everywhere
            // (charge, renewals, true-up, surcharge) via the folded multiplier
            // (ADR 0029), and its charge refunds in full — the declared-bound
            // retention never applies to the platform's own billing cadence.
            let (runtime_s, multiplier, refund_fraction_milli, interval) = match max_runtime {
                Some(bound) => (
                    quota::runtime_seconds_ceil(bound),
                    multiplier,
                    self.policy.refund_fraction_milli,
                    None,
                ),
                None => {
                    let seconds = self.policy.unbounded_charge_interval_s;
                    (
                        seconds,
                        multiplier.saturating_mul(self.policy.unbounded_runtime_multiplier),
                        quota::FULL_REFUND_MILLI,
                        Some(seconds),
                    )
                }
            };
            // ADR 0044 §1: the preemptibility discount folds in at the same
            // point and in the same arithmetic as the unbounded-runtime
            // multiplier above, `m' = ⌊m' × pm / 2³²⌋`, multiplying with it
            // when both apply. The folded value is what the attempt record
            // keeps, so a later policy edit never reprices this attempt.
            let multiplier = if preemptible {
                multiplier.saturating_mul(self.policy.preemptible_multiplier)
            } else {
                multiplier
            };
            let seq = self.next_allocation_seq;
            self.next_allocation_seq += 1;
            // Whether the allocation starts Funded or Accruing is decided
            // here from actual free capacity. Anything still free after the
            // standing pledge passes is capacity the accrual queue does not
            // want, so pledging it to a new allocation cannot starve the
            // queue.
            let free = self.free_capacity(&spec.node, Some(&used));
            let funded = free.component_min(&spec.requested);
            let fully = funded == spec.requested;
            let alloc_state = if fully {
                AllocationState::Funded
            } else {
                AllocationState::Accruing
            };
            self.allocations.insert(
                spec.id,
                AllocationRecord {
                    allocation: Allocation {
                        id: spec.id,
                        job: p.job,
                        attempt: p.attempt,
                        node: spec.node,
                        requested: spec.requested,
                        funded,
                        state: alloc_state,
                    },
                    seq,
                },
            );
            if !fully {
                self.accrual_queue.insert((spec.node, seq), spec.id);
            }
            // The seat's funded hold now loads the node for the rest of the
            // batch's free-capacity reads.
            Self::memo_add(&mut used, spec.node, &funded);
            // Accruing is skipped entirely when capacity is immediately
            // available (the common case).
            let attempt_state = if fully {
                AttemptState::Ready
            } else {
                AttemptState::Accruing
            };
            let rate = quota::resource_rate(&requests, &self.policy.cost_weights);
            let charge = quota::cost_from_rate(rate, runtime_s, multiplier);
            // The placement's interval is the first tranche, with nothing
            // charged before it.
            let interval = interval.map(|seconds| ChargeInterval {
                seconds,
                paid: 1,
                last_tranche: charge,
                prior_charged_at: c.proposed_at,
            });
            self.attempts.insert(
                p.attempt,
                AttemptRecord {
                    attempt: Attempt {
                        id: p.attempt,
                        job: p.job,
                        allocation: spec.id,
                        node: spec.node,
                        state: attempt_state.clone(),
                    },
                    group: p.group,
                    charge: ChargeRecord {
                        amount: charge,
                        charged_at: c.proposed_at,
                        refund_fraction_milli,
                        interval,
                    },
                    rate_ucu_per_second: rate,
                    multiplier,
                    started_at: None,
                    ended_at: None,
                    settlement: None,
                    preemption: None,
                    effective_preemptible: preemptible,
                    drain_cutoff,
                },
            );
            events.push(Event::AttemptStateChanged {
                attempt: p.attempt,
                job: p.job,
                node: spec.node,
                state: attempt_state,
            });
            if fully {
                events.push(Event::AllocationFunded {
                    allocation: spec.id,
                    job: p.job,
                    node: spec.node,
                });
            }
            if let Some(j) = self.jobs.get_mut(&p.job) {
                j.attempts.push(p.attempt);
            }
            // The link is the state (ADR 0030): moving to Attempting stamps the
            // attempt id, replacing the old separate `current_attempt` write.
            self.job_transition(p.job, JobState::Attempting(p.attempt), &mut events);
            // Quota charge at placement (ADR 0019); true-up settles against
            // this at terminal resolution using the recorded rate and
            // multiplier.
            self.charge_ancestors(entity, charge, c.proposed_at);
            // The eviction group this placement enables (ADR 0044 §4): each
            // victim's termination record, unacknowledged until its agent
            // reports the notice mark. The beneficiary was just committed
            // accruing on the same node, so the released capacity funds it
            // through the ordinary pledge-in-commit-order path.
            for (victim, reason) in group {
                let Some((attempt, job)) = self
                    .allocations
                    .get(&victim)
                    .map(|a| (a.allocation.attempt, a.allocation.job))
                else {
                    continue;
                };
                let notice = self
                    .jobs
                    .get(&job)
                    .map(|j| self.declared_notice(&j.spec))
                    .unwrap_or(self.policy.preemption_notice_floor);
                if let Some(record) = self.attempts.get_mut(&attempt) {
                    record.preemption = Some(Preemption {
                        reason,
                        requested_at: c.proposed_at,
                        acknowledged: None,
                    });
                }
                events.push(Event::PreemptRequested {
                    attempt,
                    allocation: victim,
                    job,
                    node: spec.node,
                    reason,
                    notice,
                });
            }
        }
        Ok(Applied {
            events,
            jobs: Vec::new(),
        })
    }

    /// Validate one placement; on success, the drain cutoff its attempt
    /// records (`Some` exactly for drain backfill, ADR 0044 §5).
    fn validate_placement(
        &self,
        p: &Placement,
        revoked: &BTreeSet<AllocationId>,
        seen_jobs: &BTreeSet<JobId>,
        seen_attempts: &BTreeSet<AttemptId>,
        seen_allocs: &BTreeSet<AllocationId>,
        backfill: &mut BackfillCheck<'_>,
    ) -> Result<Option<Timestamp>, RejectionReason> {
        let Some(job) = self.jobs.get(&p.job) else {
            return Err(RejectionReason::UnknownJob(p.job));
        };
        // Queued, or Attempting with its current accrual revoked in this same
        // batch — the revoke-and-reseat re-plan of ADR 0014. The revocation
        // resolves the job to Queued before placements apply, so it passes
        // through Queued within this apply; there is no Attempting → Attempting
        // edge (ADR 0030).
        let reseat = job
            .state
            .attempt()
            .and_then(|id| self.attempts.get(&id))
            .map(|a| revoked.contains(&a.attempt.allocation))
            .unwrap_or(false);
        if (job.state != JobState::Queued && !reseat) || seen_jobs.contains(&p.job) {
            return Err(RejectionReason::JobNotQueued(p.job));
        }
        // v1 shape gate: exactly one allocation, singleton groups keyed by
        // the job id. The plural field is the gang-scheduling seam; until
        // that ADR, other shapes are committed-but-rejected.
        if p.group.0 != p.job.0 || p.allocations.len() != 1 {
            return Err(RejectionReason::UnsupportedPlacementShape);
        }
        let spec = &p.allocations[0];
        if self.attempts.contains_key(&p.attempt) || seen_attempts.contains(&p.attempt) {
            return Err(RejectionReason::DuplicateAttempt(p.attempt));
        }
        if self.allocations.contains_key(&spec.id) || seen_allocs.contains(&spec.id) {
            return Err(RejectionReason::DuplicateAllocation(spec.id));
        }
        let Some(node) = self.nodes.get(&spec.node) else {
            return Err(RejectionReason::UnknownNode(spec.node));
        };
        // The admission gate (ADR 0044 §5): an announced node admits nothing,
        // an open node anything, and a drained one only bounded backfill
        // that completes by its horizon — the same `admits` the scheduler
        // asks, with this batch's `proposed_at` as the scheduler's `now`.
        let admission = node.admits(&job.spec, backfill.now, &self.policy, || {
            backfill
                .horizons
                .get(&spec.node)
                .copied()
                .unwrap_or(NodeHorizon::Unbounded)
        });
        let cutoff = match admission {
            Admission::Open => None,
            Admission::Backfill { cutoff } => Some(cutoff),
            Admission::Refused => return Err(RejectionReason::NodeDraining(spec.node)),
        };
        // ADR 0044 §4: a spot-only node takes only effectively preemptible
        // work, resolved exactly as the effects phase will record it.
        if node.node.preemptible_only && !self.effective_preemptible(&job.spec) {
            return Err(RejectionReason::NodeRequiresPreemptible(spec.node));
        }
        if !spec.requested.fits_within(&node.node.capacity) {
            return Err(RejectionReason::RequestExceedsNodeCapacity(spec.id));
        }
        if !self.quota_entities.contains_key(&job.spec.quota_entity) {
            return Err(RejectionReason::UnknownQuotaEntity(job.spec.quota_entity));
        }
        if cutoff.is_some() {
            // Backfill is fully funded at once — it never opens an accrual on
            // a draining node. Checked conservatively: the node's free
            // capacity before any of the batch's revocations, less the
            // batch's earlier seats there. Revoking an accrual never shrinks
            // free capacity (and a node with a bounded horizon holds no
            // accrual anyway), so the effects phase funds this seat in full.
            let seated = backfill
                .seated
                .get(&spec.node)
                .copied()
                .unwrap_or(Resources::ZERO);
            let free = self
                .free_capacity(&spec.node, Some(backfill.used))
                .saturating_sub(&seated);
            if !spec.requested.fits_within(&free) {
                return Err(RejectionReason::NodeDraining(spec.node));
            }
            backfill
                .seated
                .insert(spec.node, seated.saturating_add(&spec.requested));
        }
        Ok(cutoff)
    }

    /// Simulate the batch and check both accrual guards (ADR 0027): the
    /// cluster-wide cap on distinct jobs holding accruing allocations, and the
    /// per-node invariant that a node never ends a batch accruing for more
    /// than one job.
    ///
    /// Mirrors the pledge arithmetic of the effects phase. The cluster cap may
    /// not be grown past K by a batch; a cluster already over the limit (after
    /// a policy change) may keep operating and swap accruals, it just cannot
    /// add more. The per-node rule has no such grandfathering — it is a plain
    /// assertion about the post-batch state, so a same-batch swap (revoke the
    /// sitting accrual, open another on that node) passes and nothing else
    /// does. Only nodes the batch touches are examined: a node with neither a
    /// revocation nor a placement ends the batch exactly as it started.
    fn check_accrual_limit(
        &self,
        c: &CommitPlacements,
        revoked: &BTreeSet<AllocationId>,
        used: &BTreeMap<NodeId, Resources>,
    ) -> Option<RejectionReason> {
        let mut accruing_jobs: BTreeSet<JobId> = BTreeSet::new();
        for id in self.accrual_queue.values() {
            if revoked.contains(id) {
                continue;
            }
            if let Some(a) = self.allocations.get(id) {
                accruing_jobs.insert(a.allocation.job);
            }
        }
        let before = accruing_jobs.len();

        let mut touched: BTreeSet<NodeId> = BTreeSet::new();
        for id in revoked {
            if let Some(a) = self.allocations.get(id) {
                touched.insert(a.allocation.node);
            }
        }
        for p in &c.placements {
            for spec in &p.allocations {
                touched.insert(spec.node);
            }
        }
        let mut sim_free: BTreeMap<NodeId, Resources> = BTreeMap::new();
        // Jobs still accruing on each touched node once the batch has landed.
        let mut per_node: BTreeMap<NodeId, BTreeSet<JobId>> = BTreeMap::new();
        for node in &touched {
            let mut free = self.free_capacity(node, Some(used));
            for id in revoked {
                if let Some(a) = self.allocations.get(id) {
                    if a.allocation.node == *node {
                        free = free.saturating_add(&a.allocation.funded);
                    }
                }
            }
            let node_jobs = per_node.entry(*node).or_default();
            // Freed capacity flows to the surviving queue in commit order
            // before any new placement sees it. The walk runs to the end of the
            // node's queue rather than stopping once `free` is exhausted: the
            // survivors past that point are exactly the ones still accruing,
            // and the per-node set needs them. The queue is one deep under the
            // invariant below, so there is nothing to save by stopping early.
            for ((_, _), alloc_id) in self.accrual_queue.range((*node, 0)..=(*node, u64::MAX)) {
                if revoked.contains(alloc_id) {
                    continue;
                }
                let Some(rec) = self.allocations.get(alloc_id) else {
                    continue;
                };
                let need = rec
                    .allocation
                    .requested
                    .saturating_sub(&rec.allocation.funded);
                let pledge = free.component_min(&need);
                free = free.saturating_sub(&pledge);
                if pledge == need {
                    accruing_jobs.remove(&rec.allocation.job);
                } else {
                    node_jobs.insert(rec.allocation.job);
                }
            }
            sim_free.insert(*node, free);
        }
        for p in &c.placements {
            // Item validation already pinned the v1 single-allocation shape.
            let Some(spec) = p.allocations.first() else {
                continue;
            };
            let Some(free) = sim_free.get_mut(&spec.node) else {
                continue;
            };
            let pledge = free.component_min(&spec.requested);
            *free = free.saturating_sub(&pledge);
            if pledge != spec.requested {
                accruing_jobs.insert(p.job);
                per_node.entry(spec.node).or_default().insert(p.job);
            }
        }
        let after = accruing_jobs.len();
        let limit = self.policy.accrual_limit;
        // The cluster-wide cap is the coarser gate, so it answers first.
        if after > limit as usize && after > before {
            return Some(RejectionReason::AccrualLimitExceeded { limit });
        }
        for (node, jobs) in &per_node {
            if jobs.len() > 1 {
                return Some(RejectionReason::PerNodeAccrualExceeded { node: *node });
            }
        }
        None
    }

    fn dispatch_attempt(&mut self, c: &DispatchAttempt) -> ApplyResult {
        match self.attempts.get(&c.attempt) {
            None => return Err(RejectionReason::UnknownAttempt(c.attempt)),
            Some(a) if a.attempt.state != AttemptState::Ready => {
                return Err(RejectionReason::StaleAttemptState(c.attempt));
            }
            Some(_) => {}
        }
        let mut events = Vec::new();
        self.attempt_transition(c.attempt, AttemptState::Dispatching, &mut events);
        Ok(Applied {
            events,
            jobs: Vec::new(),
        })
    }

    // ---- Agent ingestion ----

    fn record_attempt_started(&mut self, c: &RecordAttemptStarted) -> ApplyResult {
        match self.attempts.get(&c.attempt) {
            None => return Err(RejectionReason::UnknownAttempt(c.attempt)),
            Some(a) if a.attempt.state != AttemptState::Dispatching => {
                return Err(RejectionReason::StaleAttemptState(c.attempt));
            }
            Some(_) => {}
        }
        let mut events = Vec::new();
        self.mark_attempt_running(c.attempt, c.observed_at, &mut events);
        Ok(Applied {
            events,
            jobs: Vec::new(),
        })
    }

    fn record_attempt_exited(&mut self, c: &RecordAttemptExited) -> ApplyResult {
        match self.attempts.get(&c.attempt) {
            None => return Err(RejectionReason::UnknownAttempt(c.attempt)),
            Some(a) if a.attempt.state != AttemptState::Running => {
                return Err(RejectionReason::StaleAttemptState(c.attempt));
            }
            Some(_) => {}
        }
        let mut events = Vec::new();
        // Only the attempt moves: the job stays Attempting(id) while its
        // attempt is Finalizing (ADR 0030 — no job-level Finalizing). It
        // resolves atomically once the attempt reaches Terminal.
        self.attempt_transition(c.attempt, AttemptState::Finalizing, &mut events);
        Ok(Applied {
            events,
            jobs: Vec::new(),
        })
    }

    fn record_attempt_outcome(&mut self, c: &RecordAttemptOutcome) -> ApplyResult {
        match self.attempts.get(&c.attempt) {
            None => return Err(RejectionReason::UnknownAttempt(c.attempt)),
            Some(a) if a.attempt.state.is_terminal() => {
                return Err(RejectionReason::StaleAttemptState(c.attempt));
            }
            // Revoked comes from CommitPlacements, and from an agent only as
            // a launch refused at the door: drain backfill that reached its
            // launch point past its bound (ADR 0044 §5), which never started.
            // It then resolves like any revocation — a free requeue.
            Some(a)
                if c.outcome == AttemptOutcome::Revoked
                    && !(a.drain_cutoff.is_some() && a.started_at.is_none()) =>
            {
                return Err(RejectionReason::InvalidCommand(
                    "outcome Revoked is only produced by CommitPlacements or a refused \
                     drain-backfill launch"
                        .into(),
                ));
            }
            Some(_) => {}
        }
        let mut events = Vec::new();
        self.terminate_attempt(
            c.attempt,
            c.outcome.clone(),
            c.actual_runtime,
            c.observed_at,
            true,
            &mut events,
            None,
        );
        Ok(Applied {
            events,
            jobs: Vec::new(),
        })
    }

    fn record_attempt_notified(&mut self, c: &RecordAttemptNotified) -> ApplyResult {
        // The record exists only for a Running attempt (ADR 0044 §3): a mark
        // for an attempt that has already exited, or one that has not been
        // observed running, is a stale report like any other.
        let rec = match self.attempts.get(&c.attempt) {
            None => return Err(RejectionReason::UnknownAttempt(c.attempt)),
            Some(a) if a.attempt.state != AttemptState::Running => {
                return Err(RejectionReason::StaleAttemptState(c.attempt));
            }
            Some(a) => a,
        };
        let deadline = c
            .observed_at
            .saturating_add(c.remaining.max(Duration::ZERO));
        let shortfall = c.shortfall.max(Duration::ZERO);
        let acknowledged = Acknowledged {
            notified_at: c.observed_at,
            deadline,
            notice_shortfall: shortfall,
        };
        let next = match rec.preemption {
            // The first the coordinator hears of it (a drain or an
            // interruption): create the record and acknowledge it together.
            None => Preemption {
                reason: c.reason,
                requested_at: c.observed_at,
                acknowledged: Some(acknowledged),
            },
            // A scheduler preemption the agent has now delivered: the
            // request's own reason stands.
            Some(Preemption {
                reason,
                requested_at,
                acknowledged: None,
            }) => Preemption {
                reason,
                requested_at,
                acknowledged: Some(acknowledged),
            },
            // Already acknowledged: the deadline only ever moves earlier, so
            // a published release bound stays valid; `notified_at` and the
            // reason never move.
            Some(
                p @ Preemption {
                    acknowledged: Some(prior),
                    ..
                },
            ) => {
                if deadline >= prior.deadline {
                    return Ok(Applied::default());
                }
                Preemption {
                    acknowledged: Some(Acknowledged {
                        notified_at: prior.notified_at,
                        deadline,
                        notice_shortfall: shortfall,
                    }),
                    ..p
                }
            }
        };
        let (job, node) = (rec.attempt.job, rec.attempt.node);
        if let Some(a) = self.attempts.get_mut(&c.attempt) {
            a.preemption = Some(next);
        }
        Ok(Applied {
            jobs: Vec::new(),
            events: vec![Event::AttemptNotified {
                attempt: c.attempt,
                job,
                node,
            }],
        })
    }

    fn reconcile_node(&mut self, c: &ReconcileNode) -> ApplyResult {
        let epoch = match self.nodes.get(&c.node) {
            None => return Err(RejectionReason::UnknownNode(c.node)),
            Some(n) => n.epoch,
        };
        if epoch != c.node_epoch {
            return Err(RejectionReason::StaleNodeEpoch {
                node: c.node,
                current: epoch,
                got: c.node_epoch,
            });
        }
        let mut items: Vec<Rejection> = Vec::new();
        let mut idx: u32 = 0;
        for id in &c.adopted {
            match self.attempts.get(id) {
                None => items.push(Rejection {
                    item_index: idx,
                    reason: RejectionReason::UnknownAttempt(*id),
                }),
                Some(a) if a.attempt.node != c.node => items.push(Rejection {
                    item_index: idx,
                    reason: RejectionReason::AttemptNotOnNode {
                        attempt: *id,
                        node: c.node,
                    },
                }),
                Some(_) => {}
            }
            idx += 1;
        }
        for l in &c.lost {
            match self.attempts.get(&l.attempt) {
                None => items.push(Rejection {
                    item_index: idx,
                    reason: RejectionReason::UnknownAttempt(l.attempt),
                }),
                Some(a) if a.attempt.node != c.node => items.push(Rejection {
                    item_index: idx,
                    reason: RejectionReason::AttemptNotOnNode {
                        attempt: l.attempt,
                        node: c.node,
                    },
                }),
                Some(_) if l.outcome == AttemptOutcome::Revoked => {
                    items.push(Rejection {
                        item_index: idx,
                        reason: RejectionReason::InvalidCommand(
                            "outcome Revoked is only produced by CommitPlacements".into(),
                        ),
                    });
                }
                Some(_) => {}
            }
            idx += 1;
        }
        if !items.is_empty() {
            return Err(RejectionReason::InvalidBatch(items));
        }
        let mut events = Vec::new();
        for id in &c.adopted {
            // Adopt = intended and observed running. A missed started report
            // is folded in here; already-running or already-terminal entries
            // are stale info and benign no-ops.
            let dispatching = self
                .attempts
                .get(id)
                .map(|a| a.attempt.state == AttemptState::Dispatching)
                .unwrap_or(false);
            if dispatching {
                self.mark_attempt_running(*id, c.observed_at, &mut events);
            }
        }
        for l in &c.lost {
            let live = self
                .attempts
                .get(&l.attempt)
                .map(|a| !a.attempt.state.is_terminal())
                .unwrap_or(false);
            if live {
                self.terminate_attempt(
                    l.attempt,
                    l.outcome.clone(),
                    l.actual_runtime,
                    c.observed_at,
                    true,
                    &mut events,
                    None,
                );
            }
        }
        Ok(Applied {
            events,
            jobs: Vec::new(),
        })
    }

    // ---- Node lifecycle ----

    fn register_node(&mut self, c: &RegisterNode) -> ApplyResult {
        let mut events = Vec::new();
        match self.nodes.get_mut(&c.node) {
            Some(rec) => {
                // Re-registration: the epoch bump fences every command issued
                // under earlier epochs (ADR 0009). The operator's drain survives —
                // desired state owned by the admin, not the agent's restart.
                rec.epoch += 1;
                // The agent's own announcement is rewritten from this report
                // (ADR 0041): an agent that registers again has, by
                // definition, not gone away, so a report without the flag
                // voids the earlier "I am leaving".
                rec.draining = c.draining;
                rec.interruption_deadline = c.interruption_deadline;
                rec.node.capacity = c.capacity;
                rec.node.labels = c.labels.clone();
                // Overwrite the advertised address like capacity/labels: an
                // agent restarting with a new NodeService address heals on
                // reconnect (ADR 0034).
                rec.node.service_addr = c.service_addr.clone();
                // Host facts and the detection reading are agent-reported
                // description, overwritten wholesale for the same reason: a
                // rebuilt or upgraded machine re-registers with new facts, and
                // a half-updated record would be worse than either.
                rec.node.host_facts = c.host_facts.clone();
                rec.node.detected_capacity = c.detected_capacity;
                rec.node.preemptible_only = c.preemptible_only;
                events.push(Event::NodeEpochBumped {
                    node: c.node,
                    epoch: rec.epoch,
                });
            }
            None => {
                self.nodes.insert(
                    c.node,
                    NodeRecord {
                        node: Node {
                            id: c.node,
                            capacity: c.capacity,
                            labels: c.labels.clone(),
                            drain: None,
                            service_addr: c.service_addr.clone(),
                            host_facts: c.host_facts.clone(),
                            detected_capacity: c.detected_capacity,
                            preemptible_only: c.preemptible_only,
                        },
                        epoch: 1,
                        draining: c.draining,
                        interruption_deadline: c.interruption_deadline,
                    },
                );
                events.push(Event::NodeEpochBumped {
                    node: c.node,
                    epoch: 1,
                });
            }
        }
        // Capacity may have grown; fund waiting accruals.
        self.pledge_node(c.node, &mut events, None);
        Ok(Applied {
            events,
            jobs: Vec::new(),
        })
    }

    fn declare_node_lost(&mut self, c: &DeclareNodeLost) -> ApplyResult {
        let mut events = Vec::new();
        match self.nodes.get_mut(&c.node) {
            None => return Err(RejectionReason::UnknownNode(c.node)),
            Some(rec) => {
                rec.epoch += 1;
                // A lost node is drained (ADR 0044 §5): nothing is admitted
                // until an operator undrains it. An existing drain keeps its
                // original stamp.
                if rec.node.drain.is_none() {
                    rec.node.drain = Some(Drain {
                        requested_at: c.declared_at,
                        deadline: None,
                    });
                }
                events.push(Event::NodeEpochBumped {
                    node: c.node,
                    epoch: rec.epoch,
                });
            }
        }
        // Every live attempt on the node ends NodeLost, in commit order. No
        // pledge pass runs on a lost node.
        let mut victims: Vec<(u64, AttemptId)> = self
            .allocations
            .values()
            .filter(|r| {
                r.allocation.node == c.node && r.allocation.state != AllocationState::Released
            })
            .map(|r| (r.seq, r.allocation.attempt))
            .collect();
        victims.sort_unstable_by_key(|(seq, _)| *seq);
        for (_, attempt) in victims {
            let runtime = self
                .attempts
                .get(&attempt)
                .and_then(|a| a.started_at)
                .map(|s| (c.declared_at - s).max(Duration::ZERO))
                .unwrap_or(Duration::ZERO);
            self.terminate_attempt(
                attempt,
                AttemptOutcome::NodeLost,
                runtime,
                c.declared_at,
                false,
                &mut events,
                None,
            );
        }
        Ok(Applied {
            events,
            jobs: Vec::new(),
        })
    }

    fn set_node_drain(&mut self, c: &SetNodeDrain) -> ApplyResult {
        // Existence first, then authority — the catalog's validation order,
        // so an actor-less command's rejections are exactly what they were.
        if !self.nodes.contains_key(&c.node) {
            return Err(RejectionReason::UnknownNode(c.node));
        }
        // Drain is a cluster verb (ADR 0023): an unscoped operator binding.
        self.authorize(c.actor.as_ref(), Verb::Drain)?;
        let Some(rec) = self.nodes.get_mut(&c.node) else {
            return Err(RejectionReason::UnknownNode(c.node));
        };
        // ADR 0044 §5. A regular drain gates admission only: running work
        // continues and existing accruals keep funding. The command's
        // `requested_at` is the coordinator's receipt stamp — "now" for the
        // rules below — while the stored drain keeps its original stamp on
        // any re-drain. Undrain clears the record, always.
        let Some(drain) = c.drain else {
            rec.node.drain = None;
            return Ok(Applied::default());
        };
        let now = drain.requested_at;
        let Some(deadline) = drain.deadline else {
            // A plain drain creates a regular drain, and on an existing record
            // — regular or deadline — is a no-op: a repeated `drain` never
            // removes a deadline (undrain, then drain again, does).
            if rec.node.drain.is_none() {
                rec.node.drain = Some(drain);
            }
            return Ok(Applied::default());
        };
        let current = rec.node.drain;
        let previous = current.and_then(|d| d.deadline);
        // The deadline already on record is a no-op, checked first so a
        // retried request (a forward whose answer was lost) stays idempotent
        // even once the lead below has run out.
        if previous == Some(deadline) {
            return Ok(Applied::default());
        }
        // The deadline never moves later than the notice it promises: the
        // lead from receipt must cover the longest notice, the stop grace and
        // the cleanup margin.
        let min_lead = self.policy.deadline_drain_min_lead();
        if deadline.duration_since(now) < min_lead {
            return Err(RejectionReason::DrainDeadlineTooSoon {
                node: c.node,
                min_lead,
            });
        }
        if let Some(previous) = previous {
            // A replacement — earlier or later — only while the deadline on
            // record has not reached its notice time. A courtesy: one can
            // still reach the agent after its notices went out, and the agent
            // keeps every issued notice's stop regardless.
            let notice_at = self.policy.deadline_drain_times(previous).t_notice;
            if now >= notice_at {
                return Err(RejectionReason::DrainNoticeStarted {
                    node: c.node,
                    notice_at,
                });
            }
        }
        let Some(rec) = self.nodes.get_mut(&c.node) else {
            return Err(RejectionReason::UnknownNode(c.node));
        };
        rec.node.drain = Some(Drain {
            requested_at: current.map_or(now, |d| d.requested_at),
            deadline: Some(deadline),
        });
        Ok(Applied::default())
    }

    fn set_node_draining(&mut self, c: &SetNodeDraining) -> ApplyResult {
        // Machine-proposed (ADR 0041): the leader's ingestion normalized an
        // agent report, so there is no actor and nothing to authorize.
        let Some(rec) = self.nodes.get_mut(&c.node) else {
            return Err(RejectionReason::UnknownNode(c.node));
        };
        // The announcement gates placements and nothing else: running work
        // continues and existing accruals keep funding, exactly as under an
        // operator's drain. The drain record itself is untouched — the two
        // flags have different owners.
        rec.draining = c.draining;
        // Display-only (ADR 0044 §5): the agent's reading of the provider's
        // deadline, carried by the same announcement.
        rec.interruption_deadline = c.interruption_deadline;
        Ok(Applied::default())
    }

    // ---- Housekeeping ----

    fn evict_terminal_jobs(&mut self, c: &EvictTerminalJobs) -> ApplyResult {
        // Missing ids are skipped: duplicate eviction proposals across leader
        // changes must be idempotent. A live listed job is a proposer bug.
        let mut items: Vec<Rejection> = Vec::new();
        for (i, job) in c.jobs.iter().enumerate() {
            if let Some(r) = self.jobs.get(job) {
                if !r.state.is_terminal() {
                    items.push(Rejection {
                        item_index: i as u32,
                        reason: RejectionReason::JobNotTerminal(*job),
                    });
                }
            }
        }
        if !items.is_empty() {
            return Err(RejectionReason::InvalidBatch(items));
        }
        let mut events = Vec::new();
        for job in &c.jobs {
            let Some(rec) = self.jobs.remove(job) else {
                continue;
            };
            for attempt in &rec.attempts {
                if let Some(a) = self.attempts.remove(attempt) {
                    if let Some(al) = self.allocations.remove(&a.attempt.allocation) {
                        self.accrual_queue.remove(&(al.allocation.node, al.seq));
                    }
                }
            }
            // The job is gone from state as of this instant, so a subscription
            // that matched it can only be told so from keys captured here
            // (ADR 0043 before-keys). The chain walk reads the entity tree,
            // which the removals above never touch. Moved out of the removed
            // record — this record is dropped on the next line either way.
            let entity_chain = self.entity_chain(rec.spec.quota_entity);
            events.push(Event::JobEvicted {
                job: *job,
                scope: crate::JobScope {
                    entity_chain,
                    submitted_by: rec.spec.submitted_by,
                    metadata: rec.spec.metadata,
                },
            });
        }
        Ok(Applied {
            events,
            jobs: Vec::new(),
        })
    }

    fn evict_nodes(&mut self, c: &EvictNodes) -> ApplyResult {
        // Missing ids are skipped, like `EvictTerminalJobs`: a duplicate
        // proposal across a leader change must be idempotent. A listed node
        // that could still be given work, or that still holds one live
        // allocation, is a proposer bug and rejects the whole command.
        let mut items: Vec<Rejection> = Vec::new();
        for (i, node) in c.nodes.iter().enumerate() {
            let Some(rec) = self.nodes.get(node) else {
                continue;
            };
            // Retention GC's precondition (ADR 0044 §5): draining, by the
            // record or by the announcement.
            let reason = if !rec.is_draining() {
                Some(RejectionReason::NodeNotDraining(*node))
            } else if self.allocations.values().any(|a| {
                a.allocation.node == *node && a.allocation.state != AllocationState::Released
            }) {
                Some(RejectionReason::NodeNotEmpty(*node))
            } else {
                None
            };
            if let Some(reason) = reason {
                items.push(Rejection {
                    item_index: i as u32,
                    reason,
                });
            }
        }
        if !items.is_empty() {
            return Err(RejectionReason::InvalidBatch(items));
        }
        // Removal is a cluster verb (ADR 0023), the same one drain takes.
        // Validation first, so the retention GC's actor-less proposals see
        // exactly the rejections they saw before authorization existed.
        self.authorize(c.actor.as_ref(), Verb::Drain)?;
        for node in &c.nodes {
            if self.nodes.remove(node).is_none() {
                continue;
            }
            // An evictable node has no live allocation, so it can have no
            // accrual queue either — the queue only ever holds `Accruing`
            // entries. Clear the range anyway, for the same reason
            // `evict_terminal_jobs` unwinds its allocations explicitly: a
            // dangling key would outlive the record it describes.
            let stale: Vec<(NodeId, u64)> = self
                .accrual_queue
                .range((*node, 0)..=(*node, u64::MAX))
                .map(|(k, _)| *k)
                .collect();
            for key in stale {
                self.accrual_queue.remove(&key);
            }
        }
        // No events: nothing downstream watches a node record disappear, and
        // an empty node has no work whose fate an event would describe.
        Ok(Applied::default())
    }

    /// Charge running unbounded attempts for their next interval(s)
    /// (ADR 0046).
    ///
    /// Validation only rejects a proposer bug — an item naming an attempt
    /// that is not interval-charged. Every other mismatch between what the
    /// proposer saw and what this log position shows is an expected race (the
    /// attempt ended between propose and apply, or a duplicate proposal
    /// crossed a leader change) and the item is skipped, which is what makes
    /// the command idempotent: the `paid` count is a compare-and-set token,
    /// and a renewal that applied moves it on.
    fn renew_interval_charges(&mut self, c: &RenewIntervalCharges) -> ApplyResult {
        let mut items: Vec<Rejection> = Vec::new();
        for (i, r) in c.renewals.iter().enumerate() {
            if let Some(a) = self.attempts.get(&r.attempt) {
                if a.charge.interval.is_none() {
                    items.push(Rejection {
                        item_index: i as u32,
                        reason: RejectionReason::AttemptNotIntervalCharged(r.attempt),
                    });
                }
            }
        }
        if !items.is_empty() {
            return Err(RejectionReason::InvalidBatch(items));
        }
        for r in &c.renewals {
            let Some(a) = self.attempts.get(&r.attempt) else {
                continue;
            };
            // Only a running attempt is consuming runtime. Before `Running`
            // nothing has been used yet; `Finalizing` has already exited, and
            // anything it ran past its paid intervals is the true-up's
            // surcharge to settle.
            if a.attempt.state != AttemptState::Running {
                continue;
            }
            let (Some(started_at), Some(interval)) = (a.started_at, a.charge.interval) else {
                continue;
            };
            if interval.paid != r.paid {
                continue;
            }
            // Catch-up after a leader outage pays every missed interval and
            // the current one in a single step; a proposer clock behind this
            // attempt's own history (skew across a leader change) is simply
            // not due yet.
            let target = quota::intervals_due(c.proposed_at - started_at, interval.seconds);
            if target <= interval.paid {
                continue;
            }
            let charge = quota::cost_from_rate(
                a.rate_ucu_per_second,
                u64::from(target - interval.paid).saturating_mul(interval.seconds),
                a.multiplier,
            );
            let job = a.attempt.job;
            if let Some(a) = self.attempts.get_mut(&r.attempt) {
                // The tranche just charged becomes the most recent one; the
                // previous charge's timestamp is kept so a true-up whose
                // unused charge reaches back into it decays that part from
                // when it was really charged.
                a.charge.amount = a.charge.amount.saturating_add(charge);
                a.charge.interval = Some(ChargeInterval {
                    seconds: interval.seconds,
                    paid: target,
                    last_tranche: charge,
                    prior_charged_at: a.charge.charged_at,
                });
                a.charge.charged_at = c.proposed_at;
            }
            if let Some(entity) = self.jobs.get(&job).map(|j| j.spec.quota_entity) {
                self.charge_ancestors(entity, charge, c.proposed_at);
            }
        }
        // No events: a renewal changes what an attempt has paid, not any
        // lifecycle state a subscriber watches.
        Ok(Applied::default())
    }

    // ---- Admin / policy ----

    fn configure_quota_entity(&mut self, c: &ConfigureQuotaEntity) -> ApplyResult {
        // A property of the command alone, on create and update alike: an
        // update to zero is exactly how a team with usage would reach an
        // infinite penalty (ADR 0047).
        if c.quota < quota::MIN_QUOTA {
            return Err(RejectionReason::ZeroQuota(c.entity));
        }
        let verb = Verb::ConfigureQuotaEntity {
            entity: &c.entity,
            parent: c.parent.as_ref(),
        };
        if let Some(existing) = self.quota_entities.get(&c.entity) {
            // An update. Name and parent are fixed at creation (ADR 0045), so
            // a path that names an entity names it for good; only the quota
            // changes. Checked after authorization, so a caller without
            // rights over the entity learns nothing about its stored fields.
            let (name, parent) = (existing.name.clone(), existing.parent);
            self.authorize(c.actor.as_ref(), verb)?;
            if name != c.name || parent != c.parent {
                return Err(RejectionReason::QuotaEntityImmutable(c.entity));
            }
            let e = self
                .quota_entities
                .get_mut(&c.entity)
                .expect("present above, and authorization mutates nothing");
            // Usage and `created_at` are preserved: reconfiguration is not an
            // amnesty, and the creation instant never moves.
            e.quota = c.quota;
            // ADR 0044 §1: absent leaves the switch as it is.
            if let Some(preemptible) = c.preemptible {
                e.preemptible = preemptible;
            }
            e.updated_at = c.updated_at;
            return Ok(Applied {
                jobs: Vec::new(),
                events: vec![Event::QuotaEntityConfigured { entity: c.entity }],
            });
        }
        // A create. The name is one path segment (ADR 0045), a pure shape
        // check.
        entity_ref::validate_segment(&c.name)
            .map_err(|e| RejectionReason::InvalidQuotaEntityName(e.to_string()))?;
        // The parent must already exist, so the parent graph is acyclic by
        // construction: nothing can be created under an entity that does not
        // exist yet, and nothing ever moves. The new entity's depth, counting
        // itself (a root is at depth 1), must be within the cap — every path
        // is at most `QUOTA_TREE_DEPTH_CAP` names. Only creation is
        // depth-checked; an existing subtree never changes shape.
        if let Some(parent) = c.parent {
            if !self.quota_entities.contains_key(&parent) {
                return Err(RejectionReason::UnknownQuotaEntity(parent));
            }
            if self.entity_chain(parent).len() as u32 >= QUOTA_TREE_DEPTH_CAP {
                return Err(RejectionReason::QuotaEntityTooDeep(c.entity));
            }
        }
        self.authorize(c.actor.as_ref(), verb)?;
        // Unique among its siblings: every replica must agree that a path
        // names at most one entity. After authorization, because the
        // rejection names the holder's id. The check is a scan of the
        // (bounded, ~1k) entity map — deliberately no index on the state
        // machine.
        if let Some((holder, _)) = self
            .quota_entities
            .iter()
            .find(|(_, e)| e.parent == c.parent && e.name == c.name)
        {
            return Err(RejectionReason::QuotaEntityNameTaken {
                name: c.name.clone(),
                holder: *holder,
            });
        }
        self.quota_entities.insert(
            c.entity,
            QuotaEntity {
                parent: c.parent,
                name: c.name.clone(),
                quota: c.quota,
                usage: UsageState::new(c.updated_at),
                created_at: c.updated_at,
                updated_at: c.updated_at,
                preemptible: c.preemptible.unwrap_or(true),
            },
        );
        Ok(Applied {
            jobs: Vec::new(),
            events: vec![Event::QuotaEntityConfigured { entity: c.entity }],
        })
    }

    fn update_policy(&mut self, c: &UpdatePolicy) -> ApplyResult {
        if let Err(e) = c.policy.decay.validate() {
            return Err(RejectionReason::InvalidPolicy(e.to_string()));
        }
        // ADR 0029: the unbounded-rate multiplier may only surcharge (≥ 1.0),
        // and the refund fraction is parts-per-thousand of the unused charge.
        if c.policy.unbounded_runtime_multiplier < quota::PriorityMultiplier::ONE {
            return Err(RejectionReason::InvalidPolicy(format!(
                "unbounded_runtime_multiplier {} is below 1.0 ({})",
                c.policy.unbounded_runtime_multiplier.0,
                quota::PriorityMultiplier::ONE.0
            )));
        }
        // ADR 0046: a zero-length interval could never be renewed past.
        if c.policy.unbounded_charge_interval_s == 0 {
            return Err(RejectionReason::InvalidPolicy(
                "unbounded_charge_interval_s must be positive".to_string(),
            ));
        }
        if c.policy.refund_fraction_milli > quota::FULL_REFUND_MILLI {
            return Err(RejectionReason::InvalidPolicy(format!(
                "refund_fraction_milli {} exceeds maximum {}",
                c.policy.refund_fraction_milli,
                quota::FULL_REFUND_MILLI
            )));
        }
        // ADR 0044 §1: the preemptibility multiplier may only discount
        // (≤ 1.0), and the notice bounds must be a non-empty range.
        if c.policy.preemptible_multiplier > quota::PriorityMultiplier::ONE {
            return Err(RejectionReason::InvalidPolicy(format!(
                "preemptible_multiplier {} is above 1.0 ({})",
                c.policy.preemptible_multiplier.0,
                quota::PriorityMultiplier::ONE.0
            )));
        }
        if c.policy.preemption_notice_floor.is_negative() {
            return Err(RejectionReason::InvalidPolicy(format!(
                "preemption_notice_floor {} µs is negative",
                c.policy.preemption_notice_floor.as_micros()
            )));
        }
        if c.policy.preemption_notice_floor > c.policy.preemption_notice_cap {
            return Err(RejectionReason::InvalidPolicy(format!(
                "preemption_notice_floor {} µs is above preemption_notice_cap {} µs",
                c.policy.preemption_notice_floor.as_micros(),
                c.policy.preemption_notice_cap.as_micros()
            )));
        }
        self.authorize(c.actor.as_ref(), Verb::UpdatePolicy)?;
        // In-flight charge records keep their recorded rate and multiplier;
        // decay re-times from each entity's next touch (ADR 0019).
        self.policy = c.policy.clone();
        Ok(Applied {
            jobs: Vec::new(),
            events: vec![Event::PolicyUpdated],
        })
    }

    /// Replace the replicated bindings wholesale, and optionally rename the
    /// groups claim in the same breath (ADR 0023).
    ///
    /// Read-only validation in the catalog's order — authority, then shape,
    /// then referential integrity, then the lockout guard — before a single
    /// byte of state moves.
    ///
    /// `groups_claim` rides this command instead of a follow-up
    /// `UpdatePolicy` precisely so that both land at one log position: the
    /// authorization decision above is made once, against the bindings in
    /// force *before* this command, with groups extracted under the claim
    /// name in force before it. Splitting the two lets a rename that also
    /// swaps the admin group lock out its own author halfway through.
    fn update_authorization(&mut self, c: &UpdateAuthorization) -> ApplyResult {
        self.authorize(c.actor.as_ref(), Verb::UpdateAuthorization)?;
        // Roles are a closed set by construction: the domain `Role` enum has
        // no other inhabitants, and an unknown wire value fails conversion
        // (a deterministic `InvalidCommand`) long before apply. So the only
        // shape check left is the non-empty subject.
        for (i, binding) in c.bindings.iter().enumerate() {
            if binding.subject.name().is_empty() {
                let kind = match binding.subject {
                    Subject::Group(_) => "group",
                    Subject::Principal(_) => "principal",
                };
                return Err(RejectionReason::InvalidAuthorization(format!(
                    "binding {i} names an empty {kind} subject"
                )));
            }
        }
        for binding in &c.bindings {
            if let Some(scope) = binding.scope {
                if !self.quota_entities.contains_key(&scope) {
                    return Err(RejectionReason::UnknownQuotaEntity(scope));
                }
            }
        }
        // A blank claim name matches no JWT claim, so every group-based
        // binding would silently stop resolving. `UpdatePolicy` has no such
        // check because it carries the whole document; this path exists to
        // *change* the one field, so the change must be meaningful.
        if let Some(claim) = &c.groups_claim {
            if claim.trim().is_empty() {
                return Err(RejectionReason::InvalidAuthorization(
                    "groups_claim is empty or whitespace-only".to_string(),
                ));
            }
        }
        // Operator certificates make lockout recoverable rather than fatal,
        // but they are outside this list by design and so do NOT count here:
        // an empty admin list is almost always an accident, and this is the
        // one-line check that keeps the accident loud.
        let retains_admin = c
            .bindings
            .iter()
            .any(|b| b.role == Role::Admin && b.scope.is_none());
        if !retains_admin {
            return Err(RejectionReason::AuthorizationLockout);
        }
        // Both mutations, past every check, at this one log position.
        self.bindings = c.bindings.clone();
        if let Some(claim) = &c.groups_claim {
            self.policy.groups_claim = claim.clone();
        }
        Ok(Applied {
            jobs: Vec::new(),
            events: vec![Event::AuthorizationUpdated],
        })
    }

    fn bump_cluster_version(&mut self, c: &BumpClusterVersion) -> ApplyResult {
        if c.to <= self.cluster_version {
            return Err(RejectionReason::ClusterVersionNotMonotonic {
                current: self.cluster_version,
                requested: c.to,
            });
        }
        self.authorize(c.actor.as_ref(), Verb::BumpClusterVersion)?;
        self.cluster_version = c.to;
        Ok(Applied {
            jobs: Vec::new(),
            events: vec![Event::ClusterVersionBumped { to: c.to }],
        })
    }

    // ---- Cluster PKI / identity (ADR 0037) ----
    //
    // These commit administrative identity facts with no event subscribers in
    // v1 — the consuming flows (formation chunk 03, enrollment chunk 04, key
    // transfer chunk 06) read the replicated state directly, not the event
    // fanout — so, like `SetNodeDrain`, they emit no events.

    fn record_ca_certificate(&mut self, c: &RecordCaCertificate) -> ApplyResult {
        // Bundle validity (certificate blocks only, never a key) is enforced
        // by the `CaCertBundle` newtype before the command can exist —
        // apply-time validation would be too late, the payload would already
        // be in the Raft log. Replacement is re-rooting (ADR 0037 §4 re-root
        // runbook): the new bundle wholly supersedes the old.
        let serials = c.bundle.serials();

        match &c.staged_root_serial {
            Some(serial) => {
                // The named serial must sit at a position other than 0: a
                // staged root is never the active signing root — that is the
                // whole ADR 0037 §4 invariant.
                if !serials.iter().skip(1).any(|s| s == serial) {
                    return Err(RejectionReason::UnknownStagedRoot {
                        serial: serial.clone(),
                    });
                }
                // A repeated/replayed stage commit for the SAME pending root
                // carries forward accumulated acks; a stage commit that
                // REPLACES the pending root starts with none — the previous
                // pending root has just left the bundle and its key is
                // worthless.
                let (holders, intents) = match &self.staged_root {
                    Some(existing) if &existing.serial == serial => {
                        (existing.holders.clone(), existing.intents.clone())
                    }
                    _ => (BTreeMap::new(), BTreeMap::new()),
                };
                self.staged_root = Some(StagedRoot {
                    serial: serial.clone(),
                    staged_at: c.recorded_at,
                    holders,
                    intents,
                });
            }
            None => {
                // If a staged root was recorded and it just landed at
                // position 0, this is the ACTIVATION commit: the staged
                // root's key custody now describes the active CA key, so its
                // acks graduate into the active-key maps. Any other `None`
                // case (single-root steady state, `complete`, or an
                // abandoned staging) simply drops whatever was staged.
                if let Some(staged) = self.staged_root.take() {
                    if serials.first() == Some(&staged.serial) {
                        for (raft_node_id, confirmed_at) in staged.holders {
                            // Re-confirmation overwrites, matching
                            // `confirm_key_possession`: a later timestamp
                            // wins.
                            match self.key_confirmations.get(&raft_node_id) {
                                Some(existing) if *existing >= confirmed_at => {}
                                _ => {
                                    self.key_confirmations.insert(raft_node_id, confirmed_at);
                                }
                            }
                            // A confirmation resolves any outstanding
                            // transfer intent for that node.
                            self.key_transfer_intents.remove(&raft_node_id);
                        }
                        for (raft_node_id, intended_at) in staged.intents {
                            // Confirmation dominates: never insert an intent
                            // for a node that already carries a confirmation.
                            if self.key_confirmations.contains_key(&raft_node_id) {
                                continue;
                            }
                            // First write wins.
                            self.key_transfer_intents
                                .entry(raft_node_id)
                                .or_insert(intended_at);
                        }
                    }
                }
            }
        }

        self.ca = Some(CaCertificate {
            bundle: c.bundle.clone(),
            recorded_at: c.recorded_at,
        });
        Ok(Applied::default())
    }

    fn bind_machine_identity(&mut self, c: &BindMachineIdentity) -> ApplyResult {
        // Retirement is checked before anything else, including the
        // exact-replay no-op below: a retired identity is never re-admitted,
        // ever (ADR 0037 §7 one-seat-ever) — a replayed admission for a
        // now-retired machine must still be refused, not silently accepted.
        if let Some(binding) = self.machine_bindings.get(&c.machine) {
            if binding.retired_at.is_some() {
                return Err(RejectionReason::MachineIdentityRetired { machine: c.machine });
            }
        }
        // One machine identity ↔ at most one raft node id, ever (ADR 0037 §7).
        // Reject in both directions: this raft node id already carrying a
        // different machine, or this machine already carrying a different node.
        if let Some(existing) = self.machine_for_raft_node(c.raft_node_id) {
            if *existing != c.machine {
                return Err(RejectionReason::MachineIdentityConflict {
                    machine: c.machine,
                    raft_node_id: c.raft_node_id,
                });
            }
        }
        match self.machine_bindings.get_mut(&c.machine) {
            Some(binding) => {
                if binding.raft_node_id != c.raft_node_id {
                    return Err(RejectionReason::MachineIdentityConflict {
                        machine: c.machine,
                        raft_node_id: c.raft_node_id,
                    });
                }
                // Same (machine, node) pair at the same address: an exact
                // replay, accepted as a no-op (`bound_at` keeps the original
                // first-binding instant). The same pair at a *different*
                // address is refused and surfaced (ADR 0037 §7) — address
                // changes go through the operator-only set-address path, never
                // through re-admission.
                if binding.address != c.address {
                    return Err(RejectionReason::MachineAddressConflict {
                        machine: c.machine,
                        raft_node_id: c.raft_node_id,
                    });
                }
            }
            None => {
                self.machine_bindings.insert(
                    c.machine,
                    MachineBinding {
                        raft_node_id: c.raft_node_id,
                        address: c.address.clone(),
                        bound_at: c.bound_at,
                        retired_at: None,
                    },
                );
            }
        }
        Ok(Applied::default())
    }

    fn mint_enroll_token(&mut self, c: &MintEnrollToken) -> ApplyResult {
        if self.enroll_tokens.contains_key(&c.token) {
            return Err(RejectionReason::DuplicateEnrollToken(c.token));
        }
        if c.hash.is_empty() {
            return Err(RejectionReason::InvalidCommand(
                "enrollment token hash is empty".into(),
            ));
        }
        self.enroll_tokens.insert(
            c.token,
            EnrollToken {
                hash: c.hash.clone(),
                role: c.role,
                label: c.label.clone(),
                expires_at: c.expires_at,
                minted_at: c.minted_at,
                revoked: false,
            },
        );
        Ok(Applied::default())
    }

    fn revoke_enroll_token(&mut self, c: &RevokeEnrollToken) -> ApplyResult {
        match self.enroll_tokens.get_mut(&c.token) {
            None => Err(RejectionReason::UnknownEnrollToken(c.token)),
            // Already-revoked is an accepted no-op: first revocation wins,
            // mirroring an abort's idempotency.
            Some(t) => {
                t.revoked = true;
                Ok(Applied::default())
            }
        }
    }

    fn revoke_identity(&mut self, c: &RevokeIdentity) -> ApplyResult {
        // Set insert; re-revoking an already-present identity is a no-op.
        self.revoked_identities.insert(c.identity.clone());
        Ok(Applied::default())
    }

    fn confirm_key_possession(&mut self, c: &ConfirmKeyPossession) -> ApplyResult {
        // Re-confirmation overwrites the timestamp (ADR 0037 §4).
        self.key_confirmations
            .insert(c.raft_node_id, c.confirmed_at);
        // A confirmation resolves any outstanding transfer intent: the map
        // holds only unresolved intents (ADR 0037 §4).
        self.key_transfer_intents.remove(&c.raft_node_id);
        Ok(Applied::default())
    }

    fn record_key_transfer_intent(&mut self, c: &RecordKeyTransferIntent) -> ApplyResult {
        // Confirmation dominates (ADR 0037 §4): a confirmed holder is the
        // *resolved* form of an intent, so an intent arriving after the
        // confirmation — a concurrent promotion that proposed against an
        // older published view — is an accepted no-op. Inserting it would
        // strand the node in both maps: retries short-circuit on the
        // confirmation and nothing ever resolves the stale intent.
        if self.key_confirmations.contains_key(&c.raft_node_id) {
            return Ok(Applied::default());
        }
        // First write wins (ADR 0037 §4): an existing intent keeps the
        // earliest instant the key could have left the leader's disk, and a
        // repeat proposal (e.g. a retried transfer) is an accepted no-op.
        // Never a rejection.
        self.key_transfer_intents
            .entry(c.raft_node_id)
            .or_insert(c.intended_at);
        Ok(Applied::default())
    }

    /// Reject scope mismatches shared by the two staged-key commands: no root
    /// currently staged, or the command names a serial other than the one
    /// staged (a stale command from a superseded `begin`, ADR 0037 §4).
    fn staged_root_in_scope<'a>(
        staged: &'a Option<StagedRoot>,
        root_serial: &str,
    ) -> Result<&'a StagedRoot, RejectionReason> {
        match staged {
            Some(staged) if staged.serial == root_serial => Ok(staged),
            Some(staged) => Err(RejectionReason::StagedRootMismatch {
                expected: Some(staged.serial.clone()),
                got: root_serial.to_string(),
            }),
            None => Err(RejectionReason::StagedRootMismatch {
                expected: None,
                got: root_serial.to_string(),
            }),
        }
    }

    fn confirm_staged_key_possession(&mut self, c: &ConfirmStagedKeyPossession) -> ApplyResult {
        Self::staged_root_in_scope(&self.staged_root, &c.root_serial)?;
        let staged = self.staged_root.as_mut().expect("checked above");
        // Re-confirmation overwrites the timestamp (ADR 0037 §4).
        staged.holders.insert(c.raft_node_id, c.confirmed_at);
        // A confirmation resolves any outstanding staged transfer intent.
        staged.intents.remove(&c.raft_node_id);
        Ok(Applied::default())
    }

    fn record_staged_key_transfer_intent(
        &mut self,
        c: &RecordStagedKeyTransferIntent,
    ) -> ApplyResult {
        Self::staged_root_in_scope(&self.staged_root, &c.root_serial)?;
        let staged = self.staged_root.as_mut().expect("checked above");
        // Confirmation dominates (ADR 0037 §4): see
        // `record_key_transfer_intent` for the rationale.
        if staged.holders.contains_key(&c.raft_node_id) {
            return Ok(Applied::default());
        }
        // First write wins.
        staged
            .intents
            .entry(c.raft_node_id)
            .or_insert(c.intended_at);
        Ok(Applied::default())
    }

    fn rebind_machine_address(&mut self, c: &RebindMachineAddress) -> ApplyResult {
        // Repoints only, never creates (ADR 0037 §6): a seat with no binding
        // has nothing to verify a new endpoint against, and admission — not
        // this operator break-glass — is what creates bindings.
        let Some(machine) = self.machine_for_raft_node(c.raft_node_id).copied() else {
            return Err(RejectionReason::UnknownMachineBinding {
                raft_node_id: c.raft_node_id,
            });
        };
        let binding = self
            .machine_bindings
            .get_mut(&machine)
            .expect("machine_for_raft_node answered from machine_bindings");
        // A retired seat is never repointed either (ADR 0037 §7
        // one-seat-ever) — checked before the mutation below.
        if binding.retired_at.is_some() {
            return Err(RejectionReason::MachineIdentityRetired { machine });
        }
        // Setting the same address again is the exact-replay no-op the
        // command contract promises; `bound_at` stays the original admission
        // instant either way, because the fact it dates is the binding.
        binding.address = c.address.clone();
        Ok(Applied::default())
    }

    fn retire_machine_binding(&mut self, c: &RetireMachineBinding) -> ApplyResult {
        // Mark, never delete (ADR 0037 §7): the binding invariant extends
        // past retirement — a retired identity is never re-admitted, so the
        // record must survive to keep refusing it.
        let Some(binding) = self.machine_bindings.get_mut(&c.machine) else {
            return Err(RejectionReason::UnknownMachineIdentity(c.machine));
        };
        // Already-retired is an accepted no-op (idempotent, mirroring
        // `RevokeEnrollToken`): the learner-GC task retries this proposal
        // every tick until the seat removal that follows it also lands.
        if binding.retired_at.is_none() {
            binding.retired_at = Some(c.retired_at);
        }
        Ok(Applied::default())
    }

    fn record_enrolled_identity(&mut self, c: &RecordEnrolledIdentity) -> ApplyResult {
        // First write wins, unlike `ConfirmKeyPossession`: the fact recorded
        // is *that* this machine identity enrolled, so the useful timestamp is
        // its first admission. A re-enrollment or a replay is an accepted
        // no-op that leaves the earlier stamp in place.
        self.enrolled_identities
            .entry(c.machine)
            .or_insert(c.recorded_at);
        Ok(Applied::default())
    }

    // ---- Shared effect helpers (infallible; validation happened first) ----

    fn job_transition(&mut self, job: JobId, to: JobState, events: &mut Vec<Event>) {
        if let Some(r) = self.jobs.get_mut(&job) {
            if r.state != to {
                let from = r.state;
                r.state = to;
                events.push(Event::JobStateChanged { job, from, to });
            }
        }
    }

    /// [`job_transition`](Self::job_transition) into a terminal state,
    /// stamping `terminal_at` — the timestamp the eviction retention
    /// clock runs from (ADR 0012).
    ///
    /// Callers reject or no-op on already-terminal jobs, so the first stamp
    /// is also the only one; the guard keeps that true even if a new caller
    /// slips.
    fn job_terminal_transition(
        &mut self,
        job: JobId,
        to: JobState,
        at: Timestamp,
        events: &mut Vec<Event>,
    ) {
        if let Some(r) = self.jobs.get_mut(&job) {
            if r.terminal_at.is_none() {
                r.terminal_at = Some(at);
            }
        }
        self.job_transition(job, to, events);
    }

    fn attempt_transition(
        &mut self,
        attempt: AttemptId,
        to: AttemptState,
        events: &mut Vec<Event>,
    ) {
        if let Some(a) = self.attempts.get_mut(&attempt) {
            if a.attempt.state != to {
                a.attempt.state = to.clone();
                events.push(Event::AttemptStateChanged {
                    attempt,
                    job: a.attempt.job,
                    node: a.attempt.node,
                    state: to,
                });
            }
        }
    }

    fn mark_attempt_running(
        &mut self,
        attempt: AttemptId,
        observed_at: Timestamp,
        events: &mut Vec<Event>,
    ) {
        let Some(a) = self.attempts.get_mut(&attempt) else {
            return;
        };
        if a.started_at.is_none() {
            a.started_at = Some(observed_at);
        }
        let allocation = a.attempt.allocation;
        // Only the attempt and its allocation move; the job stays
        // Attempting(id) (ADR 0030 — no job-level Running mirror state).
        self.attempt_transition(attempt, AttemptState::Running, events);
        if let Some(al) = self.allocations.get_mut(&allocation) {
            if al.allocation.state == AllocationState::Funded {
                al.allocation.state = AllocationState::Active;
            }
        }
    }

    /// The shared terminal path: terminal outcome, allocation release plus
    /// funding cascade, quota true-up, and job resolution — all in one apply.
    /// The job resolves atomically as the attempt reaches `Terminal`; there is
    /// no job-level resolution state it rests in (ADR 0030).
    ///
    /// `pledge` is false only when the node itself is lost. `used` is the
    /// optional batch capacity memo threaded down to the funding cascade; only
    /// `CommitPlacements` (which terminates in a loop) supplies one.
    #[allow(clippy::too_many_arguments)]
    fn terminate_attempt(
        &mut self,
        attempt: AttemptId,
        outcome: AttemptOutcome,
        actual_runtime: Duration,
        at: Timestamp,
        pledge: bool,
        events: &mut Vec<Event>,
        used: Option<&mut BTreeMap<NodeId, Resources>>,
    ) {
        let Some(a) = self.attempts.get(&attempt) else {
            return;
        };
        if a.attempt.state.is_terminal() {
            return;
        }
        let job = a.attempt.job;
        let allocation = a.attempt.allocation;
        let started = a.started_at.is_some();
        let charge = a.charge;
        let rate = a.rate_ucu_per_second;
        let multiplier = a.multiplier;

        self.attempt_transition(attempt, AttemptState::Terminal(outcome.clone()), events);
        // The attempt's own end stamp, from the same `at` the true-up and the
        // job resolution use — one replicated instant, never a reader's clock.
        // Every path into here has already checked the attempt is non-terminal,
        // but the field stays first-write-wins so a duplicate terminal command
        // cannot move an end that has already been recorded.
        if let Some(a) = self.attempts.get_mut(&attempt) {
            if a.ended_at.is_none() {
                a.ended_at = Some(at);
            }
        }
        self.release_allocation(allocation, pledge, events, used);

        // True-up (ADR 0019): an attempt that never reached Running has
        // actual cost zero — which is exactly what makes revocation requeue
        // free without a special case.
        let actual = if started {
            quota::cost_from_rate(
                rate,
                quota::runtime_seconds_ceil(actual_runtime),
                multiplier,
            )
        } else {
            CostUnits::ZERO
        };
        // Retention (ADR 0029) applies only when the attempt ran and its end
        // is the user's own — never to platform outcomes (Revoked, NodeLost,
        // …), so requeue and platform-fault retries stay free of it.
        let retain = started && outcome.class() != OutcomeClass::Platform;
        let decay = self.policy.decay;
        let adjustment = quota::true_up(&charge, actual, at, &decay, retain);
        // Retain what the charge settled to: entity usage absorbs the true-up
        // without remembering which job it came from, so this record is the
        // only per-job answer to "what was refunded?". First write wins, as
        // with `ended_at`.
        if let Some(a) = self.attempts.get_mut(&attempt) {
            if a.settlement.is_none() {
                a.settlement = Some(Settlement {
                    actual_cost: actual,
                    true_up: adjustment,
                });
            }
        }
        if let Some(entity) = self.jobs.get(&job).map(|j| j.spec.quota_entity) {
            self.settle_ancestors(entity, adjustment, at);
        }

        self.resolve_job(job, &outcome, at, events);
    }

    fn release_allocation(
        &mut self,
        allocation: AllocationId,
        pledge: bool,
        events: &mut Vec<Event>,
        mut used: Option<&mut BTreeMap<NodeId, Resources>>,
    ) {
        let Some(rec) = self.allocations.get_mut(&allocation) else {
            return;
        };
        if rec.allocation.state == AllocationState::Released {
            return;
        }
        let node = rec.allocation.node;
        let seq = rec.seq;
        let funded = rec.allocation.funded;
        rec.allocation.state = AllocationState::Released;
        self.accrual_queue.remove(&(node, seq));
        // The freed hold returns to the node's capacity for the rest of the
        // batch, then the pledge pass may hand some of it to waiting accruals.
        if let Some(memo) = used.as_deref_mut() {
            Self::memo_sub(memo, node, &funded);
        }
        if pledge {
            self.pledge_node(node, events, used);
        }
    }

    /// Resolve the job after its attempt reached a terminal outcome.
    ///
    /// `at` is the resolving command's proposer timestamp; it becomes the
    /// job's `terminal_at` when resolution lands terminal (a requeue
    /// leaves the field `None`).
    fn resolve_job(
        &mut self,
        job: JobId,
        outcome: &AttemptOutcome,
        at: Timestamp,
        events: &mut Vec<Event>,
    ) {
        let Some(rec) = self.jobs.get(&job) else {
            return;
        };
        if rec.state.is_terminal() {
            return;
        }
        let abort_pending = rec.spec.abort_requested.is_some();
        let retries_used = rec.retries_used;
        let retry = rec.spec.retry;

        // The job is Attempting(id); resolution moves it straight to a terminal
        // outcome or back to Queued. There is no intermediate Finalizing state,
        // and the transition itself drops the attempt id — nothing to clear by
        // hand (ADR 0030).

        enum Resolution {
            Terminal(JobState),
            Requeue { consume_budget: bool },
        }
        let resolution = match outcome {
            // Truth wins the race: Aborted only when the abort mechanism
            // actually terminated the attempt.
            AttemptOutcome::Aborted => Resolution::Terminal(JobState::Aborted),
            o if o.class() == OutcomeClass::Success => Resolution::Terminal(JobState::Succeeded),
            // Revoked and Preempted requeue free of retry budget — unless an
            // abort is pending, which always wins over any requeue. For
            // Revoked that is unreachable via the ordered log (specified for
            // completeness); a preempted attempt can race an abort, and then
            // the job ends Aborted while the attempt keeps its own outcome
            // (ADR 0044 §2). There is no cap on how often a job is preempted.
            AttemptOutcome::Revoked | AttemptOutcome::Preempted { .. } => {
                if abort_pending {
                    Resolution::Terminal(JobState::Aborted)
                } else {
                    Resolution::Requeue {
                        consume_budget: false,
                    }
                }
            }
            o => {
                let eligible = match o.class() {
                    OutcomeClass::Platform => true,
                    OutcomeClass::UserError => retry.retry_user_errors,
                    _ => false,
                };
                // Abort wins over retry: once requested, never back to Queued.
                if eligible && !abort_pending && retries_used < retry.max_retries {
                    Resolution::Requeue {
                        consume_budget: true,
                    }
                } else {
                    Resolution::Terminal(JobState::Failed)
                }
            }
        };
        match resolution {
            Resolution::Terminal(to) => {
                self.job_terminal_transition(job, to, at, events);
            }
            Resolution::Requeue { consume_budget } => {
                if consume_budget {
                    if let Some(r) = self.jobs.get_mut(&job) {
                        r.retries_used += 1;
                    }
                }
                self.job_transition(job, JobState::Queued, events);
            }
        }
    }

    /// Advertised capacity minus the funded holds of the node's live
    /// (non-Released) allocations.
    ///
    /// `used` is an optional per-node funded-hold memo (see
    /// [`used_capacity_memo`](Self::used_capacity_memo)). A `CommitPlacements`
    /// batch builds one up front and threads it through every free-capacity
    /// read — the accrual-limit check, each revocation's funding cascade, and
    /// each placement's seat decision — so the whole batch costs one
    /// allocation scan rather than one per item, which at target scale was the
    /// difference between milliseconds and tens of seconds (KOI-5). Callers
    /// outside a batch pass `None` and take the direct scan.
    pub(crate) fn free_capacity(
        &self,
        node: &NodeId,
        used: Option<&BTreeMap<NodeId, Resources>>,
    ) -> Resources {
        let Some(rec) = self.nodes.get(node) else {
            return Resources::ZERO;
        };
        let used_here = match used {
            Some(memo) => memo.get(node).copied().unwrap_or(Resources::ZERO),
            None => {
                let mut u = Resources::ZERO;
                for a in self.allocations.values() {
                    if a.allocation.node == *node && a.allocation.state != AllocationState::Released
                    {
                        u = u.saturating_add(&a.allocation.funded);
                    }
                }
                u
            }
        };
        rec.node.capacity.saturating_sub(&used_here)
    }

    /// The funded holds of every node's live allocations, in one allocation
    /// scan — the memo `free_capacity` reads during a `CommitPlacements`
    /// batch. Purely derived, never stored on the state: it lives only for the
    /// duration of one `commit_placements`, which maintains it as it frees and
    /// seats capacity (`memo_sub` / `memo_add`).
    fn used_capacity_memo(&self) -> BTreeMap<NodeId, Resources> {
        let mut used: BTreeMap<NodeId, Resources> = BTreeMap::new();
        for r in self.allocations.values() {
            if r.allocation.state != AllocationState::Released {
                let e = used.entry(r.allocation.node).or_insert(Resources::ZERO);
                *e = e.saturating_add(&r.allocation.funded);
            }
        }
        used
    }

    /// Raise a node's funded holds in the batch memo — a fresh seat or an
    /// accrual pledge, both of which the batch must see on later reads.
    fn memo_add(used: &mut BTreeMap<NodeId, Resources>, node: NodeId, amount: &Resources) {
        let e = used.entry(node).or_insert(Resources::ZERO);
        *e = e.saturating_add(amount);
    }

    /// Return a released allocation's funded holds to free capacity in the
    /// batch memo.
    fn memo_sub(used: &mut BTreeMap<NodeId, Resources>, node: NodeId, amount: &Resources) {
        if let Some(e) = used.get_mut(&node) {
            *e = e.saturating_sub(amount);
        }
    }

    /// One pledge pass: free capacity on a node flows to its accruing
    /// allocations in commit (`seq`) order — never id order (ADR 0014).
    ///
    /// The head takes what it needs of each dimension; dimensions it does
    /// not need flow past it.
    fn pledge_node(
        &mut self,
        node: NodeId,
        events: &mut Vec<Event>,
        mut used: Option<&mut BTreeMap<NodeId, Resources>>,
    ) {
        let mut free = self.free_capacity(&node, used.as_deref());
        if free.is_zero() {
            return;
        }
        let queue: Vec<(u64, AllocationId)> = self
            .accrual_queue
            .range((node, 0)..=(node, u64::MAX))
            .map(|((_, seq), id)| (*seq, *id))
            .collect();
        let mut newly_funded: Vec<AllocationId> = Vec::new();
        for (seq, alloc_id) in queue {
            if free.is_zero() {
                break;
            }
            let Some(rec) = self.allocations.get_mut(&alloc_id) else {
                continue;
            };
            let need = rec
                .allocation
                .requested
                .saturating_sub(&rec.allocation.funded);
            let pledge = free.component_min(&need);
            if pledge.is_zero() {
                continue;
            }
            rec.allocation.funded = rec.allocation.funded.saturating_add(&pledge);
            free = free.saturating_sub(&pledge);
            if rec.allocation.funded == rec.allocation.requested {
                rec.allocation.state = AllocationState::Funded;
                let job = rec.allocation.job;
                self.accrual_queue.remove(&(node, seq));
                events.push(Event::AllocationFunded {
                    allocation: alloc_id,
                    job,
                    node,
                });
                newly_funded.push(alloc_id);
            }
            // The pledge stays on the same node and allocation; only the
            // funded total grew, so the node's used capacity rises by the
            // pledge for the rest of the batch.
            if let Some(memo) = used.as_deref_mut() {
                Self::memo_add(memo, node, &pledge);
            }
        }
        for alloc_id in newly_funded {
            if let Some(attempt) = self
                .allocations
                .get(&alloc_id)
                .map(|r| r.allocation.attempt)
            {
                self.check_ready_barrier(attempt, events);
            }
        }
    }

    /// The `Ready` barrier: an AND over the placement group's live attempts.
    ///
    /// v1 groups are singletons, but the evaluation is group-shaped from day
    /// one so gang scheduling adds members, not mechanism.
    fn check_ready_barrier(&mut self, attempt: AttemptId, events: &mut Vec<Event>) {
        let Some(group) = self.attempts.get(&attempt).map(|a| a.group) else {
            return;
        };
        let mut members: Vec<AttemptId> = Vec::new();
        for (id, a) in &self.attempts {
            if a.group == group && !a.attempt.state.is_terminal() {
                members.push(*id);
            }
        }
        let all_funded = members.iter().all(|id| {
            self.attempts
                .get(id)
                .and_then(|a| self.allocations.get(&a.attempt.allocation))
                .map(|r| {
                    matches!(
                        r.allocation.state,
                        AllocationState::Funded | AllocationState::Active
                    )
                })
                .unwrap_or(false)
        });
        if !all_funded {
            return;
        }
        for id in members {
            let accruing = self
                .attempts
                .get(&id)
                .map(|a| a.attempt.state == AttemptState::Accruing)
                .unwrap_or(false);
            if accruing {
                self.attempt_transition(id, AttemptState::Ready, events);
            }
        }
    }

    /// Charge every ancestor on the entity's path (ADR 0005).
    ///
    /// The walk is depth-capped so even a corrupted parent chain stays
    /// bounded.
    fn charge_ancestors(&mut self, entity: QuotaEntityId, amount: CostUnits, at: Timestamp) {
        let decay = self.policy.decay;
        let mut cur = Some(entity);
        for _ in 0..QUOTA_TREE_DEPTH_CAP {
            let Some(id) = cur else { break };
            let Some(e) = self.quota_entities.get_mut(&id) else {
                break;
            };
            e.usage.charge(amount, at, &decay);
            cur = e.parent;
        }
    }

    fn settle_ancestors(&mut self, entity: QuotaEntityId, adjustment: TrueUp, at: Timestamp) {
        let decay = self.policy.decay;
        let mut cur = Some(entity);
        for _ in 0..QUOTA_TREE_DEPTH_CAP {
            let Some(id) = cur else { break };
            let Some(e) = self.quota_entities.get_mut(&id) else {
                break;
            };
            e.usage.settle(adjustment, at, &decay);
            cur = e.parent;
        }
    }
}

/// Whether a resubmitted spec is the same logical submission as the
/// committed one (ADR 0026).
///
/// Compares every client-supplied field. `abort_requested` is excluded: it
/// is apply-owned after commit (an `AbortJobs` may have set it since), and
/// `SubmitJob` validation already rejects a command that arrives with it
/// pre-set. The command's `multiplier` and `submitted_at` are likewise
/// not identity: a retry re-stamps both, and the original commit's values
/// stay authoritative.
fn same_submission(existing: &Job, retried: &Job) -> bool {
    existing.id == retried.id
        && existing.image == retried.image
        && existing.command == retried.command
        && existing.entrypoint == retried.entrypoint
        && existing.requests == retried.requests
        && existing.priority == retried.priority
        && existing.max_runtime == retried.max_runtime
        && existing.quota_entity == retried.quota_entity
        && existing.retry == retried.retry
        && existing.metadata == retried.metadata
        && existing.env == retried.env
        && existing.preemption == retried.preemption
}

/// The batch-scoped inputs of drain-backfill admission in
/// `commit_placements` (ADR 0044 §5): a throwaway memo, never state.
struct BackfillCheck<'a> {
    /// The batch's `proposed_at`, which is the scheduler pass's `now`.
    now: Timestamp,
    /// The horizon of every drained, unannounced node the batch targets.
    horizons: BTreeMap<NodeId, NodeHorizon>,
    /// The pre-batch funded-hold memo.
    used: &'a BTreeMap<NodeId, Resources>,
    /// Requests of the backfill seats accepted so far, per node.
    seated: BTreeMap<NodeId, Resources>,
}
