//! `coppice.command.v1` ↔ `coppice_state::command` conversions: the
//! versioned envelope and every command arm, plus the replicated
//! `PolicyConfig`.
//!
//! Decode failures here become deterministic `InvalidCommand` rejections at
//! apply (see the module doc on [`super`]); catalog-level shape rules (v1
//! single-allocation placements) pass through untouched so apply can reject
//! them itself.

use std::collections::BTreeSet;

use coppice_core::quota::{
    CostUnits, PriorityMultiplier, DEFAULT_PREEMPTIBLE_MULTIPLIER,
    DEFAULT_UNBOUNDED_CHARGE_INTERVAL_S,
};
use coppice_core::resource::Resources;
use coppice_core::time::Duration;
use coppice_state::authz::{Actor, Binding, Role, Subject};
use coppice_state::command::{
    AbortJobs, AllocationSpec, BindMachineIdentity, BumpClusterVersion, Command, CommitPlacements,
    ConfigureQuotaEntity, ConfirmKeyPossession, ConfirmStagedKeyPossession, DeclareNodeLost,
    DispatchAttempt, EvictNodes, EvictTerminalJobs, Eviction, EvictionRule, IntervalRenewal,
    LostAttempt, MintEnrollToken, Placement, RebindMachineAddress, ReconcileNode,
    RecordAttemptExited, RecordAttemptNotified, RecordAttemptOutcome, RecordAttemptStarted,
    RecordCaCertificate, RecordEnrolledIdentity, RecordKeyTransferIntent,
    RecordStagedKeyTransferIntent, RegisterNode, RenewIntervalCharges, RetireMachineBinding,
    RevokeEnrollToken, RevokeIdentity, SetNodeDrain, SetNodeDraining, SubmitJobs,
    UpdateAuthorization, UpdateJobMetadata, UpdatePolicy,
};
use coppice_state::command::{JobAbort, JobMetadataUpdate, JobSubmission};
use coppice_state::{
    CaCertBundle, EnrollRole, PolicyConfig, RevokedIdentity, DEFAULT_DRAIN_CLEANUP_MARGIN,
    DEFAULT_GROUPS_CLAIM, DEFAULT_PREEMPTION_NOTICE_CAP, DEFAULT_PREEMPTION_NOTICE_FLOOR,
};

use super::core::{
    labels_from_pb, labels_to_pb, metadata_from_pb, metadata_map_to_pb, metadata_to_pb,
    multipliers_from_pb, multipliers_to_pb,
};
use super::{nonnegative_duration, req, timestamp, ConvertError};
use crate::pb::command::v1 as pb;
use crate::pb::command::v1::command::Body;
use crate::pb::core::v1 as pbcore;

/// Wrap a command in the versioned envelope (ADR 0003).
///
/// `cluster_version` is the replicated `ClusterVersion` the proposer is
/// writing under.
pub fn command_to_pb(command: &Command, cluster_version: u32) -> pb::Command {
    let body = match command {
        Command::SubmitJobs(c) => Body::SubmitJobs(c.into()),
        Command::AbortJobs(c) => Body::AbortJobs(c.into()),
        Command::UpdateJobMetadata(c) => Body::UpdateJobMetadata(c.into()),
        Command::CommitPlacements(c) => Body::CommitPlacements(c.into()),
        Command::DispatchAttempt(c) => Body::DispatchAttempt(c.into()),
        Command::RecordAttemptStarted(c) => Body::RecordAttemptStarted(c.into()),
        Command::RecordAttemptExited(c) => Body::RecordAttemptExited(c.into()),
        Command::RecordAttemptOutcome(c) => Body::RecordAttemptOutcome(c.into()),
        Command::ReconcileNode(c) => Body::ReconcileNode(c.into()),
        Command::RecordAttemptNotified(c) => Body::RecordAttemptNotified(c.into()),
        Command::RegisterNode(c) => Body::RegisterNode(c.into()),
        Command::DeclareNodeLost(c) => Body::DeclareNodeLost(c.into()),
        Command::SetNodeDrain(c) => Body::SetNodeDrain(c.into()),
        Command::SetNodeDraining(c) => Body::SetNodeDraining(c.into()),
        Command::EvictTerminalJobs(c) => Body::EvictTerminalJobs(c.into()),
        Command::EvictNodes(c) => Body::EvictNodes(c.into()),
        Command::RenewIntervalCharges(c) => Body::RenewIntervalCharges(c.into()),
        Command::ConfigureQuotaEntity(c) => Body::ConfigureQuotaEntity(c.into()),
        Command::UpdatePolicy(c) => Body::UpdatePolicy(c.into()),
        Command::UpdateAuthorization(c) => Body::UpdateAuthorization(c.into()),
        Command::BumpClusterVersion(c) => Body::BumpClusterVersion(c.into()),
        Command::RecordCaCertificate(c) => Body::RecordCaCertificate(c.into()),
        Command::BindMachineIdentity(c) => Body::BindMachineIdentity(c.into()),
        Command::MintEnrollToken(c) => Body::MintEnrollToken(c.into()),
        Command::RevokeEnrollToken(c) => Body::RevokeEnrollToken(c.into()),
        Command::RevokeIdentity(c) => Body::RevokeIdentity(c.into()),
        Command::ConfirmKeyPossession(c) => Body::ConfirmKeyPossession(c.into()),
        Command::RecordEnrolledIdentity(c) => Body::RecordEnrolledIdentity(c.into()),
        Command::RebindMachineAddress(c) => Body::RebindMachineAddress(c.into()),
        Command::RetireMachineBinding(c) => Body::RetireMachineBinding(c.into()),
        Command::RecordKeyTransferIntent(c) => Body::RecordKeyTransferIntent(c.into()),
        Command::RecordStagedKeyTransferIntent(c) => Body::RecordStagedKeyTransferIntent(c.into()),
        Command::ConfirmStagedKeyPossession(c) => Body::ConfirmStagedKeyPossession(c.into()),
    };
    pb::Command {
        version: cluster_version,
        body: Some(body),
    }
}

/// Unwrap the envelope, returning the version it was written under.
///
/// An absent body means the arm was written by a binary this one does not
/// know — unreachable while the ClusterVersion write gate holds, and an
/// error (never a silent skip) when it does not.
pub fn command_from_pb(command: pb::Command) -> Result<(u32, Command), ConvertError> {
    let command_version = command.version;
    let body = match req(command.body, "Command.body")? {
        Body::SubmitJobs(c) => Command::SubmitJobs(c.try_into()?),
        Body::AbortJobs(c) => Command::AbortJobs(c.try_into()?),
        Body::UpdateJobMetadata(c) => Command::UpdateJobMetadata(c.try_into()?),
        Body::CommitPlacements(c) => Command::CommitPlacements(c.try_into()?),
        Body::DispatchAttempt(c) => Command::DispatchAttempt(c.try_into()?),
        Body::RecordAttemptStarted(c) => Command::RecordAttemptStarted(c.try_into()?),
        Body::RecordAttemptExited(c) => Command::RecordAttemptExited(c.try_into()?),
        Body::RecordAttemptOutcome(c) => Command::RecordAttemptOutcome(c.try_into()?),
        Body::ReconcileNode(c) => Command::ReconcileNode(c.try_into()?),
        Body::RecordAttemptNotified(c) => Command::RecordAttemptNotified(c.try_into()?),
        Body::RegisterNode(c) => Command::RegisterNode(c.try_into()?),
        Body::DeclareNodeLost(c) => Command::DeclareNodeLost(c.try_into()?),
        Body::SetNodeDrain(c) => Command::SetNodeDrain(c.try_into()?),
        Body::SetNodeDraining(c) => Command::SetNodeDraining(c.try_into()?),
        Body::EvictTerminalJobs(c) => Command::EvictTerminalJobs(c.try_into()?),
        Body::EvictNodes(c) => Command::EvictNodes(c.try_into()?),
        Body::RenewIntervalCharges(c) => Command::RenewIntervalCharges(c.try_into()?),
        Body::ConfigureQuotaEntity(c) => Command::ConfigureQuotaEntity(c.try_into()?),
        Body::UpdatePolicy(c) => Command::UpdatePolicy(c.try_into()?),
        Body::UpdateAuthorization(c) => Command::UpdateAuthorization(c.try_into()?),
        Body::BumpClusterVersion(c) => Command::BumpClusterVersion(c.try_into()?),
        Body::RecordCaCertificate(c) => Command::RecordCaCertificate(c.try_into()?),
        Body::BindMachineIdentity(c) => Command::BindMachineIdentity(c.try_into()?),
        Body::MintEnrollToken(c) => Command::MintEnrollToken(c.try_into()?),
        Body::RevokeEnrollToken(c) => Command::RevokeEnrollToken(c.try_into()?),
        Body::RevokeIdentity(c) => Command::RevokeIdentity(c.try_into()?),
        Body::ConfirmKeyPossession(c) => Command::ConfirmKeyPossession(c.try_into()?),
        Body::RecordEnrolledIdentity(c) => Command::RecordEnrolledIdentity(c.try_into()?),
        Body::RebindMachineAddress(c) => Command::RebindMachineAddress(c.try_into()?),
        Body::RetireMachineBinding(c) => Command::RetireMachineBinding(c.try_into()?),
        Body::RecordKeyTransferIntent(c) => Command::RecordKeyTransferIntent(c.try_into()?),
        Body::RecordStagedKeyTransferIntent(c) => {
            Command::RecordStagedKeyTransferIntent(c.try_into()?)
        }
        Body::ConfirmStagedKeyPossession(c) => Command::ConfirmStagedKeyPossession(c.try_into()?),
    };
    Ok((command_version, body))
}

// ---- API-proposed ----

impl From<&SubmitJobs> for pb::SubmitJobs {
    fn from(c: &SubmitJobs) -> Self {
        pb::SubmitJobs {
            jobs: c
                .jobs
                .iter()
                .map(|item| pb::JobSubmission {
                    job: Some((&item.job).into()),
                    multiplier_q32_32: item.multiplier.0,
                })
                .collect(),
            submitted_at_us: c.submitted_at.as_micros(),
            actor: c.actor.as_ref().map(Into::into),
        }
    }
}

impl TryFrom<pb::SubmitJobs> for SubmitJobs {
    type Error = ConvertError;

    fn try_from(c: pb::SubmitJobs) -> Result<Self, ConvertError> {
        Ok(SubmitJobs {
            jobs: c
                .jobs
                .into_iter()
                .map(|item| {
                    Ok(JobSubmission {
                        job: req(item.job, "JobSubmission.job")?.try_into()?,
                        multiplier: PriorityMultiplier(item.multiplier_q32_32),
                    })
                })
                .collect::<Result<_, ConvertError>>()?,
            actor: c.actor.map(Into::into),
            submitted_at: timestamp(c.submitted_at_us, "SubmitJobs.submitted_at_us")?,
        })
    }
}

impl From<&AbortJobs> for pb::AbortJobs {
    fn from(c: &AbortJobs) -> Self {
        pb::AbortJobs {
            jobs: c
                .jobs
                .iter()
                .map(|item| pb::JobAbort {
                    job: Some(item.job.into()),
                    reason: item.reason.clone(),
                })
                .collect(),
            requested_at_us: c.requested_at.as_micros(),
            actor: c.actor.as_ref().map(Into::into),
        }
    }
}

impl TryFrom<pb::AbortJobs> for AbortJobs {
    type Error = ConvertError;

    fn try_from(c: pb::AbortJobs) -> Result<Self, ConvertError> {
        Ok(AbortJobs {
            jobs: c
                .jobs
                .into_iter()
                .map(|item| {
                    Ok(JobAbort {
                        job: req(item.job, "JobAbort.job")?.try_into()?,
                        reason: item.reason,
                    })
                })
                .collect::<Result<_, ConvertError>>()?,
            actor: c.actor.map(Into::into),
            requested_at: timestamp(c.requested_at_us, "AbortJobs.requested_at_us")?,
        })
    }
}

impl From<&UpdateJobMetadata> for pb::UpdateJobMetadata {
    fn from(c: &UpdateJobMetadata) -> Self {
        use pb::update_job_metadata::Update;
        let update = match &c.update {
            JobMetadataUpdate::Replace(metadata) => Update::Replace(metadata_map_to_pb(metadata)),
            JobMetadataUpdate::Patch { set, unset } => Update::Patch(pb::MetadataPatch {
                set: metadata_to_pb(set),
                // Canonical by construction: `BTreeSet` iteration is
                // ascending and deduplicated.
                unset: unset.iter().cloned().collect(),
            }),
        };
        pb::UpdateJobMetadata {
            job: Some(c.job.into()),
            update: Some(update),
            actor: c.actor.as_ref().map(Into::into),
            updated_at_us: c.updated_at.as_micros(),
        }
    }
}

impl TryFrom<pb::UpdateJobMetadata> for UpdateJobMetadata {
    type Error = ConvertError;

    fn try_from(c: pb::UpdateJobMetadata) -> Result<Self, ConvertError> {
        use pb::update_job_metadata::Update;
        let update = match req(c.update, "UpdateJobMetadata.update")? {
            Update::Replace(map) => JobMetadataUpdate::Replace(metadata_from_pb(
                map.entries,
                "UpdateJobMetadata.replace",
            )?),
            Update::Patch(patch) => {
                let set = metadata_from_pb(patch.set, "MetadataPatch.set")?;
                // Same reader rule as an entry list: any order accepted,
                // duplicates refused.
                let mut unset = BTreeSet::new();
                for key in patch.unset {
                    if key.is_empty() {
                        return Err(ConvertError::Invalid {
                            field: "MetadataPatch.unset",
                            reason: "metadata key must not be empty",
                        });
                    }
                    if !unset.insert(key) {
                        return Err(ConvertError::DuplicateEntry("MetadataPatch.unset"));
                    }
                }
                JobMetadataUpdate::Patch { set, unset }
            }
        };
        Ok(UpdateJobMetadata {
            job: req(c.job, "UpdateJobMetadata.job")?.try_into()?,
            update,
            actor: c.actor.map(Into::into),
            updated_at: timestamp(c.updated_at_us, "UpdateJobMetadata.updated_at_us")?,
        })
    }
}

// ---- Scheduler-proposed ----

impl From<&CommitPlacements> for pb::CommitPlacements {
    fn from(c: &CommitPlacements) -> Self {
        pb::CommitPlacements {
            expected_version: c.expected_version,
            revocations: c.revocations.iter().map(|id| (*id).into()).collect(),
            placements: c.placements.iter().map(Into::into).collect(),
            proposed_at_us: c.proposed_at.as_micros(),
        }
    }
}

impl TryFrom<pb::CommitPlacements> for CommitPlacements {
    type Error = ConvertError;

    fn try_from(c: pb::CommitPlacements) -> Result<Self, ConvertError> {
        Ok(CommitPlacements {
            expected_version: c.expected_version,
            revocations: c
                .revocations
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            placements: c
                .placements
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            proposed_at: timestamp(c.proposed_at_us, "CommitPlacements.proposed_at_us")?,
        })
    }
}

impl From<&Placement> for pb::Placement {
    fn from(p: &Placement) -> Self {
        pb::Placement {
            job: Some(p.job.into()),
            attempt: Some(p.attempt.into()),
            group: Some(p.group.into()),
            allocations: p.allocations.iter().map(Into::into).collect(),
            evictions: p.preemptions.iter().map(Into::into).collect(),
        }
    }
}

impl TryFrom<pb::Placement> for Placement {
    type Error = ConvertError;

    fn try_from(p: pb::Placement) -> Result<Self, ConvertError> {
        Ok(Placement {
            job: req(p.job, "Placement.job")?.try_into()?,
            attempt: req(p.attempt, "Placement.attempt")?.try_into()?,
            group: req(p.group, "Placement.group")?.try_into()?,
            allocations: p
                .allocations
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            preemptions: p
                .evictions
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        })
    }
}

impl From<&Eviction> for pb::Eviction {
    fn from(e: &Eviction) -> Self {
        pb::Eviction {
            allocation: Some(e.allocation.into()),
            rule: eviction_rule_to_pb(e.rule) as i32,
        }
    }
}

impl TryFrom<pb::Eviction> for Eviction {
    type Error = ConvertError;

    fn try_from(e: pb::Eviction) -> Result<Self, ConvertError> {
        Ok(Eviction {
            allocation: req(e.allocation, "Eviction.allocation")?.try_into()?,
            rule: eviction_rule_from_pb(e.rule, "Eviction.rule")?,
        })
    }
}

fn eviction_rule_to_pb(rule: EvictionRule) -> pb::EvictionRule {
    match rule {
        EvictionRule::Priority => pb::EvictionRule::Priority,
        EvictionRule::Relocation => pb::EvictionRule::Relocation,
    }
}

/// Decode an `EvictionRule` from its `i32` wire value. The enum is closed:
/// `UNSPECIFIED` and any unknown value are rejected, never defaulted.
fn eviction_rule_from_pb(value: i32, field: &'static str) -> Result<EvictionRule, ConvertError> {
    match pb::EvictionRule::try_from(value) {
        Ok(pb::EvictionRule::Priority) => Ok(EvictionRule::Priority),
        Ok(pb::EvictionRule::Relocation) => Ok(EvictionRule::Relocation),
        _ => Err(ConvertError::UnknownEnum { field, value }),
    }
}

impl From<&AllocationSpec> for pb::AllocationSpec {
    fn from(spec: &AllocationSpec) -> Self {
        pb::AllocationSpec {
            id: Some(spec.id.into()),
            node: Some(spec.node.into()),
            requested: Some((&spec.requested).into()),
        }
    }
}

impl TryFrom<pb::AllocationSpec> for AllocationSpec {
    type Error = ConvertError;

    fn try_from(spec: pb::AllocationSpec) -> Result<Self, ConvertError> {
        Ok(AllocationSpec {
            id: req(spec.id, "AllocationSpec.id")?.try_into()?,
            node: req(spec.node, "AllocationSpec.node")?.try_into()?,
            requested: req(spec.requested, "AllocationSpec.requested")?.try_into()?,
        })
    }
}

impl From<&DispatchAttempt> for pb::DispatchAttempt {
    fn from(c: &DispatchAttempt) -> Self {
        pb::DispatchAttempt {
            attempt: Some(c.attempt.into()),
            dispatched_at_us: c.dispatched_at.as_micros(),
        }
    }
}

impl TryFrom<pb::DispatchAttempt> for DispatchAttempt {
    type Error = ConvertError;

    fn try_from(c: pb::DispatchAttempt) -> Result<Self, ConvertError> {
        Ok(DispatchAttempt {
            attempt: req(c.attempt, "DispatchAttempt.attempt")?.try_into()?,
            dispatched_at: timestamp(c.dispatched_at_us, "DispatchAttempt.dispatched_at_us")?,
        })
    }
}

// ---- Agent ingestion ----

impl From<&RecordAttemptStarted> for pb::RecordAttemptStarted {
    fn from(c: &RecordAttemptStarted) -> Self {
        pb::RecordAttemptStarted {
            attempt: Some(c.attempt.into()),
            observed_at_us: c.observed_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RecordAttemptStarted> for RecordAttemptStarted {
    type Error = ConvertError;

    fn try_from(c: pb::RecordAttemptStarted) -> Result<Self, ConvertError> {
        Ok(RecordAttemptStarted {
            attempt: req(c.attempt, "RecordAttemptStarted.attempt")?.try_into()?,
            observed_at: timestamp(c.observed_at_us, "RecordAttemptStarted.observed_at_us")?,
        })
    }
}

impl From<&RecordAttemptExited> for pb::RecordAttemptExited {
    fn from(c: &RecordAttemptExited) -> Self {
        pb::RecordAttemptExited {
            attempt: Some(c.attempt.into()),
            observed_at_us: c.observed_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RecordAttemptExited> for RecordAttemptExited {
    type Error = ConvertError;

    fn try_from(c: pb::RecordAttemptExited) -> Result<Self, ConvertError> {
        Ok(RecordAttemptExited {
            attempt: req(c.attempt, "RecordAttemptExited.attempt")?.try_into()?,
            observed_at: timestamp(c.observed_at_us, "RecordAttemptExited.observed_at_us")?,
        })
    }
}

impl From<&RecordAttemptOutcome> for pb::RecordAttemptOutcome {
    fn from(c: &RecordAttemptOutcome) -> Self {
        pb::RecordAttemptOutcome {
            attempt: Some(c.attempt.into()),
            outcome: Some((&c.outcome).into()),
            actual_runtime_us: c.actual_runtime.as_micros() as u64,
            observed_at_us: c.observed_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RecordAttemptOutcome> for RecordAttemptOutcome {
    type Error = ConvertError;

    fn try_from(c: pb::RecordAttemptOutcome) -> Result<Self, ConvertError> {
        Ok(RecordAttemptOutcome {
            attempt: req(c.attempt, "RecordAttemptOutcome.attempt")?.try_into()?,
            outcome: req(c.outcome, "RecordAttemptOutcome.outcome")?.try_into()?,
            actual_runtime: nonnegative_duration(
                c.actual_runtime_us,
                "RecordAttemptOutcome.actual_runtime_us",
            )?,
            observed_at: timestamp(c.observed_at_us, "RecordAttemptOutcome.observed_at_us")?,
        })
    }
}

impl From<&RecordAttemptNotified> for pb::RecordAttemptNotified {
    fn from(c: &RecordAttemptNotified) -> Self {
        pb::RecordAttemptNotified {
            attempt: Some(c.attempt.into()),
            reason: Some(c.reason.into()),
            remaining_us: c.remaining.as_micros().max(0) as u64,
            shortfall_us: c.shortfall.as_micros().max(0) as u64,
            observed_at_us: c.observed_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RecordAttemptNotified> for RecordAttemptNotified {
    type Error = ConvertError;

    fn try_from(c: pb::RecordAttemptNotified) -> Result<Self, ConvertError> {
        Ok(RecordAttemptNotified {
            attempt: req(c.attempt, "RecordAttemptNotified.attempt")?.try_into()?,
            reason: req(c.reason, "RecordAttemptNotified.reason")?.try_into()?,
            remaining: nonnegative_duration(c.remaining_us, "RecordAttemptNotified.remaining_us")?,
            shortfall: nonnegative_duration(c.shortfall_us, "RecordAttemptNotified.shortfall_us")?,
            observed_at: timestamp(c.observed_at_us, "RecordAttemptNotified.observed_at_us")?,
        })
    }
}

impl From<&ReconcileNode> for pb::ReconcileNode {
    fn from(c: &ReconcileNode) -> Self {
        pb::ReconcileNode {
            node: Some(c.node.into()),
            node_epoch: c.node_epoch,
            adopted: c.adopted.iter().map(|id| (*id).into()).collect(),
            lost: c.lost.iter().map(Into::into).collect(),
            observed_at_us: c.observed_at.as_micros(),
        }
    }
}

impl TryFrom<pb::ReconcileNode> for ReconcileNode {
    type Error = ConvertError;

    fn try_from(c: pb::ReconcileNode) -> Result<Self, ConvertError> {
        Ok(ReconcileNode {
            node: req(c.node, "ReconcileNode.node")?.try_into()?,
            node_epoch: c.node_epoch,
            adopted: c
                .adopted
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            lost: c
                .lost
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            observed_at: timestamp(c.observed_at_us, "ReconcileNode.observed_at_us")?,
        })
    }
}

impl From<&LostAttempt> for pb::LostAttempt {
    fn from(l: &LostAttempt) -> Self {
        pb::LostAttempt {
            attempt: Some(l.attempt.into()),
            outcome: Some((&l.outcome).into()),
            actual_runtime_us: l.actual_runtime.as_micros() as u64,
        }
    }
}

impl TryFrom<pb::LostAttempt> for LostAttempt {
    type Error = ConvertError;

    fn try_from(l: pb::LostAttempt) -> Result<Self, ConvertError> {
        Ok(LostAttempt {
            attempt: req(l.attempt, "LostAttempt.attempt")?.try_into()?,
            outcome: req(l.outcome, "LostAttempt.outcome")?.try_into()?,
            actual_runtime: nonnegative_duration(
                l.actual_runtime_us,
                "LostAttempt.actual_runtime_us",
            )?,
        })
    }
}

// ---- Node lifecycle ----

impl From<&RegisterNode> for pb::RegisterNode {
    fn from(c: &RegisterNode) -> Self {
        pb::RegisterNode {
            node: Some(c.node.into()),
            capacity: Some((&c.capacity).into()),
            labels: labels_to_pb(&c.labels),
            registered_at_us: c.registered_at.as_micros(),
            service_addr: c.service_addr.clone(),
            host_facts: c.host_facts.as_ref().map(Into::into),
            detected_capacity: c.detected_capacity.as_ref().map(Into::into),
            draining: c.draining,
            preemptible_only: c.preemptible_only,
            interruption_deadline_us: c.interruption_deadline.map(|t| t.as_micros()),
        }
    }
}

impl TryFrom<pb::RegisterNode> for RegisterNode {
    type Error = ConvertError;

    fn try_from(c: pb::RegisterNode) -> Result<Self, ConvertError> {
        Ok(RegisterNode {
            node: req(c.node, "RegisterNode.node")?.try_into()?,
            capacity: req(c.capacity, "RegisterNode.capacity")?.try_into()?,
            labels: labels_from_pb(c.labels)?,
            registered_at: timestamp(c.registered_at_us, "RegisterNode.registered_at_us")?,
            // Empty string canonicalizes to None (see Node conversion).
            service_addr: c.service_addr.filter(|s| !s.is_empty()),
            host_facts: c.host_facts.map(Into::into),
            detected_capacity: c.detected_capacity.map(Resources::try_from).transpose()?,
            draining: c.draining,
            preemptible_only: c.preemptible_only,
            interruption_deadline: c
                .interruption_deadline_us
                .map(|us| timestamp(us, "RegisterNode.interruption_deadline_us"))
                .transpose()?,
        })
    }
}

impl From<&DeclareNodeLost> for pb::DeclareNodeLost {
    fn from(c: &DeclareNodeLost) -> Self {
        pb::DeclareNodeLost {
            node: Some(c.node.into()),
            declared_at_us: c.declared_at.as_micros(),
        }
    }
}

impl TryFrom<pb::DeclareNodeLost> for DeclareNodeLost {
    type Error = ConvertError;

    fn try_from(c: pb::DeclareNodeLost) -> Result<Self, ConvertError> {
        Ok(DeclareNodeLost {
            node: req(c.node, "DeclareNodeLost.node")?.try_into()?,
            declared_at: timestamp(c.declared_at_us, "DeclareNodeLost.declared_at_us")?,
        })
    }
}

impl From<&SetNodeDrain> for pb::SetNodeDrain {
    fn from(c: &SetNodeDrain) -> Self {
        pb::SetNodeDrain {
            node: Some(c.node.into()),
            drain: c.drain.as_ref().map(Into::into),
            actor: c.actor.as_ref().map(Into::into),
            updated_at_us: c.updated_at.as_micros(),
        }
    }
}

impl TryFrom<pb::SetNodeDrain> for SetNodeDrain {
    type Error = ConvertError;

    fn try_from(c: pb::SetNodeDrain) -> Result<Self, ConvertError> {
        Ok(SetNodeDrain {
            node: req(c.node, "SetNodeDrain.node")?.try_into()?,
            drain: c.drain.map(TryInto::try_into).transpose()?,
            actor: c.actor.map(Into::into),
            updated_at: timestamp(c.updated_at_us, "SetNodeDrain.updated_at_us")?,
        })
    }
}

impl From<&SetNodeDraining> for pb::SetNodeDraining {
    fn from(c: &SetNodeDraining) -> Self {
        pb::SetNodeDraining {
            node: Some(c.node.into()),
            draining: c.draining,
            interruption_deadline_us: c.interruption_deadline.map(|t| t.as_micros()),
            at_us: c.at.as_micros(),
        }
    }
}

impl TryFrom<pb::SetNodeDraining> for SetNodeDraining {
    type Error = ConvertError;

    fn try_from(c: pb::SetNodeDraining) -> Result<Self, ConvertError> {
        Ok(SetNodeDraining {
            node: req(c.node, "SetNodeDraining.node")?.try_into()?,
            draining: c.draining,
            interruption_deadline: c
                .interruption_deadline_us
                .map(|us| timestamp(us, "SetNodeDraining.interruption_deadline_us"))
                .transpose()?,
            at: timestamp(c.at_us, "SetNodeDraining.at_us")?,
        })
    }
}

// ---- Housekeeping ----

impl From<&EvictTerminalJobs> for pb::EvictTerminalJobs {
    fn from(c: &EvictTerminalJobs) -> Self {
        pb::EvictTerminalJobs {
            jobs: c.jobs.iter().map(|id| (*id).into()).collect(),
            evicted_at_us: c.evicted_at.as_micros(),
        }
    }
}

impl TryFrom<pb::EvictTerminalJobs> for EvictTerminalJobs {
    type Error = ConvertError;

    fn try_from(c: pb::EvictTerminalJobs) -> Result<Self, ConvertError> {
        Ok(EvictTerminalJobs {
            jobs: c
                .jobs
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            evicted_at: timestamp(c.evicted_at_us, "EvictTerminalJobs.evicted_at_us")?,
        })
    }
}

impl From<&RenewIntervalCharges> for pb::RenewIntervalCharges {
    fn from(c: &RenewIntervalCharges) -> Self {
        pb::RenewIntervalCharges {
            renewals: c
                .renewals
                .iter()
                .map(|r| pb::IntervalRenewal {
                    attempt: Some(r.attempt.into()),
                    paid: r.paid,
                })
                .collect(),
            proposed_at_us: c.proposed_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RenewIntervalCharges> for RenewIntervalCharges {
    type Error = ConvertError;

    fn try_from(c: pb::RenewIntervalCharges) -> Result<Self, ConvertError> {
        Ok(RenewIntervalCharges {
            renewals: c
                .renewals
                .into_iter()
                .map(|r| {
                    Ok(IntervalRenewal {
                        attempt: req(r.attempt, "IntervalRenewal.attempt")?.try_into()?,
                        paid: r.paid,
                    })
                })
                .collect::<Result<_, ConvertError>>()?,
            proposed_at: timestamp(c.proposed_at_us, "RenewIntervalCharges.proposed_at_us")?,
        })
    }
}

impl From<&EvictNodes> for pb::EvictNodes {
    fn from(c: &EvictNodes) -> Self {
        pb::EvictNodes {
            nodes: c.nodes.iter().map(|id| (*id).into()).collect(),
            actor: c.actor.as_ref().map(Into::into),
            evicted_at_us: c.evicted_at.as_micros(),
        }
    }
}

impl TryFrom<pb::EvictNodes> for EvictNodes {
    type Error = ConvertError;

    fn try_from(c: pb::EvictNodes) -> Result<Self, ConvertError> {
        Ok(EvictNodes {
            nodes: c
                .nodes
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            actor: c.actor.map(Into::into),
            evicted_at: timestamp(c.evicted_at_us, "EvictNodes.evicted_at_us")?,
        })
    }
}

// ---- Authorization vocabulary (ADR 0023; shared with the snapshot's
// ClusterStateRecord) ----

impl From<&Actor> for pbcore::Actor {
    fn from(actor: &Actor) -> Self {
        pbcore::Actor {
            principal: actor.principal.clone(),
            groups: actor.groups.clone(),
            operator_cert: actor.operator_cert,
            auth_disabled: actor.auth_disabled,
        }
    }
}

impl From<pbcore::Actor> for Actor {
    fn from(actor: pbcore::Actor) -> Self {
        // Total: every wire shape is a domain value. An empty principal or a
        // duplicated group is the API layer's problem to not produce, and
        // authorization denies on it rather than failing to decode.
        Actor {
            principal: actor.principal,
            groups: actor.groups,
            operator_cert: actor.operator_cert,
            auth_disabled: actor.auth_disabled,
        }
    }
}

/// The `Role` domain enum → its closed proto enum.
pub fn role_to_pb(role: Role) -> pbcore::Role {
    match role {
        Role::Submitter => pbcore::Role::Submitter,
        Role::Operator => pbcore::Role::Operator,
        Role::Admin => pbcore::Role::Admin,
    }
}

/// The closed proto `Role` → its domain enum. Unspecified and unknown values
/// are decode failures, never a silent default: authority may not be
/// invented by a codec.
pub fn role_from_pb(value: i32, field: &'static str) -> Result<Role, ConvertError> {
    match pbcore::Role::try_from(value) {
        Ok(pbcore::Role::Submitter) => Ok(Role::Submitter),
        Ok(pbcore::Role::Operator) => Ok(Role::Operator),
        Ok(pbcore::Role::Admin) => Ok(Role::Admin),
        _ => Err(ConvertError::UnknownEnum { field, value }),
    }
}

impl From<&Binding> for pbcore::Binding {
    fn from(binding: &Binding) -> Self {
        use crate::pb::core::v1::binding as b;
        let subject = match &binding.subject {
            Subject::Group(name) => b::Subject::Group(b::Group { name: name.clone() }),
            Subject::Principal(sub) => b::Subject::Principal(b::Principal { sub: sub.clone() }),
        };
        pbcore::Binding {
            subject: Some(subject),
            role: role_to_pb(binding.role) as i32,
            scope: binding.scope.map(Into::into),
        }
    }
}

impl TryFrom<pbcore::Binding> for Binding {
    type Error = ConvertError;

    fn try_from(binding: pbcore::Binding) -> Result<Self, ConvertError> {
        use crate::pb::core::v1::binding as b;
        // An unset oneof names nobody — there is no "everyone" subject, and
        // inventing one would be a silent grant.
        let subject = match req(binding.subject, "Binding.subject")? {
            b::Subject::Group(g) => Subject::Group(g.name),
            b::Subject::Principal(p) => Subject::Principal(p.sub),
        };
        Ok(Binding {
            subject,
            role: role_from_pb(binding.role, "Binding.role")?,
            scope: binding.scope.map(TryInto::try_into).transpose()?,
        })
    }
}

/// The bindings of an `UpdateAuthorization` or a snapshot's cluster record.
///
/// Per-binding errors already name the offending field (`Binding.subject`,
/// `Binding.role`), so this adds no context of its own.
pub fn bindings_from_pb(bindings: Vec<pbcore::Binding>) -> Result<Vec<Binding>, ConvertError> {
    bindings.into_iter().map(TryInto::try_into).collect()
}

// ---- Admin / policy ----

impl From<&ConfigureQuotaEntity> for pb::ConfigureQuotaEntity {
    fn from(c: &ConfigureQuotaEntity) -> Self {
        pb::ConfigureQuotaEntity {
            entity: Some(c.entity.into()),
            parent: c.parent.map(Into::into),
            name: c.name.clone(),
            quota_ucu: c.quota.0,
            actor: c.actor.as_ref().map(Into::into),
            updated_at_us: c.updated_at.as_micros(),
            preemptible: c.preemptible,
        }
    }
}

impl TryFrom<pb::ConfigureQuotaEntity> for ConfigureQuotaEntity {
    type Error = ConvertError;

    fn try_from(c: pb::ConfigureQuotaEntity) -> Result<Self, ConvertError> {
        Ok(ConfigureQuotaEntity {
            entity: req(c.entity, "ConfigureQuotaEntity.entity")?.try_into()?,
            parent: c.parent.map(TryInto::try_into).transpose()?,
            name: c.name,
            quota: CostUnits(c.quota_ucu),
            preemptible: c.preemptible,
            actor: c.actor.map(Into::into),
            updated_at: timestamp(c.updated_at_us, "ConfigureQuotaEntity.updated_at_us")?,
        })
    }
}

impl From<&UpdatePolicy> for pb::UpdatePolicy {
    fn from(c: &UpdatePolicy) -> Self {
        pb::UpdatePolicy {
            policy: Some((&c.policy).into()),
            actor: c.actor.as_ref().map(Into::into),
            updated_at_us: c.updated_at.as_micros(),
        }
    }
}

impl TryFrom<pb::UpdatePolicy> for UpdatePolicy {
    type Error = ConvertError;

    fn try_from(c: pb::UpdatePolicy) -> Result<Self, ConvertError> {
        Ok(UpdatePolicy {
            policy: req(c.policy, "UpdatePolicy.policy")?.try_into()?,
            actor: c.actor.map(Into::into),
            updated_at: timestamp(c.updated_at_us, "UpdatePolicy.updated_at_us")?,
        })
    }
}

impl From<&UpdateAuthorization> for pb::UpdateAuthorization {
    fn from(c: &UpdateAuthorization) -> Self {
        pb::UpdateAuthorization {
            bindings: c.bindings.iter().map(Into::into).collect(),
            actor: c.actor.as_ref().map(Into::into),
            updated_at_us: c.updated_at.as_micros(),
            groups_claim: c.groups_claim.clone(),
        }
    }
}

impl TryFrom<pb::UpdateAuthorization> for UpdateAuthorization {
    type Error = ConvertError;

    fn try_from(c: pb::UpdateAuthorization) -> Result<Self, ConvertError> {
        Ok(UpdateAuthorization {
            // Shape rules the catalog assigns to apply — non-empty subjects,
            // scopes that exist, the retained unscoped admin — stay apply's,
            // so this only enforces what the wire itself cannot express.
            bindings: bindings_from_pb(c.bindings)?,
            actor: c.actor.map(Into::into),
            updated_at: timestamp(c.updated_at_us, "UpdateAuthorization.updated_at_us")?,
            // Absent = leave the claim name alone; the emptiness check is
            // apply's, beside the other shape rules.
            groups_claim: c.groups_claim,
        })
    }
}

impl From<&BumpClusterVersion> for pb::BumpClusterVersion {
    fn from(c: &BumpClusterVersion) -> Self {
        pb::BumpClusterVersion {
            to: c.to,
            actor: c.actor.as_ref().map(Into::into),
            bumped_at_us: c.bumped_at.as_micros(),
        }
    }
}

impl TryFrom<pb::BumpClusterVersion> for BumpClusterVersion {
    type Error = ConvertError;

    fn try_from(c: pb::BumpClusterVersion) -> Result<Self, ConvertError> {
        Ok(BumpClusterVersion {
            to: c.to,
            actor: c.actor.map(Into::into),
            bumped_at: timestamp(c.bumped_at_us, "BumpClusterVersion.bumped_at_us")?,
        })
    }
}

// ---- Cluster PKI / identity (ADR 0037) ----

/// The `EnrollRole` domain enum ↔ its closed proto enum. Shared with the
/// snapshot's `EnrollTokenRecord`.
pub fn enroll_role_to_pb(role: EnrollRole) -> pbcore::EnrollRole {
    match role {
        EnrollRole::Coordinator => pbcore::EnrollRole::Coordinator,
        EnrollRole::Agent => pbcore::EnrollRole::Agent,
    }
}

/// Decode an `EnrollRole` from its `i32` wire value. The enum is closed:
/// `UNSPECIFIED` and any unknown value are rejected, never defaulted.
pub fn enroll_role_from_pb(value: i32, field: &'static str) -> Result<EnrollRole, ConvertError> {
    match pbcore::EnrollRole::try_from(value) {
        Ok(pbcore::EnrollRole::Coordinator) => Ok(EnrollRole::Coordinator),
        Ok(pbcore::EnrollRole::Agent) => Ok(EnrollRole::Agent),
        _ => Err(ConvertError::UnknownEnum { field, value }),
    }
}

impl From<&RevokedIdentity> for pbcore::RevokedIdentity {
    fn from(identity: &RevokedIdentity) -> Self {
        use crate::pb::core::v1::revoked_identity as ri;
        let identity = match identity {
            RevokedIdentity::Machine(m) => ri::Identity::Machine((*m).into()),
            RevokedIdentity::Node(n) => ri::Identity::Node((*n).into()),
        };
        pbcore::RevokedIdentity {
            identity: Some(identity),
        }
    }
}

impl TryFrom<pbcore::RevokedIdentity> for RevokedIdentity {
    type Error = ConvertError;

    fn try_from(identity: pbcore::RevokedIdentity) -> Result<Self, ConvertError> {
        use crate::pb::core::v1::revoked_identity as ri;
        Ok(match req(identity.identity, "RevokedIdentity.identity")? {
            ri::Identity::Machine(m) => RevokedIdentity::Machine(m.try_into()?),
            ri::Identity::Node(n) => RevokedIdentity::Node(n.try_into()?),
        })
    }
}

impl From<&RecordCaCertificate> for pb::RecordCaCertificate {
    fn from(c: &RecordCaCertificate) -> Self {
        pb::RecordCaCertificate {
            cert_pem: c.bundle.pem().to_string(),
            staged_root_serial: c.staged_root_serial.clone(),
            recorded_at_us: c.recorded_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RecordCaCertificate> for RecordCaCertificate {
    type Error = ConvertError;

    fn try_from(c: pb::RecordCaCertificate) -> Result<Self, ConvertError> {
        Ok(RecordCaCertificate {
            // The wire carries a plain string; the domain refuses anything but
            // certificate blocks here, before the command can be proposed.
            bundle: CaCertBundle::parse(c.cert_pem).map_err(|_| ConvertError::Invalid {
                field: "RecordCaCertificate.cert_pem",
                reason: "not a sequence of X.509 CA certificate PEM blocks",
            })?,
            // An empty/absent staged_root_serial decodes as `None`.
            staged_root_serial: c.staged_root_serial.filter(|s| !s.is_empty()),
            recorded_at: timestamp(c.recorded_at_us, "RecordCaCertificate.recorded_at_us")?,
        })
    }
}

impl From<&BindMachineIdentity> for pb::BindMachineIdentity {
    fn from(c: &BindMachineIdentity) -> Self {
        pb::BindMachineIdentity {
            machine: Some(c.machine.into()),
            raft_node_id: c.raft_node_id,
            address: c.address.clone(),
            bound_at_us: c.bound_at.as_micros(),
        }
    }
}

impl TryFrom<pb::BindMachineIdentity> for BindMachineIdentity {
    type Error = ConvertError;

    fn try_from(c: pb::BindMachineIdentity) -> Result<Self, ConvertError> {
        Ok(BindMachineIdentity {
            machine: req(c.machine, "BindMachineIdentity.machine")?.try_into()?,
            raft_node_id: c.raft_node_id,
            address: c.address,
            bound_at: timestamp(c.bound_at_us, "BindMachineIdentity.bound_at_us")?,
        })
    }
}

impl From<&MintEnrollToken> for pb::MintEnrollToken {
    fn from(c: &MintEnrollToken) -> Self {
        pb::MintEnrollToken {
            token: Some(c.token.into()),
            hash: c.hash.clone(),
            role: enroll_role_to_pb(c.role) as i32,
            label: c.label.clone(),
            expires_at_us: c.expires_at.map(|t| t.as_micros()),
            minted_at_us: c.minted_at.as_micros(),
        }
    }
}

impl TryFrom<pb::MintEnrollToken> for MintEnrollToken {
    type Error = ConvertError;

    fn try_from(c: pb::MintEnrollToken) -> Result<Self, ConvertError> {
        Ok(MintEnrollToken {
            token: req(c.token, "MintEnrollToken.token")?.try_into()?,
            hash: c.hash,
            role: enroll_role_from_pb(c.role, "MintEnrollToken.role")?,
            label: c.label,
            expires_at: c
                .expires_at_us
                .map(|us| timestamp(us, "MintEnrollToken.expires_at_us"))
                .transpose()?,
            minted_at: timestamp(c.minted_at_us, "MintEnrollToken.minted_at_us")?,
        })
    }
}

impl From<&RevokeEnrollToken> for pb::RevokeEnrollToken {
    fn from(c: &RevokeEnrollToken) -> Self {
        pb::RevokeEnrollToken {
            token: Some(c.token.into()),
            revoked_at_us: c.revoked_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RevokeEnrollToken> for RevokeEnrollToken {
    type Error = ConvertError;

    fn try_from(c: pb::RevokeEnrollToken) -> Result<Self, ConvertError> {
        Ok(RevokeEnrollToken {
            token: req(c.token, "RevokeEnrollToken.token")?.try_into()?,
            revoked_at: timestamp(c.revoked_at_us, "RevokeEnrollToken.revoked_at_us")?,
        })
    }
}

impl From<&RevokeIdentity> for pb::RevokeIdentity {
    fn from(c: &RevokeIdentity) -> Self {
        pb::RevokeIdentity {
            identity: Some((&c.identity).into()),
            revoked_at_us: c.revoked_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RevokeIdentity> for RevokeIdentity {
    type Error = ConvertError;

    fn try_from(c: pb::RevokeIdentity) -> Result<Self, ConvertError> {
        Ok(RevokeIdentity {
            identity: req(c.identity, "RevokeIdentity.identity")?.try_into()?,
            revoked_at: timestamp(c.revoked_at_us, "RevokeIdentity.revoked_at_us")?,
        })
    }
}

impl From<&ConfirmKeyPossession> for pb::ConfirmKeyPossession {
    fn from(c: &ConfirmKeyPossession) -> Self {
        pb::ConfirmKeyPossession {
            raft_node_id: c.raft_node_id,
            confirmed_at_us: c.confirmed_at.as_micros(),
        }
    }
}

impl TryFrom<pb::ConfirmKeyPossession> for ConfirmKeyPossession {
    type Error = ConvertError;

    fn try_from(c: pb::ConfirmKeyPossession) -> Result<Self, ConvertError> {
        Ok(ConfirmKeyPossession {
            raft_node_id: c.raft_node_id,
            confirmed_at: timestamp(c.confirmed_at_us, "ConfirmKeyPossession.confirmed_at_us")?,
        })
    }
}

impl From<&RebindMachineAddress> for pb::RebindMachineAddress {
    fn from(c: &RebindMachineAddress) -> Self {
        pb::RebindMachineAddress {
            raft_node_id: c.raft_node_id,
            address: c.address.clone(),
            rebound_at_us: c.rebound_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RebindMachineAddress> for RebindMachineAddress {
    type Error = ConvertError;

    fn try_from(c: pb::RebindMachineAddress) -> Result<Self, ConvertError> {
        Ok(RebindMachineAddress {
            raft_node_id: c.raft_node_id,
            address: c.address,
            rebound_at: timestamp(c.rebound_at_us, "RebindMachineAddress.rebound_at_us")?,
        })
    }
}

impl From<&RetireMachineBinding> for pb::RetireMachineBinding {
    fn from(c: &RetireMachineBinding) -> Self {
        pb::RetireMachineBinding {
            machine: Some(c.machine.into()),
            retired_at_us: c.retired_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RetireMachineBinding> for RetireMachineBinding {
    type Error = ConvertError;

    fn try_from(c: pb::RetireMachineBinding) -> Result<Self, ConvertError> {
        Ok(RetireMachineBinding {
            machine: req(c.machine, "RetireMachineBinding.machine")?.try_into()?,
            retired_at: timestamp(c.retired_at_us, "RetireMachineBinding.retired_at_us")?,
        })
    }
}

impl From<&RecordKeyTransferIntent> for pb::RecordKeyTransferIntent {
    fn from(c: &RecordKeyTransferIntent) -> Self {
        pb::RecordKeyTransferIntent {
            raft_node_id: c.raft_node_id,
            intended_at_us: c.intended_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RecordKeyTransferIntent> for RecordKeyTransferIntent {
    type Error = ConvertError;

    fn try_from(c: pb::RecordKeyTransferIntent) -> Result<Self, ConvertError> {
        Ok(RecordKeyTransferIntent {
            raft_node_id: c.raft_node_id,
            intended_at: timestamp(c.intended_at_us, "RecordKeyTransferIntent.intended_at_us")?,
        })
    }
}

impl From<&RecordStagedKeyTransferIntent> for pb::RecordStagedKeyTransferIntent {
    fn from(c: &RecordStagedKeyTransferIntent) -> Self {
        pb::RecordStagedKeyTransferIntent {
            raft_node_id: c.raft_node_id,
            root_serial: c.root_serial.clone(),
            intended_at_us: c.intended_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RecordStagedKeyTransferIntent> for RecordStagedKeyTransferIntent {
    type Error = ConvertError;

    fn try_from(c: pb::RecordStagedKeyTransferIntent) -> Result<Self, ConvertError> {
        Ok(RecordStagedKeyTransferIntent {
            raft_node_id: c.raft_node_id,
            root_serial: c.root_serial,
            intended_at: timestamp(
                c.intended_at_us,
                "RecordStagedKeyTransferIntent.intended_at_us",
            )?,
        })
    }
}

impl From<&ConfirmStagedKeyPossession> for pb::ConfirmStagedKeyPossession {
    fn from(c: &ConfirmStagedKeyPossession) -> Self {
        pb::ConfirmStagedKeyPossession {
            raft_node_id: c.raft_node_id,
            root_serial: c.root_serial.clone(),
            confirmed_at_us: c.confirmed_at.as_micros(),
        }
    }
}

impl TryFrom<pb::ConfirmStagedKeyPossession> for ConfirmStagedKeyPossession {
    type Error = ConvertError;

    fn try_from(c: pb::ConfirmStagedKeyPossession) -> Result<Self, ConvertError> {
        Ok(ConfirmStagedKeyPossession {
            raft_node_id: c.raft_node_id,
            root_serial: c.root_serial,
            confirmed_at: timestamp(
                c.confirmed_at_us,
                "ConfirmStagedKeyPossession.confirmed_at_us",
            )?,
        })
    }
}

impl From<&RecordEnrolledIdentity> for pb::RecordEnrolledIdentity {
    fn from(c: &RecordEnrolledIdentity) -> Self {
        pb::RecordEnrolledIdentity {
            machine: Some(c.machine.into()),
            recorded_at_us: c.recorded_at.as_micros(),
        }
    }
}

impl TryFrom<pb::RecordEnrolledIdentity> for RecordEnrolledIdentity {
    type Error = ConvertError;

    fn try_from(c: pb::RecordEnrolledIdentity) -> Result<Self, ConvertError> {
        Ok(RecordEnrolledIdentity {
            machine: req(c.machine, "RecordEnrolledIdentity.machine")?.try_into()?,
            recorded_at: timestamp(c.recorded_at_us, "RecordEnrolledIdentity.recorded_at_us")?,
        })
    }
}

// ---- Replicated policy (shared with the snapshot's ClusterStateRecord) ----

impl From<&PolicyConfig> for pbcore::PolicyConfig {
    fn from(policy: &PolicyConfig) -> Self {
        pbcore::PolicyConfig {
            cost_weights: Some((&policy.cost_weights).into()),
            decay: Some(policy.decay.into()),
            penalty_exponent_milli: policy.penalty_exponent_milli,
            priority_multipliers: multipliers_to_pb(&policy.priority_multipliers),
            accrual_limit: policy.accrual_limit,
            terminal_retention_us: policy.terminal_retention.as_micros(),
            node_retention_us: Some(policy.node_retention.as_micros()),
            abort_grace_us: policy.abort_grace.as_micros(),
            unbounded_runtime_multiplier_q32_32: Some(policy.unbounded_runtime_multiplier.0),
            refund_fraction_milli: Some(policy.refund_fraction_milli),
            groups_claim: Some(policy.groups_claim.clone()),
            unbounded_charge_interval_s: Some(policy.unbounded_charge_interval_s),
            preemptible_multiplier_q32_32: Some(policy.preemptible_multiplier.0),
            preemption_notice_floor_us: Some(policy.preemption_notice_floor.as_micros()),
            preemption_notice_cap_us: Some(policy.preemption_notice_cap.as_micros()),
            drain_cleanup_margin_us: Some(policy.drain_cleanup_margin.as_micros()),
        }
    }
}

impl TryFrom<pbcore::PolicyConfig> for PolicyConfig {
    type Error = ConvertError;

    fn try_from(policy: pbcore::PolicyConfig) -> Result<Self, ConvertError> {
        Ok(PolicyConfig {
            cost_weights: req(policy.cost_weights, "PolicyConfig.cost_weights")?.try_into()?,
            decay: req(policy.decay, "PolicyConfig.decay")?.into(),
            penalty_exponent_milli: policy.penalty_exponent_milli,
            priority_multipliers: multipliers_from_pb(policy.priority_multipliers)?,
            accrual_limit: policy.accrual_limit,
            // Absent decodes to the documented 30-minute default, following
            // fields 9–12. A zero interval is policy's to reject, not the
            // codec's, like the retention windows below.
            unbounded_charge_interval_s: policy
                .unbounded_charge_interval_s
                .unwrap_or(DEFAULT_UNBOUNDED_CHARGE_INTERVAL_S),
            // Signed on the wire and signed in the domain, so this is total;
            // a nonsensical (negative) retention is policy's to validate, not
            // the codec's.
            terminal_retention: Duration::from_micros(policy.terminal_retention_us),
            abort_grace: Duration::from_micros(policy.abort_grace_us),
            // Absent decodes to the documented 24 h default, following
            // fields 9–11 above.
            node_retention: policy
                .node_retention_us
                .map_or(Duration::from_hours(24), Duration::from_micros),
            // Absent (a policy written by a pre-0029 coordinator) decodes to
            // the neutral values, reproducing today's behaviour — not the new
            // PolicyConfig::default() knobs, which only fresh policies get.
            unbounded_runtime_multiplier: policy
                .unbounded_runtime_multiplier_q32_32
                .map_or(PriorityMultiplier::ONE, PriorityMultiplier),
            refund_fraction_milli: policy.refund_fraction_milli.unwrap_or(1000),
            // Absent decodes to the documented default, following fields 9
            // and 10 above.
            groups_claim: policy
                .groups_claim
                .unwrap_or_else(|| DEFAULT_GROUPS_CLAIM.to_string()),
            // ADR 0044 §1: absent decodes to the documented defaults,
            // following fields 9–12 above.
            preemptible_multiplier: policy
                .preemptible_multiplier_q32_32
                .map_or(DEFAULT_PREEMPTIBLE_MULTIPLIER, PriorityMultiplier),
            preemption_notice_floor: policy
                .preemption_notice_floor_us
                .map_or(DEFAULT_PREEMPTION_NOTICE_FLOOR, Duration::from_micros),
            preemption_notice_cap: policy
                .preemption_notice_cap_us
                .map_or(DEFAULT_PREEMPTION_NOTICE_CAP, Duration::from_micros),
            // ADR 0044 §5: absent decodes to the documented default.
            drain_cleanup_margin: policy
                .drain_cleanup_margin_us
                .map_or(DEFAULT_DRAIN_CLEANUP_MARGIN, Duration::from_micros),
        })
    }
}
