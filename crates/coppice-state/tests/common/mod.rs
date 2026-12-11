//! Shared fixtures for the state-machine tests: deterministic ids, command
//! builders, and a canonical bootstrapped cluster.

#![allow(dead_code)]

use std::collections::BTreeMap;

use coppice_core::bytes::ByteSize;
use coppice_core::id::{AllocationId, AttemptId, GroupId, JobId, NodeId, QuotaEntityId};
use coppice_core::job::{Job, RetryPolicy};
use coppice_core::node::Drain;
use coppice_core::quota::{CostUnits, CostWeights, PriorityClass, PriorityMultiplier};
use coppice_core::resource::Resources;
use coppice_core::time::{Duration, Timestamp};
use coppice_state::authz::{Actor, Binding, Role, Subject};
use coppice_state::command::{
    AbortJobs, AllocationSpec, BumpClusterVersion, CommitPlacements, ConfigureQuotaEntity,
    DispatchAttempt, EvictNodes, IntervalRenewal, JobAbort, JobSubmission, Placement,
    RecordAttemptExited, RecordAttemptOutcome, RecordAttemptStarted, RegisterNode,
    RenewIntervalCharges, SetNodeDrain, SetNodeDraining, SubmitJobs, UpdateAuthorization,
    UpdatePolicy,
};
use coppice_state::{Applied, Command, PolicyConfig, StateMachine};
use uuid::Uuid;

/// A plausible base wall-clock instant in µs; tests offset from here and wrap
/// the result in [`ts`]. Kept as raw µs (rather than a `Timestamp` constant)
/// because `Timestamp` has no const constructor — the range check is a
/// runtime one.
pub const TS_US: i64 = 1_760_000_000_000_000;

/// A fixture instant. Test offsets stay within days of [`TS_US`], so the
/// range check cannot fire.
pub fn ts(micros: i64) -> Timestamp {
    Timestamp::from_micros(micros).expect("fixture timestamps are in range")
}

/// The base instant as a [`Timestamp`] — the common case of `ts(TS_US)`.
pub fn base_ts() -> Timestamp {
    ts(TS_US)
}

pub const ROOT: QuotaEntityId = QuotaEntityId(Uuid::from_u128(0xEE));

/// A fixture job id: a valid UUIDv7 minted at [`TS_US`] (ADR 0026 admits
/// only v7 ids near their `submitted_at`), ordered by `n`.
pub fn jid(n: u128) -> JobId {
    JobId::v7_at(
        base_ts(),
        u64::try_from(n).expect("fixture job numbers fit in u64"),
    )
}
pub fn nid(n: u128) -> NodeId {
    NodeId(Uuid::from_u128(n))
}
pub fn aid(n: u128) -> AttemptId {
    AttemptId(Uuid::from_u128(n))
}
pub fn alid(n: u128) -> AllocationId {
    AllocationId(Uuid::from_u128(n))
}
pub fn qid(n: u128) -> QuotaEntityId {
    QuotaEntityId(Uuid::from_u128(n))
}

pub fn apply_ok(sm: &mut StateMachine, cmd: Command) -> Applied {
    match sm.apply(&cmd) {
        Ok(applied) => {
            // A submission whose job was refused applied, but did not do
            // what the caller expected (ADR 0048: refusals are per job).
            for outcome in &applied.jobs {
                if let coppice_state::JobOutcome::Refused(reason) = outcome {
                    panic!("expected accept, got a refused job {reason}: {cmd:?}");
                }
            }
            applied
        }
        Err(reason) => panic!("expected accept, got rejection {reason}: {cmd:?}"),
    }
}

/// The reference calibration from ADR 0019's tests: 1 core-second = 1 CU.
pub fn test_weights() -> CostWeights {
    CostWeights {
        per_cpu_milli_second: 1000 << 32,
        per_memory_byte_second: 1_000_000,
        per_disk_byte_second: 62_500,
    }
}

pub fn test_policy(accrual_limit: u32) -> PolicyConfig {
    PolicyConfig {
        cost_weights: test_weights(),
        accrual_limit,
        ..PolicyConfig::default()
    }
}

pub fn cpu(millis: u64) -> Resources {
    Resources {
        cpu_millis: millis,
        memory: ByteSize::ZERO,
        disk: ByteSize::ZERO,
    }
}

pub fn update_policy_cmd(policy: PolicyConfig) -> Command {
    Command::UpdatePolicy(UpdatePolicy {
        policy,
        updated_at: base_ts(),
        actor: None,
    })
}

/// A grammar-valid name unique to `entity` (ADR 0045), so fixtures that
/// hang several entities off one parent never trip the sibling-clash rule.
pub fn entity_name(entity: QuotaEntityId) -> String {
    format!("e{}", entity.0.simple())
}

pub fn configure_entity_cmd(entity: QuotaEntityId, parent: Option<QuotaEntityId>) -> Command {
    Command::ConfigureQuotaEntity(ConfigureQuotaEntity {
        entity,
        parent,
        name: entity_name(entity),
        quota: CostUnits(1_000_000_000_000),
        updated_at: base_ts(),
        actor: None,
        preemptible: None,
    })
}

pub fn register_node_cmd(node: NodeId, capacity: Resources, at: Timestamp) -> Command {
    Command::RegisterNode(RegisterNode {
        node,
        capacity,
        labels: BTreeMap::new(),
        registered_at: at,
        service_addr: None,
        host_facts: None,
        detected_capacity: None,
        draining: false,
        preemptible_only: false,
        interruption_deadline: None,
    })
}

/// [`register_node_cmd`] whose report carries the agent's own shutdown
/// announcement (ADR 0041): `draining = true` blocks placements without
/// touching the operator's drain, and `false` clears a previous announcement.
pub fn register_node_cmd_draining(
    node: NodeId,
    capacity: Resources,
    at: Timestamp,
    draining: bool,
) -> Command {
    match register_node_cmd(node, capacity, at) {
        Command::RegisterNode(c) => Command::RegisterNode(RegisterNode { draining, ..c }),
        other => other,
    }
}

/// [`register_node_cmd`] plus the display-only host description, for the tests
/// that care how those fields survive re-registration. `detected_capacity`
/// mirrors `capacity` here — the un-overridden case, which keeps the fixture
/// about the overwrite rule rather than about override arithmetic.
pub fn register_node_cmd_with_host(
    node: NodeId,
    capacity: Resources,
    at: Timestamp,
    host_facts: Option<coppice_core::node::HostFacts>,
) -> Command {
    Command::RegisterNode(RegisterNode {
        node,
        capacity,
        labels: BTreeMap::new(),
        registered_at: at,
        service_addr: None,
        detected_capacity: host_facts.as_ref().map(|_| capacity),
        host_facts,
        draining: false,
        preemptible_only: false,
        interruption_deadline: None,
    })
}

pub fn submit_cmd(
    job: JobId,
    requests: Resources,
    max_runtime_s: Option<i64>,
    retry: RetryPolicy,
) -> Command {
    submit_cmd_with_env(job, requests, max_runtime_s, retry, Default::default())
}

/// `submit_cmd` with an explicit environment overlay, for the cases that
/// exercise the submit-time `env` check and the ADR 0026 identity.
pub fn submit_cmd_with_env(
    job: JobId,
    requests: Resources,
    max_runtime_s: Option<i64>,
    retry: RetryPolicy,
    env: coppice_core::env::JobEnv,
) -> Command {
    submit_cmd_full(job, requests, max_runtime_s, retry, env, Default::default())
}

/// `submit_cmd_with_env` with an explicit `[preemption]` table (ADR 0044).
pub fn submit_cmd_full(
    job: JobId,
    requests: Resources,
    max_runtime_s: Option<i64>,
    retry: RetryPolicy,
    env: coppice_core::env::JobEnv,
    preemption: coppice_core::preemption::PreemptionSpec,
) -> Command {
    Command::SubmitJobs(SubmitJobs {
        jobs: vec![JobSubmission {
            job: Job {
                id: job,
                image: "registry/img:latest".into(),
                command: vec!["run".into()],
                entrypoint: None,
                requests,
                priority: PriorityClass(0),
                max_runtime: max_runtime_s.map(Duration::from_secs),
                quota_entity: ROOT,
                retry,
                abort_requested: None,
                submitted_by: None,
                metadata: Default::default(),
                env,
                preemption,
            },
            multiplier: PriorityMultiplier::ONE,
        }],
        submitted_at: base_ts(),
        actor: None,
    })
}

/// The `SubmitJobs` inside a command built by the `submit_cmd*` helpers.
pub fn submit_mut(cmd: &mut Command) -> &mut SubmitJobs {
    match cmd {
        Command::SubmitJobs(c) => c,
        other => panic!("not a submission: {other:?}"),
    }
}

/// The one job of a command built by the `submit_cmd*` helpers.
pub fn job_mut(cmd: &mut Command) -> &mut Job {
    &mut submit_mut(cmd).jobs[0].job
}

/// Apply a one-job submission and report a refusal of its job as an `Err`
/// carrying the job's reason (ADR 0048: a refused job is a per-job outcome of
/// an applied command, not a rejection of the command). Whole-command
/// rejections pass through unchanged.
pub fn apply_job(
    sm: &mut StateMachine,
    cmd: &Command,
) -> Result<Applied, coppice_state::RejectionReason> {
    let applied = sm.apply(cmd)?;
    match applied.jobs.as_slice() {
        [coppice_state::JobOutcome::Refused(reason)] => Err(reason.clone()),
        _ => Ok(applied),
    }
}

/// What a one-job submission applies as when its job is an idempotent repeat
/// (ADR 0026): no events, and the one job reported as already submitted.
pub fn already_submitted() -> Applied {
    Applied {
        events: Vec::new(),
        jobs: vec![coppice_state::JobOutcome::AlreadySubmitted],
    }
}

pub fn placement(
    job: JobId,
    attempt: AttemptId,
    alloc: AllocationId,
    node: NodeId,
    requested: Resources,
) -> Placement {
    Placement {
        job,
        attempt,
        group: GroupId(job.0),
        allocations: vec![AllocationSpec {
            id: alloc,
            node,
            requested,
        }],
        preemptions: vec![],
    }
}

pub fn place_cmd(p: Placement, at: Timestamp) -> Command {
    Command::CommitPlacements(CommitPlacements {
        expected_version: 0,
        revocations: vec![],
        placements: vec![p],
        proposed_at: at,
    })
}

pub fn dispatch_cmd(attempt: AttemptId, at: Timestamp) -> Command {
    Command::DispatchAttempt(DispatchAttempt {
        attempt,
        dispatched_at: at,
    })
}

pub fn started_cmd(attempt: AttemptId, at: Timestamp) -> Command {
    Command::RecordAttemptStarted(RecordAttemptStarted {
        attempt,
        observed_at: at,
    })
}

pub fn exited_cmd(attempt: AttemptId, at: Timestamp) -> Command {
    Command::RecordAttemptExited(RecordAttemptExited {
        attempt,
        observed_at: at,
    })
}

pub fn outcome_cmd(
    attempt: AttemptId,
    outcome: coppice_core::attempt::AttemptOutcome,
    runtime_s: i64,
    at: Timestamp,
) -> Command {
    Command::RecordAttemptOutcome(RecordAttemptOutcome {
        attempt,
        outcome,
        actual_runtime: Duration::from_secs(runtime_s),
        observed_at: at,
    })
}

pub fn renew_cmd(renewals: Vec<(AttemptId, u32)>, at: Timestamp) -> Command {
    Command::RenewIntervalCharges(RenewIntervalCharges {
        renewals: renewals
            .into_iter()
            .map(|(attempt, paid)| IntervalRenewal { attempt, paid })
            .collect(),
        proposed_at: at,
    })
}

pub fn abort_cmd(job: JobId, at: Timestamp) -> Command {
    Command::AbortJobs(AbortJobs {
        jobs: vec![JobAbort {
            job,
            reason: Some("test".into()),
        }],
        requested_at: at,
        actor: None,
    })
}

// ---- Authorization fixtures (ADR 0023) ----

/// An ordinary authenticated principal carrying no groups.
pub fn actor(principal: &str) -> Actor {
    Actor {
        principal: principal.into(),
        ..Actor::default()
    }
}

/// An authenticated principal whose token carries `groups`.
pub fn actor_in(principal: &str, groups: &[&str]) -> Actor {
    Actor {
        principal: principal.into(),
        groups: groups.iter().map(|g| (*g).to_string()).collect(),
        ..Actor::default()
    }
}

/// A request authenticated by an operator certificate — implicit unscoped
/// admin, outside the bindings list.
pub fn operator_cert(cn: &str) -> Actor {
    Actor {
        principal: format!("cert:{cn}"),
        operator_cert: true,
        ..Actor::default()
    }
}

pub fn group_binding(name: &str, role: Role, scope: Option<QuotaEntityId>) -> Binding {
    Binding {
        subject: Subject::Group(name.into()),
        role,
        scope,
    }
}

pub fn principal_binding(sub: &str, role: Role, scope: Option<QuotaEntityId>) -> Binding {
    Binding {
        subject: Subject::Principal(sub.into()),
        role,
        scope,
    }
}

/// Attach an actor to an actor-carrying command, so the plain builders above
/// serve both the internal-proposer and the API-originated cases.
///
/// Exhaustive over the arms that take one: a new actor-carrying command
/// fails to compile here rather than silently applying unauthorized.
pub fn with_actor(command: Command, actor: Actor) -> Command {
    match command {
        Command::SubmitJobs(c) => Command::SubmitJobs(SubmitJobs {
            actor: Some(actor),
            ..c
        }),
        Command::AbortJobs(c) => Command::AbortJobs(AbortJobs {
            actor: Some(actor),
            ..c
        }),
        Command::SetNodeDrain(c) => Command::SetNodeDrain(SetNodeDrain {
            actor: Some(actor),
            ..c
        }),
        Command::EvictNodes(c) => Command::EvictNodes(EvictNodes {
            actor: Some(actor),
            ..c
        }),
        Command::ConfigureQuotaEntity(c) => Command::ConfigureQuotaEntity(ConfigureQuotaEntity {
            actor: Some(actor),
            ..c
        }),
        Command::UpdatePolicy(c) => Command::UpdatePolicy(UpdatePolicy {
            actor: Some(actor),
            ..c
        }),
        Command::UpdateAuthorization(c) => Command::UpdateAuthorization(UpdateAuthorization {
            actor: Some(actor),
            ..c
        }),
        Command::BumpClusterVersion(c) => Command::BumpClusterVersion(BumpClusterVersion {
            actor: Some(actor),
            ..c
        }),
        other => panic!("{other:?} carries no actor"),
    }
}

pub fn update_authorization_cmd(bindings: Vec<Binding>) -> Command {
    Command::UpdateAuthorization(UpdateAuthorization {
        bindings,
        actor: None,
        updated_at: base_ts(),
        groups_claim: None,
    })
}

/// The same, plus the optional `groups_claim` rename the command carries so
/// that a claim change and a binding change land at one log position.
pub fn update_authorization_cmd_with_claim(bindings: Vec<Binding>, claim: &str) -> Command {
    Command::UpdateAuthorization(UpdateAuthorization {
        bindings,
        actor: None,
        updated_at: base_ts(),
        groups_claim: Some(claim.to_string()),
    })
}

/// Drain `node` (ADR 0044 §5), stamped at [`base_ts`].
pub fn drain_cmd(node: NodeId) -> Command {
    drain_cmd_at(node, base_ts())
}

/// Drain `node` with the drain and the command both stamped `at`.
pub fn drain_cmd_at(node: NodeId, at: Timestamp) -> Command {
    Command::SetNodeDrain(SetNodeDrain {
        node,
        drain: Some(Drain {
            requested_at: at,
            deadline: None,
        }),
        actor: None,
        updated_at: at,
    })
}

/// Drain `node` with a deadline (ADR 0044 §5), the command received `at`.
pub fn deadline_drain_cmd_at(node: NodeId, at: Timestamp, deadline: Timestamp) -> Command {
    Command::SetNodeDrain(SetNodeDrain {
        node,
        drain: Some(Drain {
            requested_at: at,
            deadline: Some(deadline),
        }),
        actor: None,
        updated_at: at,
    })
}

/// Clear `node`'s drain.
pub fn undrain_cmd(node: NodeId) -> Command {
    Command::SetNodeDrain(SetNodeDrain {
        node,
        drain: None,
        actor: None,
        updated_at: base_ts(),
    })
}

/// Remove node records (ADR 0041). Actor-less here: [`with_actor`] attaches
/// one for the authorization tests.
pub fn evict_nodes_cmd(nodes: Vec<NodeId>) -> Command {
    Command::EvictNodes(EvictNodes {
        nodes,
        actor: None,
        evicted_at: base_ts(),
    })
}

/// The agent's own shutdown announcement (ADR 0041), machine-proposed: no
/// actor, and it never writes the operator's drain.
pub fn set_draining_cmd(node: NodeId, draining: bool) -> Command {
    Command::SetNodeDraining(SetNodeDraining {
        node,
        draining,
        at: base_ts(),
        interruption_deadline: None,
    })
}

pub fn bump_version_cmd(to: u32) -> Command {
    Command::BumpClusterVersion(BumpClusterVersion {
        to,
        actor: None,
        bumped_at: base_ts(),
    })
}

/// A bootstrapped cluster: root quota entity, reference cost weights, one
/// 10-core node (`nid(1)`).
pub fn setup() -> StateMachine {
    let mut sm = StateMachine::default();
    apply_ok(&mut sm, configure_entity_cmd(ROOT, None));
    apply_ok(&mut sm, update_policy_cmd(test_policy(4)));
    apply_ok(&mut sm, register_node_cmd(nid(1), cpu(10_000), base_ts()));
    sm
}
