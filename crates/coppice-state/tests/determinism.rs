//! The determinism property-test harness.
//!
//! Generates valid-ish command sequences — interleaved per-job lifecycle
//! chains plus cluster-level commands, so sequences reach deep states while
//! still producing plenty of rejections — and asserts the apply contract's
//! replay guarantees:
//!
//! - **Replica equivalence**: the same sequence into two `StateMachine`s
//!   yields identical apply results and identical final state.
//! - **Snapshot equivalence**: apply k commands, roundtrip the state through
//!   encoded proto snapshot records (the ADR 0018 payload path), apply the
//!   rest — indistinguishable from applying everything on the original.
//!
//! Rejections are as much a part of the contract as acceptances: a rejected
//! command must be a deterministic no-op on every replica, so generated
//! sequences deliberately include stale, duplicate, and invalid commands.

mod common;

use std::collections::BTreeMap;

use common::*;
use coppice_core::attempt::{AttemptOutcome, PreemptReason};
use coppice_core::bytes::ByteSize;
use coppice_core::env::JobEnv;
use coppice_core::job::RetryPolicy;
use coppice_core::metadata::JobMetadata;
use coppice_core::node::Drain;
use coppice_core::preemption::{NoticeSignal, PreemptionSpec};
use coppice_core::quota::{CostUnits, PriorityClass, PriorityMultiplier};
use coppice_core::resource::Resources;
use coppice_core::time::{Duration, Timestamp};
use coppice_proto::convert::{state_from_records, state_to_records, StateRecords};
use coppice_state::authz::{Binding, Role, Subject};
use coppice_state::command::{
    BumpClusterVersion, ConfigureQuotaEntity, DeclareNodeLost, EvictNodes, EvictTerminalJobs,
    Eviction, EvictionRule, IntervalRenewal, JobMetadataUpdate, LostAttempt, ReconcileNode,
    RecordAttemptNotified, RegisterNode, RenewIntervalCharges, SetNodeDrain, SetNodeDraining,
    SubmitJobs, UpdateAuthorization, UpdateJobMetadata,
};
use coppice_state::{Command, StateMachine};
use proptest::prelude::*;

const MAX_JOBS: u64 = 5;
const NODES: u64 = 3;

fn node_of(ix: usize) -> coppice_core::id::NodeId {
    nid(1 + (ix as u128 % NODES as u128))
}

fn arb_ts() -> impl Strategy<Value = Timestamp> {
    // A day's spread around the fixture base, deliberately not monotone:
    // the clock-skew clamp must make regressed timestamps harmless.
    ((TS_US - 43_200_000_000)..(TS_US + 43_200_000_000)).prop_map(ts)
}

fn arb_outcome() -> impl Strategy<Value = AttemptOutcome> {
    prop_oneof![
        Just(AttemptOutcome::Exited { code: 0 }),
        Just(AttemptOutcome::Exited { code: 1 }),
        Just(AttemptOutcome::MemoryLimitExceeded),
        Just(AttemptOutcome::RuntimeLimitExceeded),
        Just(AttemptOutcome::DiskLimitExceeded),
        Just(AttemptOutcome::Aborted),
        Just(AttemptOutcome::PullFailed { user_error: true }),
        Just(AttemptOutcome::StartFailed { user_error: false }),
        Just(AttemptOutcome::NodeLost),
        Just(AttemptOutcome::AgentError),
        arb_reason().prop_map(|reason| AttemptOutcome::Preempted { reason }),
    ]
}

fn arb_reason() -> impl Strategy<Value = PreemptReason> {
    prop_oneof![
        Just(PreemptReason::Interruption),
        Just(PreemptReason::Drain),
        (0u128..MAX_JOBS as u128).prop_map(|j| PreemptReason::Priority {
            for_job: jid(1_000 + j)
        }),
        (0u128..MAX_JOBS as u128).prop_map(|j| PreemptReason::Relocation {
            for_job: jid(1_000 + j)
        }),
    ]
}

/// Up to three delivered notices (ADR 0044 §3) for one attempt, each with
/// its splice position in the chain: more than one exercises the
/// earlier-only deadline rule, and a position outside `Running` the stale
/// rejection.
fn arb_notices() -> impl Strategy<Value = Vec<(usize, PreemptReason, i64, i64, Timestamp)>> {
    proptest::collection::vec(
        (0usize..=6, arb_reason(), 0i64..900, 0i64..120, arb_ts()),
        0..3,
    )
}

/// An arbitrary metadata map: a few short string keys and values, all
/// inside the ADR 0042 limits so the command is accepted rather than always
/// rejected. The empty value is in range, since it is a legal one.
fn arb_metadata() -> impl Strategy<Value = JobMetadata> {
    proptest::collection::btree_map("[a-z._:/-]{1,6}", "[a-z ]{0,8}", 0..4)
}

/// An arbitrary environment overlay, inside the limits so the submission is
/// accepted rather than always rejected. Env is fixed at submission, so it
/// varies the *submitted spec* rather than splicing a command into the
/// chain — what it proves is that the apply-time re-check and the ADR 0026
/// identity comparison are themselves deterministic.
fn arb_env() -> impl Strategy<Value = JobEnv> {
    proptest::collection::btree_map("[A-Z_][A-Z0-9_]{0,5}", "[a-z ]{0,8}", 0..4)
}

/// An arbitrary `[preemption]` table (ADR 0044 §1). The notice ranges past
/// the default 5 min cap and below the floor, so some submissions are
/// refused by apply's bounds re-check and some leave the notice for apply to
/// resolve — all of it must be deterministic.
fn arb_preemption() -> impl Strategy<Value = PreemptionSpec> {
    (
        any::<bool>(),
        proptest::option::of(0i64..600),
        0usize..NoticeSignal::ALL.len(),
    )
        .prop_map(|(preemptible, notice_s, sig)| PreemptionSpec {
            preemptible,
            notice: notice_s.map(Duration::from_secs),
            notice_signal: NoticeSignal::ALL[sig],
        })
}

/// An arbitrary metadata edit: replacement and patch, both shapes, against
/// a job that may or may not exist by the time it applies.
fn arb_metadata_update(job: coppice_core::id::JobId) -> impl Strategy<Value = Command> {
    (
        arb_metadata(),
        arb_metadata(),
        proptest::collection::btree_set("[a-z._:/-]{1,6}", 0..3),
        any::<bool>(),
        arb_ts(),
    )
        .prop_map(move |(replace, set, unset, use_patch, ts)| {
            let update = if use_patch {
                JobMetadataUpdate::Patch { set, unset }
            } else {
                JobMetadataUpdate::Replace(replace)
            };
            Command::UpdateJobMetadata(UpdateJobMetadata {
                job,
                update,
                actor: None,
                updated_at: ts,
            })
        })
}

/// One job's lifecycle chain, truncated at `progress` and with an optional
/// abort spliced in — so sequences cover early endings, races, and
/// stale-report rejections, not just happy paths.
fn arb_job_chain(i: u64) -> impl Strategy<Value = Vec<Command>> {
    (
        1usize..=6,
        proptest::option::of(0usize..=6),
        arb_outcome(),
        0usize..NODES as usize,
        500u64..12_000,
        proptest::option::of(60i64..7_200),
        arb_ts(),
        proptest::option::of((0usize..=6, arb_metadata_update(jid(1_000 + i as u128)))),
        arb_env(),
        arb_preemption(),
        arb_notices(),
        0i32..3,
    )
        .prop_map(
            move |(
                progress,
                abort_at,
                outcome,
                node_ix,
                cpu_millis,
                max_rt,
                ts,
                metadata_at,
                env,
                preemption,
                notices,
                priority,
            )| {
                let job = jid(1_000 + i as u128);
                let attempt = aid(2_000 + i as u128);
                let alloc = alid(3_000 + i as u128);
                let mut submit = submit_cmd_full(
                    job,
                    cpu(cpu_millis),
                    max_rt,
                    RetryPolicy::default(),
                    env,
                    preemption,
                );
                // Classes vary so a preempting placement (below, in the
                // global commands) can find outranked victims.
                job_mut(&mut submit).priority = PriorityClass(priority);
                let mut chain = vec![
                    submit,
                    place_cmd(
                        placement(job, attempt, alloc, node_of(node_ix), cpu(cpu_millis)),
                        ts,
                    ),
                    dispatch_cmd(attempt, ts),
                    started_cmd(attempt, ts),
                    exited_cmd(attempt, ts),
                    outcome_cmd(attempt, outcome, 30, ts),
                ];
                chain.truncate(progress);
                if let Some(at) = abort_at {
                    let at = at.min(chain.len());
                    chain.insert(at, abort_cmd(job, ts));
                }
                // Metadata updates are legal in every state, terminal
                // included (ADR 0042), so one can land anywhere in the
                // chain — including before the job exists, which must
                // reject deterministically.
                if let Some((at, update)) = metadata_at {
                    let at = at.min(chain.len());
                    chain.insert(at, update);
                }
                for (at, reason, remaining_s, shortfall_s, observed_at) in notices {
                    let at = at.min(chain.len());
                    chain.insert(
                        at,
                        Command::RecordAttemptNotified(RecordAttemptNotified {
                            attempt,
                            reason,
                            remaining: Duration::from_secs(remaining_s),
                            shortfall: Duration::from_secs(shortfall_s),
                            observed_at,
                        }),
                    );
                }
                chain
            },
        )
}

/// Cluster-level commands referencing the same id pools, so some are valid
/// and some reject — both must be deterministic.
fn arb_global() -> impl Strategy<Value = Command> {
    prop_oneof![
        // A submission of several jobs (ADR 0048), judged per job: some ids
        // are the chains' own jobs (idempotent repeats or mismatches,
        // depending on what the chain has applied by then), some are
        // fresh, some repeat within the command, and some charge an entity
        // that does not exist — so apply's per-job outcomes, and the partial
        // application they make, must also converge on every replica.
        proptest::collection::vec((0u128..8, any::<bool>(), 1_000u64..8_000), 1..6).prop_map(
            |items| {
                let jobs = items
                    .into_iter()
                    .map(|(n, bad_entity, cpu_millis)| {
                        let id = if n < 5 { 1_000 + n } else { 5_000 + n };
                        let mut cmd =
                            submit_cmd(jid(id), cpu(cpu_millis), Some(60), RetryPolicy::default());
                        let mut item = submit_mut(&mut cmd).jobs.remove(0);
                        if bad_entity {
                            item.job.quota_entity = qid(404);
                        }
                        item
                    })
                    .collect();
                Command::SubmitJobs(SubmitJobs {
                    jobs,
                    submitted_at: base_ts(),
                    actor: None,
                })
            }
        ),
        (
            0usize..NODES as usize,
            4_000u64..32_000,
            any::<bool>(),
            any::<bool>(),
            arb_ts(),
            proptest::option::of(arb_ts()),
        )
            .prop_map(
                |(n, cpu_millis, draining, preemptible_only, ts, deadline)| {
                    Command::RegisterNode(RegisterNode {
                        node: node_of(n),
                        capacity: cpu(cpu_millis),
                        labels: BTreeMap::new(),
                        registered_at: ts,
                        service_addr: None,
                        host_facts: None,
                        detected_capacity: None,
                        draining,
                        // ADR 0044 §4: a spot node refuses placements for jobs
                        // that are not effectively preemptible, deterministically.
                        preemptible_only,
                        interruption_deadline: deadline,
                    })
                }
            ),
        (0usize..NODES as usize, arb_ts()).prop_map(|(n, ts)| {
            Command::DeclareNodeLost(DeclareNodeLost {
                node: node_of(n),
                declared_at: ts,
            })
        }),
        (
            0usize..NODES as usize,
            any::<bool>(),
            any::<bool>(),
            arb_ts(),
            proptest::option::of(arb_ts())
        )
            .prop_map(|(n, drain, with_who, ts, deadline)| {
                Command::SetNodeDrain(SetNodeDrain {
                    node: node_of(n),
                    // Re-draining a draining node keeps the original stamp, so
                    // sequences exercise both the set and the no-op paths; a
                    // deadline (ADR 0044 §5) exercises the lead rule, the
                    // replacement rule and their rejections.
                    drain: drain.then_some(Drain {
                        requested_at: ts,
                        deadline,
                    }),
                    updated_at: ts,
                    // A cluster verb: whether this is accepted depends on the
                    // bindings installed earlier in the same sequence.
                    actor: with_who.then(|| actor("root")),
                })
            }),
        (
            0usize..NODES as usize,
            any::<bool>(),
            arb_ts(),
            proptest::option::of(arb_ts())
        )
            .prop_map(|(n, draining, ts, deadline)| {
                Command::SetNodeDraining(SetNodeDraining {
                    node: node_of(n),
                    draining,
                    at: ts,
                    interruption_deadline: deadline,
                })
            }),
        (any::<u8>(), any::<bool>(), arb_ts()).prop_map(|(mask, with_who, ts)| {
            Command::EvictNodes(EvictNodes {
                nodes: (0..NODES as usize)
                    .filter(|k| mask & (1 << k) != 0)
                    .map(node_of)
                    .collect(),
                evicted_at: ts,
                // A cluster verb, like the drain above: acceptance depends on
                // whatever bindings an earlier command installed.
                actor: with_who.then(|| actor("root")),
            })
        }),
        (any::<u8>(), 0u32..4, arb_ts()).prop_map(|(mask, paid, ts)| {
            Command::RenewIntervalCharges(RenewIntervalCharges {
                renewals: (0..MAX_JOBS)
                    .filter(|k| mask & (1 << k) != 0)
                    .map(|k| IntervalRenewal {
                        attempt: aid(2_000 + k as u128),
                        paid,
                    })
                    .collect(),
                proposed_at: ts,
            })
        }),
        (any::<u8>(), arb_ts()).prop_map(|(mask, ts)| {
            Command::EvictTerminalJobs(EvictTerminalJobs {
                jobs: (0..MAX_JOBS)
                    .filter(|k| mask & (1 << k) != 0)
                    .map(|k| jid(1_000 + k as u128))
                    .collect(),
                evicted_at: ts,
            })
        }),
        (0u128..4, proptest::option::of(any::<bool>()), arb_ts()).prop_map(
            |(e, preemptible, ts)| {
                Command::ConfigureQuotaEntity(ConfigureQuotaEntity {
                    entity: qid(0xE0 + e),
                    parent: Some(ROOT),
                    // Distinct per entity, so most of these land rather than
                    // tripping the ADR 0045 sibling-uniqueness rule.
                    name: format!("team-{e}"),
                    quota: CostUnits(1_000_000_000),
                    updated_at: ts,
                    actor: None,
                    preemptible,
                })
            }
        ),
        // The root's preemption switch (ADR 0044 §1): every job charges the
        // root, so flipping it mid-sequence changes what later placements
        // resolve and record, while earlier attempts keep what they recorded.
        (proptest::option::of(any::<bool>()), arb_ts()).prop_map(|(preemptible, ts)| {
            Command::ConfigureQuotaEntity(ConfigureQuotaEntity {
                entity: ROOT,
                parent: None,
                name: entity_name(ROOT),
                quota: CostUnits(1_000_000_000_000),
                updated_at: ts,
                actor: None,
                preemptible,
            })
        }),
        // The preemption knobs (ADR 0044 §1), including refused ones: a
        // multiplier above 1.0 and a floor above the cap.
        (0u64..(2 << 32), 0i64..400, 0i64..400, 0i64..120).prop_map(
            |(m, floor_s, cap_s, margin_s)| {
                let mut policy = test_policy(4);
                policy.preemptible_multiplier = PriorityMultiplier(m);
                policy.preemption_notice_floor = Duration::from_secs(floor_s);
                policy.preemption_notice_cap = Duration::from_secs(cap_s);
                policy.drain_cleanup_margin = Duration::from_secs(margin_s);
                update_policy_cmd(policy)
            }
        ),
        // A preempting placement (ADR 0044 §4): a job from the pool seated
        // on a node with an eviction group drawn from the pool's
        // allocations, each victim named under a drawn rule. Most are
        // refused (the job is not queued, a victim is not running, not
        // outranked, not relocatable, on another node, already terminating),
        // some land and create termination records — both deterministically.
        (
            0u128..MAX_JOBS as u128,
            0u128..4,
            0usize..NODES as usize,
            any::<u8>(),
            any::<u8>(),
            arb_ts()
        )
            .prop_map(|(b, n, node_ix, mask, rules, ts)| {
                let mut p = placement(
                    jid(1_000 + b),
                    aid(7_000 + n),
                    alid(8_000 + n),
                    node_of(node_ix),
                    cpu(500),
                );
                p.preemptions = (0..MAX_JOBS)
                    .filter(|k| mask & (1 << k) != 0)
                    .map(|k| Eviction {
                        allocation: alid(3_000 + k as u128),
                        rule: if rules & (1 << k) != 0 {
                            EvictionRule::Relocation
                        } else {
                            EvictionRule::Priority
                        },
                    })
                    .collect();
                place_cmd(p, ts)
            }),
        (1u32..6, arb_ts()).prop_map(|(to, ts)| {
            Command::BumpClusterVersion(BumpClusterVersion {
                to,
                bumped_at: ts,
                actor: None,
            })
        }),
        (0u32..5,).prop_map(|(k,)| update_policy_cmd(test_policy(k))),
        // Authorization edits ride the same id pools: some scopes exist and
        // some do not, some lists retain an unscoped admin and some do not,
        // and roughly half the commands carry an actor whose authority
        // depends on whatever list a previous command happened to install.
        // Accepted and rejected alike must be deterministic.
        (0u128..4, 0usize..3, any::<bool>(), any::<bool>(), arb_ts()).prop_map(
            |(e, role_ix, unscoped_admin, with_who, ts)| {
                let role = [Role::Submitter, Role::Operator, Role::Admin][role_ix];
                let mut bindings = vec![Binding {
                    subject: Subject::Group("batch-users".into()),
                    role,
                    scope: Some(qid(0xE0 + e)),
                }];
                if unscoped_admin {
                    bindings.push(Binding {
                        subject: Subject::Principal("root".into()),
                        role: Role::Admin,
                        scope: None,
                    });
                }
                Command::UpdateAuthorization(UpdateAuthorization {
                    bindings,
                    actor: with_who.then(|| actor("root")),
                    updated_at: ts,
                    groups_claim: with_who.then(|| "roles".to_string()),
                })
            }
        ),
        (
            0usize..NODES as usize,
            1u64..4,
            any::<u8>(),
            any::<u8>(),
            arb_ts()
        )
            .prop_map(|(n, epoch, adopt_mask, lost_mask, ts)| {
                Command::ReconcileNode(ReconcileNode {
                    node: node_of(n),
                    node_epoch: epoch,
                    adopted: (0..MAX_JOBS)
                        .filter(|k| adopt_mask & (1 << k) != 0)
                        .map(|k| aid(2_000 + k as u128))
                        .collect(),
                    lost: (0..MAX_JOBS)
                        .filter(|k| lost_mask & (1 << k) != 0)
                        .map(|k| LostAttempt {
                            attempt: aid(2_000 + k as u128),
                            outcome: AttemptOutcome::AgentError,
                            actual_runtime: Duration::ZERO,
                        })
                        .collect(),
                    observed_at: ts,
                })
            }),
    ]
}

/// Roundtrip state through *encoded* proto snapshot records — flatten,
/// encode each record length-delimited, decode, rebuild — so the property
/// covers the bytes, not just the in-memory conversion.
fn snapshot_roundtrip(state: &StateMachine) -> StateMachine {
    fn recode<M: prost::Message + Default>(records: Vec<M>) -> Vec<M> {
        let mut buf = Vec::new();
        for record in &records {
            record
                .encode_length_delimited(&mut buf)
                .expect("record must encode");
        }
        let mut slice = buf.as_slice();
        let mut out = Vec::new();
        while !slice.is_empty() {
            out.push(M::decode_length_delimited(&mut slice).expect("record must decode"));
        }
        out
    }
    let records = state_to_records(state);
    state_from_records(StateRecords {
        jobs: recode(records.jobs),
        attempts: recode(records.attempts),
        allocations: recode(records.allocations),
        nodes: recode(records.nodes),
        quota_entities: recode(records.quota_entities),
        machine_bindings: recode(records.machine_bindings),
        enroll_tokens: recode(records.enroll_tokens),
        revoked_identities: recode(records.revoked_identities),
        key_confirmations: recode(records.key_confirmations),
        enrolled_identities: recode(records.enrolled_identities),
        key_transfer_intents: recode(records.key_transfer_intents),
        cluster: records.cluster.map(|c| {
            let mut recoded = recode(vec![c]);
            recoded.pop().expect("one cluster record")
        }),
    })
    .expect("snapshot records must rebuild")
}

/// A state carrying all six ADR 0037 PKI/identity fact groups survives the
/// encoded snapshot round trip exactly — the five bounded sections plus the
/// singleton CA bundle in the cluster record.
#[test]
fn pki_facts_survive_snapshot_roundtrip() {
    use coppice_core::id::{EnrollTokenId, MachineId};
    use coppice_state::command::{
        BindMachineIdentity, ConfirmKeyPossession, ConfirmStagedKeyPossession, MintEnrollToken,
        RecordCaCertificate, RecordEnrolledIdentity, RecordKeyTransferIntent,
        RecordStagedKeyTransferIntent, RetireMachineBinding, RevokeEnrollToken, RevokeIdentity,
    };
    use coppice_state::{EnrollRole, RevokedIdentity};

    let mid = |n: u128| MachineId(uuid::Uuid::from_u128(n));
    let tok = |n: u128| EnrollTokenId(uuid::Uuid::from_u128(n));

    // A two-certificate bundle (the still-active old root at position 0, a
    // pending new root at position 1) plus the new root's serial, so the
    // staged phase can be exercised (ADR 0037 §4).
    let staged_bundle = {
        use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
        let mint_ca = || {
            let key = KeyPair::generate().unwrap();
            let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.self_signed(&key).unwrap().pem()
        };
        coppice_state::CaCertBundle::parse(format!("{}{}", mint_ca(), mint_ca())).unwrap()
    };
    let staged_serial = staged_bundle.serials()[1].clone();

    let mut sm = StateMachine::default();
    let cmds = vec![
        Command::RecordCaCertificate(RecordCaCertificate {
            bundle: {
                // parse DER-validates, so the fixture must be a real CA cert.
                use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
                let key = KeyPair::generate().unwrap();
                let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
                params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
                coppice_state::CaCertBundle::parse(params.self_signed(&key).unwrap().pem()).unwrap()
            },
            staged_root_serial: None,
            recorded_at: base_ts(),
        }),
        // Stage a re-root: the recorded bundle now carries a pending root at
        // position 1, and one voter's transfer intent plus another voter's
        // confirmation of that staged root's key.
        Command::RecordCaCertificate(RecordCaCertificate {
            bundle: staged_bundle,
            staged_root_serial: Some(staged_serial.clone()),
            recorded_at: ts(TS_US + 1_500_000),
        }),
        Command::RecordStagedKeyTransferIntent(RecordStagedKeyTransferIntent {
            raft_node_id: 3,
            root_serial: staged_serial.clone(),
            intended_at: base_ts(),
        }),
        Command::ConfirmStagedKeyPossession(ConfirmStagedKeyPossession {
            raft_node_id: 1,
            root_serial: staged_serial.clone(),
            confirmed_at: base_ts(),
        }),
        Command::BindMachineIdentity(BindMachineIdentity {
            machine: mid(1),
            raft_node_id: 1,
            address: "10.0.0.1:7000".into(),
            bound_at: base_ts(),
        }),
        Command::BindMachineIdentity(BindMachineIdentity {
            machine: mid(2),
            raft_node_id: 2,
            address: "10.0.0.2:7000".into(),
            bound_at: base_ts(),
        }),
        Command::MintEnrollToken(MintEnrollToken {
            token: tok(1),
            hash: "$argon2id$v=19$coordinator".into(),
            role: EnrollRole::Coordinator,
            label: "coord".into(),
            expires_at: Some(ts(TS_US + 1_000_000)),
            minted_at: base_ts(),
        }),
        Command::MintEnrollToken(MintEnrollToken {
            token: tok(2),
            hash: "$argon2id$v=19$agent".into(),
            role: EnrollRole::Agent,
            label: "agent".into(),
            expires_at: None,
            minted_at: base_ts(),
        }),
        Command::RevokeEnrollToken(RevokeEnrollToken {
            token: tok(2),
            revoked_at: base_ts(),
        }),
        Command::RevokeIdentity(RevokeIdentity {
            identity: RevokedIdentity::Machine(mid(9)),
            revoked_at: base_ts(),
        }),
        Command::RevokeIdentity(RevokeIdentity {
            identity: RevokedIdentity::Node(nid(9)),
            revoked_at: base_ts(),
        }),
        // An intent for node 1 that its ConfirmKeyPossession below resolves
        // (removes), and a separate UNRESOLVED intent for node 3 (no
        // matching confirmation) that must survive the round trip.
        Command::RecordKeyTransferIntent(RecordKeyTransferIntent {
            raft_node_id: 1,
            intended_at: base_ts(),
        }),
        Command::RecordKeyTransferIntent(RecordKeyTransferIntent {
            raft_node_id: 3,
            intended_at: base_ts(),
        }),
        Command::ConfirmKeyPossession(ConfirmKeyPossession {
            raft_node_id: 1,
            confirmed_at: base_ts(),
        }),
        Command::ConfirmKeyPossession(ConfirmKeyPossession {
            raft_node_id: 2,
            confirmed_at: base_ts(),
        }),
        Command::RecordEnrolledIdentity(RecordEnrolledIdentity {
            machine: mid(1),
            recorded_at: base_ts(),
        }),
        Command::RecordEnrolledIdentity(RecordEnrolledIdentity {
            machine: mid(2),
            recorded_at: base_ts(),
        }),
        // Retirement (ADR 0037 §7 learner GC): a mark, not a delete, so the
        // binding round-trips WITH its retired_at set.
        Command::RetireMachineBinding(RetireMachineBinding {
            machine: mid(2),
            retired_at: ts(TS_US + 2_000_000),
        }),
    ];
    for cmd in &cmds {
        sm.apply(cmd).expect("PKI command accepted");
    }

    // Every fact group is non-empty, so the round trip has teeth.
    assert!(sm.ca.is_some());
    assert_eq!(sm.machine_bindings.len(), 2);
    assert_eq!(sm.enroll_tokens.len(), 2);
    assert_eq!(sm.revoked_identities.len(), 2);
    assert_eq!(sm.key_confirmations.len(), 2);
    assert_eq!(sm.enrolled_identities.len(), 2);
    assert_eq!(
        sm.key_transfer_intents.len(),
        1,
        "node 1's intent is resolved by its confirmation; node 3's stays UNRESOLVED"
    );
    assert!(sm.has_key_transfer_intent(3));
    assert!(!sm.has_key_transfer_intent(1));
    assert!(sm.machine_binding(&mid(1)).unwrap().retired_at.is_none());
    assert_eq!(
        sm.machine_binding(&mid(2)).unwrap().retired_at,
        Some(ts(TS_US + 2_000_000))
    );

    // The staged root itself has teeth: a holder, an unresolved intent.
    let staged = sm.staged_root.as_ref().expect("staged root recorded");
    assert_eq!(staged.serial, staged_serial);
    assert!(sm.has_staged_key_confirmation(1));
    assert!(sm.has_staged_key_transfer_intent(3));

    let restored = snapshot_roundtrip(&sm);
    assert_eq!(restored, sm, "PKI facts must round-trip losslessly");
    assert!(
        restored.staged_root.is_some(),
        "the staged root itself must survive the round trip"
    );
}

/// Merge chains preserving intra-chain order; the pick sequence chooses
/// which chain advances next.
fn interleave(chains: Vec<Vec<Command>>, picks: Vec<prop::sample::Index>) -> Vec<Command> {
    let mut chains: Vec<std::collections::VecDeque<Command>> =
        chains.into_iter().map(Into::into).collect();
    let mut out = Vec::new();
    for pick in picks {
        let live: Vec<usize> = (0..chains.len())
            .filter(|&i| !chains[i].is_empty())
            .collect();
        if live.is_empty() {
            break;
        }
        let i = live[pick.index(live.len())];
        if let Some(cmd) = chains[i].pop_front() {
            out.push(cmd);
        }
    }
    for chain in &mut chains {
        while let Some(cmd) = chain.pop_front() {
            out.push(cmd);
        }
    }
    out
}

#[derive(Debug, Clone)]
struct Scenario {
    commands: Vec<Command>,
    split: usize,
}

fn arb_scenario() -> impl Strategy<Value = Scenario> {
    let chains = (
        arb_job_chain(0),
        arb_job_chain(1),
        arb_job_chain(2),
        arb_job_chain(3),
        arb_job_chain(4),
    );
    (
        chains,
        1usize..=MAX_JOBS as usize,
        proptest::collection::vec(arb_global(), 0..6),
        proptest::collection::vec(any::<prop::sample::Index>(), 0..64),
        any::<prop::sample::Index>(),
    )
        .prop_map(|((c0, c1, c2, c3, c4), njobs, globals, picks, split)| {
            let mut chains: Vec<Vec<Command>> =
                vec![c0, c1, c2, c3, c4].into_iter().take(njobs).collect();
            for g in globals {
                chains.push(vec![g]);
            }
            // Deterministic bootstrap prefix so chains can reach deep states.
            let mut commands = vec![
                configure_entity_cmd(ROOT, None),
                update_policy_cmd(test_policy(4)),
            ];
            for n in 0..NODES {
                commands.push(register_node_cmd(
                    node_of(n as usize),
                    cpu(16_000),
                    base_ts(),
                ));
            }
            commands.extend(interleave(chains, picks));
            let split = split.index(commands.len() + 1);
            Scenario { commands, split }
        })
}

proptest! {
    /// Same committed sequence ⇒ identical apply results and identical
    /// state, on every replica.
    #[test]
    fn replicas_converge(scenario in arb_scenario()) {
        let mut a = StateMachine::default();
        let mut b = StateMachine::default();
        for cmd in &scenario.commands {
            let ra = a.apply(cmd);
            let rb = b.apply(cmd);
            prop_assert_eq!(ra, rb, "apply results diverged on {:?}", cmd);
        }
        prop_assert_eq!(a, b);
    }

    /// Snapshot-then-replay: serializing mid-stream and continuing on the
    /// restored copy is indistinguishable from never snapshotting.
    ///
    /// Exercises the real snapshot payload path — length-delimited proto
    /// records per entity type (ADR 0018) — via `coppice_proto::convert`;
    /// `split` ranges over the whole sequence including the ends.
    #[test]
    fn snapshot_roundtrip_is_transparent(scenario in arb_scenario()) {
        let mut direct = StateMachine::default();
        for cmd in &scenario.commands {
            let _ = direct.apply(cmd);
        }

        let mut prefix = StateMachine::default();
        for cmd in &scenario.commands[..scenario.split] {
            let _ = prefix.apply(cmd);
        }
        let mut restored = snapshot_roundtrip(&prefix);
        prop_assert_eq!(&restored, &prefix, "roundtrip must be lossless");

        let mut resumed_results = Vec::new();
        let mut original_results = Vec::new();
        for cmd in &scenario.commands[scenario.split..] {
            resumed_results.push(restored.apply(cmd));
            original_results.push(prefix.apply(cmd));
        }
        prop_assert_eq!(resumed_results, original_results);
        prop_assert_eq!(&restored, &prefix);
        prop_assert_eq!(restored, direct);
    }

    /// Applying any generated sequence never panics — bad input is a
    /// rejection, not a crash.
    ///
    /// (Implicit in the other properties; explicit here so a future shrink
    /// points straight at the offending command.)
    #[test]
    fn apply_never_panics(scenario in arb_scenario()) {
        let mut sm = StateMachine::default();
        for (i, cmd) in scenario.commands.iter().enumerate() {
            let _ = sm.apply(cmd);
            prop_assert_eq!(sm.version, i as u64 + 1, "version counts every applied entry");
        }
    }
}

/// Resource arithmetic in apply saturates instead of panicking, even at the
/// extremes the generators above won't hit.
#[test]
fn extreme_resources_never_panic() {
    let mut sm = setup();
    let huge = Resources {
        cpu_millis: u64::MAX,
        memory: ByteSize::MAX,
        disk: ByteSize::MAX,
    };
    apply_ok(&mut sm, register_node_cmd(nid(9), huge, base_ts()));
    apply_ok(
        &mut sm,
        submit_cmd(
            jid(9),
            huge,
            Some(i64::MAX / 2_000_000),
            RetryPolicy::default(),
        ),
    );
    apply_ok(
        &mut sm,
        place_cmd(placement(jid(9), aid(9), alid(9), nid(9), huge), base_ts()),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(9), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(9), base_ts()));
    apply_ok(
        &mut sm,
        outcome_cmd(
            aid(9),
            AttemptOutcome::Exited { code: 0 },
            i64::MAX / 2_000_000,
            ts(TS_US + 1),
        ),
    );
}
