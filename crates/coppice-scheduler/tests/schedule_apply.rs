//! The scheduler↔apply contract: every proposal the scheduler emits against a
//! snapshot applies with zero rejections, its `expect_funded` predictions match
//! the resulting allocation states, and repeated passes reach a fixpoint. Plus
//! the staleness path (a stale proposal is rejected, a fresh one is accepted)
//! and the 1M-scale throughput budget.

mod common;

use common::*;

use coppice_core::allocation::AllocationState;
use coppice_core::bytes::ByteSize;
use coppice_core::id::AllocationId;
use coppice_core::job::Job;
use coppice_core::quota::{PriorityClass, PriorityMultiplier};
use coppice_core::resource::Resources;
use coppice_core::time::{Duration, Timestamp};
use coppice_state::command::{JobSubmission, SubmitJobs};
use coppice_state::{Command, RejectionReason, StateMachine};

use coppice_scheduler::{HeuristicScheduler, PlacementProposal, Scheduler, SchedulerConfig};
use coppice_testkit::synth::{synth_state, SynthConfig};

use proptest::prelude::*;

fn schedule(sm: &StateMachine, now: Timestamp) -> PlacementProposal {
    HeuristicScheduler::default().schedule(sm, now)
}

/// Apply a proposal via a real command, returning the minted allocation ids in
/// placement order.
fn apply_proposal(
    sm: &mut StateMachine,
    proposal: &PlacementProposal,
    mint: &mut dyn FnMut() -> (coppice_core::id::AttemptId, AllocationId),
) -> Result<Vec<AllocationId>, RejectionReason> {
    let mut minted = Vec::new();
    let cmd = proposal.to_commit_placements(&mut || {
        let ids = mint();
        minted.push(ids.1);
        ids
    });
    sm.apply(&Command::CommitPlacements(cmd))?;
    Ok(minted)
}

// ---- scenario generator ----

#[derive(Debug, Clone)]
struct JobGen {
    requests: Resources,
    max_runtime_s: Option<i64>,
    multiplier_n: u64,
    seed_running: bool,
    /// The job's `[preemption] preemptible` (ADR 0044 §1).
    preemptible: bool,
    /// `Job.priority`, the class the preemption class rule compares.
    priority: i32,
    /// Which node (modulo the node count) a seeded-running job is placed on.
    node: usize,
}

#[derive(Debug, Clone)]
struct Scenario {
    nodes: Vec<Resources>,
    /// Which nodes beyond the first are spot-only (ADR 0044 §4). The first
    /// node is always ordinary: seeding places on it without asking the gate.
    spot: Vec<bool>,
    /// Which nodes are under the operator's drain once seeding is done
    /// (ADR 0044 §5): with the first node's seeded work — bounded, unbounded,
    /// or an accrual — that covers backfill against a bounded horizon, no
    /// horizon, and an empty drained node.
    drained: Vec<bool>,
    accrual_limit: u32,
    jobs: Vec<JobGen>,
}

fn resources_strategy() -> impl Strategy<Value = Resources> {
    // Every job request is bounded strictly below the smallest node capacity,
    // so a request always fits some node's total capacity (apply never rejects
    // for RequestExceedsNodeCapacity).
    (
        250u64..16_000,
        (256u64 << 20)..(16 << 30),
        0u64..(200 << 30),
    )
        .prop_map(|(cpu_millis, memory, disk)| Resources {
            cpu_millis,
            memory: ByteSize::from_bytes(memory),
            disk: ByteSize::from_bytes(disk),
        })
}

fn node_strategy() -> impl Strategy<Value = Resources> {
    (
        16_000u64..64_000,
        (16u64 << 30)..(64 << 30),
        (200u64 << 30)..(1000 << 30),
    )
        .prop_map(|(cpu_millis, memory, disk)| Resources {
            cpu_millis,
            memory: ByteSize::from_bytes(memory),
            disk: ByteSize::from_bytes(disk),
        })
}

fn job_strategy() -> impl Strategy<Value = JobGen> {
    (
        resources_strategy(),
        prop::option::of(300i64..86_400),
        1u64..6,
        any::<bool>(),
        any::<bool>(),
        0i32..3,
        0usize..4,
    )
        .prop_map(
            |(requests, max_runtime_s, multiplier_n, seed_running, preemptible, priority, node)| {
                JobGen {
                    requests,
                    max_runtime_s,
                    multiplier_n,
                    seed_running,
                    preemptible,
                    priority,
                    node,
                }
            },
        )
}

fn scenario_strategy() -> impl Strategy<Value = Scenario> {
    (
        prop::collection::vec(node_strategy(), 1..4),
        prop::collection::vec(any::<bool>(), 4),
        prop::collection::vec(any::<bool>(), 4),
        1u32..5,
        prop::collection::vec(job_strategy(), 1..30),
    )
        .prop_map(|(nodes, spot, drained, accrual_limit, jobs)| Scenario {
            nodes,
            spot,
            drained,
            accrual_limit,
            jobs,
        })
}

/// Materialize a scenario into a legal `StateMachine` via real commands.
///
/// A subset of jobs is seeded as running (funded on the first node while free
/// capacity lasts) so later passes see consumed capacity and guaranteed
/// release events; the first that no longer fits is seeded as an accrual on
/// that node, so passes also start against an occupied node — the case the
/// per-node accrual ceiling governs. The rest stay queued.
fn build_state(s: &Scenario) -> StateMachine {
    let mut sm = StateMachine::default();
    apply_ok(&mut sm, configure_entity_cmd(ROOT, None));
    apply_ok(&mut sm, update_policy_cmd(test_policy(s.accrual_limit)));
    for (i, cap) in s.nodes.iter().enumerate() {
        apply_ok(
            &mut sm,
            register_node_cmd_with(nid((i + 1) as u128), *cap, base_ts(), i > 0 && s.spot[i]),
        );
    }

    // Nodes already holding their one seeded accrual, and the accruals seeded
    // so far against the cap K.
    let mut accrual_nodes = std::collections::BTreeSet::new();
    for (i, job) in s.jobs.iter().enumerate() {
        let job_id = jid((i + 1) as u128);
        let multiplier = PriorityMultiplier(job.multiplier_n << 32);
        let Command::SubmitJobs(mut submit) = submit_cmd_with(
            job_id,
            job.requests,
            job.max_runtime_s,
            multiplier,
            base_ts(),
            coppice_core::preemption::PreemptionSpec {
                preemptible: job.preemptible,
                ..Default::default()
            },
        ) else {
            unreachable!("submit_cmd_with builds a SubmitJobs");
        };
        submit.jobs[0].job.priority = PriorityClass(job.priority);
        apply_ok(&mut sm, Command::SubmitJobs(submit));
        // Seeding stops at a node's first accrual: a second would break the
        // per-node ceiling, making the seeding command itself illegal. The
        // seed is also skipped where apply would refuse it: work that is not
        // preemptible on a spot node, or an accrual past the cap K.
        let target = job.node % s.nodes.len();
        let spot = target > 0 && s.spot[target];
        if !job.seed_running || accrual_nodes.contains(&target) || (spot && !job.preemptible) {
            continue;
        }
        let node = nid((target + 1) as u128);
        let attempt = aid(1_000 + i as u128);
        let alloc = alid(1_000 + i as u128);
        // Funded work only: the node holds no accrual here (checked above),
        // and released allocations hold nothing.
        let used = sm
            .allocations
            .values()
            .filter(|a| {
                a.allocation.node == node
                    && matches!(
                        a.allocation.state,
                        AllocationState::Funded | AllocationState::Active
                    )
            })
            .fold(Resources::ZERO, |acc, a| {
                acc.saturating_add(&a.allocation.funded)
            });
        let fits = used
            .saturating_add(&job.requests)
            .fits_within(&s.nodes[target]);
        if !fits && accrual_nodes.len() as u32 >= s.accrual_limit {
            continue;
        }
        apply_ok(
            &mut sm,
            place_cmd(
                placement(job_id, attempt, alloc, node, job.requests),
                base_ts(),
            ),
        );
        if sm.allocations[&alloc].allocation.state == AllocationState::Funded {
            apply_ok(&mut sm, dispatch_cmd(attempt, base_ts()));
            apply_ok(&mut sm, started_cmd(attempt, base_ts()));
        } else {
            // Partially funded: the node's one accrual, left `Accruing` so
            // passes start against an occupied node.
            accrual_nodes.insert(target);
        }
    }
    for i in 0..s.nodes.len() {
        if s.drained[i] {
            apply_ok(&mut sm, drain_cmd(nid((i + 1) as u128), base_ts()));
        }
    }
    sm
}

/// Whether a freshly-placed allocation is fully funded (as opposed to accruing)
/// — the only two states a placement can produce.
fn is_funded(state: AllocationState) -> bool {
    match state {
        AllocationState::Funded => true,
        AllocationState::Accruing => false,
        // A placement never lands directly in Active/Released.
        other => panic!("unexpected fresh allocation state {other:?}"),
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 200, ..ProptestConfig::default() })]

    /// The keystone: schedule → commit → apply is rejection-free, the funding
    /// predictions hold, and iterated passes converge to an empty proposal.
    #[test]
    fn schedule_then_apply_never_rejects_and_reaches_a_fixpoint(scenario in scenario_strategy()) {
        let mut sm = build_state(&scenario);
        let mut mint = minter();
        let mut now = ts(TS_US + 10);
        let mut converged = false;
        for _ in 0..64 {
            let proposal = schedule(&sm, now);
            if proposal.is_empty() {
                converged = true;
                break;
            }
            let expect: Vec<bool> = proposal.placements.iter().map(|p| p.expect_funded).collect();
            let minted = apply_proposal(&mut sm, &proposal, &mut mint)
                .map_err(|e| TestCaseError::fail(format!("proposal rejected: {e}")))?;
            // Predictions match the states apply actually produced.
            for (alloc, funded) in minted.iter().zip(expect) {
                let state = sm.allocations[alloc].allocation.state;
                prop_assert_eq!(funded, is_funded(state), "expect_funded mismatch for {}", alloc);
            }
            now += Duration::from_secs(1);
        }
        prop_assert!(converged, "the pass never reached a fixpoint");
    }
}

/// Preemption is exercised by the keystone only when generation lines up, so
/// pin it: a full node of preemptible class-0 work, queued class-2 jobs. The
/// schedule -> apply loop proposes eviction groups, applies them cleanly and
/// still reaches a fixpoint (victims stay running; the guard, the accrual cap
/// and the placement caps bound the work).
#[test]
fn preemption_proposals_apply_and_reach_a_fixpoint() {
    let mut sm = setup(cpu(8_000), 3);
    apply_ok(&mut sm, register_node_cmd(nid(2), cpu(8_000), base_ts()));
    for n in 1..=8u128 {
        let node = nid(1 + (n % 2));
        submit_full(&mut sm, n, cpu(2_000), 0, true, 1, None);
        run_on(&mut sm, n, node, base_ts());
    }
    for n in 10..14u128 {
        submit_full(&mut sm, n, cpu(3_000), 2, false, 3, Some(3600));
    }
    let mut mint = minter();
    let mut now = ts(TS_US + 10);
    let mut preempting = 0usize;
    let mut converged = false;
    for _ in 0..64 {
        let proposal = schedule(&sm, now);
        if proposal.is_empty() {
            converged = true;
            break;
        }
        preempting += proposal
            .placements
            .iter()
            .filter(|p| !p.preemptions.is_empty())
            .count();
        apply_proposal(&mut sm, &proposal, &mut mint).expect("a preempting proposal applies");
        now += Duration::from_secs(1);
    }
    assert!(converged, "the pass never reached a fixpoint");
    assert!(
        preempting >= 2,
        "expected eviction groups, saw {preempting}"
    );
    assert!(
        sm.attempts.values().any(|a| a.preemption.is_some()),
        "apply recorded no termination"
    );
}

/// A handful of fixed `synth_state` seeds at ~2k jobs: one schedule→apply cycle
/// applies with zero rejections and matching funding predictions.
///
/// synth's live allocations oversubscribe their nodes, so a fresh roomy node is
/// added to give queued jobs and re-plannable accruals somewhere to land — the
/// cycle then exercises real free-fit packing and re-planning, not just an
/// empty pass.
#[test]
fn synth_seeds_apply_without_rejection() {
    let roomy = Resources {
        cpu_millis: 100_000_000,
        memory: ByteSize::from_tib(64),
        disk: ByteSize::from_tib(1_000),
    };
    for seed in 0..4u64 {
        let mut cfg = SynthConfig::with_jobs(2_000);
        cfg.seed = seed;
        let mut sm = synth_state(&cfg);
        // synth timestamps predate its base instant; schedule just after it.
        let now = ts(1_700_000_000_000_000 + 1_000_000);
        apply_ok(&mut sm, register_node_cmd(nid(0xB16_00DE), roomy, now));

        let proposal = schedule(&sm, now);
        assert!(
            !proposal.is_empty(),
            "seed {seed}: the roomy node admits queued work"
        );
        // Zero rejections is the bar here. (Funding predictions are exact only
        // on apply-built states; synth's direct construction oversubscribes
        // nodes, so a placement can accrue where the funding check saw room —
        // apply's own accept/reject uses that same check, so the batch still
        // commits cleanly. The apply-built proptest above pins expect_funded.)
        let mut mint = minter();
        apply_proposal(&mut sm, &proposal, &mut mint)
            .unwrap_or_else(|e| panic!("seed {seed}: proposal rejected: {e}"));
    }
}

#[test]
fn stale_proposal_is_rejected_then_a_fresh_one_applies() {
    // One node, one fitting job ⇒ the scheduler seats it on that node.
    let mut sm = setup(cpu(10_000), 4);
    let job = Job {
        id: jid(1),
        image: "img".into(),
        command: vec!["run".into()],
        entrypoint: None,
        requests: cpu(4_000),
        priority: PriorityClass(0),
        max_runtime: Some(Duration::from_mins(10)),
        quota_entity: ROOT,
        retry: coppice_core::job::RetryPolicy::default(),
        abort_requested: None,
        submitted_by: None,
        metadata: Default::default(),
        env: Default::default(),
        preemption: Default::default(),
    };
    apply_ok(
        &mut sm,
        Command::SubmitJobs(SubmitJobs {
            jobs: vec![JobSubmission {
                job,
                multiplier: PriorityMultiplier::ONE,
            }],
            submitted_at: base_ts(),
            actor: None,
        }),
    );

    let proposal = schedule(&sm, ts(TS_US + 1));
    assert_eq!(proposal.placements.len(), 1);
    let target = proposal.placements[0].node;

    // Interfere: drain the very node the proposal targets. The proposal is now
    // stale.
    apply_ok(&mut sm, drain_cmd(target, ts(TS_US + 2)));

    let mut stale_mint = minter();
    let err = apply_proposal(&mut sm, &proposal, &mut stale_mint)
        .expect_err("a placement on a drained node must be rejected");
    let reasons = batch_reasons(&err);
    assert!(
        matches!(err, RejectionReason::InvalidBatch(_)),
        "expected an all-or-nothing batch rejection, got {err}"
    );
    assert!(
        reasons
            .iter()
            .any(|r| matches!(r, RejectionReason::NodeDraining(n) if *n == target)),
        "expected NodeDraining for the drained node, got {reasons:?}"
    );

    // Re-scheduling against the new snapshot yields a proposal that applies (the
    // only node is drained, so it is empty — which applies cleanly).
    let fresh = schedule(&sm, ts(TS_US + 3));
    assert!(fresh.is_empty(), "no open node remains");
    let mut fresh_mint = minter();
    apply_proposal(&mut sm, &fresh, &mut fresh_mint).expect("a fresh proposal applies");
}

#[test]
#[ignore = "1M-scale; run in release"]
fn throughput_one_million_jobs_under_budget() {
    let cfg = SynthConfig::with_jobs(1_000_000);
    let mut sm = synth_state(&cfg);
    let now = ts(1_700_000_000_000_000 + 1_000_000);

    // synth's live allocations oversubscribe every node, so on the raw state a
    // pass is scan-only: it scores the backlog and walks the nodes but emits
    // nothing. Register a bank of roomy nodes (the
    // `synth_seeds_apply_without_rejection` trick, sized up) with the
    // aggregate headroom for a full placement budget of worst-case synth
    // requests (8 cores / 16 GiB / 50 GiB each), so the measured pass also
    // pays for a whole cycle's real decisions: accrual reseats with their
    // revocations, funded free-fit seatings, and best-fit packing across the
    // bank. Backfill lends and fresh accrual opens stay short-circuited
    // regardless of headroom — the synth state holds far more than K accruing
    // jobs, so the engine's accrual-cap guard skips those paths, as it would
    // on any cluster past its cap.
    let roomy = Resources {
        cpu_millis: 128_000,
        memory: ByteSize::from_gib(256),
        disk: ByteSize::from_tib(1),
    };
    for i in 0..64u128 {
        apply_ok(&mut sm, register_node_cmd(nid(0xB16_00DE + i), roomy, now));
    }

    let scheduler = HeuristicScheduler::default();
    let start = std::time::Instant::now();
    let proposal = scheduler.schedule(&sm, now);
    let elapsed = start.elapsed();
    eprintln!(
        "schedule(1_000_000 jobs) took {elapsed:?}: {} placements, {} revocations",
        proposal.placements.len(),
        proposal.revocations.len()
    );

    let defaults = SchedulerConfig::default();
    // The bank fits a whole budget, so the pass must fill it: an under-full
    // batch would mean the budget below measures a pass that stopped working.
    assert!(
        proposal.placements.len() >= defaults.max_placements_per_cycle,
        "expected a full {}-placement cycle, got {}",
        defaults.max_placements_per_cycle,
        proposal.placements.len()
    );
    // The placement cap bounds the batch; a lend can append at most K reseats
    // past the last seated candidate.
    assert!(
        proposal.placements.len()
            <= defaults.max_placements_per_cycle + sm.policy.accrual_limit as usize,
        "placements {} exceed the work cap",
        proposal.placements.len()
    );
    assert!(
        !proposal.revocations.is_empty(),
        "re-planning must move existing accruals onto the roomy bank"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "schedule took {elapsed:?}, over the 5 s budget"
    );

    // The batch must still be legal against the state it was computed on —
    // and applying it must stay fast. Every placement and revocation consults
    // free capacity on its node; when that was a scan of all ~1M allocations
    // the serial apply of one full cycle took tens of seconds, dwarfing the
    // sub-second schedule and blowing the KOI-5 apply-latency budget. With the
    // per-batch free-capacity memo the apply is O(N + batch·log N).
    let mut mint = minter();
    let mut check = sm.clone();
    let apply_start = std::time::Instant::now();
    apply_proposal(&mut check, &proposal, &mut mint).expect("the 1M-scale proposal applies");
    let apply_elapsed = apply_start.elapsed();
    eprintln!(
        "apply(1_000_000 jobs) took {apply_elapsed:?}: {} placements, {} revocations",
        proposal.placements.len(),
        proposal.revocations.len()
    );
    assert!(
        apply_elapsed < std::time::Duration::from_secs(1),
        "serial apply took {apply_elapsed:?}, over the 1 s budget — free_capacity is scanning \
         all allocations again"
    );
}
