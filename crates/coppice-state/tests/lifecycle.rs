//! Scripted lifecycle tests: every command in the catalog exercised through
//! realistic sequences, asserting the apply contract of
//! `docs/architecture/command-catalog.md` — resolution rules, funding order,
//! rejection-as-deterministic-no-op, and quota charging.

mod common;

use std::collections::BTreeSet;

use common::*;
use coppice_core::allocation::AllocationState;
use coppice_core::attempt::{AttemptOutcome, AttemptState};
use coppice_core::env::{JobEnv, MAX_VALUE_BYTES as ENV_MAX_VALUE_BYTES, MAX_VARS};
use coppice_core::id::{AllocationId, GroupId, JobId};
use coppice_core::job::{JobState, RetryPolicy};
use coppice_core::metadata::{JobMetadata, MAX_VALUE_BYTES};
use coppice_core::node::{Drain, HostFacts};
use coppice_core::quota::{
    ChargeInterval, CostUnits, PriorityMultiplier, Settlement, TrueUp, FULL_REFUND_MILLI,
};
use coppice_core::time::Duration;
use coppice_state::authz::{Actor, Role};
use coppice_state::command::{
    BumpClusterVersion, CommitPlacements, ConfigureQuotaEntity, DeclareNodeLost, EvictTerminalJobs,
    JobMetadataUpdate, LostAttempt, ReconcileNode, SetNodeDrain, UpdateJobMetadata,
};
use coppice_state::{
    Applied, Command, Event, PolicyConfig, Rejection, RejectionReason, StateMachine,
};

#[test]
fn happy_path_submit_to_eviction() {
    let mut sm = setup();
    let (job, attempt, alloc) = (jid(1), aid(11), alid(111));

    apply_ok(
        &mut sm,
        submit_cmd(job, cpu(4_000), Some(3_600), RetryPolicy::default()),
    );
    assert_eq!(sm.jobs[&job].state, JobState::Queued);

    let usage_before = sm.quota_entities[&ROOT].usage.usage;
    apply_ok(
        &mut sm,
        place_cmd(
            placement(job, attempt, alloc, nid(1), cpu(4_000)),
            base_ts(),
        ),
    );
    // Capacity was immediately available: accrual skipped, charge landed. The
    // job now carries the exact attempt id it is pursuing (ADR 0030).
    assert_eq!(sm.jobs[&job].state, JobState::Attempting(attempt));
    assert_eq!(sm.jobs[&job].current_attempt(), Some(attempt));
    assert_eq!(sm.attempts[&attempt].attempt.state, AttemptState::Ready);
    assert_eq!(
        sm.allocations[&alloc].allocation.state,
        AllocationState::Funded
    );
    let usage_charged = sm.quota_entities[&ROOT].usage.usage;
    assert!(
        usage_charged > usage_before,
        "placement must charge the quota entity"
    );

    apply_ok(&mut sm, dispatch_cmd(attempt, ts(TS_US + 1)));
    assert_eq!(
        sm.attempts[&attempt].attempt.state,
        AttemptState::Dispatching
    );

    apply_ok(&mut sm, started_cmd(attempt, ts(TS_US + 2)));
    // The job stays Attempting while the attempt runs — no Running mirror.
    assert_eq!(sm.jobs[&job].state, JobState::Attempting(attempt));
    assert_eq!(sm.attempts[&attempt].attempt.state, AttemptState::Running);
    // Nothing has settled yet.
    assert_eq!(sm.attempts[&attempt].settlement, None);
    assert_eq!(
        sm.allocations[&alloc].allocation.state,
        AllocationState::Active
    );

    apply_ok(&mut sm, exited_cmd(attempt, ts(TS_US + 60_000_000)));
    // Exit observed but outcome not yet recorded: the attempt is Finalizing
    // while the job stays Attempting (ADR 0030 — no job-level Finalizing).
    assert_eq!(sm.jobs[&job].state, JobState::Attempting(attempt));
    assert_eq!(
        sm.attempts[&attempt].attempt.state,
        AttemptState::Finalizing
    );

    apply_ok(
        &mut sm,
        outcome_cmd(
            attempt,
            AttemptOutcome::Exited { code: 0 },
            60,
            ts(TS_US + 60_000_000),
        ),
    );
    assert_eq!(sm.jobs[&job].state, JobState::Succeeded);
    assert_eq!(
        sm.allocations[&alloc].allocation.state,
        AllocationState::Released
    );
    // Ran 60 s of the declared 3600: true-up refunds the unused charge.
    assert!(sm.quota_entities[&ROOT].usage.usage < usage_charged);
    assert!(matches!(
        sm.attempts[&attempt].settlement,
        Some(Settlement {
            true_up: TrueUp::Refund(_),
            ..
        })
    ));

    apply_ok(
        &mut sm,
        Command::EvictTerminalJobs(EvictTerminalJobs {
            jobs: vec![job],
            evicted_at: ts(TS_US + 1_000),
        }),
    );
    assert!(sm.jobs.is_empty() && sm.attempts.is_empty() && sm.allocations.is_empty());
}

#[test]
fn whale_accrues_then_funds_when_capacity_frees() {
    let mut sm = setup();
    // Filler occupies 8 of 10 cores and runs.
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(8_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(8_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));

    // The whale needs the whole node: partial funding, attempt accrues.
    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(10_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(10_000)),
            base_ts(),
        ),
    );
    assert_eq!(sm.attempts[&aid(22)].attempt.state, AttemptState::Accruing);
    assert_eq!(sm.allocations[&alid(222)].allocation.funded, cpu(2_000));
    assert_eq!(sm.accrual_queue.len(), 1);
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Attempting(aid(22)));

    // Filler finishes: freed capacity pledges to the whale, Ready flips.
    apply_ok(
        &mut sm,
        outcome_cmd(
            aid(11),
            AttemptOutcome::Exited { code: 0 },
            60,
            ts(TS_US + 1),
        ),
    );
    assert_eq!(
        sm.allocations[&alid(222)].allocation.state,
        AllocationState::Funded
    );
    assert_eq!(sm.attempts[&aid(22)].attempt.state, AttemptState::Ready);
    assert!(sm.accrual_queue.is_empty());
}

#[test]
fn funding_follows_commit_order_not_id_order() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(6_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        submit_cmd(jid(3), cpu(6_000), Some(3_600), RetryPolicy::default()),
    );
    // Two 6-core placements against a 10-core node in one batch. The
    // first-committed carries a *larger* AllocationId than the second, so
    // id-ordered funding would fund the wrong one. Only the second is left
    // accruing, so the batch also clears the per-node accrual ceiling.
    apply_ok(
        &mut sm,
        Command::CommitPlacements(CommitPlacements {
            expected_version: 0,
            revocations: vec![],
            placements: vec![
                placement(jid(2), aid(22), alid(0xFF), nid(1), cpu(6_000)),
                placement(jid(3), aid(33), alid(0x01), nid(1), cpu(6_000)),
            ],
            proposed_at: base_ts(),
        }),
    );
    // First-committed (seq order) fully funds, the later one takes the
    // remainder.
    assert_eq!(
        sm.allocations[&alid(0xFF)].allocation.state,
        AllocationState::Funded
    );
    assert_eq!(sm.attempts[&aid(22)].attempt.state, AttemptState::Ready);
    assert_eq!(
        sm.allocations[&alid(0x01)].allocation.state,
        AllocationState::Accruing
    );
    assert_eq!(sm.allocations[&alid(0x01)].allocation.funded, cpu(4_000));
}

#[test]
fn abort_with_no_live_attempt_is_immediate() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    apply_ok(&mut sm, abort_cmd(jid(1), base_ts()));
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Aborted);
    assert!(sm.jobs[&jid(1)].spec.abort_requested.is_some());
}

#[test]
fn abort_while_accruing_releases_and_refunds() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(8_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(8_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    let usage_before_whale = sm.quota_entities[&ROOT].usage.usage;

    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(10_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(10_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, abort_cmd(jid(2), base_ts()));

    assert_eq!(sm.jobs[&jid(2)].state, JobState::Aborted);
    assert_eq!(
        sm.attempts[&aid(22)].attempt.state,
        AttemptState::Terminal(AttemptOutcome::Aborted)
    );
    assert_eq!(
        sm.allocations[&alid(222)].allocation.state,
        AllocationState::Released
    );
    assert!(sm.accrual_queue.is_empty());
    // Same-tick charge and full refund: usage lands exactly where it was.
    assert_eq!(sm.quota_entities[&ROOT].usage.usage, usage_before_whale);
}

/// The terminal-attempt end stamp: every terminal attempt carries an
/// authoritative `ended_at` (the terminating command's proposer stamp),
/// started attempts get `started_at ≤ ended_at`, and an abort before the
/// attempt ever started still ends the attempt — meaningfully — while an
/// abort with no attempt at all means the job never left the queue.
#[test]
fn terminal_attempts_carry_an_ended_at_stamp() {
    // Abort before start: the attempt accrues, never runs, and ends Aborted
    // with a stamp but no start — "ended without starting", not "never ended".
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(8_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(8_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(10_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(10_000)),
            base_ts(),
        ),
    );
    assert_eq!(sm.attempts[&aid(22)].attempt.state, AttemptState::Accruing);
    apply_ok(&mut sm, abort_cmd(jid(2), ts(TS_US + 5)));
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Aborted);
    let aborted = &sm.attempts[&aid(22)];
    assert_eq!(
        aborted.attempt.state,
        AttemptState::Terminal(AttemptOutcome::Aborted)
    );
    assert_eq!(aborted.started_at, None);
    assert_eq!(aborted.ended_at, Some(ts(TS_US + 5)));

    // Abort after start: both stamps present and ordered.
    apply_ok(
        &mut sm,
        submit_cmd(jid(3), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(3), aid(33), alid(333), nid(1), cpu(1_000)),
            ts(TS_US + 6),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(33), ts(TS_US + 6)));
    apply_ok(&mut sm, started_cmd(aid(33), ts(TS_US + 7)));
    apply_ok(&mut sm, abort_cmd(jid(3), ts(TS_US + 8)));
    apply_ok(
        &mut sm,
        outcome_cmd(aid(33), AttemptOutcome::Aborted, 2, ts(TS_US + 9)),
    );
    let aborted_after_start = &sm.attempts[&aid(33)];
    assert_eq!(
        aborted_after_start.attempt.state,
        AttemptState::Terminal(AttemptOutcome::Aborted)
    );
    assert_eq!(aborted_after_start.started_at, Some(ts(TS_US + 7)));
    assert_eq!(aborted_after_start.ended_at, Some(ts(TS_US + 9)));

    // Natural exits stamp the end at the outcome report, success and failure
    // alike.
    for (n, code, expected) in [(4u128, 0i32, JobState::Succeeded), (5, 7, JobState::Failed)] {
        let job = jid(n);
        let attempt = aid(n * 11);
        apply_ok(
            &mut sm,
            submit_cmd(job, cpu(1_000), Some(3_600), RetryPolicy::default()),
        );
        apply_ok(
            &mut sm,
            place_cmd(
                placement(job, attempt, alid(n * 111), nid(1), cpu(1_000)),
                ts(TS_US + 10),
            ),
        );
        apply_ok(&mut sm, dispatch_cmd(attempt, ts(TS_US + 10)));
        apply_ok(&mut sm, started_cmd(attempt, ts(TS_US + 11)));
        apply_ok(&mut sm, exited_cmd(attempt, ts(TS_US + 70)));
        apply_ok(
            &mut sm,
            outcome_cmd(attempt, AttemptOutcome::Exited { code }, 59, ts(TS_US + 71)),
        );
        assert_eq!(sm.jobs[&job].state, expected);
        assert_eq!(sm.attempts[&attempt].started_at, Some(ts(TS_US + 11)));
        assert_eq!(sm.attempts[&attempt].ended_at, Some(ts(TS_US + 71)));
    }
}

/// An abort with no attempt is the queue-abort story: the job goes terminal
/// immediately and no attempt (so no ended stamp) ever exists — the honest
/// contrast to `terminal_attempts_carry_an_ended_at_stamp`'s abort-before-start.
#[test]
fn abort_while_queued_never_mints_an_attempt() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(&mut sm, abort_cmd(jid(1), ts(TS_US + 5)));
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Aborted);
    assert!(sm.attempts.is_empty());
    assert!(sm.jobs[&jid(1)].terminal_at.is_some());
    assert!(sm.jobs[&jid(1)].spec.abort_requested.is_some());
}

#[test]
fn abort_while_running_signals_stop_and_truth_wins() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));

    let applied = apply_ok(&mut sm, abort_cmd(jid(1), ts(TS_US + 1)));
    assert!(applied
        .events
        .iter()
        .any(|e| matches!(e, Event::StopRequested { allocation, .. } if *allocation == alid(111))));
    // The attempt is in the agent's hands; state is unchanged until the
    // outcome arrives — the job stays Attempting.
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Attempting(aid(11)));

    // The container exited naturally before the stop landed: truth wins.
    apply_ok(
        &mut sm,
        outcome_cmd(
            aid(11),
            AttemptOutcome::Exited { code: 0 },
            30,
            ts(TS_US + 2),
        ),
    );
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Succeeded);
    assert!(sm.jobs[&jid(1)].spec.abort_requested.is_some());
}

#[test]
fn abort_wins_over_retry() {
    let mut sm = setup();
    // Platform failures normally retry; a pending abort must block that.
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, abort_cmd(jid(1), ts(TS_US + 1)));

    apply_ok(
        &mut sm,
        outcome_cmd(aid(11), AttemptOutcome::AgentError, 30, ts(TS_US + 2)),
    );
    // Not requeued (abort wins over retry) and not Aborted (the abort
    // mechanism didn't stop it — the agent failure did).
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Failed);
}

#[test]
fn abort_confirmed_by_agent_ends_aborted() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, abort_cmd(jid(1), ts(TS_US + 1)));
    apply_ok(
        &mut sm,
        outcome_cmd(aid(11), AttemptOutcome::Aborted, 30, ts(TS_US + 2)),
    );
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Aborted);
}

#[test]
fn platform_failures_retry_until_budget_exhausted() {
    let mut sm = setup();
    let retry = RetryPolicy {
        max_retries: 1,
        retry_user_errors: false,
    };
    apply_ok(&mut sm, submit_cmd(jid(1), cpu(1_000), Some(3_600), retry));

    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(
        &mut sm,
        outcome_cmd(
            aid(11),
            AttemptOutcome::StartFailed { user_error: false },
            0,
            base_ts(),
        ),
    );
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Queued);
    assert_eq!(sm.jobs[&jid(1)].retries_used, 1);

    // Retry mints a fresh attempt via a new placement.
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(12), alid(112), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(12), base_ts()));
    apply_ok(
        &mut sm,
        outcome_cmd(
            aid(12),
            AttemptOutcome::StartFailed { user_error: false },
            0,
            base_ts(),
        ),
    );
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Failed);
}

#[test]
fn user_errors_do_not_retry_unless_opted_in() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    apply_ok(
        &mut sm,
        outcome_cmd(aid(11), AttemptOutcome::Exited { code: 1 }, 30, base_ts()),
    );
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Failed);

    let opt_in = RetryPolicy {
        max_retries: 3,
        retry_user_errors: true,
    };
    apply_ok(&mut sm, submit_cmd(jid(2), cpu(1_000), Some(3_600), opt_in));
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(22), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(22), base_ts()));
    apply_ok(
        &mut sm,
        outcome_cmd(aid(22), AttemptOutcome::MemoryLimitExceeded, 30, base_ts()),
    );
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Queued);
}

#[test]
fn runtime_limit_exceeded_retries_like_the_other_limit_breaches() {
    let mut sm = setup();
    // Default policy: no user-error retries — the breach is terminal.
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(60), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    apply_ok(
        &mut sm,
        outcome_cmd(aid(11), AttemptOutcome::RuntimeLimitExceeded, 90, base_ts()),
    );
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Failed);

    // Opted in, the runtime breach requeues exactly like a memory or disk
    // breach (ADR 0033: one classification for all three).
    let opt_in = RetryPolicy {
        max_retries: 3,
        retry_user_errors: true,
    };
    apply_ok(&mut sm, submit_cmd(jid(2), cpu(1_000), Some(60), opt_in));
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(22), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(22), base_ts()));
    apply_ok(
        &mut sm,
        outcome_cmd(aid(22), AttemptOutcome::RuntimeLimitExceeded, 90, base_ts()),
    );
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Queued);
    assert_eq!(sm.jobs[&jid(2)].retries_used, 1);
}

#[test]
fn revocation_requeues_free_of_retry_budget() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(8_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(8_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    let usage_before = sm.quota_entities[&ROOT].usage.usage;

    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(10_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(10_000)),
            base_ts(),
        ),
    );
    // While the attempt is in flight the job carries its id.
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Attempting(aid(22)));
    assert_eq!(sm.jobs[&jid(2)].current_attempt(), Some(aid(22)));

    apply_ok(
        &mut sm,
        Command::CommitPlacements(CommitPlacements {
            expected_version: 0,
            revocations: vec![alid(222)],
            placements: vec![],
            proposed_at: base_ts(),
        }),
    );
    // Requeue drops the id: the transition to Queued is the only bookkeeping.
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Queued);
    assert_eq!(sm.jobs[&jid(2)].current_attempt(), None);
    assert_eq!(
        sm.jobs[&jid(2)].retries_used,
        0,
        "revocation must not consume retry budget"
    );
    assert_eq!(
        sm.attempts[&aid(22)].attempt.state,
        AttemptState::Terminal(AttemptOutcome::Revoked)
    );
    // Same-tick full refund: requeue is free.
    assert_eq!(sm.quota_entities[&ROOT].usage.usage, usage_before);
}

#[test]
fn revoke_and_reseat_in_one_batch() {
    let mut sm = setup();
    apply_ok(&mut sm, register_node_cmd(nid(2), cpu(16_000), base_ts()));
    // Whale accrues on the full node 1.
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(8_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(8_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(10_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(10_000)),
            base_ts(),
        ),
    );
    assert_eq!(sm.attempts[&aid(22)].attempt.state, AttemptState::Accruing);

    // The re-plan: node 2 freed up first — revoke the accrual and seat the
    // whale there, atomically.
    apply_ok(
        &mut sm,
        Command::CommitPlacements(CommitPlacements {
            expected_version: 0,
            revocations: vec![alid(222)],
            placements: vec![placement(jid(2), aid(23), alid(223), nid(2), cpu(10_000))],
            proposed_at: ts(TS_US + 1),
        }),
    );
    // The job passed through Queued (the revocation resolved it) and lands on
    // the fresh attempt — never an Attempting → Attempting edge (ADR 0030).
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Attempting(aid(23)));
    assert_eq!(sm.attempts[&aid(23)].attempt.state, AttemptState::Ready);
    assert!(sm.accrual_queue.is_empty());
}

#[test]
fn accrual_limit_bounds_concurrent_whales() {
    let mut sm = setup();
    apply_ok(&mut sm, update_policy_cmd(test_policy(1)));
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(9_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(9_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));

    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(10_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(10_000)),
            base_ts(),
        ),
    );
    assert_eq!(sm.attempts[&aid(22)].attempt.state, AttemptState::Accruing);

    apply_ok(
        &mut sm,
        submit_cmd(jid(3), cpu(10_000), Some(3_600), RetryPolicy::default()),
    );
    let rejection = sm
        .apply(&place_cmd(
            placement(jid(3), aid(33), alid(333), nid(1), cpu(10_000)),
            base_ts(),
        ))
        .unwrap_err();
    assert_eq!(
        rejection,
        RejectionReason::AccrualLimitExceeded { limit: 1 }
    );
    assert_eq!(
        sm.jobs[&jid(3)].state,
        JobState::Queued,
        "rejected batch must have no effects"
    );
}

#[test]
fn a_node_accrues_for_at_most_one_job() {
    // Two full nodes, so every fresh placement accrues. The cluster cap is the
    // default 4 and never binds here: the per-node ceiling of one is what
    // decides each batch below (ADR 0027).
    let mut sm = setup();
    apply_ok(&mut sm, register_node_cmd(nid(2), cpu(10_000), base_ts()));
    for n in 1..=2u128 {
        apply_ok(
            &mut sm,
            submit_cmd(
                jid(100 + n),
                cpu(10_000),
                Some(3_600),
                RetryPolicy::default(),
            ),
        );
        apply_ok(
            &mut sm,
            place_cmd(
                placement(
                    jid(100 + n),
                    aid(100 + n),
                    alid(100 + n),
                    nid(n),
                    cpu(10_000),
                ),
                base_ts(),
            ),
        );
        apply_ok(&mut sm, dispatch_cmd(aid(100 + n), base_ts()));
    }
    for j in 2..=4u128 {
        apply_ok(
            &mut sm,
            submit_cmd(jid(j), cpu(10_000), Some(3_600), RetryPolicy::default()),
        );
    }

    // Two jobs accruing on one node in one batch: refused whole.
    let rejection = sm
        .apply(&Command::CommitPlacements(CommitPlacements {
            expected_version: 0,
            revocations: vec![],
            placements: vec![
                placement(jid(2), aid(22), alid(222), nid(1), cpu(10_000)),
                placement(jid(3), aid(33), alid(333), nid(1), cpu(10_000)),
            ],
            proposed_at: base_ts(),
        }))
        .unwrap_err();
    assert_eq!(
        rejection,
        RejectionReason::PerNodeAccrualExceeded { node: nid(1) }
    );
    assert_eq!(
        sm.jobs[&jid(2)].state,
        JobState::Queued,
        "rejected batch must have no effects"
    );

    // The same two accruals, one per node: accepted.
    apply_ok(
        &mut sm,
        Command::CommitPlacements(CommitPlacements {
            expected_version: 0,
            revocations: vec![],
            placements: vec![
                placement(jid(2), aid(22), alid(222), nid(1), cpu(10_000)),
                placement(jid(3), aid(33), alid(333), nid(2), cpu(10_000)),
            ],
            proposed_at: base_ts(),
        }),
    );
    assert_eq!(sm.attempts[&aid(22)].attempt.state, AttemptState::Accruing);
    assert_eq!(sm.attempts[&aid(33)].attempt.state, AttemptState::Accruing);

    // A swap on an occupied node — revoke the sitting accrual, open another in
    // the same batch — passes: the check is on the post-batch state.
    apply_ok(
        &mut sm,
        Command::CommitPlacements(CommitPlacements {
            expected_version: 0,
            revocations: vec![alid(222)],
            placements: vec![placement(jid(4), aid(44), alid(444), nid(1), cpu(10_000))],
            proposed_at: ts(TS_US + 1),
        }),
    );
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Queued);
    assert_eq!(sm.attempts[&aid(44)].attempt.state, AttemptState::Accruing);
    let on_node_1: Vec<AllocationId> = sm
        .accrual_queue
        .range((nid(1), 0)..=(nid(1), u64::MAX))
        .map(|(_, id)| *id)
        .collect();
    assert_eq!(on_node_1, vec![alid(444)]);
}

#[test]
fn reconcile_adopts_and_declares_lost() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(22), base_ts()));

    // A stale-epoch set is worthless and rejected whole.
    let stale = sm
        .apply(&Command::ReconcileNode(ReconcileNode {
            node: nid(1),
            node_epoch: 99,
            adopted: vec![aid(11)],
            lost: vec![],
            observed_at: ts(TS_US + 1),
        }))
        .unwrap_err();
    assert!(matches!(stale, RejectionReason::StaleNodeEpoch { .. }));

    let epoch = sm.nodes[&nid(1)].epoch;
    apply_ok(
        &mut sm,
        Command::ReconcileNode(ReconcileNode {
            node: nid(1),
            node_epoch: epoch,
            adopted: vec![aid(11)],
            lost: vec![LostAttempt {
                attempt: aid(22),
                outcome: AttemptOutcome::AgentError,
                actual_runtime: Duration::ZERO,
            }],
            observed_at: ts(TS_US + 1),
        }),
    );
    // Adopted: the missed started report is folded in. The job stays
    // Attempting; only the attempt advances to Running.
    assert_eq!(sm.attempts[&aid(11)].attempt.state, AttemptState::Running);
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Attempting(aid(11)));
    // Lost: platform failure, retry policy applies.
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Queued);
    assert_eq!(sm.jobs[&jid(2)].retries_used, 1);
}

#[test]
fn node_lost_fails_attempts_and_fences() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    let epoch_before = sm.nodes[&nid(1)].epoch;

    apply_ok(
        &mut sm,
        Command::DeclareNodeLost(DeclareNodeLost {
            node: nid(1),
            declared_at: ts(TS_US + 60_000_000),
        }),
    );
    assert_eq!(sm.nodes[&nid(1)].epoch, epoch_before + 1);
    assert_eq!(
        sm.nodes[&nid(1)].node.drain,
        Some(Drain {
            requested_at: ts(TS_US + 60_000_000),
            deadline: None,
        }),
        "a lost node is drained, stamped at the declaration"
    );
    assert_eq!(
        sm.attempts[&aid(11)].attempt.state,
        AttemptState::Terminal(AttemptOutcome::NodeLost)
    );
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Queued);
    assert!(sm.accrual_queue.is_empty());
}

#[test]
fn reregistration_bumps_epoch_and_preserves_drain() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        Command::SetNodeDrain(SetNodeDrain {
            node: nid(1),
            drain: Some(Drain {
                requested_at: base_ts(),
                deadline: None,
            }),
            updated_at: base_ts(),
            actor: None,
        }),
    );
    let epoch_before = sm.nodes[&nid(1)].epoch;
    // The re-registration reports no shutdown announcement of its own, which
    // clears `draining` (ADR 0041) — and must still leave the operator's
    // drain exactly where the operator put it.
    apply_ok(
        &mut sm,
        register_node_cmd_draining(nid(1), cpu(20_000), ts(TS_US + 1), false),
    );
    assert_eq!(sm.nodes[&nid(1)].epoch, epoch_before + 1);
    assert_eq!(sm.nodes[&nid(1)].node.capacity, cpu(20_000));
    assert_eq!(
        sm.nodes[&nid(1)].node.drain,
        Some(Drain {
            requested_at: base_ts(),
            deadline: None,
        }),
        "an agent restart must not undo a drain"
    );
    assert!(sm.nodes[&nid(1)].is_draining());
}

/// Re-draining is idempotent (ADR 0044 §5): a drain on a node already
/// draining keeps the drain on record, so `requested_at` never moves; undrain
/// clears it, and a loss declaration keeps an existing drain too.
#[test]
fn set_node_drain_keeps_the_original_drain_and_undrain_clears_it() {
    let mut sm = setup();
    let first = Drain {
        requested_at: base_ts(),
        deadline: None,
    };
    apply_ok(&mut sm, drain_cmd_at(nid(1), base_ts()));
    apply_ok(&mut sm, drain_cmd_at(nid(1), ts(TS_US + 5_000_000)));
    assert_eq!(sm.nodes[&nid(1)].node.drain, Some(first));

    apply_ok(
        &mut sm,
        Command::DeclareNodeLost(DeclareNodeLost {
            node: nid(1),
            declared_at: ts(TS_US + 9_000_000),
        }),
    );
    assert_eq!(sm.nodes[&nid(1)].node.drain, Some(first));

    apply_ok(&mut sm, undrain_cmd(nid(1)));
    assert_eq!(sm.nodes[&nid(1)].node.drain, None);
    assert!(!sm.nodes[&nid(1)].is_draining());
    // Undraining an open node is a successful no-op.
    apply_ok(&mut sm, undrain_cmd(nid(1)));
    assert_eq!(sm.nodes[&nid(1)].node.drain, None);
}

/// `EvictNodes` removes a node record outright (ADR 0041): the retention GC
/// and `node remove` share one apply path, and both need the node to have
/// stopped taking work and to hold nothing live.
#[test]
fn evict_nodes_removes_an_empty_drained_node() {
    let mut sm = setup();
    apply_ok(&mut sm, drain_cmd(nid(1)));
    let applied = apply_ok(&mut sm, evict_nodes_cmd(vec![nid(1)]));
    assert!(applied.events.is_empty());
    assert!(!sm.nodes.contains_key(&nid(1)));
    assert!(sm.accrual_queue.is_empty());

    // An agent that was not actually gone re-registers as a genuinely new
    // record: epoch restarts at 1, undrained, and every command fenced by
    // the old epoch is already dead.
    apply_ok(
        &mut sm,
        register_node_cmd(nid(1), cpu(10_000), ts(TS_US + 1)),
    );
    assert_eq!(sm.nodes[&nid(1)].epoch, 1);
    assert!(!sm.nodes[&nid(1)].is_draining());
}

/// Idempotence across leader changes: a re-proposal listing an id that the
/// first proposal already removed is an accepted no-op, not a rejection.
#[test]
fn evict_nodes_skips_missing_ids() {
    let mut sm = setup();
    apply_ok(&mut sm, evict_nodes_cmd(vec![nid(9)]));
    assert!(sm.nodes.contains_key(&nid(1)));
}

#[test]
fn evict_nodes_rejects_a_node_that_is_not_draining() {
    let mut sm = setup();
    assert_eq!(
        sm.apply(&evict_nodes_cmd(vec![nid(1)])).unwrap_err(),
        RejectionReason::InvalidBatch(vec![Rejection {
            item_index: 0,
            reason: RejectionReason::NodeNotDraining(nid(1))
        }])
    );
    assert!(sm.nodes.contains_key(&nid(1)));
}

/// The whole command rejects, not just the offending item — a listed node
/// with live work is a proposer bug, and the batch is all-or-nothing.
#[test]
fn evict_nodes_rejects_a_drained_node_that_still_holds_live_work() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(4_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(4_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, set_draining_cmd(nid(1), true));

    assert_eq!(
        sm.apply(&evict_nodes_cmd(vec![nid(1)])).unwrap_err(),
        RejectionReason::InvalidBatch(vec![Rejection {
            item_index: 0,
            reason: RejectionReason::NodeNotEmpty(nid(1))
        }])
    );
    assert!(sm.nodes.contains_key(&nid(1)));

    // Once the work settles the allocation is released and the same command
    // applies.
    apply_ok(
        &mut sm,
        outcome_cmd(
            aid(11),
            AttemptOutcome::Exited { code: 0 },
            30,
            ts(TS_US + 1),
        ),
    );
    apply_ok(&mut sm, evict_nodes_cmd(vec![nid(1)]));
    assert!(!sm.nodes.contains_key(&nid(1)));
}

/// `SetNodeDraining` is the heartbeat half of the agent's announcement
/// (ADR 0041): machine-proposed, no events, and it never writes the drain
/// record.
#[test]
fn set_node_draining_gates_placements_and_leaves_the_drain_record_alone() {
    let mut sm = setup();
    let applied = apply_ok(&mut sm, set_draining_cmd(nid(1), true));
    assert!(applied.events.is_empty());
    assert!(sm.nodes[&nid(1)].draining);
    assert_eq!(sm.nodes[&nid(1)].node.drain, None);
    assert!(sm.nodes[&nid(1)].is_draining());

    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    let rejection = sm
        .apply(&place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ))
        .unwrap_err();
    assert_eq!(
        rejection,
        RejectionReason::InvalidBatch(vec![Rejection {
            item_index: 0,
            reason: RejectionReason::NodeDraining(nid(1))
        }])
    );

    // Idempotent, and reversible: an agent that abandons its shutdown says so
    // on the next heartbeat.
    apply_ok(&mut sm, set_draining_cmd(nid(1), true));
    apply_ok(&mut sm, set_draining_cmd(nid(1), false));
    assert!(!sm.nodes[&nid(1)].is_draining());
}

/// The operator's drain and the agent's announcement are independent:
/// clearing one never clears the other.
#[test]
fn set_node_draining_and_the_operator_drain_are_independent() {
    let mut sm = setup();
    apply_ok(&mut sm, drain_cmd(nid(1)));
    apply_ok(&mut sm, set_draining_cmd(nid(1), true));
    apply_ok(&mut sm, set_draining_cmd(nid(1), false));
    assert!(
        sm.nodes[&nid(1)].node.drain.is_some(),
        "clearing the agent announcement must not lift the operator's drain"
    );
    assert!(sm.nodes[&nid(1)].is_draining());
}

#[test]
fn set_node_draining_rejects_an_unknown_node() {
    let mut sm = setup();
    assert_eq!(
        sm.apply(&set_draining_cmd(nid(9), true)).unwrap_err(),
        RejectionReason::UnknownNode(nid(9))
    );
}

/// The agent's own announcement gates placements on its own, without
/// touching the operator's drain (ADR 0041): two flags, one gate.
#[test]
fn agent_announced_drain_blocks_placements_without_touching_the_drain_record() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        register_node_cmd_draining(nid(1), cpu(10_000), ts(TS_US + 1), true),
    );
    assert_eq!(
        sm.nodes[&nid(1)].node.drain,
        None,
        "an agent report never writes the operator's drain"
    );
    assert!(sm.nodes[&nid(1)].is_draining());

    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    let rejection = sm
        .apply(&place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ))
        .unwrap_err();
    assert_eq!(
        rejection,
        RejectionReason::InvalidBatch(vec![Rejection {
            item_index: 0,
            reason: RejectionReason::NodeDraining(nid(1))
        }])
    );

    // The agent came back: its earlier "I am leaving" is void, and the node
    // takes work again at the same log position that bumps the epoch.
    apply_ok(
        &mut sm,
        register_node_cmd_draining(nid(1), cpu(10_000), ts(TS_US + 2), false),
    );
    assert!(!sm.nodes[&nid(1)].is_draining());
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
}

/// Host facts and the detection reading are agent-reported description, so
/// re-registration overwrites them wholesale — the same rule as capacity,
/// labels, and `service_addr`. A re-imaged or upgraded machine must not leave
/// half of the previous host's story behind.
#[test]
fn reregistration_overwrites_host_facts() {
    let mut sm = setup();

    let first = HostFacts {
        os: "linux".into(),
        os_version: "Debian GNU/Linux 11 (bullseye)".into(),
        kernel_version: "5.10.0-28-amd64".into(),
        arch: "x86_64".into(),
        cpu_model: "AMD EPYC 7763 64-Core Processor".into(),
        physical_cores: 8,
        logical_cores: 16,
        total_memory_bytes: 64 << 30,
        total_disk_bytes: 512 << 30,
        agent_version: "0.0.1".into(),
    };
    apply_ok(
        &mut sm,
        register_node_cmd_with_host(nid(1), cpu(20_000), ts(TS_US + 1), Some(first.clone())),
    );
    assert_eq!(sm.nodes[&nid(1)].node.host_facts.as_ref(), Some(&first));
    assert_eq!(sm.nodes[&nid(1)].node.detected_capacity, Some(cpu(20_000)));

    // The box is re-imaged: a newer distro, a newer agent, fewer cores.
    let second = HostFacts {
        os_version: "Debian GNU/Linux 12 (bookworm)".into(),
        kernel_version: "6.1.0-21-amd64".into(),
        physical_cores: 4,
        logical_cores: 8,
        agent_version: "0.0.2".into(),
        ..first.clone()
    };
    apply_ok(
        &mut sm,
        register_node_cmd_with_host(nid(1), cpu(8_000), ts(TS_US + 2), Some(second.clone())),
    );
    assert_eq!(
        sm.nodes[&nid(1)].node.host_facts.as_ref(),
        Some(&second),
        "the new facts replace the old ones outright, field for field"
    );
    assert_eq!(sm.nodes[&nid(1)].node.detected_capacity, Some(cpu(8_000)));

    // An agent that reports nothing clears them: absent is a real state, not
    // "keep whatever you had".
    apply_ok(
        &mut sm,
        register_node_cmd_with_host(nid(1), cpu(8_000), ts(TS_US + 3), None),
    );
    assert_eq!(sm.nodes[&nid(1)].node.host_facts, None);
    assert_eq!(sm.nodes[&nid(1)].node.detected_capacity, None);
}

#[test]
fn drained_node_rejects_placements_but_keeps_funding() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(8_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(8_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(10_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(10_000)),
            base_ts(),
        ),
    );

    apply_ok(
        &mut sm,
        Command::SetNodeDrain(SetNodeDrain {
            node: nid(1),
            drain: Some(Drain {
                requested_at: base_ts(),
                deadline: None,
            }),
            updated_at: base_ts(),
            actor: None,
        }),
    );
    apply_ok(
        &mut sm,
        submit_cmd(jid(3), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    let rejection = sm
        .apply(&place_cmd(
            placement(jid(3), aid(33), alid(333), nid(1), cpu(1_000)),
            base_ts(),
        ))
        .unwrap_err();
    assert_eq!(
        rejection,
        RejectionReason::InvalidBatch(vec![Rejection {
            item_index: 0,
            reason: RejectionReason::NodeDraining(nid(1))
        }])
    );

    // Existing accrual keeps funding on the drained node.
    apply_ok(
        &mut sm,
        outcome_cmd(
            aid(11),
            AttemptOutcome::Exited { code: 0 },
            30,
            ts(TS_US + 1),
        ),
    );
    assert_eq!(
        sm.allocations[&alid(222)].allocation.state,
        AllocationState::Funded
    );
}

#[test]
fn eviction_rejects_live_jobs_and_skips_missing() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    let rejection = sm
        .apply(&Command::EvictTerminalJobs(EvictTerminalJobs {
            jobs: vec![jid(1)],
            evicted_at: base_ts(),
        }))
        .unwrap_err();
    assert_eq!(
        rejection,
        RejectionReason::InvalidBatch(vec![Rejection {
            item_index: 0,
            reason: RejectionReason::JobNotTerminal(jid(1))
        }])
    );

    // Missing ids skip silently: duplicate eviction proposals are idempotent.
    apply_ok(&mut sm, abort_cmd(jid(1), base_ts()));
    let evict = Command::EvictTerminalJobs(EvictTerminalJobs {
        jobs: vec![jid(1), jid(999)],
        evicted_at: base_ts(),
    });
    apply_ok(&mut sm, evict.clone());
    apply_ok(&mut sm, evict);
    assert!(sm.jobs.is_empty());
}

/// ADR 0043 before-keys: an eviction removes the job outright, so the event
/// has to carry the scope keys a subscription filter judges it by — by the
/// time the fanout sees it there is nothing left in state to look up.
#[test]
fn eviction_carries_the_evicted_jobs_scope_keys() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    let mut map = JobMetadata::new();
    map.insert("team".into(), "platform".to_string());
    apply_ok(&mut sm, replace_cmd(jid(1), map.clone()));
    apply_ok(&mut sm, abort_cmd(jid(1), base_ts()));

    let applied = apply_ok(
        &mut sm,
        Command::EvictTerminalJobs(EvictTerminalJobs {
            jobs: vec![jid(1)],
            evicted_at: base_ts(),
        }),
    );
    let [Event::JobEvicted { job, scope }] = applied.events.as_slice() else {
        panic!(
            "expected exactly one eviction event, got {:?}",
            applied.events
        );
    };
    assert_eq!(*job, jid(1));
    // The job's own entity heads the chain, so an `exact` filter matches it
    // and a `subtree` one finds it anywhere along the chain.
    assert_eq!(scope.entity_chain.first(), Some(&ROOT));
    assert_eq!(scope.metadata, map);
    assert!(sm.jobs.is_empty());
}

#[test]
fn terminal_timestamp_is_stamped_by_the_resolving_command() {
    let mut sm = setup();

    // Immediate abort of a queued job: stamped from the abort's
    // `requested_at`.
    let queued = jid(1);
    apply_ok(
        &mut sm,
        submit_cmd(queued, cpu(1_000), None, RetryPolicy::default()),
    );
    assert_eq!(sm.jobs[&queued].terminal_at, None);
    apply_ok(&mut sm, abort_cmd(queued, ts(TS_US + 10)));
    assert_eq!(sm.jobs[&queued].state, JobState::Aborted);
    assert_eq!(sm.jobs[&queued].terminal_at, Some(ts(TS_US + 10)));

    // Normal outcome: stamped from the outcome report's `observed_at`.
    let ran = jid(2);
    apply_ok(
        &mut sm,
        submit_cmd(ran, cpu(1_000), Some(60), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(ran, aid(21), alid(210), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(21), ts(TS_US + 1)));
    apply_ok(&mut sm, started_cmd(aid(21), ts(TS_US + 2)));
    let done_at = ts(TS_US + 60_000_000);
    apply_ok(
        &mut sm,
        outcome_cmd(aid(21), AttemptOutcome::Exited { code: 0 }, 60, done_at),
    );
    assert_eq!(sm.jobs[&ran].state, JobState::Succeeded);
    assert_eq!(sm.jobs[&ran].terminal_at, Some(done_at));

    // A requeue is not terminal: the field stays `None` through the retry
    // and carries the *final* resolution's time, not the first failure's.
    let retried = jid(3);
    let one_retry = RetryPolicy {
        max_retries: 1,
        retry_user_errors: false,
    };
    apply_ok(
        &mut sm,
        submit_cmd(retried, cpu(1_000), Some(60), one_retry),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(retried, aid(31), alid(310), nid(1), cpu(1_000)),
            ts(TS_US + 20),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(31), ts(TS_US + 21)));
    apply_ok(&mut sm, started_cmd(aid(31), ts(TS_US + 22)));
    apply_ok(
        &mut sm,
        outcome_cmd(aid(31), AttemptOutcome::AgentError, 1, ts(TS_US + 30)),
    );
    assert_eq!(sm.jobs[&retried].state, JobState::Queued);
    assert_eq!(sm.jobs[&retried].terminal_at, None);
    apply_ok(
        &mut sm,
        place_cmd(
            placement(retried, aid(32), alid(320), nid(1), cpu(1_000)),
            ts(TS_US + 40),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(32), ts(TS_US + 41)));
    apply_ok(&mut sm, started_cmd(aid(32), ts(TS_US + 42)));
    let failed_at = ts(TS_US + 50);
    apply_ok(
        &mut sm,
        outcome_cmd(aid(32), AttemptOutcome::AgentError, 1, failed_at),
    );
    assert_eq!(sm.jobs[&retried].state, JobState::Failed);
    assert_eq!(sm.jobs[&retried].terminal_at, Some(failed_at));
}

#[test]
fn reconcile_and_node_loss_stamp_the_terminal_timestamp() {
    let mut sm = setup();
    let no_retry = RetryPolicy {
        max_retries: 0,
        retry_user_errors: false,
    };

    // Reconcile-lost: stamped from the reconcile report's `observed_at`.
    let reconciled = jid(1);
    apply_ok(
        &mut sm,
        submit_cmd(reconciled, cpu(1_000), Some(60), no_retry),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(reconciled, aid(11), alid(110), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), ts(TS_US + 1)));
    let observed_at = ts(TS_US + 90);
    apply_ok(
        &mut sm,
        Command::ReconcileNode(ReconcileNode {
            node: nid(1),
            node_epoch: 1,
            adopted: vec![],
            lost: vec![LostAttempt {
                attempt: aid(11),
                outcome: AttemptOutcome::AgentError,
                actual_runtime: Duration::ZERO,
            }],
            observed_at,
        }),
    );
    assert_eq!(sm.jobs[&reconciled].state, JobState::Failed);
    assert_eq!(sm.jobs[&reconciled].terminal_at, Some(observed_at));

    // Node loss: stamped from `declared_at`.
    let stranded = jid(2);
    apply_ok(
        &mut sm,
        submit_cmd(stranded, cpu(1_000), Some(60), no_retry),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(stranded, aid(21), alid(210), nid(1), cpu(1_000)),
            ts(TS_US + 100),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(21), ts(TS_US + 101)));
    apply_ok(&mut sm, started_cmd(aid(21), ts(TS_US + 102)));
    let declared_at = ts(TS_US + 200);
    apply_ok(
        &mut sm,
        Command::DeclareNodeLost(DeclareNodeLost {
            node: nid(1),
            declared_at,
        }),
    );
    assert_eq!(sm.jobs[&stranded].state, JobState::Failed);
    assert_eq!(sm.jobs[&stranded].terminal_at, Some(declared_at));
}

#[test]
fn quota_entity_updates_preserve_usage_and_refuse_a_move() {
    let mut sm = setup();
    apply_ok(&mut sm, configure_entity_cmd(qid(2), Some(ROOT)));
    apply_ok(&mut sm, configure_entity_cmd(qid(3), Some(qid(2))));
    // Parents are fixed at creation (ADR 0045): the root cannot move, so it
    // cannot be moved under its own grandchild either.
    let rejection = sm
        .apply(&configure_entity_cmd(ROOT, Some(qid(3))))
        .unwrap_err();
    assert_eq!(rejection, RejectionReason::QuotaEntityImmutable(ROOT));
    assert_eq!(sm.quota_entities[&ROOT].parent, None);

    // Updates keep the accumulator: reconfiguration is not an amnesty.
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(4_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(4_000)),
            base_ts(),
        ),
    );
    let usage = sm.quota_entities[&ROOT].usage;
    apply_ok(&mut sm, configure_entity_cmd(ROOT, None));
    assert_eq!(sm.quota_entities[&ROOT].usage, usage);
}

#[test]
fn quota_entity_timestamps_stamp_on_create_and_advance_only_updated() {
    let mut sm = setup();
    let create_at = ts(1_000_000);
    let update_at = ts(9_000_000);
    let configure = |entity, parent, name: &str, at| {
        Command::ConfigureQuotaEntity(ConfigureQuotaEntity {
            entity,
            parent,
            name: name.into(),
            quota: CostUnits(1_000_000_000_000),
            updated_at: at,
            actor: None,
            preemptible: None,
        })
    };

    // On insert, created_at == updated_at == the command's stamp.
    apply_ok(&mut sm, configure(qid(7), Some(ROOT), "seven", create_at));
    let created = &sm.quota_entities[&qid(7)];
    assert_eq!(created.created_at, create_at);
    assert_eq!(created.updated_at, create_at);

    // On update, updated_at advances to the new stamp; created_at is preserved.
    apply_ok(&mut sm, configure(qid(7), Some(ROOT), "seven", update_at));
    let updated = &sm.quota_entities[&qid(7)];
    assert_eq!(updated.created_at, create_at);
    assert_eq!(updated.updated_at, update_at);
}

#[test]
fn charges_propagate_to_ancestors() {
    let mut sm = setup();
    apply_ok(&mut sm, configure_entity_cmd(qid(2), Some(ROOT)));
    let mut cmd = submit_cmd(jid(1), cpu(4_000), Some(3_600), RetryPolicy::default());
    if let Command::SubmitJob(ref mut s) = cmd {
        s.job.quota_entity = qid(2);
    }
    apply_ok(&mut sm, cmd);
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(4_000)),
            base_ts(),
        ),
    );
    let leaf = sm.quota_entities[&qid(2)].usage.usage;
    let root = sm.quota_entities[&ROOT].usage.usage;
    assert!(!leaf.is_zero());
    assert_eq!(
        leaf, root,
        "every ancestor on the path is charged the same cost"
    );
}

#[test]
fn cluster_version_bumps_are_monotonic() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        Command::BumpClusterVersion(BumpClusterVersion {
            to: 2,
            bumped_at: base_ts(),
            actor: None,
        }),
    );
    assert_eq!(sm.cluster_version, 2);
    let rejection = sm
        .apply(&Command::BumpClusterVersion(BumpClusterVersion {
            to: 2,
            bumped_at: base_ts(),
            actor: None,
        }))
        .unwrap_err();
    assert_eq!(
        rejection,
        RejectionReason::ClusterVersionNotMonotonic {
            current: 2,
            requested: 2
        }
    );
}

#[test]
fn rejection_is_a_deterministic_no_op_that_bumps_version() {
    let mut sm = setup();
    let mut expected = sm.clone();
    let rejection = sm.apply(&abort_cmd(jid(404), base_ts())).unwrap_err();
    assert_eq!(rejection, RejectionReason::UnknownJob(jid(404)));
    // A rejected command is an applied (no-op) log entry: only version moves.
    expected.version += 1;
    assert_eq!(sm, expected);
}

#[test]
fn stale_and_duplicate_reports_reject_monotonically() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );

    // Dispatch of a non-Ready attempt, started before dispatch, duplicate
    // started: all deterministic StaleAttemptState rejections.
    assert_eq!(
        sm.apply(&started_cmd(aid(11), base_ts())).unwrap_err(),
        RejectionReason::StaleAttemptState(aid(11))
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    assert_eq!(
        sm.apply(&dispatch_cmd(aid(11), base_ts())).unwrap_err(),
        RejectionReason::StaleAttemptState(aid(11))
    );
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    assert_eq!(
        sm.apply(&started_cmd(aid(11), base_ts())).unwrap_err(),
        RejectionReason::StaleAttemptState(aid(11))
    );
}

/// `submit_cmd` with the command's `submitted_at` moved to `at`.
fn submit_at(job: JobId, at: coppice_core::time::Timestamp) -> Command {
    match submit_cmd(job, cpu(1_000), None, RetryPolicy::default()) {
        Command::SubmitJob(mut c) => {
            c.submitted_at = at;
            Command::SubmitJob(c)
        }
        other => other,
    }
}

/// ADR 0026 as amended: a fresh submission's id must be a UUIDv7 minted
/// within the admission window around the command's own `submitted_at` —
/// generous behind (a long retry loop), tight ahead (a future id would pin
/// its job to the top of the newest-first list).
#[test]
fn a_fresh_submission_requires_a_v7_id_inside_the_window() {
    use coppice_core::id::{JobIdError, JOB_ID_MAX_AGE, JOB_ID_MAX_AHEAD};
    let mut sm = setup();
    let now = base_ts();
    let past_the_edge = Duration::from_secs(1);

    // Not v7 at all: a v4, and a hand-rolled counter id.
    for raw in [uuid::Uuid::new_v4(), uuid::Uuid::from_u128(7)] {
        let id = JobId(raw);
        assert_eq!(
            sm.apply(&submit_at(id, now)),
            Err(RejectionReason::InvalidJobId(JobIdError::NotV7 { id }))
        );
    }

    // Minted too long before the submission reached the leader.
    let old = JobId::v7_at(now.saturating_sub(JOB_ID_MAX_AGE + past_the_edge), 1);
    assert_eq!(
        sm.apply(&submit_at(old, now)),
        Err(RejectionReason::InvalidJobId(JobIdError::TooOld {
            id: old,
            age: JOB_ID_MAX_AGE + past_the_edge,
            max: JOB_ID_MAX_AGE,
        }))
    );
    // Minted too far in the future.
    let ahead = JobId::v7_at(now.saturating_add(JOB_ID_MAX_AHEAD + past_the_edge), 2);
    assert_eq!(
        sm.apply(&submit_at(ahead, now)),
        Err(RejectionReason::InvalidJobId(JobIdError::TooFarAhead {
            id: ahead,
            ahead: JOB_ID_MAX_AHEAD + past_the_edge,
            max: JOB_ID_MAX_AHEAD,
        }))
    );
    assert!(sm.jobs.is_empty(), "no rejected submission lands in state");

    // Both edges of the window are admitted.
    let oldest = JobId::v7_at(now.saturating_sub(JOB_ID_MAX_AGE), 3);
    apply_ok(&mut sm, submit_at(oldest, now));
    let newest = JobId::v7_at(now.saturating_add(JOB_ID_MAX_AHEAD), 4);
    apply_ok(&mut sm, submit_at(newest, now));
}

/// The window applies only to fresh submissions: a retry of a committed
/// submission is resolved by identity however long the client took, so a
/// retry loop spanning more than the window still gets its accepted no-op.
#[test]
fn a_retry_of_a_committed_submission_is_exempt_from_the_window() {
    use coppice_core::id::JOB_ID_MAX_AGE;
    let mut sm = setup();
    apply_ok(&mut sm, submit_at(jid(1), base_ts()));
    let much_later = base_ts().saturating_add(JOB_ID_MAX_AGE.saturating_mul(2));
    let applied = sm
        .apply(&submit_at(jid(1), much_later))
        .expect("an identical retry is an accepted no-op whatever the id's age");
    assert_eq!(applied, Applied::default());
    assert_eq!(
        sm.jobs[&jid(1)].submitted_at,
        base_ts(),
        "the original commit stands"
    );
}

#[test]
fn submit_validates_identity_and_entity() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    // Same client-minted id, different spec: a distinct intent, rejected.
    assert_eq!(
        sm.apply(&submit_cmd(
            jid(1),
            cpu(2_000),
            None,
            RetryPolicy::default()
        ))
        .unwrap_err(),
        RejectionReason::SubmitSpecMismatch(jid(1))
    );
    let mut cmd = submit_cmd(jid(2), cpu(1_000), None, RetryPolicy::default());
    if let Command::SubmitJob(ref mut s) = cmd {
        s.job.quota_entity = qid(404);
    }
    assert_eq!(
        sm.apply(&cmd).unwrap_err(),
        RejectionReason::UnknownQuotaEntity(qid(404))
    );
}

/// The job id is the submission's idempotency identity (ADR 0026, KOI-2): an
/// identical resubmission — a client retry after an unknown outcome, or a
/// re-proposal across a leader change — is an accepted no-op with no events,
/// so the retrying client observes success and the original job.
#[test]
fn identical_resubmission_is_an_accepted_no_op() {
    let mut sm = setup();
    let cmd = submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default());
    apply_ok(&mut sm, cmd.clone());
    let mut expected = sm.clone();

    let applied = apply_ok(&mut sm, cmd.clone());
    assert_eq!(applied.events, vec![], "a repeat must not re-emit events");
    // Only the applied-entry counter moves; the job record is untouched.
    expected.version += 1;
    assert_eq!(sm, expected);

    // A different `submitted_at` (a retry re-stamps it) and multiplier are
    // not identity: the original commit's values stay authoritative.
    let mut restamped = cmd.clone();
    if let Command::SubmitJob(ref mut s) = restamped {
        s.submitted_at += Duration::from_secs(1);
    }
    apply_ok(&mut sm, restamped);
    expected.version += 1;
    assert_eq!(sm, expected);
}

/// The idempotent repeat holds for the job's whole residence in replicated
/// state — after an abort mutated the record and after the job went terminal
/// — because `abort_requested` and lifecycle state are apply-owned, not
/// submission identity.
#[test]
fn resubmission_stays_idempotent_after_abort_and_terminal_state() {
    let mut sm = setup();
    let cmd = submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default());
    apply_ok(&mut sm, cmd.clone());
    // Queued job: abort is immediate and terminal.
    apply_ok(&mut sm, abort_cmd(jid(1), base_ts()));
    assert!(sm.jobs[&jid(1)].state.is_terminal());

    let mut expected = sm.clone();
    let applied = apply_ok(&mut sm, cmd);
    assert_eq!(applied.events, vec![]);
    expected.version += 1;
    assert_eq!(sm, expected);
}

/// ADR 0029 / ADR 0046: a job placed with no declared `max_runtime` pays one
/// interval up front at the folded (unbounded × base) multiplier, and its
/// charge record carries a full refund fraction — the interval is the
/// platform's estimate, never a claim to retain against.
#[test]
fn unbounded_placement_charges_folded_rate_and_records_full_refund() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    // 1 core = 1_000_000 µCU/s; one 1800 s interval; base 1× is folded with
    // the default 2.0× unbounded multiplier.
    let expected = CostUnits(1_000_000 * 1_800 * 2);
    assert_eq!(sm.attempts[&aid(11)].charge.amount, expected);
    assert_eq!(
        sm.attempts[&aid(11)].charge.refund_fraction_milli,
        FULL_REFUND_MILLI
    );
    assert_eq!(
        sm.attempts[&aid(11)].multiplier,
        PriorityMultiplier::from_integer(2),
        "the unbounded multiplier is folded into the recorded multiplier"
    );
    // Same tick as configure: no decay, so usage is exactly the charge.
    assert_eq!(sm.quota_entities[&ROOT].usage.usage, expected);
}

/// One interval at the folded multiplier, in µCU, for a 1-core job.
const INTERVAL_COST: u64 = 1_000_000 * 1_800 * 2;

/// A cluster with one unbounded 1-core attempt (`aid(11)`) placed,
/// dispatched and started at the base instant.
fn running_unbounded() -> StateMachine {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    assert_eq!(sm.attempts[&aid(11)].attempt.state, AttemptState::Running);
    sm
}

/// Applying `cmd` must change nothing but the applied-entry counter.
fn assert_noop_but_version(sm: &mut StateMachine, cmd: Command) {
    let mut expected = sm.clone();
    let applied = apply_ok(sm, cmd);
    assert_eq!(applied.events, vec![]);
    expected.version += 1;
    assert_eq!(*sm, expected);
}

/// ADR 0046: a bounded job's charge is unchanged by interval charging — the
/// whole declared bound up front, no interval, the policy refund fraction.
#[test]
fn bounded_placement_charge_is_unchanged_and_has_no_interval() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    let charge = &sm.attempts[&aid(11)].charge;
    assert_eq!(charge.amount, CostUnits(1_000_000 * 3_600));
    assert_eq!(charge.interval, None);
    assert_eq!(
        charge.refund_fraction_milli,
        sm.policy.refund_fraction_milli
    );
}

/// ADR 0046: placement charges exactly one interval and records the
/// interval length and a paid count of one.
#[test]
fn unbounded_placement_records_one_paid_interval() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    let charge = &sm.attempts[&aid(11)].charge;
    assert_eq!(charge.amount, CostUnits(INTERVAL_COST));
    assert_eq!(charge.charged_at, base_ts());
    assert_eq!(
        charge.interval,
        Some(ChargeInterval {
            seconds: 1_800,
            paid: 1,
            last_tranche: CostUnits(INTERVAL_COST),
            prior_charged_at: base_ts(),
        })
    );
    assert_eq!(
        sm.quota_entities[&ROOT].usage.usage,
        CostUnits(INTERVAL_COST)
    );
}

/// ADR 0046: an attempt that has not started running is not consuming
/// runtime, so a renewal naming it is skipped.
#[test]
fn renewal_before_start_is_skipped() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    let late = ts(TS_US + 10_000 * 1_000_000);
    assert_noop_but_version(&mut sm, renew_cmd(vec![(aid(11), 1)], late));
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    assert_noop_but_version(&mut sm, renew_cmd(vec![(aid(11), 1)], late));
}

/// ADR 0046: at `started_at + interval` the second interval is due; a repeat
/// of the same proposal (stale `paid`) is a no-op.
#[test]
fn renewal_at_the_boundary_charges_one_more_interval_once() {
    let mut sm = running_unbounded();
    let before = sm.quota_entities[&ROOT].usage;
    let at = ts(TS_US + 1_800 * 1_000_000);
    let cmd = renew_cmd(vec![(aid(11), 1)], at);
    let applied = apply_ok(&mut sm, cmd.clone());
    assert_eq!(applied.events, vec![]);

    let charge = &sm.attempts[&aid(11)].charge;
    assert_eq!(charge.amount, CostUnits(2 * INTERVAL_COST));
    assert_eq!(charge.charged_at, at);
    assert_eq!(charge.interval.map(|i| i.paid), Some(2));
    // The tranche is the one interval just charged; the placement's charge
    // is now the prior one.
    assert_eq!(
        charge
            .interval
            .map(|i| (i.last_tranche, i.prior_charged_at)),
        Some((CostUnits(INTERVAL_COST), base_ts()))
    );
    let decayed = sm
        .policy
        .decay
        .decay_between(before.usage, before.last_update, at);
    assert_eq!(
        sm.quota_entities[&ROOT].usage.usage,
        decayed.saturating_add(CostUnits(INTERVAL_COST))
    );

    assert_noop_but_version(&mut sm, cmd);
}

/// ADR 0046: after an outage several intervals are overdue; one renewal pays
/// them all, and the current one, in a single step.
#[test]
fn renewal_catches_up_missed_intervals_in_one_step() {
    let mut sm = running_unbounded();
    let before = sm.quota_entities[&ROOT].usage;
    let at = ts(TS_US + (3 * 1_800 + 5) * 1_000_000);
    apply_ok(&mut sm, renew_cmd(vec![(aid(11), 1)], at));
    let charge = &sm.attempts[&aid(11)].charge;
    assert_eq!(charge.interval.map(|i| i.paid), Some(4));
    assert_eq!(charge.amount, CostUnits(4 * INTERVAL_COST));
    assert_eq!(charge.charged_at, at);
    // One tranche covering all three intervals caught up on.
    assert_eq!(
        charge
            .interval
            .map(|i| (i.last_tranche, i.prior_charged_at)),
        Some((CostUnits(3 * INTERVAL_COST), base_ts()))
    );
    let decayed = sm
        .policy
        .decay
        .decay_between(before.usage, before.last_update, at);
    assert_eq!(
        sm.quota_entities[&ROOT].usage.usage,
        decayed.saturating_add(CostUnits(3 * INTERVAL_COST))
    );
}

/// ADR 0046: a renewal proposed while the paid interval still covers the
/// runtime is skipped.
#[test]
fn renewal_not_yet_due_is_skipped() {
    let mut sm = running_unbounded();
    assert_noop_but_version(
        &mut sm,
        renew_cmd(vec![(aid(11), 1)], ts(TS_US + 100 * 1_000_000)),
    );
}

/// ADR 0046: naming a bounded attempt is a proposer bug and rejects the
/// whole batch, leaving state untouched; a missing attempt id in the batch
/// does not reject.
#[test]
fn renewal_naming_a_bounded_attempt_rejects_the_batch() {
    let mut sm = running_unbounded();
    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    let at = ts(TS_US + 5_000 * 1_000_000);
    let mut expected = sm.clone();
    let cmd = renew_cmd(vec![(aid(11), 1), (aid(22), 1), (aid(99), 1)], at);
    let reason = sm
        .apply(&cmd)
        .expect_err("a bounded item rejects the batch");
    assert_eq!(
        reason,
        RejectionReason::InvalidBatch(vec![Rejection {
            item_index: 1,
            reason: RejectionReason::AttemptNotIntervalCharged(aid(22)),
        }])
    );
    expected.version += 1;
    assert_eq!(sm, expected);

    // A missing attempt alone is a silent skip.
    assert_noop_but_version(&mut sm, renew_cmd(vec![(aid(99), 1)], at));
}

/// ADR 0046: ending mid-interval after a renewal refunds the unused part of
/// the latest interval in full — no retention even though the exit is
/// job-attributable — decayed from the renewal's instant.
#[test]
fn termination_mid_interval_refunds_unused_in_full_from_the_renewal() {
    let mut sm = running_unbounded();
    let renewed_at = ts(TS_US + 1_800 * 1_000_000);
    apply_ok(&mut sm, renew_cmd(vec![(aid(11), 1)], renewed_at));
    let end = ts(TS_US + 2_400 * 1_000_000);
    apply_ok(&mut sm, exited_cmd(aid(11), end));
    apply_ok(
        &mut sm,
        outcome_cmd(aid(11), AttemptOutcome::Exited { code: 0 }, 2_400, end),
    );
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Succeeded);
    let unused = CostUnits(1_000_000 * (3_600 - 2_400) * 2);
    let refund = sm.policy.decay.decay_between(unused, renewed_at, end);
    assert_eq!(
        sm.attempts[&aid(11)].settlement,
        Some(Settlement {
            actual_cost: CostUnits(1_000_000 * 2_400 * 2),
            true_up: TrueUp::Refund(refund),
        })
    );
}

/// A second renewal moves the prior charge timestamp on to the first
/// renewal's, and its tranche is its own interval only.
#[test]
fn successive_renewals_track_the_previous_charge() {
    let mut sm = running_unbounded();
    let first = ts(TS_US + 1_800 * 1_000_000);
    let second = ts(TS_US + 3_600 * 1_000_000);
    apply_ok(&mut sm, renew_cmd(vec![(aid(11), 1)], first));
    apply_ok(&mut sm, renew_cmd(vec![(aid(11), 2)], second));
    let charge = &sm.attempts[&aid(11)].charge;
    assert_eq!(charge.charged_at, second);
    assert_eq!(
        charge.interval,
        Some(ChargeInterval {
            seconds: 1_800,
            paid: 3,
            last_tranche: CostUnits(INTERVAL_COST),
            prior_charged_at: first,
        })
    );
}

/// An attempt that exits just before a renewal whose exit report applies
/// after it: the unused charge is the whole new tranche plus the tail of the
/// previous interval. Each part decays from its own charge — the tranche
/// from the renewal, the tail from placement — so the older part is not
/// over-refunded and ancestor usage is not understated.
#[test]
fn exit_reported_after_a_renewal_decays_each_tranche_from_its_own_charge() {
    let mut sm = running_unbounded();
    // Exits at 1790 s, renewal at 1800 s, outcome reported at 1810 s.
    let renewed_at = ts(TS_US + 1_800 * 1_000_000);
    let reported = ts(TS_US + 1_810 * 1_000_000);
    apply_ok(&mut sm, renew_cmd(vec![(aid(11), 1)], renewed_at));
    apply_ok(&mut sm, exited_cmd(aid(11), reported));
    let before = sm.quota_entities[&ROOT].usage;
    apply_ok(
        &mut sm,
        outcome_cmd(aid(11), AttemptOutcome::Exited { code: 0 }, 1_790, reported),
    );
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Succeeded);

    let decay = sm.policy.decay;
    let recent = CostUnits(INTERVAL_COST);
    let older = CostUnits(1_000_000 * 10 * 2);
    let refund = decay
        .decay_between(recent, renewed_at, reported)
        .saturating_add(decay.decay_between(older, base_ts(), reported));
    assert_eq!(
        sm.attempts[&aid(11)].settlement,
        Some(Settlement {
            actual_cost: CostUnits(1_000_000 * 1_790 * 2),
            true_up: TrueUp::Refund(refund),
        })
    );
    // Decaying the older part from the renewal instead would refund more.
    assert!(refund < decay.decay_between(recent.saturating_add(older), renewed_at, reported));
    assert_eq!(
        sm.quota_entities[&ROOT].usage.usage,
        decay
            .decay_between(before.usage, before.last_update, reported)
            .saturating_sub(refund)
    );
}

/// ADR 0046: the interval is captured at placement; a later policy edit does
/// not reprice an in-flight attempt.
#[test]
fn policy_interval_change_does_not_touch_an_in_flight_attempt() {
    let mut sm = running_unbounded();
    apply_ok(
        &mut sm,
        update_policy_cmd(PolicyConfig {
            unbounded_charge_interval_s: 600,
            ..test_policy(4)
        }),
    );
    assert_eq!(sm.policy.unbounded_charge_interval_s, 600);
    apply_ok(
        &mut sm,
        renew_cmd(vec![(aid(11), 1)], ts(TS_US + 1_800 * 1_000_000)),
    );
    let charge = &sm.attempts[&aid(11)].charge;
    assert_eq!(
        charge.interval.map(|i| (i.seconds, i.paid)),
        Some((1_800, 2))
    );
    assert_eq!(charge.amount, CostUnits(2 * INTERVAL_COST));
}

/// ADR 0046: a zero interval would charge nothing and renew forever, so
/// policy validation rejects it.
#[test]
fn zero_charge_interval_policy_is_rejected() {
    let mut sm = setup();
    let reason = sm
        .apply(&update_policy_cmd(PolicyConfig {
            unbounded_charge_interval_s: 0,
            ..test_policy(4)
        }))
        .expect_err("zero interval must reject");
    assert!(
        matches!(reason, RejectionReason::InvalidPolicy(_)),
        "{reason:?}"
    );
    assert_eq!(sm.policy.unbounded_charge_interval_s, 1_800);
}

/// ADR 0046: a `Finalizing` attempt has already exited; whatever it ran past
/// its paid intervals is the true-up's surcharge, not a renewal's.
#[test]
fn finalizing_attempt_is_not_renewed() {
    let mut sm = running_unbounded();
    apply_ok(&mut sm, exited_cmd(aid(11), ts(TS_US + 1)));
    assert_eq!(
        sm.attempts[&aid(11)].attempt.state,
        AttemptState::Finalizing
    );
    assert_noop_but_version(
        &mut sm,
        renew_cmd(vec![(aid(11), 1)], ts(TS_US + 5_000 * 1_000_000)),
    );
}

/// ADR 0029: a bounded job that ends job-attributably before its declared
/// bound refunds only `refund_fraction_milli` of the unused charge; the
/// remainder settles into usage. Charge and resolution share a tick, so the
/// retained µCU is exact.
#[test]
fn bounded_early_exit_retains_the_configured_fraction() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, exited_cmd(aid(11), ts(TS_US + 1)));
    apply_ok(
        &mut sm,
        outcome_cmd(
            aid(11),
            AttemptOutcome::Exited { code: 0 },
            900,
            ts(TS_US + 1),
        ),
    );
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Succeeded);
    // Charge 3600 s, ran 900 s: unused 2_700_000_000 µCU, of which the default
    // 750-milli fraction (2_025_000_000) refunds and 675_000_000 is retained
    // on top of the 900_000_000 actually consumed.
    let charge = 1_000_000 * 3_600;
    let actual = 1_000_000 * 900;
    let unused = charge - actual;
    let refunded = unused * 750 / 1000;
    assert_eq!(
        sm.quota_entities[&ROOT].usage.usage,
        CostUnits(charge - refunded)
    );
    // The attempt retains what it settled to — the only per-job record of
    // the refund once usage has absorbed it.
    assert_eq!(
        sm.attempts[&aid(11)].settlement,
        Some(Settlement {
            actual_cost: CostUnits(actual),
            true_up: TrueUp::Refund(CostUnits(refunded)),
        })
    );
}

/// ADR 0029: platform-attributable resolutions never retain, even for a
/// bounded job with a sub-1000 refund fraction. An attempt that never ran has
/// zero actual cost, so the whole charge returns and usage lands back at the
/// pre-placement level.
#[test]
fn platform_faults_refund_bounded_jobs_in_full() {
    // Revoked while accruing: the whale never started.
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(8_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(8_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    let before_whale = sm.quota_entities[&ROOT].usage.usage;
    apply_ok(
        &mut sm,
        submit_cmd(jid(2), cpu(10_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(22), alid(222), nid(1), cpu(10_000)),
            base_ts(),
        ),
    );
    assert_eq!(sm.attempts[&aid(22)].attempt.state, AttemptState::Accruing);
    assert!(
        sm.quota_entities[&ROOT].usage.usage > before_whale,
        "placement charges up front"
    );
    apply_ok(
        &mut sm,
        Command::CommitPlacements(CommitPlacements {
            expected_version: 0,
            revocations: vec![alid(222)],
            placements: vec![],
            proposed_at: base_ts(),
        }),
    );
    assert_eq!(
        sm.quota_entities[&ROOT].usage.usage, before_whale,
        "revoke refunds the whole bounded charge despite the 750-milli fraction"
    );

    // NodeLost while dispatched: still never started, so the same full refund.
    let mut sm = setup();
    let before = sm.quota_entities[&ROOT].usage.usage;
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    assert!(sm.quota_entities[&ROOT].usage.usage > before);
    apply_ok(
        &mut sm,
        Command::DeclareNodeLost(DeclareNodeLost {
            node: nid(1),
            declared_at: base_ts(),
        }),
    );
    assert_eq!(
        sm.attempts[&aid(11)].attempt.state,
        AttemptState::Terminal(AttemptOutcome::NodeLost)
    );
    assert_eq!(
        sm.quota_entities[&ROOT].usage.usage, before,
        "node loss refunds the whole bounded charge"
    );
}

/// ADR 0029: an unbounded job that finishes early refunds its unused synthetic
/// charge *in full* (the record's fraction is 1000), and both charge and
/// true-up price at the folded rate — so usage settles at exactly the
/// synthetic-rate consumption of what ran.
#[test]
fn unbounded_early_finish_refunds_synthetic_charge_in_full() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(&mut sm, dispatch_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, started_cmd(aid(11), base_ts()));
    apply_ok(&mut sm, exited_cmd(aid(11), ts(TS_US + 1)));
    apply_ok(
        &mut sm,
        outcome_cmd(
            aid(11),
            AttemptOutcome::Exited { code: 0 },
            900,
            ts(TS_US + 1),
        ),
    );
    // Ran 900 s at the folded 2.0× rate: 1_000_000 × 900 × 2 µCU. The rest of
    // the synthetic 24 h charge comes back in full.
    assert_eq!(
        sm.quota_entities[&ROOT].usage.usage,
        CostUnits(1_000_000 * 900 * 2)
    );
}

/// ADR 0029: `UpdatePolicy` validates the two incentive knobs at commit, like
/// the decay policy — a multiplier below 1.0 or a refund fraction above 1000
/// rejects as `InvalidPolicy`, a deterministic no-op.
#[test]
fn update_policy_rejects_bad_incentive_knobs() {
    let mut sm = setup();
    let mut low = test_policy(4);
    low.unbounded_runtime_multiplier = PriorityMultiplier(PriorityMultiplier::ONE.0 - 1);
    let r = sm.apply(&update_policy_cmd(low)).unwrap_err();
    assert!(matches!(r, RejectionReason::InvalidPolicy(_)), "got {r:?}");

    let mut high = test_policy(4);
    high.refund_fraction_milli = FULL_REFUND_MILLI + 1;
    let r = sm.apply(&update_policy_cmd(high)).unwrap_err();
    assert!(matches!(r, RejectionReason::InvalidPolicy(_)), "got {r:?}");

    // Both rejections left the policy untouched; a valid edit still applies.
    apply_ok(&mut sm, update_policy_cmd(test_policy(4)));
}

#[test]
fn v1_placement_shape_is_enforced() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    let mut p = placement(jid(1), aid(11), alid(111), nid(1), cpu(1_000));
    p.group = GroupId(jid(999).0);
    assert_eq!(
        sm.apply(&place_cmd(p, base_ts())).unwrap_err(),
        RejectionReason::InvalidBatch(vec![Rejection {
            item_index: 0,
            reason: RejectionReason::UnsupportedPlacementShape
        }])
    );
}

// ---- UpdateJobMetadata (ADR 0042) ----

fn update_metadata_cmd(job: JobId, update: JobMetadataUpdate, actor: Option<Actor>) -> Command {
    Command::UpdateJobMetadata(UpdateJobMetadata {
        job,
        update,
        actor,
        updated_at: base_ts(),
    })
}

fn replace_cmd(job: JobId, map: JobMetadata) -> Command {
    update_metadata_cmd(job, JobMetadataUpdate::Replace(map), None)
}

fn str_val(s: &str) -> String {
    s.to_string()
}

#[test]
fn update_job_metadata_replace_sets_whole_map_and_emits_event() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );

    let mut map = JobMetadata::new();
    map.insert("name".into(), str_val("nightly-build"));
    map.insert("ticket".into(), str_val("INC-1234"));

    let applied = apply_ok(&mut sm, replace_cmd(jid(1), map.clone()));
    // ADR 0043 before-keys: the event carries the map the job had *before*
    // this command, so a subscription filtered on a key this replace removed
    // still sees the update.
    assert_eq!(
        applied.events,
        vec![Event::JobMetadataUpdated {
            job: jid(1),
            previous: JobMetadata::new(),
        }]
    );
    assert_eq!(sm.jobs[&jid(1)].spec.metadata, map);
}

#[test]
fn update_job_metadata_patch_applies_set_then_unset_leaving_other_keys_alone() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );

    let mut initial = JobMetadata::new();
    initial.insert("name".into(), str_val("nightly-build"));
    initial.insert("ticket".into(), str_val("INC-1234"));
    initial.insert("stale".into(), str_val("drop-me"));
    apply_ok(&mut sm, replace_cmd(jid(1), initial.clone()));

    let mut set = JobMetadata::new();
    set.insert("ticket".into(), str_val("INC-5678"));
    set.insert("new_key".into(), "true".to_string());
    let mut unset = BTreeSet::new();
    unset.insert("stale".to_string());

    let applied = apply_ok(
        &mut sm,
        update_metadata_cmd(jid(1), JobMetadataUpdate::Patch { set, unset }, None),
    );
    assert_eq!(
        applied.events,
        vec![Event::JobMetadataUpdated {
            job: jid(1),
            previous: initial,
        }]
    );

    let mut expected = JobMetadata::new();
    expected.insert("name".into(), str_val("nightly-build"));
    expected.insert("ticket".into(), str_val("INC-5678"));
    expected.insert("new_key".into(), "true".to_string());
    assert_eq!(sm.jobs[&jid(1)].spec.metadata, expected);
}

#[test]
fn update_job_metadata_rejects_unknown_job() {
    let mut sm = setup();
    let reason = sm
        .apply(&replace_cmd(jid(404), JobMetadata::new()))
        .expect_err("no such job");
    assert_eq!(reason, RejectionReason::UnknownJob(jid(404)));
}

/// Ownership is re-derived from replicated state, exactly like `AbortJob`:
/// the job's own submitter can edit it with only a submitter binding, an
/// unrelated submitter is refused, and an operator over the quota entity
/// can edit anyone's.
#[test]
fn update_job_metadata_honors_ownership_then_falls_back_to_operator() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        update_authorization_cmd(vec![
            principal_binding("root", Role::Admin, None),
            principal_binding("ana", Role::Submitter, Some(ROOT)),
            principal_binding("bo", Role::Operator, Some(ROOT)),
        ]),
    );
    let ana = actor("ana");
    apply_ok(
        &mut sm,
        with_actor(
            submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
            ana.clone(),
        ),
    );
    apply_ok(
        &mut sm,
        with_actor(
            submit_cmd(jid(2), cpu(1_000), None, RetryPolicy::default()),
            ana.clone(),
        ),
    );

    let mut map = JobMetadata::new();
    map.insert("name".into(), str_val("whatever"));

    // A submitter with no ownership over job 1 is refused.
    let reason = sm
        .apply(&update_metadata_cmd(
            jid(1),
            JobMetadataUpdate::Replace(map.clone()),
            Some(actor("carol")),
        ))
        .expect_err("carol holds nothing");
    assert!(matches!(reason, RejectionReason::PermissionDenied(_)));

    // The owner can, with only a submitter binding.
    apply_ok(
        &mut sm,
        update_metadata_cmd(jid(1), JobMetadataUpdate::Replace(map.clone()), Some(ana)),
    );
    assert_eq!(sm.jobs[&jid(1)].spec.metadata, map);

    // An operator over the entity can edit anyone's.
    apply_ok(
        &mut sm,
        update_metadata_cmd(
            jid(2),
            JobMetadataUpdate::Replace(map.clone()),
            Some(actor("bo")),
        ),
    );
    assert_eq!(sm.jobs[&jid(2)].spec.metadata, map);
}

#[test]
fn update_job_metadata_rejects_oversized_value() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );

    let mut map = JobMetadata::new();
    map.insert("huge".into(), str_val(&"x".repeat(MAX_VALUE_BYTES + 1)));
    let reason = sm
        .apply(&replace_cmd(jid(1), map))
        .expect_err("value breaks the per-value size limit");
    assert!(
        matches!(reason, RejectionReason::InvalidJobMetadata(_)),
        "{reason:?}"
    );
    assert!(sm.jobs[&jid(1)].spec.metadata.is_empty());
}

#[test]
fn submit_job_rechecks_metadata_limits_and_counts_metadata_in_its_identity() {
    let mut sm = setup();
    let with_metadata = |map: JobMetadata| {
        let mut cmd = submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default());
        if let Command::SubmitJob(c) = &mut cmd {
            c.job.metadata = map;
        }
        cmd
    };

    // The apply-side re-check applies to a submission too (ADR 0042): a
    // proposer that skipped the API's admission check still cannot land an
    // oversized map.
    let mut huge = JobMetadata::new();
    huge.insert("huge".into(), str_val(&"x".repeat(MAX_VALUE_BYTES + 1)));
    let reason = sm
        .apply(&with_metadata(huge))
        .expect_err("submission breaks the per-value size limit");
    assert!(
        matches!(reason, RejectionReason::InvalidJobMetadata(_)),
        "{reason:?}"
    );
    assert!(!sm.jobs.contains_key(&jid(1)));

    // Metadata is part of the submission's identity (ADR 0026): the same id
    // with the same map is the idempotent retry, a different map is a
    // different intent and rejects rather than silently keeping the original.
    let mut named = JobMetadata::new();
    named.insert("name".into(), str_val("nightly"));
    apply_ok(&mut sm, with_metadata(named.clone()));
    apply_ok(&mut sm, with_metadata(named.clone()));
    let mut renamed = JobMetadata::new();
    renamed.insert("name".into(), str_val("adhoc"));
    assert_eq!(
        sm.apply(&with_metadata(renamed))
            .expect_err("a different map"),
        RejectionReason::SubmitSpecMismatch(jid(1))
    );
    assert_eq!(sm.jobs[&jid(1)].spec.metadata, named);
}

#[test]
fn submit_job_rechecks_env_limits_and_counts_env_in_its_identity() {
    let mut sm = setup();
    let with_env =
        |env: JobEnv| submit_cmd_with_env(jid(1), cpu(1_000), None, RetryPolicy::default(), env);

    // The apply-side re-check is what makes the limits real: env is only
    // ever set at submission, so this single check is the whole guard on
    // what replicated state can hold, whatever the proposer sent.
    let mut huge = JobEnv::new();
    huge.insert("HUGE".into(), "x".repeat(ENV_MAX_VALUE_BYTES + 1));
    let reason = sm
        .apply(&with_env(huge))
        .expect_err("value breaks the per-value size limit");
    assert!(
        matches!(reason, RejectionReason::InvalidJobEnv(_)),
        "{reason:?}"
    );
    assert!(!sm.jobs.contains_key(&jid(1)));

    // A malformed name is refused on the same path.
    let mut bad_name = JobEnv::new();
    bad_name.insert("1BAD".into(), "x".into());
    assert!(
        matches!(
            sm.apply(&with_env(bad_name))
                .expect_err("a non-portable name"),
            RejectionReason::InvalidJobEnv(_)
        ),
        "a name that is not a portable name must be refused"
    );

    // As is a map with too many variables.
    let too_many: JobEnv = (0..MAX_VARS + 1)
        .map(|i| (format!("V{i}"), String::new()))
        .collect();
    assert!(
        matches!(
            sm.apply(&with_env(too_many))
                .expect_err("over the variable count"),
            RejectionReason::InvalidJobEnv(_)
        ),
        "a map over the variable-count limit must be refused"
    );

    // Env is part of the submission's identity (ADR 0026): the same id with
    // the same overlay is the idempotent retry, a different overlay is a
    // different intent and rejects rather than silently running the
    // original's environment.
    let mut original = JobEnv::new();
    original.insert("RUST_LOG".into(), "info".into());
    apply_ok(&mut sm, with_env(original.clone()));
    apply_ok(&mut sm, with_env(original.clone()));
    let mut changed = JobEnv::new();
    changed.insert("RUST_LOG".into(), "debug".into());
    assert_eq!(
        sm.apply(&with_env(changed))
            .expect_err("a different overlay"),
        RejectionReason::SubmitSpecMismatch(jid(1))
    );
    assert_eq!(sm.jobs[&jid(1)].spec.env, original);
}

#[test]
fn update_job_metadata_accepted_on_terminal_job() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );
    apply_ok(&mut sm, abort_cmd(jid(1), base_ts()));
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Aborted);

    let mut map = JobMetadata::new();
    map.insert("root_cause".into(), str_val("OOM"));
    let applied = apply_ok(&mut sm, replace_cmd(jid(1), map.clone()));
    assert_eq!(
        applied.events,
        vec![Event::JobMetadataUpdated {
            job: jid(1),
            previous: JobMetadata::new(),
        }]
    );
    assert_eq!(sm.jobs[&jid(1)].spec.metadata, map);
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Aborted);
}

#[test]
fn update_job_metadata_noop_replace_emits_no_event_and_leaves_state_unchanged() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        submit_cmd(jid(1), cpu(1_000), None, RetryPolicy::default()),
    );

    let mut map = JobMetadata::new();
    map.insert("name".into(), str_val("nightly-build"));
    apply_ok(&mut sm, replace_cmd(jid(1), map.clone()));

    let before = sm.clone();
    let applied = apply_ok(&mut sm, replace_cmd(jid(1), map.clone()));
    assert_eq!(applied, Applied::default());
    assert_eq!(
        StateMachine {
            version: before.version,
            ..sm.clone()
        },
        StateMachine {
            version: before.version,
            ..before.clone()
        }
    );
    assert_eq!(sm.jobs[&jid(1)].spec.metadata, map);
}
