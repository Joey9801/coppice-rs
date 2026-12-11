//! An abort of many jobs (ADR 0049): each job judged on its own, with a
//! `JobOutcome` per job; a refused job has zero effects and the rest apply.

mod common;

use common::*;
use coppice_core::job::{JobState, RetryPolicy, MAX_ABORTS_PER_COMMAND, MAX_ABORT_REASON_BYTES};
use coppice_state::authz::Role;
use coppice_state::command::{AbortJobs, JobAbort};
use coppice_state::{Command, Event, JobOutcome, RejectionReason};

/// One abort command naming `jobs`, each with `reason`.
fn aborts(jobs: &[u128], reason: Option<&str>) -> Command {
    Command::AbortJobs(AbortJobs {
        jobs: jobs
            .iter()
            .map(|&n| JobAbort {
                job: jid(n),
                reason: reason.map(str::to_string),
            })
            .collect(),
        requested_at: ts(TS_US + 1),
        actor: None,
    })
}

fn abort_mut(cmd: &mut Command) -> &mut AbortJobs {
    match cmd {
        Command::AbortJobs(c) => c,
        other => panic!("not an abort: {other:?}"),
    }
}

fn submit(sm: &mut coppice_state::StateMachine, n: u128) {
    apply_ok(
        sm,
        submit_cmd(jid(n), cpu(1_000), Some(3_600), RetryPolicy::default()),
    );
}

/// Job `n`'s attempt `n * 10`, placed, dispatched and running on node 1.
fn run(sm: &mut coppice_state::StateMachine, n: u128) {
    submit(sm, n);
    apply_ok(
        sm,
        place_cmd(
            placement(jid(n), aid(n * 10), alid(n * 100), nid(1), cpu(1_000)),
            base_ts(),
        ),
    );
    apply_ok(sm, dispatch_cmd(aid(n * 10), base_ts()));
    apply_ok(sm, started_cmd(aid(n * 10), base_ts()));
}

#[test]
fn every_job_is_judged_on_its_own_in_payload_order() {
    let mut sm = setup();
    submit(&mut sm, 1);
    submit(&mut sm, 2);
    submit(&mut sm, 3);
    apply_ok(&mut sm, abort_cmd(jid(3), base_ts()));

    let applied = sm
        .apply(&aborts(&[1, 404, 3, 2, 1], Some("sweep cancelled")))
        .expect("the command applies; refusals are per job");
    assert_eq!(
        applied.jobs,
        vec![
            JobOutcome::AbortAccepted,
            JobOutcome::Refused(RejectionReason::UnknownJob(jid(404))),
            JobOutcome::Refused(RejectionReason::JobTerminal(jid(3))),
            JobOutcome::AbortAccepted,
            // Named again: refused as a duplicate, whatever the first
            // occurrence did.
            JobOutcome::Refused(RejectionReason::DuplicateJobInAbort(jid(1))),
        ]
    );
    for n in [1, 2] {
        let record = &sm.jobs[&jid(n)];
        assert_eq!(record.state, JobState::Aborted);
        assert_eq!(
            record
                .spec
                .abort_requested
                .as_ref()
                .unwrap()
                .reason
                .as_deref(),
            Some("sweep cancelled")
        );
    }
    // The terminal job keeps the abort that ended it.
    assert_eq!(
        sm.jobs[&jid(3)]
            .spec
            .abort_requested
            .as_ref()
            .unwrap()
            .reason
            .as_deref(),
        Some("test")
    );
    // Each aborted job's events are in the one batch, job 1's first.
    let ended: Vec<_> = applied
        .events
        .iter()
        .filter_map(|e| match e {
            Event::JobStateChanged {
                job,
                to: JobState::Aborted,
                ..
            } => Some(*job),
            _ => None,
        })
        .collect();
    assert_eq!(ended, vec![jid(1), jid(2)]);
}

#[test]
fn a_repeated_abort_keeps_the_first_request() {
    let mut sm = setup();
    run(&mut sm, 1);
    let first = apply_ok(&mut sm, aborts(&[1], Some("first")));
    assert_eq!(first.jobs, vec![JobOutcome::AbortAccepted]);
    assert!(first
        .events
        .iter()
        .any(|e| matches!(e, Event::StopRequested { job, .. } if *job == jid(1))));
    // Still running: the stop is in the agent's hands.
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Attempting(aid(10)));

    let again = apply_ok(&mut sm, aborts(&[1], Some("second")));
    assert_eq!(again.jobs, vec![JobOutcome::AbortAccepted]);
    let request = sm.jobs[&jid(1)].spec.abort_requested.clone().unwrap();
    assert_eq!(request.reason.as_deref(), Some("first"));
}

#[test]
fn a_reason_over_the_limit_is_refused_without_effect() {
    let mut sm = setup();
    submit(&mut sm, 1);
    submit(&mut sm, 2);
    let mut cmd = aborts(&[1, 2], None);
    abort_mut(&mut cmd).jobs[0].reason = Some("x".repeat(MAX_ABORT_REASON_BYTES + 1));
    abort_mut(&mut cmd).jobs[1].reason = Some("y".repeat(MAX_ABORT_REASON_BYTES));

    let applied = sm.apply(&cmd).unwrap();
    assert!(matches!(
        applied.jobs[0],
        JobOutcome::Refused(RejectionReason::InvalidAbortReason(_))
    ));
    assert_eq!(applied.jobs[1], JobOutcome::AbortAccepted);
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Queued);
    assert!(sm.jobs[&jid(1)].spec.abort_requested.is_none());
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Aborted);
}

#[test]
fn authority_is_judged_per_job() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        update_authorization_cmd(vec![
            principal_binding("root", Role::Admin, None),
            principal_binding("ana", Role::Submitter, Some(ROOT)),
        ]),
    );
    apply_ok(&mut sm, with_actor(submit_job_cmd(1), actor("ana")));
    apply_ok(&mut sm, with_actor(submit_job_cmd(2), actor("root")));

    // Ana owns job 1 and may abort it; job 2 is someone else's.
    let applied = sm
        .apply(&with_actor(aborts(&[2, 1], None), actor("ana")))
        .unwrap();
    assert!(matches!(
        applied.jobs[0],
        JobOutcome::Refused(RejectionReason::PermissionDenied(_))
    ));
    assert_eq!(applied.jobs[1], JobOutcome::AbortAccepted);
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Queued);
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Aborted);
}

fn submit_job_cmd(n: u128) -> Command {
    submit_cmd(jid(n), cpu(1_000), Some(3_600), RetryPolicy::default())
}

#[test]
fn only_the_commands_shape_rejects_it_whole() {
    let mut sm = setup();
    submit(&mut sm, 1);
    let mut expected = sm.clone();

    let empty = sm.apply(&aborts(&[], None)).unwrap_err();
    assert!(matches!(empty, RejectionReason::InvalidCommand(_)));

    let mut over = aborts(&[1], None);
    abort_mut(&mut over).jobs = (0..=MAX_ABORTS_PER_COMMAND)
        .map(|_| JobAbort {
            job: jid(1),
            reason: None,
        })
        .collect();
    let over = sm.apply(&over).unwrap_err();
    assert!(matches!(over, RejectionReason::InvalidCommand(_)));

    // Two rejected entries: only the version moved.
    expected.version += 2;
    assert_eq!(sm, expected);
}

/// A repeat is refused as a duplicate whatever its first occurrence came to:
/// never an `AbortAccepted` for a job that was not aborted, and never a
/// verdict judged against the state the first occurrence left.
#[test]
fn a_repeated_job_is_refused_as_a_duplicate_whatever_the_first_occurrence_got() {
    let mut sm = setup();
    apply_ok(
        &mut sm,
        update_authorization_cmd(vec![principal_binding("root", Role::Admin, None)]),
    );
    apply_ok(&mut sm, with_actor(submit_job_cmd(1), actor("root")));
    apply_ok(&mut sm, with_actor(submit_job_cmd(2), actor("root")));

    let mut cmd = with_actor(aborts(&[404, 404, 1, 1, 2, 2], None), actor("ana"));
    abort_mut(&mut cmd).jobs[4].reason = Some("x".repeat(MAX_ABORT_REASON_BYTES + 1));
    let applied = sm.apply(&cmd).unwrap();
    assert_eq!(
        applied.jobs[0],
        JobOutcome::Refused(RejectionReason::UnknownJob(jid(404)))
    );
    assert!(matches!(
        applied.jobs[2],
        JobOutcome::Refused(RejectionReason::PermissionDenied(_))
    ));
    assert!(matches!(
        applied.jobs[4],
        JobOutcome::Refused(RejectionReason::InvalidAbortReason(_))
    ));
    for (index, job) in [(1, 404), (3, 1), (5, 2)] {
        assert_eq!(
            applied.jobs[index],
            JobOutcome::Refused(RejectionReason::DuplicateJobInAbort(jid(job))),
            "position {index}"
        );
    }
    // Nothing was aborted: every first occurrence was refused.
    assert_eq!(sm.jobs[&jid(1)].state, JobState::Queued);
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Queued);
}

/// One command threads a single capacity memo through its aborts. Aborting a
/// funded job frees capacity that funds an accruing one, which the same
/// command then aborts too; the result must be exactly what two separate
/// commands produce.
#[test]
fn one_command_ends_where_separate_commands_do() {
    let mut sm = setup();
    submit(&mut sm, 1);
    submit(&mut sm, 2);
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(1), aid(10), alid(100), nid(1), cpu(8_000)),
            base_ts(),
        ),
    );
    apply_ok(
        &mut sm,
        place_cmd(
            placement(jid(2), aid(20), alid(200), nid(1), cpu(8_000)),
            base_ts(),
        ),
    );
    assert_eq!(
        sm.attempts[&aid(20)].attempt.state,
        coppice_core::attempt::AttemptState::Accruing,
        "the fixture needs job 2 accruing behind job 1"
    );

    let mut together = sm.clone();
    let mut apart = sm.clone();
    let applied = together.apply(&aborts(&[1, 2], None)).unwrap();
    assert_eq!(applied.jobs, vec![JobOutcome::AbortAccepted; 2]);
    apply_ok(&mut apart, aborts(&[1], None));
    apply_ok(&mut apart, aborts(&[2], None));
    apart.version -= 1;
    assert_eq!(together, apart);
    assert_eq!(together.jobs[&jid(2)].state, JobState::Aborted);
}
