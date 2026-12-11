//! A submission of many jobs (ADR 0048): each job judged on its own, with a
//! `JobOutcome` per job; a refused job has zero effects and the rest apply.

mod common;

use common::*;
use coppice_core::job::{JobState, RetryPolicy, MAX_JOBS_PER_COMMAND};
use coppice_state::command::SubmitJobs;
use coppice_state::{Command, Event, JobOutcome, RejectionReason};

/// One submission command of the jobs the `submit_cmd` helper builds for
/// `ids`.
fn submission(ids: &[u128]) -> Command {
    let jobs = ids
        .iter()
        .flat_map(|&n| {
            let mut cmd = submit_cmd(jid(n), cpu(1_000), Some(60), RetryPolicy::default());
            std::mem::take(&mut submit_mut(&mut cmd).jobs)
        })
        .collect();
    Command::SubmitJobs(SubmitJobs {
        jobs,
        submitted_at: base_ts(),
        actor: None,
    })
}

fn submitted_ids(events: &[Event]) -> Vec<coppice_core::id::JobId> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::JobSubmitted { job } => Some(*job),
            _ => None,
        })
        .collect()
}

#[test]
fn every_job_is_queued_with_its_events_in_payload_order() {
    let mut sm = setup();
    let applied = apply_ok(&mut sm, submission(&[3, 1, 2]));
    for n in [1, 2, 3] {
        assert_eq!(sm.jobs[&jid(n)].state, JobState::Queued);
    }
    assert_eq!(applied.jobs, vec![JobOutcome::Submitted; 3]);
    assert_eq!(submitted_ids(&applied.events), vec![jid(3), jid(1), jid(2)]);
    // Each job keeps its own three events, together and in order.
    assert_eq!(applied.events.len(), 9);
    assert!(matches!(applied.events[0], Event::JobSubmitted { job } if job == jid(3)));
    assert!(matches!(
        applied.events[2],
        Event::JobStateChanged { job, to: JobState::Queued, .. } if job == jid(3)
    ));
}

#[test]
fn a_refused_job_has_no_effect_and_the_rest_still_apply() {
    let mut sm = setup();
    let mut cmd = submission(&[1, 2, 3, 4]);
    submit_mut(&mut cmd).jobs[1].job.quota_entity = qid(404);
    submit_mut(&mut cmd).jobs[3].job.quota_entity = qid(405);

    let applied = sm.apply(&cmd).expect("the command applies");
    assert_eq!(
        applied.jobs,
        vec![
            JobOutcome::Submitted,
            JobOutcome::Refused(RejectionReason::UnknownQuotaEntity(qid(404))),
            JobOutcome::Submitted,
            JobOutcome::Refused(RejectionReason::UnknownQuotaEntity(qid(405))),
        ]
    );
    // Only the accepted jobs exist, and only they emitted events.
    assert!(sm.jobs.contains_key(&jid(1)) && sm.jobs.contains_key(&jid(3)));
    assert!(!sm.jobs.contains_key(&jid(2)) && !sm.jobs.contains_key(&jid(4)));
    assert_eq!(submitted_ids(&applied.events), vec![jid(1), jid(3)]);
}

#[test]
fn a_job_id_twice_refuses_every_later_occurrence() {
    let mut sm = setup();
    let applied = sm.apply(&submission(&[1, 2, 1, 1])).expect("applies");
    let dup = JobOutcome::Refused(RejectionReason::DuplicateJobInSubmission(jid(1)));
    assert_eq!(
        applied.jobs,
        vec![
            JobOutcome::Submitted,
            JobOutcome::Submitted,
            dup.clone(),
            dup
        ]
    );
    assert_eq!(sm.jobs.len(), 2);
}

#[test]
fn an_empty_or_oversized_command_is_rejected_whole() {
    let mut sm = setup();
    assert!(matches!(
        sm.apply(&submission(&[])),
        Err(RejectionReason::InvalidCommand(_))
    ));
    let too_many: Vec<u128> = (1..=MAX_JOBS_PER_COMMAND as u128 + 1).collect();
    assert!(matches!(
        sm.apply(&submission(&too_many)),
        Err(RejectionReason::InvalidCommand(_))
    ));
    assert!(sm.jobs.is_empty());

    // Exactly the per-command cap is fine.
    apply_ok(&mut sm, submission(&too_many[..MAX_JOBS_PER_COMMAND]));
    assert_eq!(sm.jobs.len(), MAX_JOBS_PER_COMMAND);
}

/// A resend that overlaps an earlier commit commits the fresh jobs and
/// reports the rest as already submitted (ADR 0026, per job).
#[test]
fn a_resend_overlapping_a_commit_adds_only_the_fresh_jobs() {
    let mut sm = setup();
    apply_ok(&mut sm, submission(&[1, 2]));
    let original = sm.jobs[&jid(1)].clone();

    let applied = apply_ok(&mut sm, submission(&[1, 2, 3]));
    assert_eq!(
        applied.jobs,
        vec![
            JobOutcome::AlreadySubmitted,
            JobOutcome::AlreadySubmitted,
            JobOutcome::Submitted
        ]
    );
    assert_eq!(submitted_ids(&applied.events), vec![jid(3)]);
    assert_eq!(applied.events.len(), 3, "only the fresh job emits events");
    assert_eq!(sm.jobs[&jid(1)], original);

    // The whole of it again is a pure no-op.
    let applied = apply_ok(&mut sm, submission(&[1, 2, 3]));
    assert!(applied.events.is_empty());
    assert_eq!(applied.jobs, vec![JobOutcome::AlreadySubmitted; 3]);
}

/// A mismatched repeat is refused on its own; the fresh job beside it lands.
#[test]
fn a_mismatched_repeat_is_refused_and_the_fresh_job_beside_it_lands() {
    let mut sm = setup();
    apply_ok(&mut sm, submission(&[1]));
    let mut cmd = submission(&[2, 1]);
    submit_mut(&mut cmd).jobs[1].job.image = "registry/other:latest".into();
    let applied = sm.apply(&cmd).expect("applies");
    assert_eq!(
        applied.jobs,
        vec![
            JobOutcome::Submitted,
            JobOutcome::Refused(RejectionReason::SubmitSpecMismatch(jid(1))),
        ]
    );
    assert_eq!(sm.jobs[&jid(2)].state, JobState::Queued);
}

/// Resending a submission with a refused job refuses it again, identically:
/// a refusal is deterministic, so retries stay safe (ADR 0048).
#[test]
fn a_refusal_is_refused_again_on_resend() {
    let mut sm = setup();
    let mut cmd = submission(&[1, 2]);
    submit_mut(&mut cmd).jobs[1].job.quota_entity = qid(404);
    let first = sm.apply(&cmd).expect("applies");
    let second = sm.apply(&cmd).expect("applies");
    assert_eq!(first.jobs[1], second.jobs[1]);
    assert_eq!(second.jobs[0], JobOutcome::AlreadySubmitted);
}
