//! Pre-transport unit tests for the session core: fencing acceptance, seq
//! dedup, StartJob idempotency + the tombstone rule, truth-wins-the-race, and
//! outcome classification. No live server — every method under test is a plain
//! `async fn` over the journal and the fake executor.

use coppice_consensus::fs::RealFs;
use coppice_core::attempt::{AttemptOutcome, AttemptState};
use coppice_core::bytes::ByteSize;
use coppice_core::id::{AllocationId, AttemptId, JobId, NodeId};
use coppice_core::resource::Resources;
use coppice_core::time::Duration;
use coppice_proto::pb::agent::v1 as pb;
use coppice_proto::pb::core::v1 as pbcore;

use coppice_core::time::Timestamp;

use crate::executor::{Executor, ExitCause, ExitInfo, FakeExecutor, StartError};
use crate::journal::Journal;
use crate::session::ArmedWatchdog;

use super::Session;

mod notice;

/// Whether the fake executor still shows a container for `alloc` (running or
/// exited) — the witness that a reap did or didn't happen.
async fn observes(exec: &FakeExecutor, alloc: AllocationId) -> bool {
    exec.observe()
        .await
        .unwrap()
        .iter()
        .any(|c| c.allocation == alloc)
}

/// A natural exit stamped at the fake executor's current clock — the value the
/// stop path would synthesize, so tests and the fake agree on `finished_at`.
fn natural_exit(code: i32, runtime: Duration, at: Timestamp) -> ExitInfo {
    ExitInfo {
        code,
        cause: ExitCause::Natural,
        runtime,
        finished_at: at,
    }
}

type TestSession = Session<RealFs, FakeExecutor>;

fn session() -> (tempfile::TempDir, TestSession, FakeExecutor) {
    let dir = tempfile::tempdir().unwrap();
    let (journal, state) = Journal::open(RealFs::new(dir.path())).unwrap();
    let exec = FakeExecutor::new();
    let session = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal,
        state,
        exec.clone(),
    );
    (dir, session, exec)
}

fn header(term: u64, epoch: u64, seq: u64) -> pb::CommandHeader {
    pb::CommandHeader {
        token: Some(pb::FencingToken {
            leader_term: term,
            node_epoch: epoch,
        }),
        command_seq: seq,
    }
}

fn command(term: u64, epoch: u64, seq: u64, body: pb::agent_command::Body) -> pb::AgentCommand {
    pb::AgentCommand {
        header: Some(header(term, epoch, seq)),
        body: Some(body),
    }
}

fn start_job(
    alloc: AllocationId,
    attempt: AttemptId,
    job: JobId,
    max_runtime_us: Option<u64>,
) -> pb::agent_command::Body {
    start_job_with_env(alloc, attempt, job, max_runtime_us, Vec::new())
}

fn start_job_with_env(
    alloc: AllocationId,
    attempt: AttemptId,
    job: JobId,
    max_runtime_us: Option<u64>,
    env: Vec<pbcore::EnvVar>,
) -> pb::agent_command::Body {
    pb::agent_command::Body::StartJob(pb::StartJob {
        allocation: Some(alloc.into()),
        attempt: Some(attempt.into()),
        job: Some(job.into()),
        image: "img".into(),
        command: vec!["run".into()],
        entrypoint: None,
        limits: None,
        max_runtime_us,
        env,
        notice_signal: pbcore::NoticeSignal::Sigusr1 as i32,
        notice_us: 60_000_000,
        ..Default::default()
    })
}

fn stop_job(alloc: AllocationId) -> pb::agent_command::Body {
    pb::agent_command::Body::StopJob(pb::StopJob {
        allocation: Some(alloc.into()),
        grace_us: 0,
    })
}

/// Extract the single AttemptStatus outcome from a report list (terminal) or
/// `None` if the observed state is non-terminal.
fn terminal_outcome(reports: &[pb::AgentReport]) -> Option<AttemptOutcome> {
    let pb::agent_report::Body::AttemptStatus(status) = reports.first()?.body.as_ref()? else {
        return None;
    };
    let state: AttemptState = status.observed.clone()?.try_into().ok()?;
    match state {
        AttemptState::Terminal(o) => Some(o),
        _ => None,
    }
}

fn is_running_report(reports: &[pb::AgentReport]) -> bool {
    let Some(pb::agent_report::Body::AttemptStatus(status)) =
        reports.first().and_then(|r| r.body.as_ref())
    else {
        return false;
    };
    let Ok(state): Result<AttemptState, _> = status.observed.clone().unwrap().try_into() else {
        return false;
    };
    matches!(state, AttemptState::Running)
}

async fn register(session: &mut TestSession, term: u64, epoch: u64, seq: u64) {
    let reports = session
        .handle_command_settled(command(
            term,
            epoch,
            seq,
            pb::agent_command::Body::RegisterAccepted(pb::RegisterAccepted {}),
        ))
        .await
        .unwrap();
    assert!(session.is_registered());
    assert_eq!(session.epoch(), epoch);
    assert!(matches!(
        reports.first().and_then(|r| r.body.as_ref()),
        Some(pb::agent_report::Body::ObservedSet(_))
    ));
}

#[tokio::test]
async fn command_before_registration_is_dropped() {
    let (_dir, mut session, _exec) = session();
    let alloc = AllocationId::new();
    // No RegisterAccepted yet: a StartJob is dropped (fail closed).
    let reports = session
        .handle_command_settled(command(
            1,
            1,
            1,
            start_job(alloc, AttemptId::new(), JobId::new(), None),
        ))
        .await
        .unwrap();
    assert!(reports.is_empty());
    assert!(session.state().intents.is_empty());
}

/// A deadline drain far enough out to be inert.
fn drain_body() -> pb::Drain {
    pb::Drain {
        deadline_us: Some((Timestamp::now() + Duration::from_secs(3600)).as_micros()),
        notice_window_us: Duration::from_secs(60).as_micros() as u64,
    }
}

#[tokio::test]
async fn fencing_rejects_lower_term_and_epoch() {
    let (_dir, mut session, _exec) = session();
    register(&mut session, 5, 3, 1).await;

    // Lower term → rejected: no drain target is set.
    session
        .handle_command_settled(command(
            4,
            3,
            2,
            pb::agent_command::Body::Drain(drain_body()),
        ))
        .await
        .unwrap();
    assert!(
        session.drain_target().is_none(),
        "a lower-term command must be rejected"
    );

    // Lower epoch → rejected.
    session
        .handle_command_settled(command(
            5,
            2,
            2,
            pb::agent_command::Body::Drain(drain_body()),
        ))
        .await
        .unwrap();
    assert!(
        session.drain_target().is_none(),
        "a lower-epoch command must be rejected"
    );

    // Equal token, fresh seq → accepted.
    session
        .handle_command_settled(command(
            5,
            3,
            2,
            pb::agent_command::Body::Drain(drain_body()),
        ))
        .await
        .unwrap();
    assert!(
        session.drain_target().is_some(),
        "an in-band command must be accepted"
    );
}

#[tokio::test]
async fn raising_token_resets_the_sequence_space() {
    let (_dir, mut session, _exec) = session();
    register(&mut session, 1, 1, 5).await; // last_seq = 5

    let alloc = AllocationId::new();
    // A StopJob at a seq below the watermark is a duplicate (no tombstone).
    session
        .handle_command_settled(command(1, 1, 3, stop_job(alloc)))
        .await
        .unwrap();
    assert!(
        !session.state().tombstones.contains_key(&alloc),
        "seq 3 <= 5 must be a duplicate"
    );

    // Raising the epoch resets the seq space, so seq 1 is fresh again.
    session
        .handle_command_settled(command(1, 2, 1, stop_job(alloc)))
        .await
        .unwrap();
    assert_eq!(session.epoch(), 2);
    assert!(
        session.state().tombstones.contains_key(&alloc),
        "a raising token must reset the seq space"
    );
}

#[tokio::test]
async fn start_job_is_idempotent_and_dedups() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());

    // Fresh start.
    let first = session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    assert!(is_running_report(&first));
    assert!(exec.is_running(alloc));

    // Same seq → duplicate: re-reports running, does not re-execute.
    let dup = session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    assert!(is_running_report(&dup));

    // A fresh seq for the same allocation → idempotent: still no re-execute.
    let again = session
        .handle_command_settled(command(1, 1, 3, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    assert!(is_running_report(&again));
    assert_eq!(
        session.state().intents.len(),
        1,
        "the allocation was journaled exactly once"
    );
}

fn env_var(name: &str, value: &str) -> pbcore::EnvVar {
    pbcore::EnvVar {
        name: name.into(),
        value: value.into(),
    }
}

#[test]
fn start_env_decodes_regardless_of_wire_order() {
    let sj = pb::StartJob {
        env: vec![env_var("B", "2"), env_var("A", "1")],
        ..Default::default()
    };
    let env = super::start_env(&sj).expect("well-formed env");
    assert_eq!(
        env,
        std::collections::BTreeMap::from([
            ("A".to_string(), "1".to_string()),
            ("B".to_string(), "2".to_string()),
        ])
    );
}

#[test]
fn start_env_drops_a_duplicate_name() {
    let sj = pb::StartJob {
        env: vec![env_var("A", "1"), env_var("A", "2")],
        ..Default::default()
    };
    assert!(super::start_env(&sj).is_none());
}

#[test]
fn start_env_drops_an_empty_name() {
    let sj = pb::StartJob {
        env: vec![env_var("", "1")],
        ..Default::default()
    };
    assert!(super::start_env(&sj).is_none());
}

#[tokio::test]
async fn start_job_with_malformed_env_is_dropped_without_journaling() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());

    let reports = session
        .handle_command_settled(command(
            1,
            1,
            2,
            start_job_with_env(
                alloc,
                attempt,
                job,
                None,
                vec![env_var("A", "1"), env_var("A", "2")],
            ),
        ))
        .await
        .unwrap();
    assert!(
        reports.is_empty(),
        "a malformed StartJob is dropped, not reported"
    );
    assert!(
        !session.state().intents.contains_key(&alloc),
        "a malformed env must never leave a journaled intent behind"
    );
    assert!(!exec.is_running(alloc));
}

/// The reserved resumption-identity block (ADR 0044 §2) reaches the
/// container's env alongside the job's own, the previous pair included.
#[tokio::test]
async fn start_job_injects_the_resumption_identity() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    let previous = AttemptId::new();
    let mut body = start_job_with_env(alloc, attempt, job, None, vec![env_var("A", "1")]);
    if let pb::agent_command::Body::StartJob(sj) = &mut body {
        sj.attempt_index = 2;
        sj.previous_attempt = Some(previous.into());
        sj.previous_attempt_outcome = Some((&AttemptOutcome::NodeLost).into());
        sj.preemptible = true;
        sj.notice_signal = pbcore::NoticeSignal::Sigterm as i32;
        sj.notice_us = 120_000_000;
    }
    session
        .handle_command_settled(command(1, 1, 2, body))
        .await
        .unwrap();
    let env = exec.started_env(alloc).expect("started");
    let expect = |k: &str, v: String| assert_eq!(env.get(k), Some(&v), "{k}");
    expect("A", "1".into());
    expect("COPPICE_JOB_ID", job.to_string());
    expect("COPPICE_ATTEMPT_ID", attempt.to_string());
    expect("COPPICE_ATTEMPT_INDEX", "2".into());
    expect("COPPICE_PREVIOUS_ATTEMPT_ID", previous.to_string());
    expect("COPPICE_PREVIOUS_ATTEMPT_OUTCOME", "node_lost".into());
    expect("COPPICE_PREEMPTIBLE", "1".into());
    expect("COPPICE_NOTICE_SIGNAL", "SIGTERM".into());
    expect("COPPICE_NOTICE_S", "120".into());
}

/// No earlier attempt ran: the previous pair is unset, never empty.
#[test]
fn resumption_env_omits_the_previous_pair_when_none_ran() {
    let mut sj = pb::StartJob {
        job: Some(JobId::new().into()),
        attempt: Some(AttemptId::new().into()),
        notice_signal: pbcore::NoticeSignal::Sigusr1 as i32,
        notice_us: 60_000_000,
        ..Default::default()
    };
    let block = super::resumption_env(&sj).expect("well-formed");
    let names: Vec<&str> = block.iter().map(|(n, _)| *n).collect();
    assert_eq!(
        names,
        [
            "COPPICE_ATTEMPT_ID",
            "COPPICE_ATTEMPT_INDEX",
            "COPPICE_JOB_ID",
            "COPPICE_NOTICE_S",
            "COPPICE_NOTICE_SIGNAL",
            "COPPICE_PREEMPTIBLE",
        ]
    );
    assert!(block.contains(&("COPPICE_PREEMPTIBLE", "0".to_string())));

    // Half a pair, or a signal outside the closed allowlist, is malformed.
    sj.previous_attempt = Some(AttemptId::new().into());
    assert!(super::resumption_env(&sj).is_none());
    sj.previous_attempt = None;
    sj.notice_signal = 0;
    assert!(super::resumption_env(&sj).is_none());
}

#[tokio::test]
async fn tombstone_refuses_a_later_start() {
    let (_dir, mut session, _exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());

    session
        .handle_command_settled(command(1, 1, 2, stop_job(alloc)))
        .await
        .unwrap();
    let reports = session
        .handle_command_settled(command(1, 1, 3, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    assert_eq!(terminal_outcome(&reports), Some(AttemptOutcome::Aborted));
}

#[tokio::test]
async fn truth_wins_journaled_exit_beats_tombstone_abort() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());

    // Start, then a natural exit is observed and journaled.
    session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    let exit = natural_exit(0, Duration::from_micros(9), exec.now());
    exec.finish(alloc, exit);
    let exit_reports = session.handle_observed_exit(alloc, exit).await.unwrap();
    assert_eq!(
        terminal_outcome(&exit_reports),
        Some(AttemptOutcome::Exited { code: 0 })
    );

    // Now a StopJob arrives: the tombstone is journaled, but the honest exit
    // wins over an abort.
    let stop_reports = session
        .handle_command_settled(command(1, 1, 3, stop_job(alloc)))
        .await
        .unwrap();
    assert_eq!(
        terminal_outcome(&stop_reports),
        Some(AttemptOutcome::Exited { code: 0 })
    );

    // And a racing StartJob after the tombstone reports the honest outcome too.
    let start_reports = session
        .handle_command_settled(command(1, 1, 4, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    assert_eq!(
        terminal_outcome(&start_reports),
        Some(AttemptOutcome::Exited { code: 0 })
    );
}

#[tokio::test]
async fn start_failure_is_classified_and_journaled() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());

    exec.fail_next_start(
        alloc,
        StartError::Pull {
            user_error: true,
            message: "bad ref".into(),
        },
    );
    let reports = session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    assert_eq!(
        terminal_outcome(&reports),
        Some(AttemptOutcome::PullFailed { user_error: true })
    );
    assert!(
        session.state().exits.contains_key(&alloc),
        "the classified failure is journaled"
    );
}

/// A drain-backfill `StartJob` with a launch bound (ADR 0044 §5).
fn start_job_bounded(
    alloc: AllocationId,
    attempt: AttemptId,
    job: JobId,
    latest_start: Timestamp,
) -> pb::agent_command::Body {
    let pb::agent_command::Body::StartJob(mut sj) =
        start_job(alloc, attempt, job, Some(60_000_000))
    else {
        unreachable!()
    };
    sj.latest_start_us = Some(latest_start.as_micros());
    pb::agent_command::Body::StartJob(sj)
}

fn reported_runtime_us(reports: &[pb::AgentReport]) -> Option<u64> {
    match reports.first()?.body.as_ref()? {
        pb::agent_report::Body::AttemptStatus(status) => Some(status.runtime_us),
        _ => None,
    }
}

/// ADR 0044 §5: a drain backfill whose `StartJob` arrives past its launch
/// bound is refused without starting anything, reported terminal `Revoked`
/// with runtime 0, and the refusal is journaled so a restart or a
/// re-delivered `StartJob` reports the same outcome.
#[tokio::test]
async fn a_launch_past_its_bound_is_refused_and_journaled_revoked() {
    let (dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    let past = Timestamp::now().saturating_sub(Duration::from_secs(1));

    let reports = session
        .handle_command(command(
            1,
            1,
            2,
            start_job_bounded(alloc, attempt, job, past),
        ))
        .await
        .unwrap();
    assert_eq!(terminal_outcome(&reports), Some(AttemptOutcome::Revoked));
    assert_eq!(reported_runtime_us(&reports), Some(0));
    assert_eq!(exec.start_count(alloc), 0, "nothing was started");

    // Re-delivery reports the journaled refusal, never a launch.
    let again = session
        .handle_command(command(
            1,
            1,
            3,
            start_job_bounded(alloc, attempt, job, past),
        ))
        .await
        .unwrap();
    assert_eq!(terminal_outcome(&again), Some(AttemptOutcome::Revoked));
    assert_eq!(exec.start_count(alloc), 0);

    drop(session);
    let (_journal, state) = Journal::open(RealFs::new(dir.path())).unwrap();
    assert_eq!(
        state
            .exits
            .get(&alloc)
            .map(|e| (e.outcome.clone(), e.runtime)),
        Some((AttemptOutcome::Revoked, Duration::ZERO)),
        "the refusal survives a restart"
    );
}

/// The bound is checked again at the launch point itself, after the pull: a
/// `StartJob` that arrived in time but whose pull ran past the bound is
/// refused too. The fake's clock stands in for the slow pull.
#[tokio::test]
async fn a_launch_whose_pull_overran_its_bound_is_refused() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    let bound = Timestamp::now().saturating_add(Duration::from_secs(3_600));
    exec.set_now(bound.saturating_add(Duration::from_secs(1)));

    let reports = session
        .handle_command_settled(command(
            1,
            1,
            2,
            start_job_bounded(alloc, attempt, job, bound),
        ))
        .await
        .unwrap();
    assert_eq!(terminal_outcome(&reports), Some(AttemptOutcome::Revoked));
    assert_eq!(exec.start_count(alloc), 0);
}

/// Within its bound, a drain backfill starts like any other job.
#[tokio::test]
async fn a_launch_within_its_bound_starts() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    let bound = Timestamp::now().saturating_add(Duration::from_secs(3_600));
    exec.set_now(Timestamp::now());

    let reports = session
        .handle_command_settled(command(
            1,
            1,
            2,
            start_job_bounded(alloc, attempt, job, bound),
        ))
        .await
        .unwrap();
    assert!(is_running_report(&reports), "{reports:?}");
    assert_eq!(exec.start_count(alloc), 1);
}

/// A hung pull does not leave a backfill parked in `starting` past its
/// `latest_start` (ADR 0044 §5): the executor gives up on the pull at the
/// bound and the launch is refused, so the attempt requeues promptly. The
/// session itself is never held — the start runs off its loop — so this is
/// about the attempt, not the watchdogs.
#[tokio::test(start_paused = true)]
async fn a_hung_pull_is_abandoned_at_the_launch_bound() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;

    // The backfill: bound 1 s out, its pull hung for good.
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    exec.set_now(Timestamp::now());
    let bound = exec.now().saturating_add(Duration::from_secs(1));
    let _gate = exec.gate_pulls();
    let queued = session
        .handle_command(command(
            1,
            1,
            2,
            start_job_bounded(alloc, attempt, job, bound),
        ))
        .await
        .unwrap();
    assert!(queued.is_empty(), "the start is queued, not awaited");

    // Run the queued start as the loop's task would.
    let [spec] = &session.take_pending_starts()[..] else {
        panic!("exactly one start is queued");
    };
    let began = tokio::time::Instant::now();
    let result = exec.start(spec.clone()).await;
    assert_eq!(
        began.elapsed(),
        std::time::Duration::from_secs(1),
        "the pull is abandoned exactly at the bound"
    );
    let reports = session
        .finish_start(alloc, result, Timestamp::now())
        .await
        .unwrap();
    assert_eq!(terminal_outcome(&reports), Some(AttemptOutcome::Revoked));
    assert_eq!(reported_runtime_us(&reports), Some(0));
    assert_eq!(exec.start_count(alloc), 0, "nothing was started");
}

/// A gated pull that opens inside the bound proceeds to an ordinary start.
#[tokio::test(start_paused = true)]
async fn a_slow_pull_that_lands_inside_the_bound_starts() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    exec.set_now(Timestamp::now());
    let bound = exec.now().saturating_add(Duration::from_secs(10));
    let gate = exec.gate_pulls();
    let start = session.handle_command_settled(command(
        1,
        1,
        2,
        start_job_bounded(alloc, attempt, job, bound),
    ));
    let open = async {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        gate.open();
    };
    let (reports, ()) = tokio::join!(start, open);
    let reports = reports.unwrap();
    assert!(is_running_report(&reports), "{reports:?}");
    assert_eq!(exec.start_count(alloc), 1);
}

#[tokio::test]
async fn observed_exit_classifies_oom_and_nonzero() {
    let (_dir, mut session, _exec) = session();
    register(&mut session, 1, 1, 1).await;

    for (exit, expected) in [
        (
            ExitInfo {
                code: 137,
                cause: ExitCause::OomKilled,
                runtime: Duration::from_micros(1),
                finished_at: Timestamp::UNIX_EPOCH,
            },
            AttemptOutcome::MemoryLimitExceeded,
        ),
        (
            ExitInfo {
                code: 3,
                cause: ExitCause::Natural,
                runtime: Duration::from_micros(1),
                finished_at: Timestamp::UNIX_EPOCH,
            },
            AttemptOutcome::Exited { code: 3 },
        ),
    ] {
        let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
        let seq = 100 + expected_seq(&expected);
        session
            .handle_command_settled(command(1, 1, seq, start_job(alloc, attempt, job, None)))
            .await
            .unwrap();
        let reports = session.handle_observed_exit(alloc, exit).await.unwrap();
        assert_eq!(terminal_outcome(&reports), Some(expected));
    }
}

fn expected_seq(o: &AttemptOutcome) -> u64 {
    match o {
        AttemptOutcome::MemoryLimitExceeded => 1,
        _ => 2,
    }
}

#[tokio::test]
async fn stop_of_running_container_is_aborted() {
    let (_dir, mut session, _exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();

    let reports = session
        .handle_command_settled(command(1, 1, 3, stop_job(alloc)))
        .await
        .unwrap();
    assert_eq!(terminal_outcome(&reports), Some(AttemptOutcome::Aborted));
}

#[tokio::test]
async fn abort_tombstone_attributes_an_unconfirmed_sigkill() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();

    // Docker can expose the abort's exit before the stop request returns, with
    // neither OOMKilled nor an oom event to attribute its SIGKILL. StopJob
    // journals the durable abort tombstone before classifying that evidence.
    exec.finish(
        alloc,
        ExitInfo {
            code: 137,
            cause: ExitCause::Killed,
            runtime: Duration::from_micros(5),
            finished_at: exec.now(),
        },
    );
    let reports = session
        .handle_command_settled(command(1, 1, 3, stop_job(alloc)))
        .await
        .unwrap();

    assert_eq!(terminal_outcome(&reports), Some(AttemptOutcome::Aborted));
    assert_eq!(
        session.state().exits[&alloc].outcome,
        AttemptOutcome::Aborted,
        "the resolved attribution must be journaled"
    );
}

#[tokio::test]
async fn watcher_uses_tombstone_after_stop_cannot_find_the_container() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();

    let exit = ExitInfo {
        code: 137,
        cause: ExitCause::Killed,
        runtime: Duration::from_micros(5),
        finished_at: exec.now(),
    };
    exec.finish(alloc, exit);
    exec.reap(alloc).await.unwrap();

    // The container vanished before stop could inspect it, but StopJob still
    // durably records the tombstone. The already-queued watcher evidence must
    // use that attribution when it arrives afterward.
    let stop_reports = session
        .handle_command_settled(command(1, 1, 3, stop_job(alloc)))
        .await
        .unwrap();
    assert!(stop_reports.is_empty());

    let exit_reports = session.handle_observed_exit(alloc, exit).await.unwrap();
    assert_eq!(
        terminal_outcome(&exit_reports),
        Some(AttemptOutcome::Aborted)
    );
}

/// The §4 carve-out (docker-executor.md): a stop whose evidence shows a limit
/// kill landed as it took effect must record the limit breach, never claim the
/// stop (abort / max-runtime) terminated the container.
#[tokio::test]
async fn stop_racing_a_limit_kill_records_the_breach() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    exec.plan_stop_cause(alloc, ExitCause::OomKilled);

    let reports = session
        .handle_command_settled(command(1, 1, 3, stop_job(alloc)))
        .await
        .unwrap();
    assert_eq!(
        terminal_outcome(&reports),
        Some(AttemptOutcome::MemoryLimitExceeded)
    );
}

#[tokio::test]
async fn max_runtime_watchdog_classifies_exceeded() {
    let (_dir, mut session, _exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(
            1,
            1,
            2,
            start_job(alloc, attempt, job, Some(1_000)),
        ))
        .await
        .unwrap();
    assert_eq!(
        budgets(session.take_armed_watchdogs()),
        vec![(alloc, Duration::from_micros(1_000))]
    );

    let reports = session.trigger_max_runtime(alloc).await.unwrap();
    assert_eq!(
        terminal_outcome(&reports),
        Some(AttemptOutcome::RuntimeLimitExceeded)
    );
}

#[tokio::test]
async fn max_runtime_after_natural_exit_is_a_noop() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(
            1,
            1,
            2,
            start_job(alloc, attempt, job, Some(1_000)),
        ))
        .await
        .unwrap();
    let exit = natural_exit(0, Duration::from_micros(5), exec.now());
    exec.finish(alloc, exit);
    session.handle_observed_exit(alloc, exit).await.unwrap();

    // The container already exited: the watchdog must not fabricate an outcome.
    let reports = session.trigger_max_runtime(alloc).await.unwrap();
    assert!(reports.is_empty());
}

// ---- watchdog re-arm on registration (issue #166) ----

/// A session over the same journal directory and the surviving containers —
/// an agent restart.
fn restarted(dir: &tempfile::TempDir, exec: &FakeExecutor) -> TestSession {
    let (journal, state) = Journal::open(RealFs::new(dir.path())).unwrap();
    Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal,
        state,
        exec.fork(),
    )
}

async fn start_bounded(
    session: &mut TestSession,
    seq: u64,
    max_runtime_us: Option<u64>,
) -> AllocationId {
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(
            1,
            1,
            seq,
            start_job(alloc, attempt, job, max_runtime_us),
        ))
        .await
        .unwrap();
    session.take_armed_watchdogs();
    alloc
}

#[tokio::test]
async fn intent_max_runtime_survives_restart() {
    let (dir, mut s1, exec) = session();
    register(&mut s1, 1, 1, 1).await;
    let bounded = start_bounded(&mut s1, 2, Some(30_000_000)).await;
    let unbounded = start_bounded(&mut s1, 3, None).await;
    drop(s1);

    let s2 = restarted(&dir, &exec);
    assert_eq!(
        s2.state().intents[&bounded].max_runtime,
        Some(Duration::from_secs(30))
    );
    assert_eq!(s2.state().intents[&unbounded].max_runtime, None);
}

#[tokio::test]
async fn registration_rearms_with_remaining_budget() {
    let (dir, mut s1, exec) = session();
    register(&mut s1, 1, 1, 1).await;
    let alloc = start_bounded(&mut s1, 2, Some(30_000_000)).await;
    exec.advance(Duration::from_secs(12));

    // Reconnect: same session object, registration redone.
    s1.reset_session();
    register(&mut s1, 1, 1, 1).await;
    assert_eq!(
        budgets(s1.take_armed_watchdogs()),
        vec![(alloc, Duration::from_secs(18))]
    );

    // Restart: a new session over the same journal and containers.
    drop(s1);
    exec.advance(Duration::from_secs(3));
    let mut s2 = restarted(&dir, &exec);
    register(&mut s2, 1, 1, 1).await;
    assert_eq!(
        budgets(s2.take_armed_watchdogs()),
        vec![(alloc, Duration::from_secs(15))]
    );
}

#[tokio::test]
async fn registration_rearm_saturates_to_zero_when_overrun() {
    let (_dir, mut s1, exec) = session();
    register(&mut s1, 1, 1, 1).await;
    let alloc = start_bounded(&mut s1, 2, Some(30_000_000)).await;
    exec.advance(Duration::from_secs(90));

    s1.reset_session();
    register(&mut s1, 1, 1, 1).await;
    assert_eq!(
        budgets(s1.take_armed_watchdogs()),
        vec![(alloc, Duration::ZERO)]
    );
}

#[tokio::test]
async fn registration_does_not_rearm_unbounded_exited_or_unjournaled() {
    let (_dir, mut s1, exec) = session();
    register(&mut s1, 1, 1, 1).await;
    let _unbounded = start_bounded(&mut s1, 2, None).await;
    let exited = start_bounded(&mut s1, 3, Some(30_000_000)).await;
    let exit = natural_exit(0, Duration::from_micros(5), exec.now());
    exec.finish(exited, exit);
    s1.handle_observed_exit(exited, exit).await.unwrap();
    // A bounded stop: journaled exit, container still visible until reaped.
    let stopped = start_bounded(&mut s1, 4, Some(30_000_000)).await;
    s1.handle_command_settled(command(1, 1, 5, stop_job(stopped)))
        .await
        .unwrap();
    s1.take_armed_watchdogs();

    s1.reset_session();
    register(&mut s1, 1, 1, 1).await;
    assert_eq!(s1.take_armed_watchdogs(), vec![]);
}

#[tokio::test]
async fn registration_does_not_rearm_a_survivor_with_no_journaled_intent() {
    let (_dir, mut s1, exec) = session();
    register(&mut s1, 1, 1, 1).await;
    start_bounded(&mut s1, 2, Some(30_000_000)).await;
    drop(s1);

    // Fresh journal over the surviving container: no intent to take a bound from.
    let fresh_dir = tempfile::tempdir().unwrap();
    let mut s2 = restarted(&fresh_dir, &exec);
    register(&mut s2, 1, 1, 1).await;
    assert_eq!(s2.take_armed_watchdogs(), vec![]);
}

// ---- reaping (docker-executor.md §5) ----

/// Perform the session's queued reaps — the live loop's job, done inline
/// here. Exit paths only queue (see `Session::pending_reaps`), so tests
/// asserting a reap happened must flush first.
async fn flush_reaps(session: &mut TestSession) {
    for alloc in session.take_pending_reaps() {
        session.reap_journaled(alloc).await;
    }
}

#[tokio::test]
async fn exit_path_journals_then_reaps() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;

    // Natural-exit path: start, observe the exit → journaled and reaped.
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    let exit = natural_exit(0, Duration::from_micros(9), exec.now());
    exec.finish(alloc, exit);
    session.handle_observed_exit(alloc, exit).await.unwrap();
    assert!(
        session.state().exits.contains_key(&alloc),
        "the observed exit is journaled"
    );
    flush_reaps(&mut session).await;
    assert!(
        !observes(&exec, alloc).await,
        "a journaled natural exit is reaped from the runtime"
    );

    // Stop path: a container that already exited, resolved through StopJob, is
    // journaled (truth-wins) and likewise reaped.
    let (alloc2, attempt2, job2) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(1, 1, 3, start_job(alloc2, attempt2, job2, None)))
        .await
        .unwrap();
    exec.finish(
        alloc2,
        natural_exit(0, Duration::from_micros(4), exec.now()),
    );
    session
        .handle_command_settled(command(1, 1, 4, stop_job(alloc2)))
        .await
        .unwrap();
    assert!(
        session.state().exits.contains_key(&alloc2),
        "the stop-resolved exit is journaled"
    );
    flush_reaps(&mut session).await;
    assert!(
        !observes(&exec, alloc2).await,
        "a journaled stop-resolved exit is reaped from the runtime"
    );
}

/// Regression for the heartbeat-exit race: the terminal report must be
/// produced BEFORE the container is reaped. A reap can stall for seconds
/// behind the telemetry drain barrier, and a heartbeat sent in that window
/// omits the allocation from `running` while the coordinator has seen no
/// terminal report — reverse reconciliation would misclassify the clean exit
/// as an `AgentError` loss and burn a retry.
#[tokio::test]
async fn observed_exit_reports_before_reaping() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    let exit = natural_exit(0, Duration::from_micros(9), exec.now());
    exec.finish(alloc, exit);

    let reports = session.handle_observed_exit(alloc, exit).await.unwrap();
    assert_eq!(
        terminal_outcome(&reports),
        Some(AttemptOutcome::Exited { code: 0 }),
        "the exit is reported terminal without waiting on a reap"
    );
    assert!(
        observes(&exec, alloc).await,
        "the container is not reaped inline — the reap is queued so the \
         terminal report never waits behind the drain barrier"
    );

    // The race shape this ordering defuses: a heartbeat in this window
    // already omits the exited container from `running`; only the terminal
    // report above, ordered ahead of it on the stream, keeps the coordinator
    // from marking the attempt lost.
    let hb = session.heartbeat_reports().await.remove(0);
    let Some(pb::agent_report::Body::Heartbeat(hb)) = hb.body else {
        panic!("heartbeat_report must produce a Heartbeat body");
    };
    assert!(
        !hb.running.contains(&alloc.into()),
        "an exited-but-unreaped container is absent from the heartbeat's running set"
    );

    assert_eq!(
        session.take_pending_reaps(),
        vec![alloc],
        "the reap is queued for the loop to perform after the reports"
    );
}

/// The other half of the heartbeat-exit race: the runtime can observe a
/// container exited *before* the session has processed its exit event (docker
/// events delivery lags the daemon's own view). A heartbeat in that gap must
/// still claim the allocation as running — the session has journaled no exit,
/// so its terminal report hasn't been sent, and disclaiming it would let the
/// coordinator's reverse reconciliation mark the attempt lost (`AgentError`).
#[tokio::test]
async fn heartbeat_claims_exited_container_until_exit_is_journaled() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();

    // The container exits in the runtime; the session has not seen the event.
    let exit = natural_exit(0, Duration::from_micros(9), exec.now());
    exec.finish(alloc, exit);
    let Some(pb::agent_report::Body::Heartbeat(hb)) =
        session.heartbeat_reports().await.remove(0).body
    else {
        panic!("heartbeat_report must produce a Heartbeat body");
    };
    assert!(
        hb.running.contains(&alloc.into()),
        "an exited container with no journaled exit is still claimed as running"
    );

    // Once the exit is journaled (and its terminal report produced), the
    // claim drops and the heartbeat's absence is benign.
    session.handle_observed_exit(alloc, exit).await.unwrap();
    let Some(pb::agent_report::Body::Heartbeat(hb)) =
        session.heartbeat_reports().await.remove(0).body
    else {
        panic!("heartbeat_report must produce a Heartbeat body");
    };
    assert!(
        !hb.running.contains(&alloc.into()),
        "a journaled exit is no longer claimed"
    );
}

/// A runtime-only recovery survivor — an exited container with NO journaled
/// intent (a case observed.rs explicitly supports) — must never be claimed by
/// heartbeats: registration already reported it terminal in the ObservedSet,
/// and a claim would draw a `StopJob` the stop path cannot resolve (no intent
/// to classify), looping forever.
#[tokio::test]
async fn heartbeat_does_not_claim_runtime_only_survivors() {
    // Session 1 starts the container and "crashes"; its journal is not reused.
    let dir1 = tempfile::tempdir().unwrap();
    let (journal1, state1) = Journal::open(RealFs::new(dir1.path())).unwrap();
    let exec = FakeExecutor::new();
    let mut s1 = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal1,
        state1,
        exec.clone(),
    );
    register(&mut s1, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    s1.handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    exec.finish(alloc, natural_exit(0, Duration::from_micros(3), exec.now()));

    // Session 2 recovers over the surviving runtime with a FRESH journal: the
    // exited container has no intent record and no journaled exit.
    let forked = exec.fork();
    drop(s1);
    let dir2 = tempfile::tempdir().unwrap();
    let (journal2, state2) = Journal::open(RealFs::new(dir2.path())).unwrap();
    let mut s2 = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal2,
        state2,
        forked.clone(),
    );
    register(&mut s2, 1, 1, 1).await;

    let Some(pb::agent_report::Body::Heartbeat(hb)) = s2.heartbeat_reports().await.remove(0).body
    else {
        panic!("heartbeat_report must produce a Heartbeat body");
    };
    assert!(
        !hb.running.contains(&alloc.into()),
        "a runtime-only survivor (no journaled intent) is never claimed"
    );
}

/// Start `alloc` (journaling intent), finish it in the fake with a controlled
/// `finished_at`, and optionally journal the exit *without reaping* (via the
/// private `record_exit`, accessible from this child module) — modelling a reap
/// lost to a crash, so the container stays visible in the runtime.
async fn arrange_exited(
    session: &mut TestSession,
    exec: &FakeExecutor,
    seq: u64,
    finished_at: Timestamp,
    journaled: bool,
) -> AllocationId {
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(1, 1, seq, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    exec.finish(
        alloc,
        ExitInfo {
            code: 0,
            cause: ExitCause::Natural,
            runtime: Duration::from_micros(1),
            finished_at,
        },
    );
    if journaled {
        session
            .record_exit(
                alloc,
                attempt,
                job,
                AttemptOutcome::Exited { code: 0 },
                Duration::ZERO,
            )
            .unwrap();
    }
    alloc
}

#[tokio::test]
async fn janitor_sweeps_only_old_journaled_exits() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;

    let bound = Duration::from_secs(100);
    let now = Timestamp::UNIX_EPOCH + Duration::from_secs(10_000);

    // (a) journaled + older than the bound → swept.
    let old = arrange_exited(&mut session, &exec, 2, now - Duration::from_secs(200), true).await;
    // (b) journaled + younger than the bound → kept.
    let young = arrange_exited(&mut session, &exec, 3, now - Duration::from_secs(50), true).await;
    // (c) exited but not journaled → kept (evidence still needed).
    let unjournaled = arrange_exited(
        &mut session,
        &exec,
        4,
        now - Duration::from_secs(200),
        false,
    )
    .await;

    session.janitor_sweep(now, bound).await.unwrap();

    assert!(
        !observes(&exec, old).await,
        "an old journaled exit is swept"
    );
    assert!(
        observes(&exec, young).await,
        "a young journaled exit is kept"
    );
    assert!(
        observes(&exec, unjournaled).await,
        "an unjournaled exit is kept even when old"
    );
}

#[tokio::test]
async fn recovery_reaps_journaled_survivors() {
    // Session 1: start, observe the exit *durably journaled* but crash before
    // reaping — the container survives in the runtime.
    let dir = tempfile::tempdir().unwrap();
    let (journal, state) = Journal::open(RealFs::new(dir.path())).unwrap();
    let exec = FakeExecutor::new();
    let mut s1 = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal,
        state,
        exec.clone(),
    );
    register(&mut s1, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    s1.handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    exec.finish(alloc, natural_exit(0, Duration::from_micros(7), exec.now()));
    // Journal the exit WITHOUT reaping (models a crash between the two).
    s1.record_exit(
        alloc,
        attempt,
        job,
        AttemptOutcome::Exited { code: 0 },
        Duration::ZERO,
    )
    .unwrap();
    assert!(
        observes(&exec, alloc).await,
        "the container survives the crash"
    );

    // Session 2: fork the executor (the container is still visible), then drop
    // session 1 to release its journal LOCK and reopen the journal (recovering
    // the exit). Registration reaps the journaled survivor.
    let forked = exec.fork();
    drop(s1);
    let (journal2, state2) = Journal::open(RealFs::new(dir.path())).unwrap();
    assert!(
        state2.exits.contains_key(&alloc),
        "the exit was recovered from the journal"
    );
    let mut s2 = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal2,
        state2,
        forked.clone(),
    );
    register(&mut s2, 1, 1, 1).await;
    flush_reaps(&mut s2).await;
    assert!(
        !observes(&forked, alloc).await,
        "recovery reaps a container whose exit is already journaled"
    );
}

/// Crash window between a stop's journaled `Aborted` outcome and its reap: on
/// recovery the surviving container's bare 137 must not reclassify the attempt
/// as `Exited { code: 137 }` — the ObservedSet reports the journaled outcome.
#[tokio::test]
async fn recovery_reports_journaled_stop_outcome_over_runtime_code() {
    let dir = tempfile::tempdir().unwrap();
    let (journal, state) = Journal::open(RealFs::new(dir.path())).unwrap();
    let exec = FakeExecutor::new();
    let mut s1 = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal,
        state,
        exec.clone(),
    );
    register(&mut s1, 1, 1, 1).await;
    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    s1.handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    // The stop's SIGKILL surfaces as a bare 137 in the runtime…
    exec.finish(
        alloc,
        natural_exit(137, Duration::from_micros(7), exec.now()),
    );
    // …and the session journals the kill attribution, then crashes before reap.
    s1.record_exit(alloc, attempt, job, AttemptOutcome::Aborted, Duration::ZERO)
        .unwrap();

    let forked = exec.fork();
    drop(s1);
    let (journal2, state2) = Journal::open(RealFs::new(dir.path())).unwrap();
    let mut s2 = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal2,
        state2,
        forked.clone(),
    );
    let reports = s2
        .handle_command_settled(command(
            1,
            1,
            1,
            pb::agent_command::Body::RegisterAccepted(pb::RegisterAccepted {}),
        ))
        .await
        .unwrap();
    let Some(pb::agent_report::Body::ObservedSet(set)) =
        reports.first().and_then(|r| r.body.clone())
    else {
        panic!("registration must report an ObservedSet");
    };
    let entry = set
        .allocations
        .iter()
        .find(|a| a.allocation == Some(alloc.into()))
        .expect("the surviving allocation is reported");
    assert!(!entry.running);
    let outcome = AttemptOutcome::try_from(entry.outcome.clone().unwrap()).unwrap();
    assert_eq!(
        outcome,
        AttemptOutcome::Aborted,
        "the journaled stop outcome wins over the runtime's bare exit code"
    );
    flush_reaps(&mut s2).await;
    assert!(
        !observes(&forked, alloc).await,
        "recovery still reaps the journaled survivor"
    );
}

// ---- node usage on the heartbeat ----------------------------------------

/// The presence rule: an executor that measures nothing reports no `used` at
/// all. Absent is "not measured" — a zero vector would claim an idle node.
#[tokio::test]
async fn heartbeat_omits_usage_when_the_executor_measures_nothing() {
    let (_dir, mut session, _exec) = session();
    let Some(pb::agent_report::Body::Heartbeat(hb)) =
        session.heartbeat_reports().await.remove(0).body
    else {
        panic!("heartbeat_report must produce a Heartbeat body");
    };
    assert_eq!(
        hb.used, None,
        "an unmeasured node reports no NodeUsage, not a zero one"
    );
}

/// A measured fold rides the heartbeat verbatim, stamped with a sample time.
/// A measured *zero* is still a report — the distinction absence carries is
/// "not measured", not "idle".
#[tokio::test]
async fn heartbeat_carries_the_measured_usage_fold() {
    let (_dir, mut session, exec) = session();
    let used = Resources {
        cpu_millis: 1_500,
        memory: ByteSize::from_bytes(3 << 30),
        disk: ByteSize::from_bytes(7 << 30),
    };
    exec.set_usage(Some(used));

    let before = Timestamp::now();
    let Some(pb::agent_report::Body::Heartbeat(hb)) =
        session.heartbeat_reports().await.remove(0).body
    else {
        panic!("heartbeat_report must produce a Heartbeat body");
    };
    let usage = hb.used.expect("a measured fold is reported");
    let (reported, sampled_at) =
        coppice_proto::convert::node_usage_from_pb(usage).expect("the report decodes");
    assert_eq!(reported, used);
    assert!(
        sampled_at >= before && sampled_at <= Timestamp::now(),
        "the fold is stamped when it was taken"
    );

    exec.set_usage(Some(Resources::ZERO));
    let Some(pb::agent_report::Body::Heartbeat(hb)) =
        session.heartbeat_reports().await.remove(0).body
    else {
        panic!("heartbeat_report must produce a Heartbeat body");
    };
    let usage = hb.used.expect("a measured zero is still a measurement");
    let (reported, _) =
        coppice_proto::convert::node_usage_from_pb(usage).expect("the report decodes");
    assert_eq!(reported, Resources::ZERO);
}

/// The shutdown announcement (ADR 0041) rides both report shapes, and is
/// agent-local intent: a reconnect resets the session but must not retract it,
/// so the drain lands as soon as the agent registers again.
#[tokio::test]
async fn the_draining_announcement_rides_both_reports_and_survives_a_reconnect() {
    let (_dir, mut session, _exec) = session();

    assert!(!session.is_draining());
    assert!(!draining_of(&session.register_report()));
    assert!(!draining_of(&session.heartbeat_reports().await.remove(0)));

    session.set_draining(true);
    assert!(session.is_draining());
    assert!(draining_of(&session.register_report()));
    assert!(draining_of(&session.heartbeat_reports().await.remove(0)));

    session.reset_session();
    assert!(draining_of(&session.register_report()));
}

/// A registration whose `observe()` failed leaves `/readyz` reporting
/// `docker-unavailable`: the failure is the last thing the snapshot heard, and
/// nothing after the call may overwrite it with a success it never had.
#[tokio::test]
async fn a_failed_registration_observation_sticks_in_the_readiness_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let (journal, state) = Journal::open(RealFs::new(dir.path())).unwrap();
    let exec = FakeExecutor::new();
    let health = crate::health::AgentHealth::new(NodeId::new());
    let mut session = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal,
        state,
        exec.clone(),
    )
    .with_health(health.clone());

    exec.fail_next_observe("docker daemon is gone");
    register(&mut session, 1, 1, 1).await;

    let readiness = health.readiness();
    assert!(
        !readiness.docker_ok,
        "the failed observation is what the snapshot must hold"
    );
    assert_eq!(readiness.phase, crate::health::Phase::DockerUnavailable);

    // And it clears on the next observation that succeeds.
    let _ = session.heartbeat_reports().await.remove(0);
    assert_eq!(health.readiness().phase, crate::health::Phase::Ready);
}

#[tokio::test]
async fn accountable_live_work_is_intents_without_journaled_exits() {
    // The drain's exit condition (ADR 0041): what the agent must wait for is
    // exactly what its heartbeat claims in `running` — a journaled intent with
    // no journaled exit — so the two can never disagree about whether the
    // agent still owes the coordinator a terminal report.
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    assert!(
        crate::session::outstanding_live_work(session.state()).is_empty(),
        "a freshly registered agent owes nothing"
    );

    let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
    session
        .handle_command_settled(command(1, 1, 2, start_job(alloc, attempt, job, None)))
        .await
        .unwrap();
    assert_eq!(session.outstanding_live_work(), vec![alloc]);

    // Exited in the runtime but not yet journaled: still ours. This is the
    // case a naive "ask the executor" predicate would get wrong — the terminal
    // report has not been sent, and exiting here would make a clean exit look
    // like a loss.
    exec.finish(alloc, natural_exit(0, Duration::from_micros(1), exec.now()));
    assert_eq!(
        session.outstanding_live_work(),
        vec![alloc],
        "an exit the journal has not recorded is still accountable work"
    );

    // Journaled exit: nothing left to wait for.
    session
        .handle_observed_exit(alloc, natural_exit(0, Duration::from_micros(1), exec.now()))
        .await
        .unwrap();
    assert!(session.outstanding_live_work().is_empty());
}

/// The `draining` flag of whichever report body this is.
fn draining_of(report: &pb::AgentReport) -> bool {
    match report.body.as_ref().expect("a report has a body") {
        pb::agent_report::Body::Register(r) => r.draining,
        pb::agent_report::Body::Heartbeat(h) => h.draining,
        other => panic!("not a report that carries draining: {other:?}"),
    }
}

/// The armed watchdogs' budgets, without their measurement instants.
fn budgets(armed: Vec<ArmedWatchdog>) -> Vec<(AllocationId, Duration)> {
    armed
        .into_iter()
        .map(|w| (w.allocation, w.fires_after))
        .collect()
}

// ---- an unobservable runtime is not an empty one (issue #195) -----------

/// The heartbeat's running set as allocation ids.
async fn heartbeat_running(session: &mut TestSession) -> Vec<pbcore::AllocationId> {
    let Some(pb::agent_report::Body::Heartbeat(hb)) =
        session.heartbeat_reports().await.remove(0).body
    else {
        panic!("heartbeat_report must produce a Heartbeat body");
    };
    hb.running
}

/// Start `n` jobs and return their allocations, all running in the fake.
async fn start_jobs(
    session: &mut TestSession,
    n: usize,
    max_runtime_us: Option<u64>,
) -> Vec<AllocationId> {
    let mut allocs = Vec::new();
    for i in 0..n {
        let (alloc, attempt, job) = (AllocationId::new(), AttemptId::new(), JobId::new());
        session
            .handle_command_settled(command(
                1,
                1,
                2 + i as u64,
                start_job(alloc, attempt, job, max_runtime_us),
            ))
            .await
            .unwrap();
        allocs.push(alloc);
    }
    allocs
}

/// The issue's trigger: one container's inspect fails (Podman answering a
/// vanishing container with a 500) during the heartbeat's observe. Only that
/// container is in doubt, and it is still claimed; every other running
/// allocation is reported exactly as before.
#[tokio::test]
async fn one_unreadable_container_does_not_disown_the_running_set() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let allocs = start_jobs(&mut session, 3, None).await;

    exec.unresolve(allocs[0]);
    let running = heartbeat_running(&mut session).await;
    for alloc in &allocs {
        assert!(
            running.contains(&(*alloc).into()),
            "{alloc} must stay claimed while one container is unreadable"
        );
    }
}

/// An unresolved container whose exit is already journaled is not claimed:
/// the coordinator already has its terminal report.
#[tokio::test]
async fn an_unresolved_container_with_a_journaled_exit_is_not_claimed() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let [alloc] = start_jobs(&mut session, 1, None).await[..] else {
        unreachable!()
    };
    let exit = natural_exit(0, Duration::from_micros(3), exec.now());
    exec.finish(alloc, exit);
    session.handle_observed_exit(alloc, exit).await.unwrap();

    exec.unresolve(alloc);
    assert!(!heartbeat_running(&mut session)
        .await
        .contains(&alloc.into()));
}

/// When the runtime cannot be listed at all, the heartbeat vouches for the
/// journal's live work for [`super::RUNTIME_BLIND_GRACE`], then stops; the
/// first observe that works again resets the clock.
#[tokio::test(start_paused = true)]
async fn an_unobservable_runtime_is_vouched_for_within_the_grace() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let allocs = start_jobs(&mut session, 2, None).await;
    let claimed =
        |running: &[pbcore::AllocationId]| allocs.iter().all(|a| running.contains(&(*a).into()));

    exec.set_observe_failing(Some("docker daemon is gone"));
    assert!(
        claimed(&heartbeat_running(&mut session).await),
        "a failed observe must not report the running set empty"
    );
    tokio::time::advance(super::RUNTIME_BLIND_GRACE - std::time::Duration::from_secs(1)).await;
    assert!(claimed(&heartbeat_running(&mut session).await));

    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    assert!(
        heartbeat_running(&mut session).await.is_empty(),
        "past the grace the runtime is treated as gone"
    );

    // Back again: the real set is reported, and the blind clock restarts.
    exec.set_observe_failing(None);
    assert!(claimed(&heartbeat_running(&mut session).await));
    exec.set_observe_failing(Some("docker daemon is gone"));
    assert!(claimed(&heartbeat_running(&mut session).await));
}

/// A restart over an unobservable runtime reports its journaled work
/// *unresolved* (no outcome), never `AgentError`, and still arms the
/// max-runtime watchdog — with the full bound, since how long the container
/// has run cannot be read.
#[tokio::test]
async fn registration_over_an_unobservable_runtime_loses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (journal, state) = Journal::open(RealFs::new(dir.path())).unwrap();
    let exec = FakeExecutor::new();
    let mut s1 = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal,
        state,
        exec.clone(),
    );
    register(&mut s1, 1, 1, 1).await;
    let max = Duration::from_secs(600);
    let [alloc] = start_jobs(&mut s1, 1, Some(max.as_micros() as u64)).await[..] else {
        unreachable!()
    };

    let forked = exec.fork();
    drop(s1);
    let (journal2, state2) = Journal::open(RealFs::new(dir.path())).unwrap();
    let mut s2 = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal2,
        state2,
        forked.clone(),
    );
    forked.set_observe_failing(Some("docker daemon is gone"));
    let reports = s2
        .handle_command_settled(command(
            1,
            1,
            1,
            pb::agent_command::Body::RegisterAccepted(pb::RegisterAccepted {}),
        ))
        .await
        .unwrap();
    let Some(pb::agent_report::Body::ObservedSet(set)) =
        reports.first().and_then(|r| r.body.clone())
    else {
        panic!("registration must report an ObservedSet");
    };
    let [entry] = &set.allocations[..] else {
        panic!("expected one entry, got {:?}", set.allocations);
    };
    assert_eq!(entry.allocation, Some(alloc.into()));
    assert!(!entry.running);
    assert_eq!(entry.outcome, None, "unresolved, not AgentError");

    let watchdogs = s2.take_armed_watchdogs();
    assert_eq!(
        watchdogs
            .iter()
            .map(|w| (w.allocation, w.fires_after))
            .collect::<Vec<_>>(),
        vec![(alloc, max)]
    );

    // And the heartbeat keeps claiming it while the runtime stays blind,
    // with nothing to resolve yet.
    let reports = s2.heartbeat_reports().await;
    assert_eq!(reports.len(), 1, "blind: nothing can be resolved yet");
    assert!(running_of(&reports[0]).contains(&alloc.into()));

    // Back again: the agent settles what registration could not, once.
    forked.set_observe_failing(None);
    let reports = s2.heartbeat_reports().await;
    assert_eq!(statuses(&reports), vec![(alloc, AttemptState::Running)]);
    assert!(
        statuses(&s2.heartbeat_reports().await).is_empty(),
        "resolved once"
    );
}

/// A container that vanished while the runtime was unobservable resolves as
/// lost once the runtime is back — the verdict registration could not give.
#[tokio::test]
async fn an_owed_allocation_whose_container_vanished_resolves_as_lost() {
    let dir = tempfile::tempdir().unwrap();
    let (journal, state) = Journal::open(RealFs::new(dir.path())).unwrap();
    let exec = FakeExecutor::new();
    let mut s1 = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal,
        state,
        exec.clone(),
    );
    register(&mut s1, 1, 1, 1).await;
    let [alloc] = start_jobs(&mut s1, 1, None).await[..] else {
        unreachable!()
    };
    let forked = exec.fork();
    drop(s1);
    let (journal2, state2) = Journal::open(RealFs::new(dir.path())).unwrap();
    let mut s2 = Session::new(
        NodeId::new(),
        Resources::ZERO,
        Vec::new(),
        journal2,
        state2,
        forked.clone(),
    );
    forked.set_observe_failing(Some("docker daemon is gone"));
    register(&mut s2, 1, 1, 1).await;

    // The container disappears outright (removed behind the agent's back).
    forked.finish(alloc, natural_exit(0, Duration::ZERO, forked.now()));
    forked.reap(alloc).await.unwrap();
    forked.set_observe_failing(None);
    let reports = s2.heartbeat_reports().await;
    assert_eq!(
        statuses(&reports),
        vec![(alloc, AttemptState::Terminal(AttemptOutcome::AgentError))]
    );
}

fn running_of(report: &pb::AgentReport) -> Vec<pbcore::AllocationId> {
    match &report.body {
        Some(pb::agent_report::Body::Heartbeat(hb)) => hb.running.clone(),
        other => panic!("expected a Heartbeat, got {other:?}"),
    }
}

/// Every `AttemptStatus` in `reports`, as (allocation, observed state).
fn statuses(reports: &[pb::AgentReport]) -> Vec<(AllocationId, AttemptState)> {
    reports
        .iter()
        .filter_map(|r| match &r.body {
            Some(pb::agent_report::Body::AttemptStatus(st)) => Some((
                AllocationId::try_from(st.allocation.clone().unwrap()).unwrap(),
                AttemptState::try_from(st.observed.clone().unwrap()).unwrap(),
            )),
            _ => None,
        })
        .collect()
}

/// An unresolved container at registration is reported unresolved too, and
/// gets the full-bound watchdog.
#[tokio::test]
async fn registration_reports_an_unreadable_container_unresolved() {
    let (_dir, mut session, exec) = session();
    register(&mut session, 1, 1, 1).await;
    let max = Duration::from_secs(600);
    let [alloc] = start_jobs(&mut session, 1, Some(max.as_micros() as u64)).await[..] else {
        unreachable!()
    };
    session.take_armed_watchdogs();
    exec.unresolve(alloc);

    session.reset_session();
    let reports = session
        .handle_command_settled(command(
            1,
            1,
            1,
            pb::agent_command::Body::RegisterAccepted(pb::RegisterAccepted {}),
        ))
        .await
        .unwrap();
    let Some(pb::agent_report::Body::ObservedSet(set)) =
        reports.first().and_then(|r| r.body.clone())
    else {
        panic!("registration must report an ObservedSet");
    };
    let entry = set
        .allocations
        .iter()
        .find(|o| o.allocation == Some(alloc.into()))
        .expect("the unreadable container is reported");
    assert!(!entry.running);
    assert_eq!(entry.outcome, None);
    assert!(watchdog_is(&session.take_armed_watchdogs(), alloc, max));

    // Still unreadable: still owed, nothing sent. Readable: running, once.
    assert!(statuses(&session.heartbeat_reports().await).is_empty());
    exec.resolve(alloc);
    assert_eq!(
        statuses(&session.heartbeat_reports().await),
        vec![(alloc, AttemptState::Running)]
    );
    assert!(statuses(&session.heartbeat_reports().await).is_empty());
}

fn watchdog_is(watchdogs: &[ArmedWatchdog], alloc: AllocationId, fires_after: Duration) -> bool {
    watchdogs
        .iter()
        .any(|w| w.allocation == alloc && w.fires_after == fires_after)
}
