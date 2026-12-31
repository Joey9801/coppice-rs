//! Which telemetry to keep when the disk fills (docker-executor.md §8.4,
//! ADR 0050).
//!
//! Two questions, answered separately. *How much* may telemetry hold: a byte
//! budget that shrinks as the filesystem fills ([`BudgetConfig`]). *Which*
//! segments fit in it: every segment has a score ([`ScoreConfig`]), and the
//! lowest go until the rest fit. Age limits apply first, and regardless.
//!
//! Everything here is pure; [`FilesystemSink::sweep`](super::FilesystemSink::sweep)
//! reads the disk and unlinks the files.

use std::cmp::Reverse;
use std::path::{Path, PathBuf};
use std::time::Duration as StdDuration;

use coppice_core::bytes::ByteSize;
use coppice_core::time::{Duration, Timestamp};
use serde::Deserialize;

use super::SinkKind;
use crate::config::PressureConfig;

/// How much of its filesystem a telemetry sink may fill
/// (`[telemetry.budget]`), in percent of the filesystem's size.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct BudgetConfig {
    /// The budget while the filesystem is below `pressure.high_pct`. From there
    /// it shrinks in a straight line to [`Self::min_pct`]. Default 10.
    pub max_pct: f64,
    /// The budget once the filesystem reaches `pressure.critical_pct`. Telemetry
    /// is never cut below this, however full the disk: past here something else
    /// is filling it. Default 1.
    pub min_pct: f64,
}

impl Default for BudgetConfig {
    fn default() -> BudgetConfig {
        BudgetConfig {
            max_pct: 10.0,
            min_pct: 1.0,
        }
    }
}

impl BudgetConfig {
    /// Reject percentages that do not describe a shrinking share of a disk.
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        let BudgetConfig { max_pct, min_pct } = *self;
        // Written so that a NaN fails.
        if !(0.0 <= min_pct && min_pct <= max_pct && max_pct <= 100.0) {
            anyhow::bail!(
                "telemetry.budget must satisfy 0 <= min_pct <= max_pct <= 100, \
                 got min_pct = {min_pct}, max_pct = {max_pct}"
            );
        }
        Ok(())
    }

    /// The budget in bytes on a filesystem of `total` bytes with `used` in use.
    pub(crate) fn bytes(&self, total: u64, used: u64, marks: PressureConfig) -> u64 {
        if total == 0 {
            return 0;
        }
        let total = total as f64;
        let used_pct = used as f64 / total * 100.0;
        let (high, critical) = (f64::from(marks.high_pct), f64::from(marks.critical_pct));
        let fullness = ((used_pct - high) / (critical - high)).clamp(0.0, 1.0);
        let pct = self.max_pct - (self.max_pct - self.min_pct) * fullness;
        (total * pct / 100.0) as u64
    }
}

/// What makes one segment worth more than another (`[telemetry.score]`):
///
/// ```text
/// score = weight × ½^(age ÷ half_life) ÷ max(distance, tail)
/// ```
///
/// `distance` is how many bytes of its log lie between the segment's start and
/// the log's end. It makes the oldest segment of an attempt the first to go,
/// and makes a long log cheaper than a short one without a term for size.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ScoreConfig {
    /// The weight of an attempt that is still running. Default 10.
    pub running_weight: f64,
    /// The weight of an attempt that failed. Default 10.
    pub failed_weight: f64,
    /// The weight of an attempt that succeeded. Default 1.
    pub succeeded_weight: f64,
    /// How long it takes a score to halve, from when the attempt ended or, while
    /// it runs, from when the segment was closed. Default 24h.
    #[serde(with = "humantime_serde")]
    pub half_life: StdDuration,
    /// Logs up to this size all count as equally short, as does the end of a
    /// longer one. Default 1 MiB.
    pub tail: ByteSize,
}

impl Default for ScoreConfig {
    fn default() -> ScoreConfig {
        ScoreConfig {
            running_weight: 10.0,
            failed_weight: 10.0,
            succeeded_weight: 1.0,
            half_life: StdDuration::from_secs(24 * 60 * 60),
            tail: ByteSize::from_mib(1),
        }
    }
}

impl ScoreConfig {
    /// Reject values that leave a score undefined.
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        for (key, weight) in [
            ("running_weight", self.running_weight),
            ("failed_weight", self.failed_weight),
            ("succeeded_weight", self.succeeded_weight),
        ] {
            if !(weight.is_finite() && weight > 0.0) {
                anyhow::bail!("telemetry.score.{key} must be greater than zero, got {weight}");
            }
        }
        if self.half_life < StdDuration::from_micros(1) {
            anyhow::bail!("telemetry.score.half_life must be at least 1us");
        }
        if self.tail.is_zero() {
            anyhow::bail!("telemetry.score.tail must be greater than zero");
        }
        Ok(())
    }

    /// The base-2 logarithm of the score, which orders segments the same way
    /// and does not underflow to a tie between very old ones.
    fn log_score(&self, outcome: Option<AttemptOutcome>, age: Duration, distance: u64) -> f64 {
        let weight = match outcome {
            None => self.running_weight,
            Some(AttemptOutcome::Failed) => self.failed_weight,
            Some(AttemptOutcome::Succeeded) => self.succeeded_weight,
        };
        let half_lives = age.as_micros().max(0) as f64 / self.half_life.as_micros() as f64;
        weight.log2() - half_lives - (distance.max(self.tail.as_u64()) as f64).log2()
    }
}

/// How an attempt went, as recorded in its `ended` marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptOutcome {
    /// The container exited cleanly.
    Succeeded,
    /// Anything else, including an outcome nobody could establish.
    Failed,
}

/// Why an attempt's telemetry was deleted (docker-executor.md §8.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReclaimCause {
    /// It reached the end of its retention.
    Age,
    /// It was deleted before then, to free disk space.
    DiskSpace,
}

/// One attempt's logs, or its metrics, as a sweep finds them on disk.
pub(super) struct StreamView {
    /// The attempt's directory.
    pub(super) dir: PathBuf,
    pub(super) kind: SinkKind,
    /// When and how the attempt ended; `None` while it runs.
    pub(super) ended: Option<(Timestamp, AttemptOutcome)>,
    /// Ascending by start.
    pub(super) segments: Vec<SegmentView>,
}

/// One segment in a [`StreamView`].
pub(super) struct SegmentView {
    pub(super) start: Timestamp,
    pub(super) path: PathBuf,
    pub(super) bytes: u64,
    /// Whether the writer holds it open.
    pub(super) open: bool,
}

/// One segment a sweep may delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Deletion {
    pub(super) path: PathBuf,
    pub(super) bytes: u64,
    /// The attempt's directory.
    pub(super) dir: PathBuf,
    pub(super) kind: SinkKind,
    /// Whether nothing of this stream is left once it is gone.
    pub(super) last: bool,
}

/// What one sweep will do, decided from one look at the disk.
pub(super) struct SweepPlan {
    /// Past an age limit: deleted whatever the disk looks like.
    pub(super) expired: Vec<Deletion>,
    /// The rest of what may be deleted, lowest score first.
    pub(super) scored: Vec<Deletion>,
}

impl Deletion {
    /// Which stream this is part of.
    pub(super) fn stream(&self) -> (&Path, SinkKind) {
        (&self.dir, self.kind)
    }
}

/// Sort every segment into expired, deletable or neither. Never offers one the
/// writer holds open, nor the newest of a running attempt's stream.
pub(super) fn plan(
    streams: &[StreamView],
    now: Timestamp,
    retention: Duration,
    live_retention: Duration,
    score: &ScoreConfig,
) -> SweepPlan {
    let mut expired = Vec::new();
    let mut scored = Vec::new();
    for stream in streams {
        let outcome = stream.ended.map(|(_, outcome)| outcome);
        let newest = stream.segments.len().saturating_sub(1);
        let any_open = stream.segments.iter().any(|segment| segment.open);
        // Bytes from the start of the segment at hand to the end of the stream.
        let mut distance: u64 = stream.segments.iter().map(|segment| segment.bytes).sum();
        for (index, segment) in stream.segments.iter().enumerate() {
            let this_distance = distance;
            distance -= segment.bytes;
            // Since when the segment has been ageing, and how long it may.
            let (since, limit) = match (stream.ended, stream.segments.get(index + 1)) {
                (Some((ended_at, _)), _) => (ended_at, retention),
                (None, Some(successor)) => (successor.start, live_retention),
                (None, None) => continue,
            };
            if segment.open {
                continue;
            }
            let deletion = Deletion {
                path: segment.path.clone(),
                bytes: segment.bytes,
                dir: stream.dir.clone(),
                kind: stream.kind,
                last: outcome.is_some() && index == newest && !any_open,
            };
            let age = now.duration_since(since);
            if age > limit {
                expired.push(deletion);
            } else {
                let score = score.log_score(outcome, age, this_distance);
                scored.push((score, Reverse(this_distance), deletion));
            }
        }
    }
    // Within a stream the score never falls towards the end, and the sort is
    // stable, so a stream always loses its oldest segment first.
    scored.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    SweepPlan {
        expired,
        scored: scored.into_iter().map(|(.., deletion)| deletion).collect(),
    }
}

/// Whether `held` bytes of deletable telemetry are over budget on a filesystem where
/// everything else takes up `other` bytes. Judged against the usage that would
/// be left, so the budget grows back as telemetry goes and the two meet once.
pub(super) fn over_budget(
    held: u64,
    other: u64,
    total: u64,
    budget: &BudgetConfig,
    marks: PressureConfig,
) -> bool {
    held > budget.bytes(total, other.saturating_add(held), marks)
}

#[cfg(test)]
mod tests {
    use super::*;
    use AttemptOutcome::{Failed, Succeeded};

    const MB: u64 = 1_000_000;
    const GB: u64 = 1_000 * MB;
    const MARKS: PressureConfig = PressureConfig {
        high_pct: 85,
        critical_pct: 95,
    };

    fn hour(hours: i64) -> Timestamp {
        Timestamp::UNIX_EPOCH + Duration::from_hours(hours)
    }

    /// A stream called `name` whose attempt ended `ended`, with closed segments
    /// of these sizes an hour apart.
    fn stream(
        name: &str,
        ended: Option<(i64, AttemptOutcome)>,
        sizes: impl IntoIterator<Item = u64>,
    ) -> StreamView {
        StreamView {
            dir: PathBuf::from(name),
            kind: SinkKind::Logs,
            ended: ended.map(|(at, outcome)| (hour(at), outcome)),
            segments: sizes
                .into_iter()
                .enumerate()
                .map(|(index, bytes)| SegmentView {
                    start: hour(index as i64),
                    path: PathBuf::from(format!("{name}/{index}")),
                    bytes,
                    open: false,
                })
                .collect(),
        }
    }

    fn plan_at(streams: &[StreamView], now: i64) -> SweepPlan {
        let days = Duration::from_hours(72);
        plan(streams, hour(now), days, days, &ScoreConfig::default())
    }

    fn paths(deletions: &[Deletion]) -> Vec<&str> {
        deletions
            .iter()
            .map(|deletion| deletion.path.to_str().unwrap())
            .collect()
    }

    /// What is left of `streams` once they fit the default budget.
    fn kept(streams: &[StreamView], now: i64, total: u64, other: u64) -> (u64, Vec<String>) {
        let plan = plan_at(streams, now);
        let mut held = plan.scored.iter().map(|deletion| deletion.bytes).sum();
        let mut kept = Vec::new();
        for deletion in &plan.scored {
            if over_budget(held, other, total, &BudgetConfig::default(), MARKS) {
                held -= deletion.bytes;
            } else {
                kept.push(deletion.path.display().to_string());
            }
        }
        (held, kept)
    }

    #[test]
    fn the_budget_shrinks_between_the_pressure_marks() {
        let budget = BudgetConfig::default();
        let at = |used| budget.bytes(1_000, used, MARKS);
        assert_eq!(at(0), 100);
        assert_eq!(at(850), 100);
        assert_eq!(at(900), 55, "half way");
        assert_eq!(at(950), 10);
        assert_eq!(at(1_000), 10, "never below the minimum");
        assert_eq!(budget.bytes(0, 0, MARKS), 0);
    }

    #[test]
    fn issue_215_small_telemetry_survives_a_disk_something_else_filled() {
        let jobs: Vec<StreamView> = (0..150)
            .map(|job| stream(&format!("job-{job}"), Some((1, Succeeded)), [150_000]))
            .collect();
        for used_pct in [94, 100] {
            let (_, kept) = kept(&jobs, 2, 915 * GB, 915 * GB * used_pct / 100);
            assert_eq!(kept.len(), 150, "at {used_pct}% used");
        }
    }

    #[test]
    fn one_outsized_job_pays_before_well_behaved_ones() {
        let small = |job: usize| stream(&format!("small-{job}"), Some((1, Succeeded)), [150_000]);
        let mut jobs: Vec<StreamView> = (0..150).map(small).collect();
        // Failed, so worth ten times as much per byte, and still first to go:
        // in many segments, from the front...
        jobs.push(stream("huge", Some((1, Failed)), [250 * MB; 200]));
        let (held, left) = kept(&jobs, 2, 915 * GB, 800 * GB);
        assert_eq!(left.iter().filter(|p| p.starts_with("small")).count(), 150);
        assert!(left.contains(&"huge/199".to_string()));
        assert!(!left.contains(&"huge/0".to_string()));
        assert!(held > 20 * GB, "only as much as needed: {held}");
        // ...and when it is all in one.
        jobs.pop();
        jobs.push(stream("huge", Some((1, Failed)), [250 * MB]));
        let (_, left) = kept(&jobs, 2, 20 * GB, 19 * GB);
        assert_eq!(left.len(), 150);
        assert!(!left.contains(&"huge/0".to_string()));
    }

    #[test]
    fn a_stream_always_loses_its_oldest_segment_first() {
        for ended in [None, Some((9, Failed)), Some((9, Succeeded))] {
            // Sizes on both sides of the tail, where scores tie, and empty ones.
            let streams = [stream("a", ended, [0, 5, 0, 3 * MB, 5, 0, 5, 5])];
            let plan = plan_at(&streams, 10);
            let mut sorted = paths(&plan.scored);
            sorted.sort_unstable();
            assert_eq!(paths(&plan.scored), sorted, "{ended:?}");
            // A running attempt's newest segment is not on offer at all.
            assert_eq!(sorted.len(), if ended.is_none() { 7 } else { 8 });
        }
    }

    #[test]
    fn scores_weigh_outcome_age_and_length() {
        let streams = [
            stream("recent-failure", Some((48, Failed)), [MB]),
            stream("old-failure", Some((0, Failed)), [MB]),
            stream("recent-success", Some((48, Succeeded)), [MB]),
            stream("old-success", Some((0, Succeeded)), [MB]),
            stream("long-old-success", Some((0, Succeeded)), [500 * MB]),
        ];
        assert_eq!(
            paths(&plan_at(&streams, 49).scored),
            [
                "long-old-success/0",
                "old-success/0",
                "recent-success/0",
                "old-failure/0",
                "recent-failure/0",
            ]
        );
    }

    #[test]
    fn age_limits_apply_first_and_the_last_segment_is_marked() {
        let mut reopened = stream("reopened", Some((0, Failed)), [1, 1]);
        reopened.segments[1].open = true;
        let streams = [
            stream("expired", Some((0, Failed)), [1, 1]),
            stream("kept", Some((50, Failed)), [1, 1]),
            reopened,
            // Closed at hours 1, 2 and never.
            stream("running", None, [1, 1, 1]),
        ];
        let plan = plan_at(&streams, 74);
        assert_eq!(
            paths(&plan.expired),
            ["expired/0", "expired/1", "reopened/0", "running/0"]
        );
        let last = |deletions: &[Deletion]| -> Vec<bool> {
            deletions.iter().map(|deletion| deletion.last).collect()
        };
        assert_eq!(last(&plan.expired), [false, true, false, false]);
        assert_eq!(paths(&plan.scored), ["running/1", "kept/0", "kept/1"]);
        assert_eq!(last(&plan.scored), [false, false, true]);
    }

    #[test]
    fn nonsense_settings_are_rejected() {
        let score = ScoreConfig::default();
        for bad in [
            ScoreConfig {
                failed_weight: 0.0,
                ..score
            },
            ScoreConfig {
                running_weight: f64::NAN,
                ..score
            },
            ScoreConfig {
                succeeded_weight: f64::INFINITY,
                ..score
            },
            ScoreConfig {
                half_life: StdDuration::from_nanos(999),
                ..score
            },
            ScoreConfig {
                tail: ByteSize::ZERO,
                ..score
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
        }
        assert!(score.validate().is_ok());
        for (min_pct, max_pct) in [(5.0, 1.0), (-1.0, 5.0), (1.0, 101.0), (f64::NAN, 5.0)] {
            let bad = BudgetConfig { max_pct, min_pct };
            assert!(bad.validate().is_err(), "{bad:?}");
        }
        assert!(BudgetConfig::default().validate().is_ok());
    }
}
