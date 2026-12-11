//! Splitting a large set of jobs into submissions, or aborts, the server
//! will take.
//!
//! One submission (`POST /api/v1/jobs`) carries at most
//! [`MAX_JOBS_PER_SUBMISSION`] jobs in at most [`MAX_SUBMISSION_BODY`] bytes
//! of JSON, and is judged job by job. [`submission_chunks`] plans how a
//! larger set splits; [`Client::submit_jobs_in_chunks`](crate::Client::submit_jobs_in_chunks)
//! sends the plan. [`abort_chunks`] and
//! [`Client::abort_jobs_in_chunks`](crate::Client::abort_jobs_in_chunks) do the
//! same for `POST /api/v1/jobs/abort`.

use std::ops::Range;

use crate::error::Error;
use crate::types::{
    AbortJobsResponse, JobAbortRequest, JobSubmission, SubmitJobsResponse, MAX_ABORT_BODY,
    MAX_JOBS_PER_ABORT, MAX_JOBS_PER_SUBMISSION, MAX_SUBMISSION_BODY,
};

/// `{"jobs":[` and `]}` around the jobs.
const ENVELOPE_BYTES: usize = r#"{"jobs":[]}"#.len();

/// Split `jobs` into consecutive index ranges, each a valid submission: at
/// most [`MAX_JOBS_PER_SUBMISSION`] jobs and at most [`MAX_SUBMISSION_BODY`]
/// bytes of JSON body.
///
/// Greedy and order-preserving: each chunk takes as many of the next jobs as
/// fit. An empty slice is no chunks. A job too large to fit a submission on
/// its own is an [`Error::InvalidRequest`] naming it, since no split can send
/// it.
pub fn submission_chunks(jobs: &[JobSubmission]) -> Result<Vec<Range<usize>>, Error> {
    chunks(
        jobs,
        |job| job.job,
        MAX_JOBS_PER_SUBMISSION,
        MAX_SUBMISSION_BODY,
        "submission",
    )
}

/// Split `jobs` into consecutive index ranges, each a valid abort (ADR 0049):
/// at most [`MAX_JOBS_PER_ABORT`] jobs and at most [`MAX_ABORT_BODY`] bytes of
/// JSON body. Greedy and order-preserving, like [`submission_chunks`].
pub fn abort_chunks(jobs: &[JobAbortRequest]) -> Result<Vec<Range<usize>>, Error> {
    chunks(
        jobs,
        |job| job.job,
        MAX_JOBS_PER_ABORT,
        MAX_ABORT_BODY,
        "abort",
    )
}

/// The greedy split behind [`submission_chunks`] and [`abort_chunks`]: items
/// in a `{"jobs":[...]}` body, at most `max_count` of them and `max_body`
/// bytes per chunk.
fn chunks<T: serde::Serialize>(
    items: &[T],
    id: impl Fn(&T) -> crate::JobId,
    max_count: usize,
    max_body: usize,
    what: &str,
) -> Result<Vec<Range<usize>>, Error> {
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut bytes = ENVELOPE_BYTES;
    for (index, item) in items.iter().enumerate() {
        let size = serde_json::to_vec(item)
            .map_err(|e| Error::InvalidRequest(format!("job {index} ({}): {e}", id(item))))?
            .len();
        if ENVELOPE_BYTES + size > max_body {
            return Err(Error::InvalidRequest(format!(
                "job {index} ({}) encodes to {size} bytes, too large for any {what} \
                 (at most {max_body} bytes)",
                id(item)
            )));
        }
        let count = index - start;
        // A comma separates this item from the previous one in the chunk.
        let separator = usize::from(count > 0);
        if count == max_count || bytes + separator + size > max_body {
            chunks.push(start..index);
            start = index;
            bytes = ENVELOPE_BYTES + size;
        } else {
            bytes += separator + size;
        }
    }
    if start < items.len() {
        chunks.push(start..items.len());
    }
    Ok(chunks)
}

/// A chunked submission that stopped partway: which chunks were answered,
/// which one was not, and why.
#[derive(Debug, thiserror::Error)]
#[error(
    "submitting jobs {}..{} failed after {} chunk(s) were answered",
    .failed.start,
    .failed.end,
    .committed.len()
)]
#[non_exhaustive]
pub struct ChunkedSubmitError {
    /// The responses of the chunks that were answered, in order. Every job
    /// before `failed.start` has an outcome in one of them — which may be a
    /// refusal, so check each response.
    pub committed: Vec<SubmitJobsResponse>,
    /// The job indexes of the chunk that failed as a whole. Its outcome is
    /// unknown if the failure was retryable ([`Error::is_retryable`]); resend
    /// it. The jobs after it were never sent.
    pub failed: Range<usize>,
    /// Why the chunk failed.
    #[source]
    pub error: Error,
}

/// A chunked abort that stopped partway: which chunks were answered, which
/// one was not, and why.
#[derive(Debug, thiserror::Error)]
#[error(
    "aborting jobs {}..{} failed after {} chunk(s) were answered",
    .failed.start,
    .failed.end,
    .committed.len()
)]
#[non_exhaustive]
pub struct ChunkedAbortError {
    /// The responses of the chunks that were answered, in order.
    pub committed: Vec<AbortJobsResponse>,
    /// The job indexes of the chunk that failed as a whole. The jobs after it
    /// were never sent. Resending is safe: a repeated abort changes nothing.
    pub failed: Range<usize>,
    /// Why the chunk failed.
    #[source]
    pub error: Error,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{JobEnv, JobId, QuotaEntityId, Resources};

    fn job() -> JobSubmission {
        JobSubmission::new(
            JobId::new(),
            "busybox",
            ["true"],
            Resources::default(),
            QuotaEntityId::new(),
        )
    }

    fn body_len(jobs: &[JobSubmission]) -> usize {
        serde_json::to_vec(&crate::SubmitJobsRequest::new(jobs.iter().cloned()))
            .unwrap()
            .len()
    }

    #[test]
    fn no_jobs_is_no_chunks() {
        assert!(submission_chunks(&[]).unwrap().is_empty());
        assert!(abort_chunks(&[]).unwrap().is_empty());
    }

    #[test]
    fn aborts_split_by_count_and_by_bytes() {
        let jobs: Vec<_> = (0..MAX_JOBS_PER_ABORT + 1)
            .map(|_| crate::JobAbortRequest::new(JobId::new()))
            .collect();
        assert_eq!(
            abort_chunks(&jobs).unwrap(),
            vec![
                0..MAX_JOBS_PER_ABORT,
                MAX_JOBS_PER_ABORT..MAX_JOBS_PER_ABORT + 1
            ]
        );

        // Long reasons: the byte limit binds well before the count.
        let jobs: Vec<_> = (0..2_000)
            .map(|_| crate::JobAbortRequest::new(JobId::new()).with_reason("r".repeat(1_000)))
            .collect();
        let chunks = abort_chunks(&jobs).unwrap();
        assert!(chunks.len() > 1, "{chunks:?}");
        for chunk in &chunks {
            let body =
                serde_json::to_vec(&crate::AbortJobsRequest::new(jobs[chunk.clone()].to_vec()))
                    .unwrap();
            assert!(body.len() <= MAX_ABORT_BODY);
        }
        assert_eq!(chunks.last().unwrap().end, jobs.len());
    }

    #[test]
    fn small_jobs_split_by_count() {
        let jobs: Vec<_> = (0..2 * MAX_JOBS_PER_SUBMISSION + 1)
            .map(|_| job())
            .collect();
        let chunks = submission_chunks(&jobs).unwrap();
        assert_eq!(
            chunks,
            vec![
                0..MAX_JOBS_PER_SUBMISSION,
                MAX_JOBS_PER_SUBMISSION..2 * MAX_JOBS_PER_SUBMISSION,
                2 * MAX_JOBS_PER_SUBMISSION..2 * MAX_JOBS_PER_SUBMISSION + 1,
            ]
        );
    }

    #[test]
    fn large_jobs_split_by_bytes_and_every_chunk_fits() {
        // ~30 KiB of env each: well under the count limit, over the byte one.
        let big = |_| {
            job().with_env(JobEnv::from_iter(
                (0..8).map(|i| (format!("VAR_{i}"), "x".repeat(3_900))),
            ))
        };
        let jobs: Vec<_> = (0..700).map(big).collect();
        let chunks = submission_chunks(&jobs).unwrap();
        assert!(chunks.len() > 1, "{chunks:?}");
        let mut next = 0;
        for chunk in &chunks {
            assert_eq!(chunk.start, next, "chunks are consecutive");
            assert!(!chunk.is_empty());
            assert!(body_len(&jobs[chunk.clone()]) <= MAX_SUBMISSION_BODY);
            next = chunk.end;
        }
        assert_eq!(next, jobs.len(), "chunks cover every job");
        // Greedy: adding the next job to any chunk would have overflowed it.
        for pair in chunks.windows(2) {
            let grown = pair[0].start..pair[0].end + 1;
            assert!(body_len(&jobs[grown]) > MAX_SUBMISSION_BODY);
        }
    }
}
