<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Joey9801/coppice-rs/main/docs/images/banner-dark.svg">
    <img src="https://raw.githubusercontent.com/Joey9801/coppice-rs/main/docs/images/banner-light.svg" alt="Coppice: batch job scheduling for container fleets" width="840">
  </picture>
</p>

# coppice-client

<p align="center">
  <a href="https://crates.io/crates/coppice-client"><img src="https://img.shields.io/crates/v/coppice-client" alt="crates.io"></a>
  <a href="https://docs.rs/coppice-client"><img src="https://img.shields.io/docsrs/coppice-client" alt="docs.rs"></a>
  <img src="https://img.shields.io/badge/MSRV-1.94.1-blue" alt="MSRV 1.94.1">
  <img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue" alt="MIT OR Apache-2.0">
</p>

<p align="center">
  <a href="https://docs.rs/coppice-client">API docs</a> ·
  <a href="https://github.com/Joey9801/coppice-rs">Coppice</a> ·
  <a href="https://github.com/Joey9801/coppice-rs#quick-start">Run a local cluster</a>
</p>

An async, strongly-typed Rust client for
[Coppice](https://github.com/Joey9801/coppice-rs), a distributed batch job
scheduler. Coppice runs jobs as Docker images across a fleet of nodes, with
resource requests, priorities, and soft quotas, behind a Raft-replicated
control plane. Its coordinators serve a JSON HTTP API under `/api/v1`, and
this crate is that API in Rust.

## What it covers

| Area | Methods |
| --- | --- |
| Jobs | `submit_jobs`, `submit_job`, `submit_jobs_in_chunks`, `job`, `list_jobs`, `query_jobs`, `query_jobs_in_chunks`, `abort_jobs`, `abort_jobs_in_chunks`, `abort_job`, `job_timeline`, `replace_job_metadata`, `update_job_metadata` |
| Output and usage | `job_logs`, `follow_job_logs`, `job_usage` |
| Events | `watch_jobs`, `watch_job_events`, `subscribe_job_events` |
| Nodes | `list_nodes`, `node`, `node_utilization`, `drain_node`, `undrain_node`, `remove_node` |
| Quotas | `list_quota_entities`, `quota_entity`, `configure_quota_entity` |
| Cluster | `overview`, `queue_stats`, `coordinators`, `healthz` |
| Access | `auth_config`, `session`, `authorization`, `update_authorization` |

Around those:

- Typed ids, request and response bodies, and a typed error vocabulary.
- Pagers for the cursor-based listings (`list_jobs_paged`,
  `job_timeline_paged`, `job_logs_paged`, `job_usage_paged`), so you never
  handle cursors by hand.
- `ReadOptions` to choose consistency per call, including reading your own
  write with `ReadOptions::at_least(log_index)`.
- A log follower, and a job subscription that reconnects itself.
- Client-side rate limiting, shared across clones of a client and on by
  default.
- `get_value`, `post_value`, and `put_value` as an escape hatch to the raw
  JSON when the server is newer than the client.

The crate is standalone: it depends on no other `coppice-*` crate and carries
its own definition of every wire type.

## Install

```toml
[dependencies]
coppice-client = "0.0.5"
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

## Quick start

You need a cluster to talk to. The quickest is `coppice dev` from the
[main repository](https://github.com/Joey9801/coppice-rs#quick-start), which
runs a single-node cluster on `http://127.0.0.1:7070` with authentication off.

```rust,no_run
use coppice_client::{Client, FollowOptions, JobId, JobSubmission, ReadOptions, Resources};

#[tokio::main]
async fn main() -> coppice_client::Result<()> {
    let client = Client::builder("http://127.0.0.1:7070")
        .token_opt(std::env::var("COPPICE_TOKEN").ok())
        .build()?;

    // Name the quota entity to charge by its path — an id works
    // too, but a path is what a person actually thinks in. The job id is
    // minted here and is the job's idempotency identity: resend it
    // verbatim on a retry.
    let job = JobSubmission::new(
        JobId::new(),
        "alpine:3",
        ["sh", "-c", "echo hello && sleep 5"],
        Resources::new(1_000, 512 * 1024 * 1024, 0),
        "acme/eng".parse::<coppice_client::QuotaEntityRef>().expect("a valid path"),
    );
    let submitted = client.submit_job(&job).await?;

    // Read your own write: pair the write's log index with the next read.
    let detail = client
        .with_read_options(ReadOptions::at_least(submitted.log_index))
        .job(job.job)
        .await?;
    println!("{} is {}", detail.id, detail.state);

    // Follow its output until it finishes.
    let mut logs = client.follow_job_logs(job.job, FollowOptions::new());
    while let Some(page) = logs.next_page().await? {
        for entry in &page.entries {
            print!("{}", entry.text);
        }
    }
    Ok(())
}
```

## Many jobs at once

`submit_jobs` sends up to 4,096 jobs (and at most 16 MiB of JSON) in one round
trip. A submission is **not atomic**: the cluster judges each job on its own,
and the answer carries one outcome per job, in request order. A refused job is
an outcome, not an error, so an `Ok` does not mean everything was submitted.
Each outcome's `status` is one of:

- `submitted` — newly queued;
- `already_submitted` — an identical earlier submission of this id committed;
- `refused` — with a `code` and `message`; resending it unchanged is refused
  again;
- `unknown` — the server stopped partway (leader change or timeout), so the job
  may or may not have committed; resend it.

```rust,no_run
# async fn go(client: &coppice_client::Client, jobs: Vec<coppice_client::JobSubmission>)
#     -> coppice_client::Result<()> {
use coppice_client::SubmitJobsRequest;

let response = client.submit_jobs(&SubmitJobsRequest::new(jobs)).await?;
for refused in response.refused() {
    eprintln!(
        "{} refused: {} ({})",
        refused.job,
        refused.message.as_deref().unwrap_or(""),
        refused.code.as_ref().map(|c| c.to_string()).unwrap_or_default(),
    );
}
println!("judged at log index {}", response.log_index);

// Or fail unless every job is submitted:
// let response = response.ensure_all_submitted()?;
# Ok(()) }
```

`SubmitJobsResponse::all_submitted()` says whether every job is submitted (newly
or already), `unknown()` iterates the unresolved ones, `ids()` the ids, and
`ensure_all_submitted()` turns any refused or unknown job into an
`Error::SubmissionIncomplete`. A job id appearing twice in one request is
rejected locally, before anything is sent.

Whole-request problems (malformed body, an empty list, more than 4,096 jobs or
16 MiB, not the leader, unavailable) are errors as usual.

For more jobs than one submission may carry, `submit_jobs_in_chunks` splits them
into consecutive submissions that each fit (see `submission_chunks`). Each chunk
is its own non-atomic submission, so refusals are outcomes in the per-chunk
responses it returns. If a chunk fails as a whole, `ChunkedSubmitError` says
which chunks were answered and which job range was not.

Resending is always safe, since every job's id is its idempotency key: after a
timeout, a lost connection, a leader change, or any `unknown` outcome, send the
whole set again. Jobs that already committed come back `already_submitted`, and
refused ones are refused again.

## Aborting many jobs at once

`abort_jobs` aborts up to 4,096 jobs in one round trip, and answers one outcome
per job: `accepted`, `already_terminal`, `not_found`, `refused` (with a `code`
and `message`), or `unknown`. Like a submission it is not atomic, so an `Ok`
does not mean every job was aborted. Resending the whole request is always
safe: a job whose abort is pending answers `accepted` again and a job it ended
answers `already_terminal`, with nothing changed. Each job may appear only once
per request.

```rust,no_run
# async fn go(client: &coppice_client::Client, ids: Vec<coppice_client::JobId>)
#     -> coppice_client::Result<()> {
use coppice_client::{AbortJobsRequest, JobAbortRequest};

let request = AbortJobsRequest::new(
    ids.iter().map(|&id| JobAbortRequest::new(id).with_reason("sweep cancelled")),
);
let response = client.abort_jobs(&request).await?;
for refused in response.refused() {
    eprintln!("{} refused: {}", refused.job, refused.message.as_deref().unwrap_or(""));
}
// Accepted, already ended, or not there: none of them will keep running.
if response.all_settled() {
    println!("every job is stopping or already gone");
}
# Ok(()) }
```

`abort_jobs_in_chunks` splits any number of jobs into aborts under the limits.
The single-job `abort_job` tells an unknown job (`404`, `ErrorCode::NotFound`)
from one that has already ended (`409`, `ErrorCode::Rejected`).

## Reading many jobs at once

`query_jobs` reads up to 4,096 jobs by id in one round trip. Each id gets one
entry, in request order: `found`, with the job's summary row (as `list_jobs`
gives it) and its attempts (as `job` gives them), or `not_found`. It is a read,
so the client's `ReadOptions` apply; pass a submission's `log_index` as
`min_index` to be sure the jobs it committed are visible.

```rust,no_run
# async fn go(client: &coppice_client::Client, ids: Vec<coppice_client::JobId>)
#     -> coppice_client::Result<()> {
let answer = client.query_jobs(&ids).await?.into_inner();
for entry in answer.found() {
    let summary = entry.summary.as_ref().expect("a found job has a summary");
    let attempts = entry.attempts.as_deref().unwrap_or_default();
    println!("{} is {} after {} attempt(s)", entry.job, summary.state, attempts.len());
}
for missing in answer.not_found() {
    println!("{missing} not found");
}
# Ok(()) }
```

An answer is bounded by the server's response byte budget (64 MiB by default):
the ids past it come back in `omitted`, to be asked for again.
`query_jobs_in_chunks` reads any number of ids, at most 4,096 per read, and
re-asks for omitted ids itself, so its answers cover every id once, in order.

## Preemption

A job opts in to being preempted with a `[preemption]` table. A preemptible job
is charged at a discount and may be placed on preemptible-only nodes (eg AWS
spot nodes), but in return must accept potentially being killed early by the
platform to make way for higher priority work or spot node reclaim. Jobs killed
early by the platform like this are given a free retry.

```rust,no_run
use std::time::Duration;

use coppice_client::{JobSubmission, NoticeSignal, PreemptionRequest};

# fn go(request: JobSubmission) -> JobSubmission {
request.with_preemption(
    PreemptionRequest::new(true)
        // Whole seconds, within the cluster's notice floor..=cap; absent is
        // the floor (60 s by default).
        .with_notice(Duration::from_secs(120))
        // One of SIGHUP, SIGINT, SIGUSR1, SIGUSR2, SIGTERM; absent is SIGUSR1.
        .with_notice_signal(NoticeSignal::Sigusr2),
)
# }
```

Reads show the outcome: `JobSpecView::preemption` is what the job declared
(with the notice resolved), `AttemptView::preemptible` is whether that attempt
was effectively preemptible (the job's flag and every ancestor quota entity's
switch, at placement), and `CostReport::preemptible_multiplier` is the discount
folded into the price (`1.0` when not preemptible). A quota entity's switch is
`QuotaEntityNode::preemptible` and is set with
`ConfigureQuotaEntityRequest::with_preemptible`; `false` turns preemption off
for the entity's whole subtree.

## Watching a set of jobs

Polling every job a service owns would mean many redundant requests when nothing
is changing. Instead, subscribe: `Client::watch_jobs` takes a filter naming an
**open set** — every job matching it, including ones submitted later — lists a
snapshot of the current state one page at a time, then streams incremental
updates on top of that.

```rust,no_run
use coppice_client::{Client, JobFilter, JobWatchItem, WatchOptions};

# async fn go(client: &Client) -> coppice_client::Result<()> {
let filter = JobFilter::metadata_equals("owner", "batch-service");
let mut watch = client.watch_jobs(filter, WatchOptions::new());
let mut live = std::collections::HashMap::new();

while let Some(item) = watch.next_item().await? {
    match item {
        // The live set, one page per item. `first` says start reconciling
        // afresh — the opening snapshot, or the one a gap forced — and
        // `last` says the run is complete.
        JobWatchItem::SnapshotPage { jobs, index, first, last } => {
            if first {
                live.clear();
            }
            for job in jobs {
                live.insert(job.id, job.state);
            }
            if last {
                println!("{} live jobs as of {index:?}", live.len());
            }
        }
        // One command's transitions, never split across items.
        JobWatchItem::Batch(batch) => {
            for event in &batch.events {
                println!("{}.{} {:?}", event.index, event.ordinal, event.body);
            }
        }
        // The enum is `#[non_exhaustive]`: a later release may add an item.
        _ => {}
    }
}
# Ok(()) }
```

What it promises, and what it does not:

- The snapshot is the **live set**, not the archive. The list asks for your
  filter AND a non-terminal phase, so its size follows the cluster's working
  set rather than how much history it keeps; `SnapshotScope::All` opts out and
  pays for it. A job you track that is **absent** from a snapshot has left the
  live set — it finished or was evicted — and finding out which is a read of
  that job (`ReadOptions::at_least(page_index)` if freshness matters). Same at
  startup: a process resuming from its own state polls the old jobs it is
  unsure about rather than waiting for a stream that will never mention them.
- A snapshot run is **not a consistent cut**: each page carries its own applied
  index, all at or above the first page's, and pages after the first are read
  pinned to that index. Nothing is lost, because the subscription resumes from
  the first page's index.
- **Per job it is clean.** The watcher remembers which page index carried each
  job's row and drops from each batch every event whose job was read at or
  above that batch's index; a batch left empty is not delivered. So after a row
  for job `J`, you see only events for `J` newer than that row. Ordinals are
  never renumbered.
- The subscription **reconnects itself** — a stream ends when the credential
  that opened it expires, the replica drains, or it goes silent for longer
  than `DEFAULT_STREAM_IDLE_TIMEOUT` (the server bookmarks progress, and thus
  produces a keepalive byte, at least every 15 s) — resuming from the last
  event id and dropping the batches the resume replays.
- A **gap**, meaning delivery was discontinuous, is never swallowed: it starts
  a fresh snapshot run here (read no older than the gap's
  `earliest_available`), and surfaces as `JobEventItem::Gap` on the
  lower-level `Client::watch_job_events`. A walk that takes longer than the
  replica's reconnection ring window can meet a gap the moment it subscribes
  and start over — one more reason the default snapshot is the live set.
- Events are **thin** — identity, stamp, kind, scope ids, no job snapshot. Read
  the job with `ReadOptions::at_least(event.index)` when you need more.
- The filter is **restricted** to the leaves that say which job this is
  (`metadata`, `entity`, `id`, `submitted_by`, under `all`/`any`/`not`); the
  rest are refused by name before a request is sent.

## Errors

Every call returns `coppice_client::Result`. An `Error` carries the server's
`ErrorCode` when there is one, and answers the questions a caller usually has:

- `is_retryable()` is true for transport failures, `UNAVAILABLE`, `NOT_LEADER`,
  and a 5xx with no error body. It is false for `REJECTED`, which is a
  deterministic refusal: the identical request will be refused again.
- `leader_hint()` gives the address to retry against after `NOT_LEADER`.
- `is_not_found()` and `is_auth()` cover the other two common branches.

Submission is idempotent on each `JobId` you mint, so retrying a submission
that failed with a retryable error is safe as long as you resend the same ids.
Mint ids with `JobId::new()`: the server only admits a new submission whose
id is a UUIDv7 minted at most 24 hours before (or 5 minutes after, by the
server's clock) the request gets through. Retries of a submission that already
committed are accepted whatever the id's age.

## Authentication

There is no login flow: a cluster that requires authentication expects an
out-of-band bearer token. With no credential at all, no `Authorization` header
is sent, which is what a cluster running in open mode (a local dev cluster,
say) needs. `Client::auth_config` reports which posture a deployment is in
without needing a credential.

There are two ways to supply one:

- **`ClientBuilder::token`** — one fixed token. The convenience for a CLI or
  any other short-lived tool, whose process does not outlive its credential.
- **`ClientBuilder::token_provider`** — a `TokenProvider` the client asks
  once per request, immediately before sending. This is what a long-running
  process needs, because its credential expires under it. The client caches
  nothing, so refresh, caching and single-flight locking belong to the
  provider.

Either way the token is held as a `BearerToken`, which redacts itself in
`Debug` output, and the header it builds is marked sensitive.

## Feature flags

- **`rustls-tls-native-roots`** *(default)* — HTTPS over rustls with the
  `ring` provider, trusting both the Mozilla bundle and the platform trust
  store. The client builds this rustls config itself, so it needs no
  aws-lc-rs toolchain and never installs a process-wide rustls provider.
  Turn default features off for a plain-HTTP coordinator, or when supplying
  your own `reqwest::Client`.

## Minimum supported Rust version

1.94.1, checked in CI.

## Stability

Coppice is early-stage and this crate is `0.0.x`: anything here may change in
any release, and there are no compatibility shims. Responses are built to
tolerate a newer server — unknown fields are ignored, and a string-valued enum
keeps an unrecognized value verbatim — so an older client degrades rather than
failing. The one thing genuinely lost is the payload of a timeline event whose
kind this client does not know: `TimelineEventBody` is a tagged union, so an
unknown event decodes to a bare `Unknown`. Read those through
`Client::get_value`, which returns the server's own body.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in Coppice by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.
