//! `coppice job`: the client verbs against a cluster's JSON HTTP API.
//!
//! These commands are a thin transport-and-presentation shell over the
//! coordinator's `/api/v1` surface (ADR 0031): they load a job spec, translate
//! it into the wire request, POST/GET over plain HTTP, and render the JSON
//! response as aligned plain text. All validation, authorization, and durable
//! state transitions belong to the coordinator; nothing here decides anything.
//!
//! The wire shapes are **not** redefined here — every request and response body
//! is a [`coppice_client`] type, so the CLI can never drift from the contract
//! the web UI and every other Coppice client are built on. The one thing this
//! module owns is the *spec file*: a TOML description of a single job, which
//! mirrors the daemon config files' conventions (ADR 0020) —
//! `deny_unknown_fields` so a typo fail-stops, humane duration strings, and
//! byte-size units — and which converts into a
//! [`coppice_client::JobSubmission`].
//!
//! A spec file looks like:
//!
//! ```toml
//! image = "busybox:1.36"
//! command = ["sh", "-c", "echo hello"]
//! # entrypoint = ["/bin/sh", "-c"]   # optional; the image default when absent
//! quota_entity = "acme/eng/platform"  # id or path (ADR 0045)
//! priority = 0            # optional, default 0 (a multiplier index)
//! max_runtime = "1h"      # optional humantime duration, whole seconds
//!
//! [resources]
//! cpu_millis = 500
//! memory = "256MiB"
//! disk = "1GiB"
//!
//! [retry]                  # optional
//! max_retries = 3          # default 3
//! retry_user_errors = false # default false
//!
//! [metadata]                # optional, ADR 0042 user-owned annotations
//! name = "nightly-build"    # the well-known key; titles the job in the UI
//! ticket = "INC-1234"
//! attempt = "3"             # values are strings; a bare 3 is a spec error
//!
//! [env]                     # optional, immutable environment overlay
//! LOG_LEVEL = "debug"       # values are strings; overlays the image's own ENV
//!
//! [preemption]              # optional, ADR 0044 §1; absent = not preemptible
//! preemptible = true        # default false; true opts in to being preempted,
//!                           # to the price discount, and to preemptible-only nodes
//! notice = "2m"             # optional humantime duration, whole seconds; absent is
//!                           # the cluster's notice floor (default 60s, cap 300s)
//! notice_signal = "SIGUSR2" # optional; one of SIGHUP, SIGINT, SIGUSR1, SIGUSR2,
//!                           # SIGTERM; absent is SIGUSR1
//! ```
//!
//! ## Reserved environment names
//!
//! Every `COPPICE_*` environment name is reserved for the platform: the server
//! rejects a spec whose `[env]` sets one. The agent injects these into every
//! attempt's container (ADR 0044 §2), after the overlay:
//!
//! - `COPPICE_JOB_ID`: the job's id.
//! - `COPPICE_ATTEMPT_ID`: this attempt's id.
//! - `COPPICE_ATTEMPT_INDEX`: this attempt's zero-based index within the job,
//!   counting attempts that never ran.
//! - `COPPICE_PREVIOUS_ATTEMPT_ID`: the id of the most recent earlier attempt
//!   that reached `Running`; unset when none did.
//! - `COPPICE_PREVIOUS_ATTEMPT_OUTCOME`: how that attempt ended (`preempted`,
//!   `node_lost`, `exited`, …); unset with the id.
//! - `COPPICE_PREEMPTIBLE`: `1` when this attempt is effectively preemptible
//!   (the job's flag and every ancestor quota entity's switch), else `0`.
//! - `COPPICE_NOTICE_SIGNAL`: the notice signal's name, such as `SIGUSR1`.
//! - `COPPICE_NOTICE_S`: the notice length in whole seconds.
//!
//! A preemptible job should handle the notice signal by checkpointing and
//! exiting within the notice; the platform kills it when the notice runs out.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde::Deserialize;

use coppice_client::{
    paths, AbortStatus, AttemptId, Client, FollowOptions, JobAbortRequest, JobCursor, JobDetail,
    JobEnv, JobFilter, JobId, JobMetadata, JobPhase, JobStatus, JobSubmission, ListJobsParams,
    ListJobsResponse, LogAvailability, LogEntry, LogOrder, LogSourceRecord, LogStreamName,
    LogsParams, NodeId, NoticeSignal, PreemptReason, PreemptionRequest, PriorityClass,
    QuotaEntityRef, ReplaceJobMetadataRequest, RequestsResource, Resources, RetryPolicy,
    TimelineEvent, TimelineEventBody, TimelineParams, Timestamp, UpdateJobMetadataRequest,
    UsageAvailability, UsageParams, UsagePoint, UsageSourceRecord,
};
use coppice_core::bytes::ByteSize;

use crate::client::{api_error, ctx, print_json, render_table, ApiConnection, ApiResultExt};

// ---------------------------------------------------------------------------
// Spec file
// ---------------------------------------------------------------------------

/// A TOML job spec: everything needed to submit one job.
///
/// `deny_unknown_fields` so a typo (`comand`, `max_runtme`) fail-stops naming
/// the offending key rather than silently defaulting — the same posture the
/// wire [`JobSubmission`] takes on the server side.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobSpec {
    /// Container image reference (`repo:tag` or `repo@digest`).
    pub image: String,
    /// The container command line, pre-tokenized (argv semantics, no shell
    /// parsing). Required and non-empty.
    pub command: Vec<String>,
    /// Entrypoint override; absent runs the image's own entrypoint. When
    /// present, must be non-empty.
    #[serde(default)]
    pub entrypoint: Option<Vec<String>>,
    /// The quota-entity leaf to charge, by id or path (ADR 0045).
    pub quota_entity: QuotaEntityRef,
    /// Priority multiplier index; resolved through the replicated multiplier
    /// table (`coppice dev` seeds `-2..=2`). Default 0.
    #[serde(default)]
    pub priority: PriorityClass,
    /// Enforced runtime bound. A humane duration string (`"1h"`, `"90s"`);
    /// whole seconds only, since the wire field is whole seconds. Absent = the
    /// policy default charge runtime.
    #[serde(default, with = "humantime_serde")]
    pub max_runtime: Option<Duration>,
    /// Requested resources for scheduling and isolation.
    pub resources: ResourcesSpec,
    /// Retry policy. Absent = the platform default policy.
    #[serde(default)]
    pub retry: Option<RetrySpec>,
    /// User-owned annotations (ADR 0042), as a `[metadata]` TOML table of
    /// **strings**. Absent is the empty map, matching the wire default. A
    /// non-string value (a bare integer, an array, a sub-table) is a spec
    /// error, not a coerced string: metadata has no value type, so a
    /// caller who wants `3` writes `"3"`. The server re-checks the map
    /// against ADR 0042's limits regardless.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    /// Environment overlay, as an `[env]` TOML table of **strings**. Layered
    /// over the image's own `ENV` — a name set here wins over the image's —
    /// and fixed at submission: there is no update command and no way to
    /// change it once the job exists. Absent is the empty map, matching the
    /// wire default. Like `[metadata]`, values are strings only; a bare
    /// integer or other non-string value is a spec error, not a coerced
    /// string. It is **not** a secret channel: the map is replicated,
    /// snapshotted, and readable through the API and UI, so it must not
    /// carry secrets.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Preemption declarations (ADR 0044 §1), as a `[preemption]` table.
    /// Absent is the wire default: not preemptible, the cluster's notice floor,
    /// `SIGUSR1`.
    #[serde(default)]
    pub preemption: Option<PreemptionSpec>,
}

/// Optional preemption declarations. Present as a `[preemption]` table; each
/// field defaults individually.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreemptionSpec {
    /// Permission to be chosen as a preemption victim (and to be placed on
    /// preemptible-only nodes), in return for a price discount. Default false.
    #[serde(default)]
    pub preemptible: bool,
    /// Notice before the kill. A humane duration string (`"2m"`); whole
    /// seconds only. Absent = the cluster's notice floor; the server rejects a
    /// value outside its floor..=cap range.
    #[serde(default, with = "humantime_serde")]
    pub notice: Option<Duration>,
    /// The signal sent when the notice starts: `SIGHUP`, `SIGINT`, `SIGUSR1`,
    /// `SIGUSR2` or `SIGTERM`. Absent = `SIGUSR1`.
    #[serde(default)]
    pub notice_signal: Option<NoticeSignal>,
}

/// Requested resources. All three dimensions are required — a defaulted request
/// is almost always a mistake, and the server requires them too.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourcesSpec {
    /// Milli-CPU units (1000 = one core).
    pub cpu_millis: u64,
    /// Memory limit, as a byte-size string (`"256MiB"`, `"2GB"`).
    pub memory: ByteSize,
    /// Scratch-disk limit, as a byte-size string.
    pub disk: ByteSize,
}

/// Optional retry policy. Present as a `[retry]` table; each field defaults
/// individually, matching `coppice_core::job::RetryPolicy`'s defaults.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetrySpec {
    /// Maximum automatic retries. Default 3.
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    /// Opt-in to retrying user-error outcomes (nonzero exit, limit breaches).
    /// Default false.
    #[serde(default)]
    pub retry_user_errors: bool,
}

fn default_max_retries() -> u32 {
    3
}

impl JobSpec {
    /// Read, parse, and validate a spec file, wrapping every step with the
    /// file path so the error names both the file and (via serde) the key.
    pub fn load(path: &Path) -> Result<JobSpec> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading job spec {}", path.display()))?;
        let spec: JobSpec =
            toml::from_str(&raw).with_context(|| format!("reading job spec {}", path.display()))?;
        spec.validate()
            .with_context(|| format!("validating job spec {}", path.display()))?;
        Ok(spec)
    }

    /// Reject values serde alone cannot catch, mirroring the server's own
    /// checks so a bad spec fails client-side with a good message rather than
    /// as an opaque `INVALID_ARGUMENT` after a round-trip.
    fn validate(&self) -> Result<()> {
        if self.command.is_empty() {
            bail!("command must not be empty");
        }
        if let Some(entrypoint) = &self.entrypoint {
            if entrypoint.is_empty() {
                bail!("entrypoint, when set, must not be empty");
            }
        }
        if let Some(max_runtime) = self.max_runtime {
            if max_runtime.is_zero() {
                bail!("max_runtime must be greater than zero");
            }
            if max_runtime.subsec_nanos() != 0 {
                bail!(
                    "max_runtime must be a whole number of seconds (the wire field has \
                     no sub-second precision)"
                );
            }
            i64::try_from(max_runtime.as_secs())
                .map_err(|_| anyhow::anyhow!("max_runtime is too large to express in seconds"))?;
        }
        if let Some(preemption) = &self.preemption {
            if let Some(notice) = preemption.notice {
                if notice.subsec_nanos() != 0 {
                    bail!(
                        "preemption.notice must be a whole number of seconds (the wire \
                         field has no sub-second precision)"
                    );
                }
                i64::try_from(notice.as_secs()).map_err(|_| {
                    anyhow::anyhow!("preemption.notice is too large to express in seconds")
                })?;
            }
            if let Some(NoticeSignal::Unknown(name)) = &preemption.notice_signal {
                bail!(
                    "preemption.notice_signal {name:?} is not one of SIGHUP, SIGINT, \
                     SIGUSR1, SIGUSR2, SIGTERM"
                );
            }
        }
        Ok(())
    }

    /// Convert the (validated) spec into the wire request, threading in the
    /// client-minted job id (the idempotency key, ADR 0026).
    ///
    /// `JobSubmission` is `#[non_exhaustive]`, so it is built through its
    /// constructor and `with_*` builders rather than a struct literal.
    pub fn request(&self, job: JobId) -> JobSubmission {
        let mut request = JobSubmission::new(
            job,
            self.image.clone(),
            self.command.clone(),
            Resources::new(
                self.resources.cpu_millis,
                self.resources.memory.as_u64(),
                self.resources.disk.as_u64(),
            ),
            self.quota_entity.clone(),
        )
        .with_priority(self.priority)
        .with_metadata(JobMetadata::from(self.metadata.clone()))
        .with_env(JobEnv::from(self.env.clone()));
        if let Some(entrypoint) = &self.entrypoint {
            request = request.with_entrypoint(entrypoint.clone());
        }
        // Validated to fit i64 seconds with no sub-second remainder; the
        // library's own whole-seconds wire encoding does the rest.
        if let Some(max_runtime) = self.max_runtime {
            request = request.with_max_runtime(max_runtime);
        }
        if let Some(retry) = self.retry {
            request = request.with_retry(RetryPolicy {
                max_retries: retry.max_retries,
                retry_user_errors: retry.retry_user_errors,
            });
        }
        if let Some(preemption) = &self.preemption {
            let mut table = PreemptionRequest::new(preemption.preemptible);
            if let Some(notice) = preemption.notice {
                table = table.with_notice(notice);
            }
            if let Some(signal) = &preemption.notice_signal {
                table = table.with_notice_signal(signal.clone());
            }
            request = request.with_preemption(table);
        }
        request
    }
}

// ---------------------------------------------------------------------------
// CLI surface
// ---------------------------------------------------------------------------

/// `coppice job` argument group. `--api` is global, so it may appear before or
/// after the verb (`coppice job --api URL submit …` and
/// `coppice job submit … --api URL` both work).
#[derive(Debug, clap::Args)]
pub struct JobArgs {
    #[command(flatten)]
    connection: ApiConnection,

    #[command(subcommand)]
    pub command: JobCommand,
}

// `List`'s flattened `JobFilterArgs` (one field per `job list` flag, now
// including `--submitted-by`) makes this enum's variants uneven in size —
// inherent to a clap subcommand enum with a flattened filter-flags struct,
// not a hot-path allocation concern for a CLI parsed once per invocation.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, clap::Subcommand)]
pub enum JobCommand {
    /// List jobs, newest first, filtered by the flags below.
    List {
        #[command(flatten)]
        filter: JobFilterArgs,
        /// Page size (server range 1..=1000; the server's default when
        /// absent). A short page with a next cursor means "continue", never
        /// "done".
        #[arg(long)]
        limit: Option<u32>,
        /// Continue from a prior page's `next cursor`.
        #[arg(long)]
        cursor: Option<String>,
        /// Print the server's JSON response instead of a table.
        #[arg(long)]
        json: bool,
    },
    /// Submit jobs from TOML spec files, one job per file.
    ///
    /// The files go in one submission, which is not atomic: each file is
    /// judged on its own, so a refused file is reported and the rest are
    /// still submitted. The command exits non-zero if any file was refused or
    /// its outcome is unknown. A submission takes at most 4,096 jobs and
    /// 16 MiB; more files than that are sent as several submissions in order
    /// (ADR 0048).
    ///
    /// Each job's id is its idempotency key (ADR 0026), so a retry is safe
    /// only with the *same* ids: re-running without `--job` mints new ones and
    /// would submit jobs that already committed a second time. When an
    /// outcome is unknown, the command prints the exact re-run line, ids
    /// included.
    Submit {
        /// Paths to the job specs (`.toml`).
        #[arg(required = true)]
        specs: Vec<PathBuf>,
        /// Explicit job ids (`job-<uuid>`) for idempotent resubmission: none
        /// (fresh ids are minted), or exactly one per spec file, in the same
        /// order. Re-submitting a job with the same id and payload resolves
        /// to the same job.
        #[arg(long = "job")]
        jobs: Vec<JobId>,
    },
    /// Show a job's current status.
    Status {
        /// Job id (`job-<uuid>`).
        job: JobId,
    },
    /// Print a job's logs (best-effort, ADR 0034).
    Logs {
        /// Job id (`job-<uuid>`).
        job: JobId,
        /// Restrict to one stream.
        #[arg(long, value_enum)]
        stream: Option<StreamArg>,
        /// Restrict to one attempt (`attempt-<uuid>`).
        #[arg(long)]
        attempt: Option<AttemptId>,
        /// Chronological (`asc`) or newest-first (`desc`); default `asc`.
        #[arg(long, value_enum)]
        order: Option<OrderArg>,
        /// Follow the log as it grows, polling until the job is terminal.
        /// Forces chronological order (conflicts with `--order desc`).
        #[arg(long)]
        follow: bool,
    },
    /// Print a job's resource-usage samples (best-effort, the metrics twin of
    /// `logs`, ADR 0031).
    Usage {
        /// Job id (`job-<uuid>`).
        job: JobId,
        /// Restrict to one attempt (`attempt-<uuid>`).
        #[arg(long)]
        attempt: Option<AttemptId>,
        /// Chronological (`asc`) or newest-first (`desc`); default `asc`.
        #[arg(long, value_enum)]
        order: Option<OrderArg>,
    },
    /// Request the abort of one or more jobs (a desired-state transition, not
    /// a synchronous stop). The jobs go out together, in as few requests as
    /// the limits allow; each job's outcome is printed. Exits non-zero if any
    /// abort was refused or its outcome is unknown — a job that had already
    /// ended, or does not exist, is reported but is not a failure.
    Abort {
        /// Job ids (`job-<uuid>`), one or more.
        #[arg(required = true, num_args = 1..)]
        jobs: Vec<JobId>,
        /// Optional reason, recorded on every job aborted.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Replace or patch a job's metadata (ADR 0042).
    Metadata {
        /// Job id (`job-<uuid>`).
        job: JobId,
        /// `key=value`, repeatable. The value is parsed as JSON and falls
        /// back to a plain string when it is not valid JSON.
        #[arg(long = "set")]
        set: Vec<String>,
        /// Key to remove, repeatable.
        #[arg(long = "unset")]
        unset: Vec<String>,
        /// Send the `--set` pairs as the WHOLE map, replacing what is
        /// stored (`PUT`) instead of patching (`POST`). Has nothing to
        /// unset — combining it with `--unset` is an error.
        #[arg(long)]
        replace: bool,
    },
}

/// The ergonomic flags that build `job list`'s JSON filter AST.
///
/// Every flag here is one **leaf** of [`JobFilter`]; the flags given are
/// ANDed together into an `all` node (a lone leaf is sent bare). The full AST —
/// `any`, `not`, nested combinators — is deliberately not expressible from the
/// command line: it is a JSON tree, and a flag grammar for it would be worse
/// than the JSON. Only leaves the server actually implements appear: ADR 0042
/// replaced the `label` leaf the contract once reserved (and never backed)
/// with `metadata`, covered by `--metadata-key`/`--metadata-equals` below.
#[derive(Debug, Default, clap::Args)]
pub struct JobFilterArgs {
    /// Match jobs in these display phases (repeatable).
    #[arg(long = "phase", value_enum)]
    pub phases: Vec<PhaseArg>,
    /// Match jobs charged to this quota entity, by id or path (ADR 0045).
    #[arg(long)]
    pub entity: Option<QuotaEntityRef>,
    /// How broadly `--entity` matches; the server defaults to `subtree`.
    #[arg(long, value_enum, requires = "entity")]
    pub entity_scope: Option<ScopeArg>,
    /// Match jobs whose current attempt runs on this node (`node-<uuid>`).
    #[arg(long)]
    pub node: Option<NodeId>,
    /// Match jobs whose image contains this substring.
    #[arg(long, conflicts_with = "image_equals")]
    pub image: Option<String>,
    /// Match jobs whose image is exactly this reference.
    #[arg(long)]
    pub image_equals: Option<String>,
    /// Case-insensitive substring over the job id or the image.
    #[arg(long)]
    pub search: Option<String>,
    /// Match jobs submitted by this principal exactly (`Job.submitted_by`,
    /// ADR 0023). A job with no recorded submitter matches nothing.
    #[arg(long)]
    pub submitted_by: Option<String>,
    /// Match jobs submitted at or after this instant (RFC 3339, e.g.
    /// `2026-07-16T09:30:00Z`).
    #[arg(long, value_parser = parse_timestamp)]
    pub submitted_after: Option<Timestamp>,
    /// Match jobs submitted strictly before this instant (RFC 3339).
    #[arg(long, value_parser = parse_timestamp)]
    pub submitted_before: Option<Timestamp>,
    /// Bound the request on one resource dimension; needs `--requests-min`
    /// and/or `--requests-max`.
    #[arg(long, value_enum)]
    pub requests: Option<ResourceArg>,
    /// Inclusive lower bound for `--requests`.
    #[arg(long, requires = "requests")]
    pub requests_min: Option<u64>,
    /// Inclusive upper bound for `--requests`.
    #[arg(long, requires = "requests")]
    pub requests_max: Option<u64>,
    /// Match jobs that carry this metadata key at all (ADR 0042), whatever
    /// its value.
    #[arg(long)]
    pub metadata_key: Option<String>,
    /// Match jobs whose metadata `key` equals `value` exactly (`key=value`,
    /// split on the first `=` so a value may contain one). The comparison is
    /// byte for byte and case-sensitive; there is no value type and no
    /// pattern operator (ADR 0042).
    #[arg(long)]
    pub metadata_equals: Option<String>,
}

/// Parse an RFC 3339 instant with the *contract's* parser — the same
/// `Deserialize` the server uses — so a value this CLI accepts is exactly a
/// value the filter AST can carry.
fn parse_timestamp(raw: &str) -> Result<Timestamp, String> {
    serde_json::from_value::<Timestamp>(serde_json::Value::String(raw.to_string()))
        .map_err(|e| e.to_string())
}

/// A `--phase` value; the wire spelling is [`JobPhase`]'s snake_case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum PhaseArg {
    Submitted,
    Accepted,
    Queued,
    Accruing,
    Preparing,
    Running,
    Finalizing,
    Succeeded,
    Failed,
    Aborted,
}

impl From<PhaseArg> for JobPhase {
    fn from(phase: PhaseArg) -> JobPhase {
        match phase {
            PhaseArg::Submitted => JobPhase::Submitted,
            PhaseArg::Accepted => JobPhase::Accepted,
            PhaseArg::Queued => JobPhase::Queued,
            PhaseArg::Accruing => JobPhase::Accruing,
            PhaseArg::Preparing => JobPhase::Preparing,
            PhaseArg::Running => JobPhase::Running,
            PhaseArg::Finalizing => JobPhase::Finalizing,
            PhaseArg::Succeeded => JobPhase::Succeeded,
            PhaseArg::Failed => JobPhase::Failed,
            PhaseArg::Aborted => JobPhase::Aborted,
        }
    }
}

/// An `--entity-scope` value ([`coppice_client::EntityScope`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ScopeArg {
    Exact,
    Subtree,
}

/// A `--requests` dimension ([`RequestsResource`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ResourceArg {
    CpuMillis,
    MemoryBytes,
    DiskBytes,
}

impl From<ResourceArg> for RequestsResource {
    fn from(resource: ResourceArg) -> RequestsResource {
        match resource {
            ResourceArg::CpuMillis => RequestsResource::CpuMillis,
            ResourceArg::MemoryBytes => RequestsResource::MemoryBytes,
            ResourceArg::DiskBytes => RequestsResource::DiskBytes,
        }
    }
}

/// Build the `?filter=` AST from the flags: one leaf per flag given, ANDed
/// under `all` when there is more than one, sent bare when there is exactly
/// one, and omitted entirely when there are none (which matches every job).
fn build_filter(args: &JobFilterArgs) -> Result<Option<JobFilter>> {
    let mut leaves: Vec<JobFilter> = Vec::new();
    if !args.phases.is_empty() {
        leaves.push(JobFilter::phase_in(
            args.phases.iter().map(|p| JobPhase::from(*p)),
        ));
    }
    if let Some(entity) = &args.entity {
        leaves.push(match args.entity_scope {
            Some(ScopeArg::Exact) => JobFilter::entity_exact(entity.clone()),
            Some(ScopeArg::Subtree) | None => JobFilter::entity(entity.clone()),
        });
    }
    if let Some(node) = args.node {
        leaves.push(JobFilter::node(node));
    }
    if let Some(image) = &args.image {
        leaves.push(JobFilter::image_contains(image.clone()));
    }
    if let Some(image) = &args.image_equals {
        leaves.push(JobFilter::image_equals(image.clone()));
    }
    if let Some(search) = &args.search {
        leaves.push(JobFilter::search(search.clone()));
    }
    if let Some(submitted_by) = &args.submitted_by {
        leaves.push(JobFilter::submitted_by(submitted_by.clone()));
    }
    if args.submitted_after.is_some() || args.submitted_before.is_some() {
        if let (Some(after), Some(before)) = (args.submitted_after, args.submitted_before) {
            if after > before {
                bail!("--submitted-after must not be later than --submitted-before");
            }
        }
        leaves.push(match (args.submitted_after, args.submitted_before) {
            (Some(after), Some(before)) => JobFilter::submitted_between(after, before),
            (Some(after), None) => JobFilter::submitted_after(after),
            (None, Some(before)) => JobFilter::submitted_before(before),
            (None, None) => unreachable!("guarded by the `is_some() || is_some()` check above"),
        });
    }
    if let Some(resource) = args.requests {
        if args.requests_min.is_none() && args.requests_max.is_none() {
            bail!("--requests needs at least one of --requests-min / --requests-max");
        }
        if let (Some(min), Some(max)) = (args.requests_min, args.requests_max) {
            if min > max {
                bail!("--requests-min must not exceed --requests-max");
            }
        }
        let resource = RequestsResource::from(resource);
        leaves.push(match (args.requests_min, args.requests_max) {
            (Some(min), Some(max)) => JobFilter::requests_between(resource, min, max),
            (Some(min), None) => JobFilter::requests_min(resource, min),
            (None, Some(max)) => JobFilter::requests_max(resource, max),
            (None, None) => unreachable!("guarded by the min/max presence check above"),
        });
    }
    if let Some(key) = &args.metadata_key {
        leaves.push(JobFilter::metadata_present(key.clone()));
    }
    if let Some(raw) = &args.metadata_equals {
        let (key, value) = split_key_value(raw, "--metadata-equals")?;
        leaves.push(JobFilter::metadata_equals(key, value));
    }

    Ok(match leaves.len() {
        0 => None,
        1 => leaves.pop(),
        _ => Some(JobFilter::all(leaves)),
    })
}

/// Split a `key=rest` flag operand on its **first** `=`, so the value half
/// may itself contain `=` without being mistaken for a second separator.
/// `flag` names the offending flag in the error when no `=` is present at
/// all.
fn split_key_value<'a>(raw: &'a str, flag: &str) -> Result<(&'a str, &'a str)> {
    raw.split_once('=')
        .ok_or_else(|| anyhow::anyhow!("{flag} expects key=value, got {raw:?}"))
}

/// Parse one `coppice job metadata --set key=value` operand: split on the
/// first `=` (an argument with none is an error naming it); everything after
/// it is the value, verbatim. Metadata values are plain strings (ADR 0042),
/// so there is nothing to interpret — `attempt=3` stores `"3"`.
fn parse_set_pair(raw: &str) -> Result<(String, String)> {
    let (key, value) = split_key_value(raw, "--set")?;
    Ok((key.to_string(), value.to_string()))
}

/// One of an attempt's two output streams (the `--stream` value).
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum StreamArg {
    Stdout,
    Stderr,
}

impl From<StreamArg> for LogStreamName {
    fn from(s: StreamArg) -> LogStreamName {
        match s {
            StreamArg::Stdout => LogStreamName::Stdout,
            StreamArg::Stderr => LogStreamName::Stderr,
        }
    }
}

/// The `--order` value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum OrderArg {
    Asc,
    Desc,
}

/// How often `--follow` re-polls once caught up to the live head.
const FOLLOW_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Run the selected `coppice job` verb.
pub async fn run(args: JobArgs) -> Result<()> {
    let client = args.connection.client()?;
    match args.command {
        JobCommand::List {
            filter,
            limit,
            cursor,
            json,
        } => list(&client, &filter, limit, cursor.as_deref(), json).await,
        JobCommand::Submit { specs, jobs } => submit(&client, &specs, &jobs).await,
        JobCommand::Status { job } => status(&client, job).await,
        JobCommand::Logs {
            job,
            stream,
            attempt,
            order,
            follow,
        } => {
            let order = resolve_order(order, follow)?;
            let stream = stream.map(LogStreamName::from);
            if follow {
                run_follow(&client, job, stream, attempt, FOLLOW_POLL_INTERVAL).await
            } else {
                run_logs(&client, job, stream, attempt, order).await
            }
        }
        JobCommand::Usage {
            job,
            attempt,
            order,
        } => {
            let order = usage_order(order);
            run_usage(&client, job, attempt, order).await
        }
        JobCommand::Abort { jobs, reason } => abort(&client, &jobs, reason).await,
        JobCommand::Metadata {
            job,
            set,
            unset,
            replace,
        } => metadata(&client, job, set, unset, replace).await,
    }
}

/// Resolve the effective log order. `--follow` streams chronologically, so it
/// forces `asc` and refuses an explicit `--order desc`.
fn resolve_order(order: Option<OrderArg>, follow: bool) -> Result<LogOrder> {
    if follow {
        if order == Some(OrderArg::Desc) {
            bail!("--follow streams chronologically and cannot be combined with --order desc");
        }
        return Ok(LogOrder::Asc);
    }
    Ok(match order {
        Some(OrderArg::Desc) => LogOrder::Desc,
        // The CLI default is chronological — what a terminal reader expects —
        // even though the server default is `desc`.
        Some(OrderArg::Asc) | None => LogOrder::Asc,
    })
}

/// Resolve the effective usage order. Both the CLI and the usage endpoint
/// default to `asc` (a chart-ordered time series), so this is a plain mapping
/// with no `--follow` interaction to reconcile.
fn usage_order(order: Option<OrderArg>) -> LogOrder {
    match order {
        Some(OrderArg::Desc) => LogOrder::Desc,
        Some(OrderArg::Asc) | None => LogOrder::Asc,
    }
}

// ---------------------------------------------------------------------------
// Verbs
// ---------------------------------------------------------------------------

/// `coppice job list`: one page of the job list, newest first.
///
/// Deliberately **one page** rather than a paging walk: the list is unbounded
/// and a filtered scan is budgeted server-side, so a walk would turn a typo'd
/// filter into an open-ended scan of the whole cluster. The page's continuation
/// token is printed instead, to be passed back as `--cursor`.
async fn list(
    client: &Client,
    filter: &JobFilterArgs,
    limit: Option<u32>,
    cursor: Option<&str>,
    json: bool,
) -> Result<()> {
    let mut params = ListJobsParams::new();
    if let Some(filter) = build_filter(filter)? {
        params = params.with_filter(filter);
    }
    if let Some(limit) = limit {
        params = params.with_limit(limit);
    }
    if let Some(cursor) = cursor {
        params = params.with_cursor(JobCursor::from(cursor.to_string()));
    }
    if json {
        let body = client
            .get_value(paths::JOBS, &params.query_pairs())
            .await
            .api_ctx(ctx("listing jobs", "reading the job list"))?;
        print_json(&body.value);
        return Ok(());
    }
    let page = client
        .list_jobs(&params)
        .await
        .api_ctx(ctx("listing jobs", "reading the job list"))?;
    print!("{}", render_job_list(&page));
    Ok(())
}

/// Render a job-list page as a table plus, when the scan did not reach the end,
/// the continuation token to pass back as `--cursor`. A non-null cursor is
/// printed even for a short (or empty) page: it means "more may exist", and
/// silently omitting it would present a budget-cut page as a complete answer.
fn render_job_list(page: &ListJobsResponse) -> String {
    use std::fmt::Write;

    let mut out = String::new();
    if page.jobs.is_empty() {
        out.push_str("(no jobs)\n");
    } else {
        let rows: Vec<Vec<String>> = page
            .jobs
            .iter()
            .map(|job| {
                let state = match &job.attempt_state {
                    Some(attempt) => format!("{} ({attempt})", job.state),
                    None => job.state.to_string(),
                };
                vec![
                    job.id.to_string(),
                    metadata_name(&job.metadata),
                    state,
                    job.image.clone(),
                    format!("{} ({})", job.quota_entity_path, job.quota_entity),
                    job.node
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "-".into()),
                    job.submitted_at.to_string(),
                    // Null means the settled cost was not retained: unknown,
                    // which must not read as zero.
                    job.cost_ucu
                        .map(|c| c.to_string())
                        .unwrap_or_else(|| "-".into()),
                ]
            })
            .collect();
        out.push_str(&render_table(
            &[
                "id",
                "name",
                "state",
                "image",
                "entity",
                "node",
                "submitted",
                "cost (uCU)",
            ],
            &rows,
        ));
    }
    if let Some(cursor) = &page.next_cursor {
        let _ = writeln!(out, "\nmore may exist; continue with --cursor {cursor}");
    }
    out
}

/// The well-known `name` metadata key (ADR 0042), as it should appear in a
/// list row: its value when present and non-empty, else `-` — an empty
/// `name` "is ignored" per the ADR, and renders the same as an absent one
/// rather than as a blank table cell.
fn metadata_name(metadata: &JobMetadata) -> String {
    match metadata.get("name") {
        Some(name) if !name.is_empty() => name.to_string(),
        _ => "-".to_string(),
    }
}

async fn submit(client: &Client, spec_paths: &[PathBuf], ids: &[JobId]) -> Result<()> {
    if !ids.is_empty() && ids.len() != spec_paths.len() {
        anyhow::bail!(
            "--job is given once per spec file, in the same order: {} id(s) for {} file(s)",
            ids.len(),
            spec_paths.len()
        );
    }
    let ids: Vec<JobId> = if ids.is_empty() {
        spec_paths.iter().map(|_| JobId::new()).collect()
    } else {
        ids.to_vec()
    };
    let jobs = spec_paths
        .iter()
        .zip(&ids)
        .map(|(path, &id)| Ok(JobSpec::load(path)?.request(id)))
        .collect::<Result<Vec<_>>>()?;
    match client.submit_jobs_in_chunks(&jobs).await {
        Ok(responses) => {
            let report = SubmitReport::new(spec_paths, &responses);
            report.print();
            if report.unknown > 0 {
                eprintln!("{}", retry_line(spec_paths, &ids));
            }
            report.into_result()
        }
        Err(failure) => {
            // Whatever was answered before the failing chunk has outcomes the
            // operator needs as much as the error — and every job from the
            // failing chunk on was not answered, so its id is printed too:
            // without it, no retry could avoid resubmitting a job that did
            // commit.
            SubmitReport::new(spec_paths, &failure.committed).print();
            for (path, id) in spec_paths.iter().zip(&ids).skip(failure.failed.start) {
                eprintln!("not answered {} ({id})", path.display());
            }
            eprintln!("{}", retry_line(spec_paths, &ids));
            let mut err = api_error(
                failure.error,
                ctx("submitting jobs", "reading submit response"),
            );
            if failure.failed.start > 0 {
                err = err.context(format!(
                    "the first {} job(s) were answered; jobs from {} on were not",
                    failure.failed.start,
                    spec_paths[failure.failed.start].display()
                ));
            }
            Err(err)
        }
    }
}

/// The re-run that retries a submission without duplicating anything: the
/// same files with the same ids, in order. Every job that already committed
/// then answers `already submitted`.
fn retry_line(spec_paths: &[PathBuf], ids: &[JobId]) -> String {
    let mut line = String::from(
        "to retry without submitting any job twice, re-run with the same ids:\n  coppice job submit",
    );
    for path in spec_paths {
        line.push(' ');
        line.push_str(&path.display().to_string());
    }
    for id in ids {
        line.push_str(&format!(" --job {id}"));
    }
    line
}

/// The per-job lines of a submission and its tallies, built apart from the
/// printing so the wording is unit-testable.
#[derive(Debug, Default, PartialEq, Eq)]
struct SubmitReport {
    /// Lines for stdout: submitted and already-submitted jobs.
    out: Vec<String>,
    /// Lines for stderr: refused and unknown jobs.
    err: Vec<String>,
    total: usize,
    refused: usize,
    unknown: usize,
}

impl SubmitReport {
    /// `responses` are in chunk order and together answer `spec_paths` in
    /// order, so the running job index names the file.
    fn new(spec_paths: &[PathBuf], responses: &[coppice_client::SubmitJobsResponse]) -> Self {
        let mut report = SubmitReport::default();
        let mut index = 0;
        for response in responses {
            for outcome in &response.jobs {
                let path = spec_paths
                    .get(index)
                    .map_or_else(|| "?".to_string(), |p| p.display().to_string());
                index += 1;
                report.total += 1;
                let id = outcome.job;
                let detail = || {
                    format!(
                        "{} ({})",
                        outcome.message.as_deref().unwrap_or("no reason given"),
                        outcome
                            .code
                            .as_ref()
                            .map_or_else(|| "no code".to_string(), |c| c.to_string()),
                    )
                };
                match &outcome.status {
                    JobStatus::Submitted => report.out.push(format!(
                        "submitted {id} ({path}, log index {})",
                        response.log_index
                    )),
                    JobStatus::AlreadySubmitted => {
                        report.out.push(format!("already submitted {id} ({path})"))
                    }
                    JobStatus::Refused => {
                        report.refused += 1;
                        report
                            .err
                            .push(format!("refused {path} ({id}): {}", detail()));
                    }
                    other => {
                        // `unknown`, or a status this client predates: either
                        // way the job is not known to be submitted.
                        report.unknown += 1;
                        let label = if *other == JobStatus::Unknown {
                            "unknown".to_string()
                        } else {
                            format!("unknown status {other}")
                        };
                        report
                            .err
                            .push(format!("{label} {path} ({id}): {}", detail()));
                    }
                }
            }
        }
        report
    }

    fn print(&self) {
        for line in &self.out {
            println!("{line}");
        }
        for line in &self.err {
            eprintln!("{line}");
        }
    }

    /// `Err` summarising any refused or unknown job, after everything was
    /// printed.
    fn into_result(self) -> Result<()> {
        let mut parts = Vec::new();
        if self.refused > 0 {
            parts.push(format!(
                "{} of {} jobs were refused",
                self.refused, self.total
            ));
        }
        if self.unknown > 0 {
            parts.push(format!(
                "{} outcome{} unknown \u{2014} re-run with the same ids to retry",
                self.unknown,
                if self.unknown == 1 { "" } else { "s" }
            ));
        }
        if parts.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!(parts.join("; ")))
        }
    }
}

async fn status(client: &Client, job: JobId) -> Result<()> {
    let detail = get_job(client, job).await?;
    // The event timeline (ADR 0032) is enrichment, not core status: a
    // coordinator too old to serve the route answers 501, and `get_job` already
    // proved the job exists, so a timeline failure degrades to a stderr warning
    // rather than failing `job status`.
    let timeline = fetch_timeline(client, job).await;
    let (out, warning) = compose_status(&detail, timeline);
    if let Some(warning) = warning {
        eprintln!("warning: {warning}");
    }
    print!("{out}");
    Ok(())
}

/// Combine the always-present status render with the best-effort timeline into
/// the text to print and an optional stderr warning. Factored out of
/// [`status`] so the degradation contract — the status body renders even when
/// the timeline errs — is unit-testable without capturing stdout.
fn compose_status(
    detail: &JobDetail,
    timeline: Result<Vec<TimelineEvent>>,
) -> (String, Option<String>) {
    let mut out = render_status(detail);
    match timeline {
        Ok(events) => {
            out.push_str(&render_timeline(&events));
            (out, None)
        }
        Err(err) => (out, Some(format!("timeline unavailable: {err:#}"))),
    }
}

async fn abort(client: &Client, jobs: &[JobId], reason: Option<String>) -> Result<()> {
    // A request names each job once, so an id repeated on the command line is
    // sent once: aborting it twice is the same request.
    let mut seen = std::collections::BTreeSet::new();
    let jobs: Vec<JobId> = jobs
        .iter()
        .copied()
        .filter(|job| seen.insert(*job))
        .collect();
    let jobs = jobs.as_slice();
    let requests: Vec<JobAbortRequest> = jobs
        .iter()
        .map(|&job| {
            let request = JobAbortRequest::new(job);
            match &reason {
                Some(reason) => request.with_reason(reason.clone()),
                None => request,
            }
        })
        .collect();
    match client.abort_jobs_in_chunks(&requests).await {
        Ok(responses) => {
            let report = AbortReport::new(&responses);
            report.print();
            report.into_result()
        }
        Err(failure) => {
            AbortReport::new(&failure.committed).print();
            for job in &jobs[failure.failed.start..] {
                eprintln!("not answered {job}");
            }
            // A repeated abort changes nothing, so the whole command is the
            // retry: no ids need tracking.
            eprintln!("re-running the same command is safe: a repeated abort changes nothing");
            Err(api_error(
                failure.error,
                ctx("requesting aborts", "reading abort response"),
            ))
        }
    }
}

/// The per-job lines of an abort and its tallies, built apart from the
/// printing so the wording is unit-testable.
#[derive(Debug, Default, PartialEq, Eq)]
struct AbortReport {
    /// Lines for stdout: accepted, already ended, not found.
    out: Vec<String>,
    /// Lines for stderr: refused and unknown.
    err: Vec<String>,
    total: usize,
    refused: usize,
    unknown: usize,
}

impl AbortReport {
    fn new(responses: &[coppice_client::AbortJobsResponse]) -> Self {
        let mut report = AbortReport::default();
        for response in responses {
            for outcome in &response.jobs {
                report.total += 1;
                let id = outcome.job;
                let detail = || {
                    format!(
                        "{} ({})",
                        outcome.message.as_deref().unwrap_or("no reason given"),
                        outcome
                            .code
                            .as_ref()
                            .map_or_else(|| "no code".to_string(), |c| c.to_string()),
                    )
                };
                match &outcome.status {
                    AbortStatus::Accepted => report.out.push(format!("abort requested for {id}")),
                    AbortStatus::AlreadyTerminal => report.out.push(format!("already ended {id}")),
                    AbortStatus::NotFound => report.out.push(format!("not found {id}")),
                    AbortStatus::Refused => {
                        report.refused += 1;
                        report.err.push(format!("refused {id}: {}", detail()));
                    }
                    other => {
                        // `unknown`, or a status this client predates.
                        report.unknown += 1;
                        let label = if *other == AbortStatus::Unknown {
                            "unknown".to_string()
                        } else {
                            format!("unrecognised status {other}")
                        };
                        report.err.push(format!("{label} {id}: {}", detail()));
                    }
                }
            }
        }
        report
    }

    fn print(&self) {
        for line in &self.out {
            println!("{line}");
        }
        for line in &self.err {
            eprintln!("{line}");
        }
    }

    fn into_result(self) -> Result<()> {
        let mut parts = Vec::new();
        if self.refused > 0 {
            parts.push(format!(
                "{} of {} aborts were refused",
                self.refused, self.total
            ));
        }
        if self.unknown > 0 {
            parts.push(format!(
                "{} outcome{} unknown \u{2014} re-run the same command to retry",
                self.unknown,
                if self.unknown == 1 { "" } else { "s" }
            ));
        }
        if parts.is_empty() {
            Ok(())
        } else {
            bail!("{}", parts.join("; "))
        }
    }
}

/// `coppice job metadata`: propose either a full replacement (`--replace`,
/// `PUT`) or a patch (`POST`) of a job's metadata (ADR 0042).
///
/// `--set` operands are parsed once here — via [`parse_set_pair`] — and
/// reused for both request shapes, so `--replace`'s map and the patch's
/// `set` half read `key=value` identically.
async fn metadata(
    client: &Client,
    job: JobId,
    set: Vec<String>,
    unset: Vec<String>,
    replace: bool,
) -> Result<()> {
    let set: JobMetadata = set
        .iter()
        .map(|raw| parse_set_pair(raw))
        .collect::<Result<_>>()?;

    if replace {
        if !unset.is_empty() {
            bail!("--replace sends --set as the whole map; it has nothing to --unset");
        }
        // An empty --set under --replace is not a mistake to guard against:
        // it is how a caller clears the map, mirroring `PUT /authorization`.
        let request = ReplaceJobMetadataRequest::new(set);
        let resp = client
            .replace_job_metadata(job, &request)
            .await
            .api_ctx(ctx("replacing job metadata", "reading metadata response"))?;
        println!("metadata updated for {job} (log index {})", resp.log_index);
        return Ok(());
    }

    if set.is_empty() && unset.is_empty() {
        bail!("nothing to do: give at least one --set or --unset (or pass --replace with --set)");
    }
    let mut request = UpdateJobMetadataRequest::new();
    request.set = set;
    request.unset = unset;
    let resp = client
        .update_job_metadata(job, &request)
        .await
        .api_ctx(ctx("updating job metadata", "reading metadata response"))?;
    println!("metadata updated for {job} (log index {})", resp.log_index);
    Ok(())
}

/// GET a job's detail, mapping a non-2xx response to a rich error.
async fn get_job(client: &Client, job: JobId) -> Result<JobDetail> {
    let detail = client
        .job(job)
        .await
        .api_ctx(ctx("fetching job status", "reading job detail"))?;
    Ok(detail.into_inner())
}

/// Walk a job's event timeline (ADR 0032), paging through `next_cursor` until
/// it is null, and return the events in `(index, ordinal)` order. No `limit`
/// is sent — the server's default page size governs — and `cursor` is passed
/// only when continuing from a prior page. A non-2xx response (including the
/// 501 an older coordinator gives) maps to a rich error.
async fn fetch_timeline(client: &Client, job: JobId) -> Result<Vec<TimelineEvent>> {
    let mut events: Vec<TimelineEvent> = Vec::new();
    let mut pages = client.job_timeline_paged(job, TimelineParams::new());
    while let Some(page) = pages
        .next_page()
        .await
        .api_ctx(ctx("fetching job timeline", "reading job timeline"))?
    {
        events.extend(page.into_inner().events);
    }
    Ok(events)
}

// ---------------------------------------------------------------------------
// Logs
// ---------------------------------------------------------------------------

/// The non-follow log walk: page through `next_cursor` until it is null, then
/// report any source that was not fully available.
async fn run_logs(
    client: &Client,
    job: JobId,
    stream: Option<LogStreamName>,
    attempt: Option<AttemptId>,
    order: LogOrder,
) -> Result<()> {
    // Attempt multiplicity decides prefixing, and it must be known up front: a
    // page can cover a single attempt even when the job has several (the server
    // ends a page wherever the budget lands), so the walk itself is a late
    // signal. The extra GET also surfaces NOT_FOUND before the first page.
    let mut multi = initial_multi(&get_job(client, job).await?, attempt);
    let mut sources: Vec<LogSourceRecord> = Vec::new();
    let mut params = LogsParams::new().with_order(order);
    if let Some(stream) = stream {
        params = params.with_stream(stream);
    }
    if let Some(attempt) = attempt {
        params = params.with_attempt(attempt);
    }
    let mut pages = client.job_logs_paged(job, params);
    while let Some(page) = pages
        .next_page()
        .await
        .api_ctx(ctx("fetching job logs", "reading job logs"))?
    {
        let page = page.into_inner();
        merge_sources(&mut sources, page.sources);
        multi = latch_multi(multi, &sources);
        for entry in &page.entries {
            print_entry(entry, multi);
        }
    }
    print_source_notes(&sources);
    Ok(())
}

/// Whether lines need an attempt prefix, decided from the job's attempt list:
/// more than one attempt, unless `--attempt` scopes the walk to a single one
/// (scoped output is single-attempt by construction, so a prefix is noise).
fn initial_multi(detail: &JobDetail, attempt: Option<AttemptId>) -> bool {
    attempt.is_none() && detail.attempts.len() > 1
}

/// Safety net behind [`initial_multi`]: if a second attempt appears mid-walk
/// anyway (a retry landing during `--follow`), start prefixing and attribute
/// the lines already printed — they all belong to the previously-sole attempt.
fn latch_multi(multi: bool, sources: &[LogSourceRecord]) -> bool {
    if !multi && sources.len() > 1 {
        if let Some(first) = sources.first() {
            eprintln!(
                "note: earlier lines without an attempt prefix are from attempt {}",
                first.attempt
            );
        }
        return true;
    }
    multi
}

/// The `--follow` loop: [`coppice_client::LogFollower`] owns draining to the
/// live head, polling from the `resume_cursor`, and stopping one drain after
/// the job goes terminal. This function keeps only what is CLI-specific: the
/// up-front multiplicity probe (a page is a late signal for it) and the
/// prefixing/printing/notes rendering.
async fn run_follow(
    client: &Client,
    job: JobId,
    stream: Option<LogStreamName>,
    attempt: Option<AttemptId>,
    interval: Duration,
) -> Result<()> {
    let detail = client
        .job(job)
        .await
        .api_ctx(ctx("fetching job status", "reading job detail"))?;
    let mut multi = initial_multi(&detail, attempt);

    let mut options = FollowOptions::new().with_poll_interval(interval);
    if let Some(stream) = stream {
        options = options.with_stream(stream);
    }
    if let Some(attempt) = attempt {
        options = options.with_attempt(attempt);
    }
    let mut follower = client.follow_job_logs(job, options);
    while let Some(page) = follower
        .next_page()
        .await
        .api_ctx(ctx("fetching job logs", "reading job logs"))?
    {
        multi = latch_multi(multi, follower.sources());
        for entry in &page.entries {
            print_entry(entry, multi);
        }
    }
    print_source_notes(follower.sources());
    Ok(())
}

/// Print one log line to stdout, prefixing the attempt id only when the walk
/// spans more than one attempt (so a single-attempt job stays uncluttered).
/// An entry whose own text was cut to fit the page byte budget gets a stderr
/// warning — the dropped tail is not retrievable, so silence would present
/// corrupted output as complete.
fn print_entry(entry: &LogEntry, prefix_attempt: bool) {
    let text = entry.text.strip_suffix('\n').unwrap_or(&entry.text);
    let stream = &entry.stream;
    if prefix_attempt {
        println!("{} {} {} {}", entry.attempt, entry.at, stream, text);
    } else {
        println!("{} {} {}", entry.at, stream, text);
    }
    if entry.truncated {
        eprintln!(
            "note: the entry at {} (attempt {}) was cut to fit the page byte budget; \
             its tail is not retrievable",
            entry.at, entry.attempt
        );
    }
}

/// Merge a page's source records into the running set, keeping insertion order
/// and letting a later record for the same attempt supersede an earlier one —
/// except `truncated`, which is sticky: it is evidence of loss, and a later
/// page resumed past the pruned region (a follow re-poll from the high-water
/// mark) legitimately reports false without unsaying it. The set stays deduplicated by attempt,
/// so its length is the number of distinct attempts seen.
fn merge_sources(into: &mut Vec<LogSourceRecord>, page: Vec<LogSourceRecord>) {
    for record in page {
        match into.iter_mut().find(|s| s.attempt == record.attempt) {
            Some(existing) => {
                let truncated = existing.truncated || record.truncated;
                *existing = record;
                existing.truncated = truncated;
            }
            None => into.push(record),
        }
    }
}

/// After the walk, report to stderr any source that was not fully available,
/// or whose older lines were pruned — the honesty accounting ADR 0034 requires.
fn print_source_notes(sources: &[LogSourceRecord]) {
    for source in sources {
        if let Some(verdict) = availability_label(&source.availability) {
            let reason = source
                .reason
                .as_deref()
                .map(|r| format!(": {r}"))
                .unwrap_or_default();
            eprintln!("note: attempt {} logs {verdict}{reason}", source.attempt);
        }
        if source.truncated {
            eprintln!(
                "note: attempt {} logs truncated (older lines deleted)",
                source.attempt
            );
        }
    }
}

/// The stderr note word for a non-available verdict, or `None` when available.
fn availability_label(availability: &LogAvailability) -> Option<String> {
    if matches!(availability, LogAvailability::Available) {
        None
    } else {
        Some(availability.to_string())
    }
}

// ---------------------------------------------------------------------------
// Usage metrics
// ---------------------------------------------------------------------------

/// The non-follow usage walk (there is no `--follow` in v1): page through
/// `next_cursor` until it is null, collecting every sample and the running
/// per-attempt source accounting, then render the table and the availability
/// notes. Samples are fixed-size rows and a single job's telemetry window is
/// bounded, so buffering the whole series lets rate derivation see each
/// sample's chronological neighbour across page boundaries.
async fn run_usage(
    client: &Client,
    job: JobId,
    attempt: Option<AttemptId>,
    order: LogOrder,
) -> Result<()> {
    let mut samples: Vec<UsagePoint> = Vec::new();
    let mut sources: Vec<UsageSourceRecord> = Vec::new();
    let mut params = UsageParams::new().with_order(order);
    if let Some(attempt) = attempt {
        params = params.with_attempt(attempt);
    }
    let mut pages = client.job_usage_paged(job, params);
    while let Some(page) = pages
        .next_page()
        .await
        .api_ctx(ctx("fetching job usage", "reading job usage"))?
    {
        let page = page.into_inner();
        merge_usage_sources(&mut sources, page.sources);
        samples.extend(page.samples);
    }
    print!("{}", render_usage(&samples, order));
    print_usage_source_notes(&sources);
    Ok(())
}

/// Merge a page's source records into the running set — the usage twin of
/// [`merge_sources`], with the same by-attempt dedup and sticky-`truncated`
/// rule (evidence of pruning must survive a later, narrower record).
fn merge_usage_sources(into: &mut Vec<UsageSourceRecord>, page: Vec<UsageSourceRecord>) {
    for record in page {
        match into.iter_mut().find(|s| s.attempt == record.attempt) {
            Some(existing) => {
                let truncated = existing.truncated || record.truncated;
                *existing = record;
                existing.truncated = truncated;
            }
            None => into.push(record),
        }
    }
}

/// After the walk, report to stderr any source that was not fully available,
/// or whose older samples were pruned — the usage twin of
/// [`print_source_notes`].
fn print_usage_source_notes(sources: &[UsageSourceRecord]) {
    for source in sources {
        if let Some(verdict) = usage_availability_label(&source.availability) {
            let reason = source
                .reason
                .as_deref()
                .map(|r| format!(": {r}"))
                .unwrap_or_default();
            eprintln!("note: attempt {} usage {verdict}{reason}", source.attempt);
        }
        if source.truncated {
            eprintln!(
                "note: attempt {} usage truncated (older samples deleted)",
                source.attempt
            );
        }
    }
}

/// The stderr note word for a non-available verdict, or `None` when available.
fn usage_availability_label(availability: &UsageAvailability) -> Option<String> {
    if matches!(availability, UsageAvailability::Available) {
        None
    } else {
        Some(availability.to_string())
    }
}

/// A derived per-sample rate pair (cpu%, throttled%); `None` where a rate is
/// undefined — the chronologically first sample of an attempt, or a
/// non-positive wall-time / negative-counter delta.
type RatePair = (Option<f64>, Option<f64>);

/// The utilisation percent between two consecutive (chronological) samples:
/// `delta(counter) / delta(wall) * 100`. `None` when the wall-time delta is
/// non-positive (cannot divide) or the counter went backwards (a reset can't
/// happen within one cumulative-per-attempt series, so a negative delta is
/// nonsense we decline to render).
fn rate_percent(
    prev: &UsagePoint,
    cur: &UsagePoint,
    counter: impl Fn(&UsagePoint) -> u64,
) -> Option<f64> {
    let dt = cur.at.as_micros().checked_sub(prev.at.as_micros())?;
    if dt <= 0 {
        return None;
    }
    let delta = counter(cur).checked_sub(counter(prev))?;
    Some(delta as f64 / dt as f64 * 100.0)
}

/// Compute the display-order rate pairs for one attempt's samples.
///
/// Rates are always derived against the *chronologically* previous sample,
/// regardless of display order: for `asc` the response is already oldest-first,
/// for `desc` it is reversed to a chronological view first, then the results
/// are mapped back to display order. The chronologically first sample has no
/// predecessor, so its rate is `None` (rendered `-`).
fn attempt_rates(samples: &[UsagePoint], order: LogOrder) -> Vec<RatePair> {
    let n = samples.len();
    // `LogOrder` is `#[non_exhaustive]`; this CLI only ever constructs `Asc`
    // or `Desc` (see `resolve_order`/`usage_order`), so the wildcard arms
    // below — required by the compiler, not by any real third case — take
    // the chronological (`Asc`) reading.
    let chrono: Vec<&UsagePoint> = match order {
        LogOrder::Desc => samples.iter().rev().collect(),
        LogOrder::Asc | _ => samples.iter().collect(),
    };
    let mut rates: Vec<RatePair> = vec![(None, None); n];
    for i in 1..n {
        rates[i] = (
            rate_percent(chrono[i - 1], chrono[i], |p| p.cpu_usage_total_us),
            rate_percent(chrono[i - 1], chrono[i], |p| p.cpu_throttled_total_us),
        );
    }
    match order {
        LogOrder::Desc => rates.into_iter().rev().collect(),
        LogOrder::Asc | _ => rates,
    }
}

/// Column headers for the sample table, in render order.
const USAGE_HEADERS: [&str; 10] = [
    "time", "cpu%", "thr%", "mem", "peak", "disk", "net_rx", "net_tx", "blk_r", "blk_w",
];

/// A percent value formatted to one decimal, or `-` when undefined.
fn format_percent(pct: Option<f64>) -> String {
    match pct {
        Some(pct) => format!("{pct:.1}"),
        None => "-".to_string(),
    }
}

/// Humanize a byte count into the shared IEC form (`1.5 GiB`), reusing
/// [`ByteSize`] — the same helper `render_status` uses for its resource line.
fn humanize_bytes(bytes: u64) -> String {
    ByteSize::from_bytes(bytes).to_string()
}

/// The ten cells for one sample row, in [`USAGE_HEADERS`] order.
fn usage_row(sample: &UsagePoint, rate: RatePair) -> [String; 10] {
    [
        sample.at.to_string(),
        format_percent(rate.0),
        format_percent(rate.1),
        humanize_bytes(sample.memory_used_bytes),
        humanize_bytes(sample.memory_peak_bytes),
        // Total scratch usage is the writable layer plus the (constant) image.
        humanize_bytes(sample.disk_writable_bytes + sample.disk_image_bytes),
        humanize_bytes(sample.net_rx_bytes_total),
        humanize_bytes(sample.net_tx_bytes_total),
        humanize_bytes(sample.blkio_read_bytes_total),
        humanize_bytes(sample.blkio_write_bytes_total),
    ]
}

/// Render the collected samples as aligned columns. Samples arrive grouped by
/// attempt (the server walks attempts in order and never interleaves them), so
/// contiguous runs of one attempt become one block; when more than one attempt
/// contributed samples, each block is blank-line separated and led by an
/// `attempt: <id>` header. Rate columns (`cpu%`, `thr%`) are derived per
/// attempt so a rate never spans an attempt boundary. An empty series says so
/// rather than printing a bare header.
fn render_usage(samples: &[UsagePoint], order: LogOrder) -> String {
    use std::fmt::Write;

    if samples.is_empty() {
        return "(no samples)\n".to_string();
    }

    // Contiguous attempt blocks in encounter order.
    let mut blocks: Vec<(AttemptId, Vec<&UsagePoint>)> = Vec::new();
    for sample in samples {
        match blocks.last_mut() {
            Some((attempt, group)) if *attempt == sample.attempt => group.push(sample),
            _ => blocks.push((sample.attempt, vec![sample])),
        }
    }
    let multi = blocks.len() > 1;

    let mut out = String::new();
    for (bi, (attempt, group)) in blocks.iter().enumerate() {
        if multi {
            if bi > 0 {
                out.push('\n');
            }
            let _ = writeln!(out, "attempt: {attempt}");
        }

        // Rate derivation needs an owned slice; clone the (Copy) points back out.
        let points: Vec<UsagePoint> = group.iter().map(|p| **p).collect();
        let rates = attempt_rates(&points, order);

        // Header first, then one row per sample; column widths span all rows.
        let mut rows: Vec<[String; 10]> = Vec::with_capacity(points.len() + 1);
        rows.push(USAGE_HEADERS.map(str::to_string));
        for (sample, rate) in points.iter().zip(rates) {
            rows.push(usage_row(sample, rate));
        }
        let widths = column_widths(&rows);

        for row in &rows {
            let mut line = String::new();
            for (ci, cell) in row.iter().enumerate() {
                if ci > 0 {
                    line.push_str("  ");
                }
                // The time column is left-aligned; the numeric columns are
                // right-aligned so magnitudes line up on the decimal.
                if ci == 0 {
                    let _ = write!(line, "{cell:<width$}", width = widths[ci]);
                } else {
                    let _ = write!(line, "{cell:>width$}", width = widths[ci]);
                }
            }
            let _ = writeln!(out, "{}", line.trim_end());
        }
    }
    out
}

/// The maximum width of each column across every row (header included).
fn column_widths(rows: &[[String; 10]]) -> [usize; 10] {
    let mut widths = [0usize; 10];
    for row in rows {
        for (ci, cell) in row.iter().enumerate() {
            widths[ci] = widths[ci].max(cell.len());
        }
    }
    widths
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

/// Render a `JobDetail` as aligned plain-text key/value lines plus an attempts
/// section — deliberately modest, skipping the queue/accrual/cost-breakdown
/// depth the web UI shows.
fn render_status(detail: &JobDetail) -> String {
    use std::fmt::Write;

    let spec = &detail.spec;
    let mut out = String::new();
    let mut kv = |key: &str, value: &str| {
        let _ = writeln!(out, "{key:<16}{value}");
    };

    kv("id", &detail.id.to_string());
    kv("state", &detail.state.to_string());
    kv("image", &spec.image);
    kv("command", &spec.command.join(" "));
    if let Some(entrypoint) = &spec.entrypoint {
        kv("entrypoint", &entrypoint.join(" "));
    }
    kv(
        "quota entity",
        &format!("{} ({})", spec.quota_entity_path, spec.quota_entity),
    );
    kv("submitted by", spec.submitted_by.as_deref().unwrap_or("-"));
    kv("priority", &spec.priority.to_string());
    kv(
        "requests",
        &format!(
            "cpu {} mCPU, memory {}, disk {}",
            spec.requests.cpu_millis,
            ByteSize::from_bytes(spec.requests.memory_bytes),
            ByteSize::from_bytes(spec.requests.disk_bytes),
        ),
    );
    match spec.max_runtime {
        Some(duration) => kv("max runtime", &format!("{}s", duration.as_secs())),
        None => kv("max runtime", "unbounded"),
    }
    kv(
        "preemption",
        &if spec.preemption.preemptible {
            format!(
                "preemptible, notice {}s, signal {}",
                spec.preemption.notice.as_secs(),
                spec.preemption.notice_signal
            )
        } else {
            format!(
                "not preemptible (notice {}s, signal {})",
                spec.preemption.notice.as_secs(),
                spec.preemption.notice_signal
            )
        },
    );
    kv("submitted at", &detail.submitted_at.to_string());
    kv("state since", &detail.state_since.to_string());
    if let Some(terminal_at) = detail.terminal_at {
        kv("terminal at", &terminal_at.to_string());
    }
    kv("retries used", &detail.retries_used.to_string());
    // Gross µCU charged across the job's attempts so far (the one cost figure
    // worth a status line; the full breakdown lives in the web UI).
    kv(
        "cost (charged)",
        &format!("{} uCU", detail.cost.charged_ucu),
    );
    // The two multipliers that can lift or cut the base rate; `1` means the
    // job is bounded / not (effectively) preemptible respectively.
    kv(
        "multipliers",
        &format!(
            "unbounded x{}, preemptible x{}",
            detail.cost.unbounded_multiplier, detail.cost.preemptible_multiplier
        ),
    );
    // The settled figure exists once the job is terminal: the charge less
    // what the true-up refunded (or plus what it surcharged).
    if let Some(actual) = detail.cost.actual_ucu {
        kv("cost (settled)", &format!("{actual} uCU"));
    }
    if let Some(abort) = &detail.abort_requested {
        let reason = abort.reason.as_deref().unwrap_or("(none)");
        kv(
            "abort requested",
            &format!("{} at {}", reason, abort.requested_at),
        );
    }

    // The submitted environment overlay: one `NAME = value` line per entry,
    // in the map's own (name-sorted) order. Printed here, beside metadata,
    // because both are maps that need a block rather than a single aligned
    // line — but unlike metadata this one is fixed at submission, so it is
    // the whole story. Values print as quoted, escaped strings: a value may
    // hold any character but NUL, and a raw newline or terminal control
    // sequence must not be able to forge status lines or drive the viewer's
    // terminal.
    if spec.env.is_empty() {
        let _ = writeln!(out, "env             (none)");
    } else {
        let _ = writeln!(out, "env:");
        for (name, value) in &spec.env {
            let _ = writeln!(out, "  {name} = {value:?}");
        }
    }

    // User-owned annotations (ADR 0042): one `key = value` line per entry,
    // in the map's own (key-sorted) order. Values are plain strings, so
    // they print as themselves — unquoted, unescaped.
    if detail.metadata.is_empty() {
        let _ = writeln!(out, "metadata        (none)");
    } else {
        let _ = writeln!(out, "metadata:");
        for (key, value) in &detail.metadata {
            let _ = writeln!(out, "  {key} = {value}");
        }
    }

    if detail.attempts.is_empty() {
        let _ = writeln!(out, "attempts        (none)");
    } else {
        let _ = writeln!(out, "attempts:");
        for attempt in &detail.attempts {
            let mut line = format!("  {} {} node {}", attempt.id, attempt.state, attempt.node);
            if attempt.preemptible {
                line.push_str(" preemptible");
            }
            if let Some(started) = attempt.started_at {
                let _ = write!(line, " started {started}");
            }
            if let Some(ended) = attempt.ended_at {
                let _ = write!(line, " ended {ended}");
            }
            if let Some(outcome) = &attempt.outcome {
                let _ = write!(line, " outcome {}", outcome.kind);
                if let Some(code) = outcome.exit_code {
                    let _ = write!(line, " (exit {code})");
                }
                if let Some(reason) = &outcome.reason {
                    let _ = write!(line, " ({})", reason_label(reason, outcome.for_job));
                }
            }
            let _ = writeln!(out, "{line}");
            if let Some(p) = &attempt.preemption {
                let mut detail = format!(
                    "    termination: {} requested {}",
                    reason_label(&p.reason, p.for_job),
                    p.requested_at
                );
                if let Some(deadline) = p.deadline {
                    let _ = write!(detail, ", deadline {deadline}");
                }
                if let Some(shortfall) = p.notice_shortfall_seconds {
                    let _ = write!(detail, ", notice shortfall {shortfall}s");
                }
                if p.notified_at.is_none() {
                    detail.push_str(", not yet notified");
                }
                let _ = writeln!(out, "{detail}");
            }
        }
    }
    out
}

/// A preemption reason, with the job it made room for when there is one:
/// `interruption`, `priority for job-…`.
fn reason_label(reason: &PreemptReason, for_job: Option<JobId>) -> String {
    match for_job {
        Some(job) => format!("{reason} for {job}"),
        None => reason.to_string(),
    }
}

/// Render a job's event timeline (ADR 0032) as the block appended after the
/// attempts section: a `timeline:` header, then one indented `<at>  <desc>`
/// line per event, in the `(index, ordinal)` order the server returns them.
///
/// The block states its own completeness, honouring ADR 0032's honest-absence
/// vocabulary: the ring retains a bounded window, so a job's earliest events
/// may have aged out. The timeline is complete-from-submission exactly when a
/// `JobSubmitted` event is present, so a non-empty window lacking one leads
/// with an explicit truncation note, and an empty window says so outright
/// rather than implying the job had no history.
fn render_timeline(events: &[TimelineEvent]) -> String {
    use std::fmt::Write;

    let mut out = String::new();
    let _ = writeln!(out, "timeline:");
    if events.is_empty() {
        let _ = writeln!(out, "  (no events retained on this replica)");
        return out;
    }
    let complete_from_submission = events
        .iter()
        .any(|e| matches!(e.body, TimelineEventBody::JobSubmitted { .. }));
    if !complete_from_submission {
        let _ = writeln!(out, "  (earlier events not retained on this replica)");
    }
    for event in events {
        let _ = writeln!(out, "  {}  {}", event.at, timeline_description(&event.body));
    }
    out
}

/// One event's human description, reusing the shared state labels so the
/// timeline speaks the same vocabulary as the status lines above it.
///
/// The trailing wildcard arm is required — `TimelineEventBody` is
/// `#[non_exhaustive]` — and doubles as the description for `Unknown`, the
/// client library's own forward-compatibility catch-all for an event kind
/// this build predates.
fn timeline_description(body: &TimelineEventBody) -> String {
    use TimelineEventBody as B;
    match body {
        B::JobSubmitted { .. } => "submitted".to_string(),
        B::JobStateChanged { from, to, .. } => {
            format!("job {from} -> {to}")
        }
        B::AttemptStateChanged {
            attempt,
            node,
            state,
            ..
        } => format!("attempt {attempt} {state} on node {node}"),
        B::AllocationFunded {
            allocation, node, ..
        } => format!("allocation {allocation} funded on node {node}"),
        B::StopRequested {
            allocation, node, ..
        } => format!("stop requested for allocation {allocation} on node {node}"),
        B::PreemptRequested {
            attempt,
            node,
            reason,
            for_job,
            ..
        } => format!(
            "attempt {attempt} on node {node} chosen for preemption: {}",
            reason_label(reason, *for_job)
        ),
        B::AttemptNotified { attempt, node, .. } => {
            format!("attempt {attempt} notified on node {node}")
        }
        B::JobEvicted { .. } => "evicted".to_string(),
        B::JobMetadataUpdated { .. } => "metadata updated".to_string(),
        // The five cluster-scoped events never fall inside a job-filtered
        // window, but the match stays exhaustive over what this client
        // knows — this repo forbids wildcard arms on wire enums except the
        // one forced by `#[non_exhaustive]` below — with a plain generic
        // description each.
        B::NodeEpochBumped { .. } => "node epoch bumped".to_string(),
        B::QuotaEntityConfigured { .. } => "quota entity configured".to_string(),
        B::PolicyUpdated => "policy updated".to_string(),
        B::AuthorizationUpdated => "authorization updated".to_string(),
        B::ClusterVersionBumped { .. } => "cluster version bumped".to_string(),
        _ => "unrecognized event".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::io::Write as _;
    use std::sync::{Arc, Mutex};

    use axum::extract::{Path as AxumPath, Query as AxumQuery, State};
    use axum::http::StatusCode as AxumStatus;
    use axum::routing::{get, post, put};
    use axum::{Json, Router};
    use serde::de::DeserializeOwned;
    use serde::Serialize;

    use coppice_api::http::dto;
    use coppice_core::entity_ref::QuotaEntityRef as CoreQuotaEntityRef;
    use coppice_core::id::{AttemptId as CoreAttemptId, JobId as CoreJobId};
    use coppice_core::metadata::JobMetadata as CoreMetadata;
    use coppice_core::quota::PriorityClass as CorePriorityClass;
    use coppice_core::time::Timestamp as CoreTimestamp;

    use crate::testsupport::{error_body, leader_hint, spawn};

    /// Convert a server-typed (`dto::`) fixture into the client type the CLI
    /// actually renders. The server type is the fixture a real coordinator
    /// would send; the client type is what `render_*`/`compose_status`
    /// consume; and this conversion IS the contract check — it fails the
    /// moment the two shapes disagree.
    fn as_client<S: Serialize, D: DeserializeOwned>(value: S) -> D {
        serde_json::from_value(serde_json::to_value(value).unwrap()).unwrap()
    }

    /// Round-trip a typed id (or any `Display` value) from this crate's own
    /// id type into the server's type of the same name, via the shared
    /// `<prefix>-<uuid>` spelling both sides use. The two are never the same
    /// Rust type after the client-library split, which is exactly why a test
    /// building a `dto::` expectation from a client-side id needs this.
    fn dto_id<T>(id: impl std::fmt::Display) -> T
    where
        T: std::str::FromStr,
        T::Err: std::fmt::Debug,
    {
        id.to_string()
            .parse()
            .expect("id round-trips through its own spelling")
    }

    /// The server-typed twin of a client [`Timestamp`], to the same instant.
    fn core_ts(t: Timestamp) -> CoreTimestamp {
        CoreTimestamp::from_micros(t.as_micros()).expect("in range")
    }

    // -- Spec parsing -------------------------------------------------------

    const MINIMAL_SPEC: &str = r#"
image = "busybox:1.36"
command = ["sh", "-c", "echo hi"]
quota_entity = "quota-00000000-0000-0000-0000-000000000001"

[resources]
cpu_millis = 500
memory = "256MiB"
disk = "1GiB"
"#;

    const FULL_SPEC: &str = r#"
image = "busybox:1.36"
command = ["sh", "-c", "echo hi"]
entrypoint = ["/bin/sh", "-c"]
quota_entity = "quota-00000000-0000-0000-0000-000000000001"
priority = 2
max_runtime = "1h"

[resources]
cpu_millis = 500
memory = "256MiB"
disk = "1GiB"

[retry]
max_retries = 5
retry_user_errors = true
"#;

    fn parse(spec: &str) -> Result<JobSpec> {
        let toml: JobSpec = toml::from_str(spec)?;
        toml.validate()?;
        Ok(toml)
    }

    #[test]
    fn minimal_spec_parses_with_defaults() {
        let spec = parse(MINIMAL_SPEC).expect("minimal spec parses");
        assert_eq!(spec.image, "busybox:1.36");
        assert_eq!(spec.command, ["sh", "-c", "echo hi"]);
        assert!(spec.entrypoint.is_none());
        assert_eq!(spec.priority, PriorityClass(0));
        assert!(spec.max_runtime.is_none());
        assert!(spec.retry.is_none());
        assert_eq!(spec.resources.cpu_millis, 500);
        assert_eq!(spec.resources.memory, ByteSize::from_mib(256));
        assert_eq!(spec.resources.disk, ByteSize::from_gib(1));
    }

    #[test]
    fn full_spec_parses_every_field() {
        let spec = parse(FULL_SPEC).expect("full spec parses");
        assert_eq!(
            spec.entrypoint.as_deref(),
            Some(&["/bin/sh".to_string(), "-c".to_string()][..])
        );
        assert_eq!(spec.priority, PriorityClass(2));
        assert_eq!(spec.max_runtime, Some(Duration::from_secs(3600)));
        let retry = spec.retry.expect("retry present");
        assert_eq!(retry.max_retries, 5);
        assert!(retry.retry_user_errors);
    }

    /// `quota_entity` accepts a path, not only an id (ADR 0045).
    #[test]
    fn quota_entity_accepts_a_path() {
        let spec = MINIMAL_SPEC.replace(
            r#"quota_entity = "quota-00000000-0000-0000-0000-000000000001""#,
            r#"quota_entity = "acme/eng/platform""#,
        );
        let spec = parse(&spec).expect("a path quota_entity parses");
        assert_eq!(
            spec.quota_entity,
            QuotaEntityRef::Path("acme/eng/platform".parse().unwrap())
        );
        let request = spec.request(JobId::new());
        assert_eq!(request.quota_entity, spec.quota_entity);
    }

    /// `quota_entity` still accepts a bare id (ADR 0045: a ref is either).
    #[test]
    fn quota_entity_accepts_an_id() {
        let spec = parse(MINIMAL_SPEC).expect("minimal spec parses");
        assert_eq!(
            spec.quota_entity,
            QuotaEntityRef::Id(
                "quota-00000000-0000-0000-0000-000000000001"
                    .parse()
                    .unwrap()
            )
        );
    }

    /// A malformed path (a doubled separator) is refused with a message
    /// naming the problem, not a silent misparse.
    #[test]
    fn quota_entity_rejects_a_malformed_path() {
        let spec = MINIMAL_SPEC.replace(
            r#"quota_entity = "quota-00000000-0000-0000-0000-000000000001""#,
            r#"quota_entity = "acme//eng""#,
        );
        let err = toml::from_str::<JobSpec>(&spec).expect_err("a malformed path is refused");
        assert!(
            format!("{err}").contains("invalid quota entity path"),
            "{err}"
        );
    }

    #[test]
    fn unknown_top_level_key_is_rejected() {
        let bad = format!("{MINIMAL_SPEC}\nimagee = \"x\"\n");
        assert!(toml::from_str::<JobSpec>(&bad).is_err());
    }

    #[test]
    fn unknown_nested_key_is_rejected() {
        // A typo inside `[resources]` must fail, not silently default.
        let bad = MINIMAL_SPEC.replace("cpu_millis = 500", "cpu_milis = 500");
        assert!(toml::from_str::<JobSpec>(&bad).is_err());
    }

    #[test]
    fn bare_integer_duration_is_rejected() {
        let bad = format!("{MINIMAL_SPEC}\nmax_runtime = 3600\n");
        assert!(toml::from_str::<JobSpec>(&bad).is_err());
    }

    #[test]
    fn bare_integer_memory_is_rejected() {
        let bad = MINIMAL_SPEC.replace("memory = \"256MiB\"", "memory = 268435456");
        assert!(toml::from_str::<JobSpec>(&bad).is_err());
    }

    #[test]
    fn sub_second_max_runtime_is_rejected() {
        // Insert before `[resources]` so it stays a top-level key.
        let bad = MINIMAL_SPEC.replace("[resources]", "max_runtime = \"1500ms\"\n\n[resources]");
        let err = parse(&bad).expect_err("sub-second runtime rejected");
        assert!(format!("{err:#}").contains("whole number of seconds"));
    }

    #[test]
    fn zero_max_runtime_is_rejected() {
        let bad = MINIMAL_SPEC.replace("[resources]", "max_runtime = \"0s\"\n\n[resources]");
        let err = parse(&bad).expect_err("zero runtime rejected");
        assert!(format!("{err:#}").contains("greater than zero"));
    }

    #[test]
    fn empty_command_is_rejected() {
        let bad = MINIMAL_SPEC.replace(r#"command = ["sh", "-c", "echo hi"]"#, "command = []");
        let err = parse(&bad).expect_err("empty command rejected");
        assert!(format!("{err:#}").contains("command"));
    }

    #[test]
    fn empty_entrypoint_is_rejected() {
        let bad = MINIMAL_SPEC.replace("[resources]", "entrypoint = []\n\n[resources]");
        let err = parse(&bad).expect_err("empty entrypoint rejected");
        assert!(format!("{err:#}").contains("entrypoint"));
    }

    #[test]
    fn retry_defaults_apply_when_table_is_bare() {
        let spec = parse(&(MINIMAL_SPEC.to_string() + "\n[retry]\n")).expect("bare retry parses");
        let retry = spec.retry.expect("retry present");
        assert_eq!(retry.max_retries, 3);
        assert!(!retry.retry_user_errors);
    }

    const METADATA_SPEC: &str = r#"
image = "busybox:1.36"
command = ["sh", "-c", "echo hi"]
quota_entity = "quota-00000000-0000-0000-0000-000000000001"

[resources]
cpu_millis = 500
memory = "256MiB"
disk = "1GiB"

[metadata]
name = "nightly-build"
attempt = "3"
ticket = "INC-1234"
empty = ""
"#;

    /// A `[metadata]` table of strings crosses into the request unchanged,
    /// the empty value included.
    #[test]
    fn metadata_table_crosses_into_the_request() {
        let spec = parse(METADATA_SPEC).expect("metadata spec parses");
        let request = spec.request(JobId::new());
        let expected: JobMetadata = [
            ("name", "nightly-build"),
            ("attempt", "3"),
            ("ticket", "INC-1234"),
            ("empty", ""),
        ]
        .into_iter()
        .collect();
        assert_eq!(request.metadata, expected);
    }

    /// Metadata has no value type, so a non-string TOML value is a spec
    /// error rather than a coerced string (ADR 0042).
    #[test]
    fn a_non_string_metadata_value_is_a_spec_error() {
        let spec = METADATA_SPEC.replace(r#"attempt = "3""#, "attempt = 3");
        let err = parse(&spec).expect_err("a bare integer is refused");
        assert!(format!("{err:#}").contains("attempt"), "{err:#}");
    }

    /// A spec with no `[metadata]` table converts to the empty map, matching
    /// the wire default (`JobSubmission::metadata`'s default).
    #[test]
    fn absent_metadata_table_is_the_empty_map() {
        let spec = parse(MINIMAL_SPEC).expect("minimal spec parses");
        assert!(spec.metadata.is_empty());
        let request = spec.request(JobId::new());
        assert!(request.metadata.is_empty());
    }

    const ENV_SPEC: &str = r#"
image = "busybox:1.36"
command = ["sh", "-c", "echo hi"]
quota_entity = "quota-00000000-0000-0000-0000-000000000001"

[resources]
cpu_millis = 500
memory = "256MiB"
disk = "1GiB"

[env]
PATH = "/usr/local/bin:/usr/bin:/bin"
LOG_LEVEL = "debug"
EMPTY = ""
"#;

    /// An `[env]` table of strings crosses into the request unchanged, the
    /// empty value included.
    #[test]
    fn env_table_crosses_into_the_request() {
        let spec = parse(ENV_SPEC).expect("env spec parses");
        let request = spec.request(JobId::new());
        assert_eq!(
            request.env,
            JobEnv::from_iter([
                ("PATH", "/usr/local/bin:/usr/bin:/bin"),
                ("LOG_LEVEL", "debug"),
                ("EMPTY", ""),
            ])
        );
    }

    /// The environment has no value type, so a non-string TOML value is a
    /// spec error rather than a coerced string, exactly like `[metadata]`.
    #[test]
    fn a_non_string_env_value_is_a_spec_error() {
        let spec = ENV_SPEC.replace(r#"LOG_LEVEL = "debug""#, "LOG_LEVEL = 1");
        let err = parse(&spec).expect_err("a bare integer is refused");
        assert!(format!("{err:#}").contains("LOG_LEVEL"), "{err:#}");
    }

    /// A spec with no `[env]` table converts to the empty map, matching the
    /// wire default (`JobSubmission::env`'s `#[serde(default)]`).
    #[test]
    fn absent_env_table_is_the_empty_map() {
        let spec = parse(MINIMAL_SPEC).expect("minimal spec parses");
        assert!(spec.env.is_empty());
        let request = spec.request(JobId::new());
        assert!(request.env.is_empty());
    }

    /// A full `[preemption]` table reaches the wire request.
    #[test]
    fn preemption_table_maps_onto_the_request() {
        let spec = parse(&format!(
            "{MINIMAL_SPEC}\n[preemption]\npreemptible = true\nnotice = \"2m\"\n\
             notice_signal = \"SIGUSR2\"\n"
        ))
        .expect("full preemption table parses");
        let request = spec.request(JobId::new());
        let table = request.preemption.expect("table present");
        assert!(table.preemptible);
        assert_eq!(table.notice, Some(Duration::from_secs(120)));
        assert_eq!(table.notice_signal, Some(NoticeSignal::Sigusr2));
    }

    /// An absent table is `None` on the wire, not an all-defaults table; a
    /// table with only some keys leaves the rest to the server's defaults.
    #[test]
    fn absent_preemption_table_is_none_and_partial_tables_default() {
        let spec = parse(MINIMAL_SPEC).unwrap();
        assert!(spec.request(JobId::new()).preemption.is_none());

        let spec = parse(&format!(
            "{MINIMAL_SPEC}\n[preemption]\npreemptible = true\n"
        ))
        .unwrap();
        let table = spec.request(JobId::new()).preemption.unwrap();
        assert_eq!(table, PreemptionRequest::new(true));

        let spec = parse(&format!("{MINIMAL_SPEC}\n[preemption]\n")).unwrap();
        let table = spec.request(JobId::new()).preemption.unwrap();
        assert_eq!(table, PreemptionRequest::default());
    }

    #[test]
    fn bad_preemption_tables_are_rejected() {
        // Unknown key.
        let bad = format!("{MINIMAL_SPEC}\n[preemption]\npreemtible = true\n");
        assert!(toml::from_str::<JobSpec>(&bad).is_err());
        // Bare-integer notice, as for max_runtime.
        let bad = format!("{MINIMAL_SPEC}\n[preemption]\nnotice = 120\n");
        assert!(toml::from_str::<JobSpec>(&bad).is_err());
        // Sub-second notice.
        let bad = format!("{MINIMAL_SPEC}\n[preemption]\nnotice = \"1500ms\"\n");
        let err = parse(&bad).expect_err("sub-second notice rejected");
        assert!(
            format!("{err:#}").contains("whole number of seconds"),
            "{err:#}"
        );
        // Signal outside the closed set (including wrong case).
        for signal in ["SIGKILL", "sigusr1", "USR1"] {
            let bad = format!("{MINIMAL_SPEC}\n[preemption]\nnotice_signal = \"{signal}\"\n");
            let err = parse(&bad).expect_err("unlisted signal rejected");
            assert!(format!("{err:#}").contains("notice_signal"), "{err:#}");
        }
    }

    #[test]
    fn status_renders_the_preemption_spec_and_multipliers() {
        let job = CoreJobId::new();
        let mut detail = sample_job_detail(job, dto::JobStateKind::Attempting);
        let plain = render_status(&as_client(detail.clone()));
        assert!(
            plain.contains("preemption      not preemptible (notice 60s, signal SIGUSR1)"),
            "{plain}"
        );
        assert!(
            plain.contains("multipliers     unbounded x1, preemptible x1"),
            "{plain}"
        );

        detail.spec.preemption = dto::PreemptionView {
            preemptible: true,
            notice_seconds: 120,
            notice_signal: "SIGUSR2".to_string(),
        };
        detail.cost.preemptible_multiplier = 0.5;
        let rendered = render_status(&as_client(detail));
        assert!(
            rendered.contains("preemption      preemptible, notice 120s, signal SIGUSR2"),
            "{rendered}"
        );
        assert!(
            rendered.contains("multipliers     unbounded x1, preemptible x0.5"),
            "{rendered}"
        );
    }

    #[test]
    fn status_renders_preempted_outcomes_and_termination_records() {
        let job = CoreJobId::new();
        let other = CoreJobId::new();
        let mut detail = sample_job_detail(job, dto::JobStateKind::Attempting);
        let ts = |us| CoreTimestamp::from_micros(us).unwrap();
        let base = |n: u128, state| dto::AttemptView {
            id: CoreAttemptId::new(),
            job,
            node: "node-00000000-0000-0000-0000-000000000001".parse().unwrap(),
            allocation: "alloc-00000000-0000-0000-0000-000000000001"
                .parse()
                .unwrap(),
            state,
            outcome: None,
            started_at: Some(ts(1_000_000 + n as i64)),
            ended_at: None,
            rate_ucu_per_second: 1,
            charged_ucu: 1,
            settled_ucu: None,
            true_up: None,
            preemptible: true,
            preemption: None,
        };
        let mut running = base(1, dto::AttemptState::Preempting);
        running.preemption = Some(dto::AttemptPreemption {
            reason: dto::PreemptReason::Priority,
            for_job: Some(other),
            requested_at: ts(2_000_000),
            notified_at: Some(ts(2_100_000)),
            deadline: Some(ts(62_000_000)),
            notice_shortfall_seconds: Some(5),
        });
        let mut ended = base(2, dto::AttemptState::Terminal);
        ended.outcome = Some(dto::AttemptOutcome {
            kind: dto::AttemptOutcomeKind::Preempted,
            exit_code: None,
            class: dto::OutcomeClass::Platform,
            reason: Some(dto::PreemptReason::Interruption),
            for_job: None,
        });
        detail.attempts = vec![running, ended];
        let rendered = render_status(&as_client(detail));
        assert!(rendered.contains(" preempting node "), "{rendered}");
        assert!(
            rendered.contains(&format!("termination: priority for {other} requested")),
            "{rendered}"
        );
        assert!(rendered.contains("notice shortfall 5s"), "{rendered}");
        assert!(rendered.contains(", deadline "), "{rendered}");
        assert!(
            rendered.contains("outcome preempted (interruption)"),
            "{rendered}"
        );
    }

    #[test]
    fn request_threads_id_and_converts_units() {
        let spec = parse(FULL_SPEC).unwrap();
        let job = JobId::new();
        let request = spec.request(job);
        assert_eq!(request.job, job);
        assert_eq!(request.image, "busybox:1.36");
        assert_eq!(request.max_runtime, Some(Duration::from_secs(3600)));
        assert_eq!(request.requests.cpu_millis, 500);
        assert_eq!(request.requests.memory_bytes, 256 * 1024 * 1024);
        assert_eq!(request.requests.disk_bytes, 1024 * 1024 * 1024);
        assert_eq!(request.priority, PriorityClass(2));
        let retry = request.retry.expect("retry present");
        assert_eq!(retry.max_retries, 5);
        assert!(retry.retry_user_errors);
    }

    // -- HTTP round-trips ---------------------------------------------------

    /// A client bound to a spawned fake server's base URL.
    fn client(base: &str) -> Client {
        Client::new(base).expect("client builds")
    }

    fn write_spec(contents: &str) -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(contents.as_bytes()).unwrap();
        file
    }

    // -- job list -----------------------------------------------------------

    /// The AST this CLI builds is a [`JobFilter`]; the contract check is a
    /// *round trip* through the server's own type: what `build_filter` emits
    /// must serialize, deserialize as the server's `dto::JobFilter`, and
    /// validate — and equal the tree we meant.
    fn round_trip(args: &JobFilterArgs) -> Option<dto::JobFilter> {
        let built = build_filter(args).expect("filter builds");
        built.map(|filter| {
            let value = serde_json::to_value(&filter).unwrap();
            let parsed: dto::JobFilter = serde_json::from_value(value)
                .expect("the built filter deserializes as the server's own JobFilter");
            parsed.validate().expect("the built filter validates");
            parsed
        })
    }

    #[test]
    fn no_filter_flags_send_no_filter() {
        assert!(round_trip(&JobFilterArgs::default()).is_none());
    }

    #[test]
    fn a_lone_leaf_is_sent_bare() {
        let filter = round_trip(&JobFilterArgs {
            phases: vec![PhaseArg::Queued, PhaseArg::Running],
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        assert_eq!(
            filter,
            dto::JobFilter::Phase(dto::PhaseFilter {
                r#in: vec![dto::JobPhase::Queued, dto::JobPhase::Running],
            })
        );
    }

    #[test]
    fn several_leaves_are_anded_under_all() {
        let entity: QuotaEntityRef = "quota-00000000-0000-0000-0000-000000000001"
            .parse()
            .unwrap();
        let node: NodeId = "node-00000000-0000-0000-0000-000000000002".parse().unwrap();
        let filter = round_trip(&JobFilterArgs {
            entity: Some(entity.clone()),
            entity_scope: Some(ScopeArg::Exact),
            node: Some(node),
            image: Some("busybox".to_string()),
            search: Some("hello".to_string()),
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        let dto::JobFilter::All(leaves) = filter else {
            panic!("expected an `all` combinator");
        };
        assert_eq!(
            leaves,
            [
                dto::JobFilter::Entity(dto::EntityFilter {
                    entity: CoreQuotaEntityRef::Id(dto_id(entity.as_id().unwrap())),
                    scope: dto::EntityScope::Exact,
                }),
                dto::JobFilter::Node(dto_id(node)),
                dto::JobFilter::Image(dto::ImageFilter::Contains("busybox".to_string())),
                dto::JobFilter::Search("hello".to_string()),
            ]
        );
    }

    /// A path ref is as valid an `--entity` filter as an id: it survives
    /// the round trip through the server's own `JobFilter` and resolves to
    /// the same [`EntityFilter`] shape.
    #[test]
    fn entity_filter_accepts_a_path_ref() {
        let entity: QuotaEntityRef = "acme/eng".parse().unwrap();
        let filter = round_trip(&JobFilterArgs {
            entity: Some(entity.clone()),
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        assert_eq!(
            filter,
            dto::JobFilter::Entity(dto::EntityFilter {
                entity: CoreQuotaEntityRef::Path("acme/eng".parse().unwrap()),
                scope: dto::EntityScope::Subtree,
            })
        );
    }

    #[test]
    fn image_equals_builds_the_other_operator() {
        let filter = round_trip(&JobFilterArgs {
            image_equals: Some("busybox:1.36".to_string()),
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        assert_eq!(
            filter,
            dto::JobFilter::Image(dto::ImageFilter::Equals("busybox:1.36".to_string()))
        );
    }

    #[test]
    fn submitted_by_builds_the_right_leaf() {
        let filter = round_trip(&JobFilterArgs {
            submitted_by: Some("user-42".to_string()),
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        assert_eq!(filter, dto::JobFilter::SubmittedBy("user-42".to_string()));
    }

    #[test]
    fn submitted_bounds_serialize_as_rfc3339() {
        let after = parse_timestamp("2026-07-16T09:30:00Z").expect("parses");
        let filter = round_trip(&JobFilterArgs {
            submitted_after: Some(after),
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        assert_eq!(
            filter,
            dto::JobFilter::Submitted(dto::SubmittedFilter {
                after: Some(core_ts(after)),
                before: None,
            })
        );
    }

    #[test]
    fn requests_bounds_round_trip() {
        let filter = round_trip(&JobFilterArgs {
            requests: Some(ResourceArg::MemoryBytes),
            requests_min: Some(1024),
            requests_max: Some(4096),
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        assert_eq!(
            filter,
            dto::JobFilter::Requests(dto::RequestsFilter {
                resource: dto::RequestsResource::MemoryBytes,
                min: Some(1024),
                max: Some(4096),
            })
        );
    }

    /// The server refuses an unbounded `requests` leaf and inverted bounds;
    /// catching them client-side turns a round-trip INVALID_ARGUMENT into an
    /// immediate message naming the flags the operator actually typed.
    #[test]
    fn impossible_bounds_are_refused_before_the_request() {
        let unbounded = build_filter(&JobFilterArgs {
            requests: Some(ResourceArg::CpuMillis),
            ..JobFilterArgs::default()
        })
        .expect_err("an unbounded requests leaf is refused");
        assert!(format!("{unbounded:#}").contains("--requests-min"));

        let inverted = build_filter(&JobFilterArgs {
            requests: Some(ResourceArg::CpuMillis),
            requests_min: Some(10),
            requests_max: Some(1),
            ..JobFilterArgs::default()
        })
        .expect_err("inverted bounds are refused");
        assert!(format!("{inverted:#}").contains("must not exceed"));

        let before = parse_timestamp("2026-07-16T09:30:00Z").unwrap();
        let after = parse_timestamp("2026-07-17T09:30:00Z").unwrap();
        let backwards = build_filter(&JobFilterArgs {
            submitted_after: Some(after),
            submitted_before: Some(before),
            ..JobFilterArgs::default()
        })
        .expect_err("an inverted submitted window is refused");
        assert!(format!("{backwards:#}").contains("--submitted-after"));
    }

    // -- metadata leaves and --set parsing -----------------------------------

    #[test]
    fn metadata_key_leaf_round_trips() {
        let filter = round_trip(&JobFilterArgs {
            metadata_key: Some("name".to_string()),
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        assert_eq!(
            filter,
            dto::JobFilter::Metadata(dto::MetadataFilter {
                key: "name".to_string(),
                equals: None,
            })
        );
    }

    #[test]
    fn metadata_equals_leaf_round_trips() {
        let filter = round_trip(&JobFilterArgs {
            metadata_equals: Some("ticket=INC-1234".to_string()),
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        assert_eq!(
            filter,
            dto::JobFilter::Metadata(dto::MetadataFilter {
                key: "ticket".to_string(),
                equals: Some("INC-1234".to_string()),
            })
        );
    }

    /// The operand is a plain string, whatever it looks like: `3` is the
    /// two-character value `"3"`, not a number, and the value half may
    /// itself contain `=`.
    #[test]
    fn metadata_equals_operands_are_plain_strings() {
        let filter = round_trip(&JobFilterArgs {
            metadata_equals: Some("attempt=3".to_string()),
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        assert_eq!(
            filter,
            dto::JobFilter::Metadata(dto::MetadataFilter {
                key: "attempt".to_string(),
                equals: Some("3".to_string()),
            })
        );

        let filter = round_trip(&JobFilterArgs {
            metadata_equals: Some("query=a=b=c".to_string()),
            ..JobFilterArgs::default()
        })
        .expect("a filter was built");
        assert_eq!(
            filter,
            dto::JobFilter::Metadata(dto::MetadataFilter {
                key: "query".to_string(),
                equals: Some("a=b=c".to_string()),
            })
        );
    }

    #[test]
    fn metadata_equals_without_an_equals_sign_is_an_error() {
        let err = build_filter(&JobFilterArgs {
            metadata_equals: Some("ticket".to_string()),
            ..JobFilterArgs::default()
        })
        .expect_err("a missing `=` is refused");
        assert!(format!("{err:#}").contains("--metadata-equals"));
    }

    #[test]
    fn parse_set_pair_reads_the_value_verbatim() {
        let (key, value) = parse_set_pair("name=nightly").expect("parses");
        assert_eq!(key, "name");
        assert_eq!(value, "nightly");

        // Nothing is interpreted: JSON-looking text is just that text.
        let (key, value) = parse_set_pair(r#"tags=["a","b"]"#).expect("parses");
        assert_eq!(key, "tags");
        assert_eq!(value, r#"["a","b"]"#);

        // The value half may itself contain `=`; only the first `=` splits.
        let (key, value) = parse_set_pair("query=a=b=c").expect("parses");
        assert_eq!(key, "query");
        assert_eq!(value, "a=b=c");

        // An empty value is legal.
        let (key, value) = parse_set_pair("empty=").expect("parses");
        assert_eq!(key, "empty");
        assert_eq!(value, "");
    }

    #[test]
    fn parse_set_pair_with_no_equals_sign_is_an_error() {
        let err = parse_set_pair("name").expect_err("a missing `=` is refused");
        assert!(format!("{err:#}").contains("name"));
    }

    fn sample_job_summary(id: CoreJobId) -> dto::JobSummary {
        dto::JobSummary {
            id,
            state: dto::JobStateKind::Queued,
            attempt: None,
            image: "busybox:1.36".to_string(),
            quota_entity: "quota-00000000-0000-0000-0000-000000000001"
                .parse()
                .unwrap(),
            quota_entity_path: "acme/default".to_string(),
            priority: CorePriorityClass(0),
            submitted_at: CoreTimestamp::from_micros(1_000_000).unwrap(),
            submitted_by: None,
            terminal_at: None,
            node: None,
            attempt_state: None,
            funding_fraction: None,
            cost_ucu: Some(1234),
            outcome: None,
            metadata: CoreMetadata::new(),
        }
    }

    /// The request the CLI actually sends is the contract under test: the
    /// filter AST built from flags, the page size, and the cursor must arrive
    /// as the query parameters `ListJobsParams` expects.
    #[tokio::test]
    async fn list_sends_the_filter_ast_limit_and_cursor() {
        type Seen = Arc<Mutex<Vec<std::collections::HashMap<String, String>>>>;
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let job = CoreJobId::new();
        let body = serde_json::to_value(dto::ListJobsResponse {
            jobs: vec![sample_job_summary(job)],
            next_cursor: Some("v1:job-00000000-0000-0000-0000-000000000009".to_string()),
        })
        .unwrap();
        let router =
            Router::new()
                .route(
                    "/api/v1/jobs",
                    get(
                        |State((seen, body)): State<(Seen, serde_json::Value)>,
                         AxumQuery(params): AxumQuery<
                            std::collections::HashMap<String, String>,
                        >| async move {
                            seen.lock().unwrap().push(params);
                            Json(body)
                        },
                    ),
                )
                .with_state((seen.clone(), body));
        let base = spawn(router).await;

        let filter = JobFilterArgs {
            phases: vec![PhaseArg::Queued],
            ..JobFilterArgs::default()
        };
        list(&client(&base), &filter, Some(25), Some("v1:job-x"), false)
            .await
            .expect("list succeeds");

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0]["limit"], "25");
        assert_eq!(seen[0]["cursor"], "v1:job-x");
        // The server parses `filter` as JSON and then as its own AST — assert
        // the CLI sent something that survives exactly that.
        let parsed: dto::JobFilter = serde_json::from_str(&seen[0]["filter"]).expect("valid AST");
        assert_eq!(
            parsed,
            dto::JobFilter::Phase(dto::PhaseFilter {
                r#in: vec![dto::JobPhase::Queued],
            })
        );
    }

    /// No filter flags means no `filter` parameter at all — an empty AST is
    /// not the same request as an absent one.
    #[tokio::test]
    async fn list_omits_the_filter_when_no_flags_are_given() {
        type Seen = Arc<Mutex<Vec<std::collections::HashMap<String, String>>>>;
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let body = serde_json::to_value(dto::ListJobsResponse {
            jobs: Vec::new(),
            next_cursor: None,
        })
        .unwrap();
        let router =
            Router::new()
                .route(
                    "/api/v1/jobs",
                    get(
                        |State((seen, body)): State<(Seen, serde_json::Value)>,
                         AxumQuery(params): AxumQuery<
                            std::collections::HashMap<String, String>,
                        >| async move {
                            seen.lock().unwrap().push(params);
                            Json(body)
                        },
                    ),
                )
                .with_state((seen.clone(), body));
        let base = spawn(router).await;

        list(&client(&base), &JobFilterArgs::default(), None, None, false)
            .await
            .expect("list succeeds");
        assert!(seen.lock().unwrap()[0].is_empty());
    }

    #[tokio::test]
    async fn list_surfaces_an_invalid_argument_body() {
        let router = Router::new().route(
            "/api/v1/jobs",
            get(|| async {
                (
                    AxumStatus::BAD_REQUEST,
                    Json(error_body("INVALID_ARGUMENT", "invalid filter: bad leaf")),
                )
            }),
        );
        let base = spawn(router).await;
        let err = list(&client(&base), &JobFilterArgs::default(), None, None, false)
            .await
            .expect_err("list fails");
        let message = format!("{err:#}");
        assert!(message.contains("INVALID_ARGUMENT"), "{message}");
        assert!(message.contains("bad leaf"), "{message}");
    }

    #[test]
    fn list_render_shows_the_rows_and_the_continuation() {
        let job: CoreJobId = "job-00000000-0000-0000-0000-000000000001".parse().unwrap();
        let page: ListJobsResponse = as_client(dto::ListJobsResponse {
            jobs: vec![sample_job_summary(job)],
            next_cursor: Some("v1:job-00000000-0000-0000-0000-000000000009".to_string()),
        });
        let rendered = render_job_list(&page);
        assert!(rendered.contains(&job.to_string()), "{rendered}");
        assert!(rendered.contains("busybox:1.36"), "{rendered}");
        assert!(rendered.contains("1234"), "{rendered}");
        assert!(rendered.contains("--cursor v1:job-000"), "{rendered}");
        // The entity column shows the path first, the id alongside (ADR 0045).
        assert!(
            rendered.contains("acme/default (quota-00000000-0000-0000-0000-000000000001)"),
            "{rendered}"
        );
    }

    #[test]
    fn list_render_shows_an_unknown_cost_as_a_dash() {
        let mut job = sample_job_summary(CoreJobId::new());
        job.cost_ucu = None;
        let page: ListJobsResponse = as_client(dto::ListJobsResponse {
            jobs: vec![job],
            next_cursor: None,
        });
        let rendered = render_job_list(&page);
        let row = rendered.lines().last().unwrap().trim_end();
        assert!(row.ends_with(" -"), "{rendered}");
    }

    /// An empty page with a cursor is "more may exist", not "done" — the
    /// render must not swallow the continuation token.
    #[test]
    fn list_render_keeps_the_cursor_on_an_empty_page() {
        let page: ListJobsResponse = as_client(dto::ListJobsResponse {
            jobs: Vec::new(),
            next_cursor: Some("v1:job-00000000-0000-0000-0000-000000000009".to_string()),
        });
        let rendered = render_job_list(&page);
        assert!(rendered.contains("(no jobs)"), "{rendered}");
        assert!(rendered.contains("more may exist"), "{rendered}");
    }

    /// A router whose `POST /api/v1/jobs` records each request and answers
    /// with the ids it carried.
    fn submit_router(captured: Arc<Mutex<Vec<dto::SubmitJobsRequest>>>) -> Router {
        Router::new()
            .route(
                "/api/v1/jobs",
                post(
                    |State(captured): State<Arc<Mutex<Vec<dto::SubmitJobsRequest>>>>,
                     Json(req): Json<dto::SubmitJobsRequest>| async move {
                        let response = dto::SubmitJobsResponse {
                            jobs: req
                                .jobs
                                .iter()
                                .map(|j| dto::JobOutcome::submitted(j.job))
                                .collect(),
                            log_index: 42,
                        };
                        captured.lock().unwrap().push(req);
                        Json(serde_json::to_value(response).unwrap())
                    },
                ),
            )
            .with_state(captured)
    }

    #[tokio::test]
    async fn submit_posts_the_dto_and_prints_the_id() {
        let captured: Arc<Mutex<Vec<dto::SubmitJobsRequest>>> = Arc::new(Mutex::new(Vec::new()));
        let base = spawn(submit_router(captured.clone())).await;

        let spec = write_spec(FULL_SPEC);
        let job = JobId::new();
        submit(&client(&base), &[spec.path().to_path_buf()], &[job])
            .await
            .expect("submit succeeds");

        // The server received the real DTO, converted from the spec.
        let received = captured.lock().unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].jobs.len(), 1);
        let sent = &received[0].jobs[0];
        assert_eq!(sent.job, dto_id(job));
        assert_eq!(sent.image, "busybox:1.36");
        assert_eq!(sent.max_runtime_seconds, Some(3600));
        assert_eq!(sent.requests.memory_bytes, 256 * 1024 * 1024);
    }

    /// Two spec files are one request, in the order given, each job with its
    /// own fresh id.
    #[tokio::test]
    async fn submit_sends_several_specs_in_one_request() {
        let captured: Arc<Mutex<Vec<dto::SubmitJobsRequest>>> = Arc::new(Mutex::new(Vec::new()));
        let base = spawn(submit_router(captured.clone())).await;

        let full = write_spec(FULL_SPEC);
        let minimal = write_spec(MINIMAL_SPEC);
        submit(
            &client(&base),
            &[full.path().to_path_buf(), minimal.path().to_path_buf()],
            &[],
        )
        .await
        .expect("submit succeeds");

        let received = captured.lock().unwrap();
        assert_eq!(received.len(), 1, "one submission, not one per file");
        let jobs = &received[0].jobs;
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[0].image, "busybox:1.36");
        assert_ne!(jobs[0].job, jobs[1].job);
    }

    /// `--job` is given once per spec or not at all; any other count is
    /// refused before any request is made.
    #[tokio::test]
    async fn submit_refuses_a_job_id_count_that_does_not_match_the_specs() {
        let captured: Arc<Mutex<Vec<dto::SubmitJobsRequest>>> = Arc::new(Mutex::new(Vec::new()));
        let base = spawn(submit_router(captured.clone())).await;

        let a = write_spec(MINIMAL_SPEC);
        let b = write_spec(MINIMAL_SPEC);
        let err = submit(
            &client(&base),
            &[a.path().to_path_buf(), b.path().to_path_buf()],
            &[JobId::new()],
        )
        .await
        .expect_err("refused");
        let message = format!("{err:#}");
        assert!(message.contains("--job"), "{message}");
        assert!(captured.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// One `--job` per spec, in order: each file is submitted under the id
    /// given for it, which is what makes re-running a multi-file submit safe.
    #[tokio::test]
    async fn submit_uses_one_given_id_per_spec_in_order() {
        let captured: Arc<Mutex<Vec<dto::SubmitJobsRequest>>> = Arc::new(Mutex::new(Vec::new()));
        let base = spawn(submit_router(captured.clone())).await;
        let a = write_spec(MINIMAL_SPEC);
        let b = write_spec(FULL_SPEC);
        let ids = [JobId::new(), JobId::new()];
        submit(
            &client(&base),
            &[a.path().to_path_buf(), b.path().to_path_buf()],
            &ids,
        )
        .await
        .expect("submit succeeds");
        let received = captured.lock().unwrap();
        let sent: Vec<_> = received[0].jobs.iter().map(|j| j.job).collect();
        assert_eq!(sent, vec![dto_id(ids[0]), dto_id(ids[1])]);
    }

    /// The re-run line names every file and its id, in order, so a retry
    /// resubmits nothing that committed.
    #[test]
    fn the_retry_line_carries_every_id_in_spec_order() {
        let paths = [PathBuf::from("a.toml"), PathBuf::from("b.toml")];
        let ids = [JobId::new(), JobId::new()];
        let line = retry_line(&paths, &ids);
        assert!(
            line.ends_with(&format!(
                "coppice job submit a.toml b.toml --job {} --job {}",
                ids[0], ids[1]
            )),
            "{line}"
        );
    }

    /// A router that answers every submission with the given outcomes
    /// (statuses by position), recording the requests.
    fn outcome_router(
        captured: Arc<Mutex<Vec<dto::SubmitJobsRequest>>>,
        refuse_second: bool,
        already: bool,
    ) -> Router {
        Router::new()
            .route(
                "/api/v1/jobs",
                post(
                    move |State(captured): State<Arc<Mutex<Vec<dto::SubmitJobsRequest>>>>,
                          Json(req): Json<dto::SubmitJobsRequest>| async move {
                        let jobs = req
                            .jobs
                            .iter()
                            .enumerate()
                            .map(|(i, j)| {
                                if refuse_second && i == 1 {
                                    dto::JobOutcome::refused(
                                        j.job,
                                        coppice_api::ItemFault::Invalid,
                                        "priority 9 has no multiplier",
                                    )
                                } else if already {
                                    dto::JobOutcome::already_submitted(j.job)
                                } else {
                                    dto::JobOutcome::submitted(j.job)
                                }
                            })
                            .collect();
                        captured.lock().unwrap().push(req);
                        Json(
                            serde_json::to_value(dto::SubmitJobsResponse {
                                jobs,
                                log_index: 42,
                            })
                            .unwrap(),
                        )
                    },
                ),
            )
            .with_state(captured)
    }

    /// A 200 with a refused job still submits the rest, and the command
    /// fails with a summary naming the refusal.
    #[tokio::test]
    async fn submit_fails_after_a_200_that_refuses_a_job() {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let base = spawn(outcome_router(captured.clone(), true, false)).await;
        let a = write_spec(MINIMAL_SPEC);
        let b = write_spec(MINIMAL_SPEC);

        let err = submit(
            &client(&base),
            &[a.path().to_path_buf(), b.path().to_path_buf()],
            &[],
        )
        .await
        .expect_err("a refused job fails the command");
        assert_eq!(format!("{err:#}"), "1 of 2 jobs were refused");
        assert_eq!(captured.lock().unwrap().len(), 1);
    }

    /// The per-job lines: stdout for submitted jobs (still starting
    /// `submitted job-…` for scripts), stderr for refused and unknown.
    #[test]
    fn submit_report_renders_one_line_per_job() {
        let ids: Vec<JobId> = (0..4).map(|_| JobId::new()).collect();
        let paths: Vec<PathBuf> = ["a.toml", "b.toml", "c.toml", "d.toml"]
            .iter()
            .map(PathBuf::from)
            .collect();
        let response: coppice_client::SubmitJobsResponse = serde_json::from_value(
            serde_json::to_value(dto::SubmitJobsResponse {
                log_index: 7,
                jobs: vec![
                    dto::JobOutcome::submitted(dto_id(ids[0])),
                    dto::JobOutcome::refused(
                        dto_id(ids[1]),
                        coppice_api::ItemFault::Invalid,
                        "missing command",
                    ),
                    dto::JobOutcome::already_submitted(dto_id(ids[2])),
                    dto::JobOutcome::unknown(dto_id(ids[3]), "leader lost"),
                ],
            })
            .unwrap(),
        )
        .unwrap();
        let report = SubmitReport::new(&paths, &[response]);
        assert_eq!(
            report.out,
            vec![
                format!("submitted {} (a.toml, log index 7)", ids[0]),
                format!("already submitted {} (c.toml)", ids[2]),
            ]
        );
        assert_eq!(
            report.err,
            vec![
                format!(
                    "refused b.toml ({}): missing command (INVALID_ARGUMENT)",
                    ids[1]
                ),
                format!("unknown d.toml ({}): leader lost (UNAVAILABLE)", ids[3]),
            ]
        );
        let err = report.into_result().unwrap_err();
        assert_eq!(
            err.to_string(),
            "1 of 4 jobs were refused; 1 outcome unknown \u{2014} re-run with the same ids to retry"
        );
    }

    /// Resending a committed set is success: every job is `already_submitted`.
    #[tokio::test]
    async fn submit_succeeds_on_an_already_submitted_repeat() {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let base = spawn(outcome_router(captured.clone(), false, true)).await;
        let spec = write_spec(MINIMAL_SPEC);
        submit(
            &client(&base),
            &[spec.path().to_path_buf()],
            &[JobId::new()],
        )
        .await
        .expect("an idempotent repeat succeeds");
    }

    #[tokio::test]
    async fn submit_surfaces_an_invalid_argument_body() {
        let router = Router::new().route(
            "/api/v1/jobs",
            post(|| async {
                (
                    AxumStatus::BAD_REQUEST,
                    Json(error_body(
                        "INVALID_ARGUMENT",
                        "priority 9 has no multiplier",
                    )),
                )
            }),
        );
        let base = spawn(router).await;
        let spec = write_spec(MINIMAL_SPEC);

        let err = submit(&client(&base), &[spec.path().to_path_buf()], &[])
            .await
            .expect_err("submit fails");
        let message = format!("{err:#}");
        assert!(message.contains("INVALID_ARGUMENT"), "{message}");
        assert!(message.contains("no multiplier"), "{message}");
    }

    #[tokio::test]
    async fn abort_posts_every_job_in_one_request() {
        let captured: Arc<Mutex<Vec<dto::AbortJobsRequest>>> = Arc::new(Mutex::new(Vec::new()));
        let router = Router::new()
            .route(
                "/api/v1/jobs/abort",
                post(
                    |State(captured): State<Arc<Mutex<Vec<dto::AbortJobsRequest>>>>,
                     Json(req): Json<dto::AbortJobsRequest>| async move {
                        let jobs = req
                            .jobs
                            .iter()
                            .map(|j| dto::AbortOutcome::accepted(j.job))
                            .collect();
                        captured.lock().unwrap().push(req);
                        Json(
                            serde_json::to_value(dto::AbortJobsResponse { log_index: 9, jobs })
                                .unwrap(),
                        )
                    },
                ),
            )
            .with_state(captured.clone());
        let base = spawn(router).await;

        let jobs = [JobId::new(), JobId::new()];
        // A repeated id on the command line is sent once.
        abort(
            &client(&base),
            &[jobs[0], jobs[1], jobs[0]],
            Some("cleanup".to_string()),
        )
        .await
        .expect("abort succeeds");

        let received = captured.lock().unwrap();
        assert_eq!(received.len(), 1, "one request for both jobs");
        assert_eq!(received[0].jobs.len(), 2);
        assert_eq!(received[0].jobs[0].job.to_string(), jobs[0].to_string());
        assert_eq!(received[0].jobs[1].reason.as_deref(), Some("cleanup"));
    }

    fn abort_response(statuses: &[(&str, Option<&str>)]) -> coppice_client::AbortJobsResponse {
        serde_json::from_value(serde_json::json!({
            "log_index": 3,
            "jobs": statuses
                .iter()
                .map(|(status, code)| {
                    let mut o = serde_json::json!({ "job": JobId::new().to_string(), "status": status });
                    if let Some(code) = code {
                        o["code"] = serde_json::json!(code);
                        o["message"] = serde_json::json!("because");
                    }
                    o
                })
                .collect::<Vec<_>>(),
        }))
        .unwrap()
    }

    #[test]
    fn an_ended_or_missing_job_is_reported_but_is_not_a_failure() {
        let report = AbortReport::new(&[abort_response(&[
            ("accepted", None),
            ("already_terminal", None),
            ("not_found", None),
        ])]);
        assert_eq!(report.out.len(), 3);
        assert!(report.out[1].starts_with("already ended "));
        assert!(report.out[2].starts_with("not found "));
        assert!(report.err.is_empty());
        report.into_result().expect("nothing failed");
    }

    #[test]
    fn a_refused_or_unknown_abort_fails_the_command() {
        let report = AbortReport::new(&[abort_response(&[
            ("accepted", None),
            ("refused", Some("PERMISSION_DENIED")),
            ("unknown", Some("UNAVAILABLE")),
        ])]);
        assert_eq!(report.refused, 1);
        assert_eq!(report.unknown, 1);
        assert!(
            report.err[0].contains("because (PERMISSION_DENIED)"),
            "{:?}",
            report.err
        );
        let message = report.into_result().unwrap_err().to_string();
        assert!(message.contains("1 of 3 aborts were refused"), "{message}");
        assert!(message.contains("re-run the same command"), "{message}");
    }

    #[tokio::test]
    async fn not_leader_surfaces_the_leader_hint() {
        let router = Router::new().route(
            "/api/v1/jobs/abort",
            post(|| async {
                (
                    AxumStatus::MISDIRECTED_REQUEST,
                    leader_hint("10.0.0.3:7070"),
                    Json(error_body("NOT_LEADER", "not the leader")),
                )
            }),
        );
        let base = spawn(router).await;

        let err = abort(&client(&base), &[JobId::new()], None)
            .await
            .expect_err("not-leader fails");
        let message = format!("{err:#}");
        assert!(message.contains("NOT_LEADER"), "{message}");
        assert!(message.contains("10.0.0.3:7070"), "{message}");
    }

    #[tokio::test]
    async fn metadata_patch_posts_set_and_unset() {
        let captured: Arc<Mutex<Vec<dto::UpdateJobMetadataRequest>>> =
            Arc::new(Mutex::new(Vec::new()));
        let router = Router::new()
            .route(
                "/api/v1/jobs/{job}/metadata",
                post(
                    |State(captured): State<Arc<Mutex<Vec<dto::UpdateJobMetadataRequest>>>>,
                     Json(req): Json<dto::UpdateJobMetadataRequest>| async move {
                        captured.lock().unwrap().push(req);
                        Json(
                            serde_json::to_value(dto::UpdateJobMetadataResponse {
                                job: CoreJobId::new(),
                                log_index: 7,
                            })
                            .unwrap(),
                        )
                    },
                ),
            )
            .with_state(captured.clone());
        let base = spawn(router).await;

        let job = JobId::new();
        metadata(
            &client(&base),
            job,
            vec!["name=nightly".to_string(), "attempt=3".to_string()],
            vec!["stale".to_string()],
            false,
        )
        .await
        .expect("metadata patch succeeds");

        let received = captured.lock().unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].set.get("name"), Some(&"nightly".to_string()));
        assert_eq!(received[0].set.get("attempt"), Some(&"3".to_string()));
        assert_eq!(received[0].unset, vec!["stale".to_string()]);
    }

    #[tokio::test]
    async fn metadata_replace_puts_the_whole_map() {
        let captured: Arc<Mutex<Vec<dto::ReplaceJobMetadataRequest>>> =
            Arc::new(Mutex::new(Vec::new()));
        let router = Router::new()
            .route(
                "/api/v1/jobs/{job}/metadata",
                put(
                    |State(captured): State<Arc<Mutex<Vec<dto::ReplaceJobMetadataRequest>>>>,
                     Json(req): Json<dto::ReplaceJobMetadataRequest>| async move {
                        captured.lock().unwrap().push(req);
                        Json(
                            serde_json::to_value(dto::ReplaceJobMetadataResponse {
                                job: CoreJobId::new(),
                                log_index: 9,
                            })
                            .unwrap(),
                        )
                    },
                ),
            )
            .with_state(captured.clone());
        let base = spawn(router).await;

        let job = JobId::new();
        metadata(
            &client(&base),
            job,
            vec!["name=nightly".to_string()],
            Vec::new(),
            true,
        )
        .await
        .expect("metadata replace succeeds");

        let received = captured.lock().unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(
            received[0].metadata.get("name"),
            Some(&"nightly".to_string())
        );
    }

    /// `--replace` has nothing to unset — combining it with `--unset` is
    /// refused before any request is sent.
    #[tokio::test]
    async fn metadata_replace_with_unset_is_refused() {
        let err = metadata(
            &client("http://127.0.0.1:1"),
            JobId::new(),
            Vec::new(),
            vec!["stale".to_string()],
            true,
        )
        .await
        .expect_err("--replace with --unset is refused");
        assert!(format!("{err:#}").contains("--replace"));
    }

    /// With neither `--set` nor `--unset`, a plain patch has nothing to do.
    #[tokio::test]
    async fn metadata_patch_with_nothing_to_do_is_refused() {
        let err = metadata(
            &client("http://127.0.0.1:1"),
            JobId::new(),
            Vec::new(),
            Vec::new(),
            false,
        )
        .await
        .expect_err("an empty patch is refused");
        assert!(format!("{err:#}").contains("nothing to do"));
    }

    /// A minimal but complete `JobDetail`, built from the real DTO types.
    fn sample_job_detail(job: CoreJobId, state: dto::JobStateKind) -> dto::JobDetail {
        let ts = CoreTimestamp::from_micros(1_000_000).unwrap();
        let requests = dto::Resources {
            cpu_millis: 500,
            memory_bytes: 256 * 1024 * 1024,
            disk_bytes: 1024 * 1024 * 1024,
        };
        dto::JobDetail {
            id: job,
            state,
            spec: dto::JobSpecView {
                image: "busybox:1.36".to_string(),
                command: vec!["sh".to_string(), "-c".to_string(), "echo hi".to_string()],
                entrypoint: None,
                env: coppice_core::env::JobEnv::new(),
                requests,
                priority: CorePriorityClass(0),
                max_runtime_seconds: Some(3600),
                quota_entity: "quota-00000000-0000-0000-0000-000000000001"
                    .parse()
                    .unwrap(),
                quota_entity_path: "acme/team-a".to_string(),
                retry: dto::RetryPolicy {
                    max_retries: 3,
                    retry_user_errors: false,
                },
                submitted_by: None,
                preemption: dto::PreemptionView {
                    preemptible: false,
                    notice_seconds: 60,
                    notice_signal: "SIGUSR1".to_string(),
                },
            },
            submitted_at: ts,
            state_since: ts,
            terminal_at: matches!(
                state,
                dto::JobStateKind::Succeeded
                    | dto::JobStateKind::Failed
                    | dto::JobStateKind::Aborted
            )
            .then_some(ts),
            retries_used: 0,
            abort_requested: None,
            entity_chain: Vec::new(),
            attempts: Vec::new(),
            queue: None,
            accrual: None,
            cost: dto::CostReport {
                rate_ucu_per_second: 10,
                rate_breakdown: dto::RateBreakdown {
                    cpu: 10,
                    memory: 0,
                    disk: 0,
                },
                priority_multiplier: 1.0,
                unbounded_multiplier: 1.0,
                preemptible_multiplier: 1.0,
                effective_rate_ucu_per_second: 10,
                charge_window_seconds: 3600,
                charge_window_is_default: false,
                estimated_ucu: 36000,
                charged_ucu: 1234,
                refund_fraction: 0.0,
                actual_ucu: None,
                true_up: None,
            },
            metadata: CoreMetadata::new(),
        }
    }

    #[tokio::test]
    async fn status_renders_the_job_detail() {
        let job = CoreJobId::new();
        let detail: JobDetail = as_client(sample_job_detail(job, dto::JobStateKind::Attempting));
        let rendered = render_status(&detail);
        assert!(
            rendered.contains(&format!("id              {job}")),
            "{rendered}"
        );
        assert!(
            rendered.contains("state           attempting"),
            "{rendered}"
        );
        assert!(rendered.contains("cost (charged)  1234 uCU"), "{rendered}");
        assert!(rendered.contains("submitted by    -"), "{rendered}");
        // The path is shown first, the id alongside (ADR 0045).
        assert!(
            rendered.contains(
                "quota entity    acme/team-a (quota-00000000-0000-0000-0000-000000000001)"
            ),
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn status_renders_the_settled_cost_once_terminal() {
        let job = CoreJobId::new();
        let live: JobDetail = as_client(sample_job_detail(job, dto::JobStateKind::Attempting));
        assert!(!render_status(&live).contains("cost (settled)"));

        let mut done = sample_job_detail(job, dto::JobStateKind::Succeeded);
        done.cost.actual_ucu = Some(1000);
        done.cost.true_up = Some(dto::TrueUpView {
            kind: dto::TrueUpKind::Refund,
            amount_ucu: 234,
        });
        let done: JobDetail = as_client(done);
        let rendered = render_status(&done);
        assert!(rendered.contains("cost (charged)  1234 uCU"), "{rendered}");
        assert!(rendered.contains("cost (settled)  1000 uCU"), "{rendered}");
    }

    #[tokio::test]
    async fn status_renders_metadata_as_none_when_empty() {
        let job = CoreJobId::new();
        let detail: JobDetail = as_client(sample_job_detail(job, dto::JobStateKind::Attempting));
        let rendered = render_status(&detail);
        assert!(rendered.contains("metadata        (none)"), "{rendered}");
    }

    #[tokio::test]
    async fn status_renders_the_metadata_block() {
        let job = CoreJobId::new();
        let mut detail = sample_job_detail(job, dto::JobStateKind::Attempting);
        detail.metadata = CoreMetadata::from([
            ("attempt".to_string(), "3".to_string()),
            ("name".to_string(), "nightly-build".to_string()),
        ]);
        let detail: JobDetail = as_client(detail);
        let rendered = render_status(&detail);
        assert!(rendered.contains("metadata:"), "{rendered}");
        assert!(rendered.contains("  attempt = 3"), "{rendered}");
        assert!(rendered.contains("  name = nightly-build"), "{rendered}");
    }

    #[tokio::test]
    async fn status_renders_env_as_none_when_empty() {
        let job: CoreJobId = "job-00000000-0000-0000-0000-000000000001".parse().unwrap();
        let detail: JobDetail = as_client(sample_job_detail(job, dto::JobStateKind::Attempting));
        let rendered = render_status(&detail);
        assert!(rendered.contains("env             (none)"), "{rendered}");
    }

    #[tokio::test]
    async fn status_renders_the_env_block() {
        let job: CoreJobId = "job-00000000-0000-0000-0000-000000000001".parse().unwrap();
        let mut detail = sample_job_detail(job, dto::JobStateKind::Attempting);
        detail.spec.env = coppice_core::env::JobEnv::from([
            ("LOG_LEVEL".to_string(), "debug".to_string()),
            ("PATH".to_string(), "/usr/bin".to_string()),
            // A value that tries to forge a status line and drive the terminal.
            (
                "SNEAKY".to_string(),
                "x\nstate  Succeeded\u{1b}[2J".to_string(),
            ),
        ]);
        let detail: JobDetail = as_client(detail);
        let rendered = render_status(&detail);
        assert!(rendered.contains("env:"), "{rendered}");
        assert!(rendered.contains("  LOG_LEVEL = \"debug\""), "{rendered}");
        assert!(rendered.contains("  PATH = \"/usr/bin\""), "{rendered}");
        assert!(
            rendered.contains(r#"  SNEAKY = "x\nstate  Succeeded\u{1b}[2J""#),
            "{rendered}"
        );
        assert!(!rendered.contains('\u{1b}'), "{rendered}");
    }

    #[tokio::test]
    async fn status_renders_the_submitting_principal_when_present() {
        let job = CoreJobId::new();
        let mut detail = sample_job_detail(job, dto::JobStateKind::Attempting);
        detail.spec.submitted_by = Some("user-42".to_string());
        let detail: JobDetail = as_client(detail);
        let rendered = render_status(&detail);
        assert!(rendered.contains("submitted by    user-42"), "{rendered}");
    }

    fn log_entry(attempt: CoreAttemptId, at_us: i64, text: &str) -> dto::LogEntry {
        dto::LogEntry {
            id: String::new(),
            attempt,
            at: CoreTimestamp::from_micros(at_us).unwrap(),
            stream: dto::LogStreamName::Stdout,
            text: text.to_string(),
            truncated: false,
        }
    }

    fn available_source(attempt: CoreAttemptId) -> dto::LogSourceRecord {
        dto::LogSourceRecord {
            attempt,
            node: Some("node-00000000-0000-0000-0000-000000000001".parse().unwrap()),
            availability: dto::LogAvailability::Available,
            truncated: false,
            earliest_available_at: None,
            reclaimed: None,
            reason: None,
        }
    }

    #[test]
    fn merged_source_truncation_is_sticky() {
        let attempt = CoreAttemptId::new();
        let mut truncated = available_source(attempt);
        truncated.truncated = true;
        let mut sources: Vec<LogSourceRecord> = Vec::new();
        merge_sources(&mut sources, vec![as_client(truncated)]);
        // A later record for the same attempt reports no truncation (e.g. a
        // narrower follow re-poll) — the evidence of loss must survive it.
        merge_sources(&mut sources, vec![as_client(available_source(attempt))]);
        assert_eq!(sources.len(), 1);
        assert!(sources[0].truncated);
    }

    #[tokio::test]
    async fn logs_paginate_across_two_pages() {
        let attempt = CoreAttemptId::new();
        let page_one = dto::GetJobLogsResponse {
            resume_cursor: None,
            live: false,
            entries: vec![log_entry(attempt, 1_000_000, "line one")],
            sources: vec![available_source(attempt)],
            next_cursor: Some("page2".to_string()),
        };
        let page_two = dto::GetJobLogsResponse {
            resume_cursor: None,
            live: false,
            entries: vec![log_entry(attempt, 2_000_000, "line two")],
            sources: vec![available_source(attempt)],
            next_cursor: None,
        };
        type SeenCursors = Arc<Mutex<Vec<Option<String>>>>;
        let seen: SeenCursors = Arc::new(Mutex::new(Vec::new()));
        let pages = Arc::new((page_one, page_two, seen.clone()));
        let router =
            Router::new()
                .route(
                    "/api/v1/jobs/{job}/logs",
                    get(
                        #[allow(clippy::type_complexity)]
                        |State(pages): State<
                            Arc<(
                                dto::GetJobLogsResponse,
                                dto::GetJobLogsResponse,
                                SeenCursors,
                            )>,
                        >,
                         AxumQuery(params): AxumQuery<
                            std::collections::HashMap<String, String>,
                        >| async move {
                            let cursor = params.get("cursor").cloned();
                            pages.2.lock().unwrap().push(cursor.clone());
                            let page = if cursor.as_deref() == Some("page2") {
                                &pages.1
                            } else {
                                &pages.0
                            };
                            Json(serde_json::to_value(page).unwrap())
                        },
                    ),
                )
                // The walk fetches the job detail first (attempt multiplicity
                // decides prefixing up front).
                .route(
                    "/api/v1/jobs/{job}",
                    get(|AxumPath(job): AxumPath<String>| async move {
                        let id: CoreJobId = job.parse().unwrap();
                        Json(
                            serde_json::to_value(sample_job_detail(
                                id,
                                dto::JobStateKind::Succeeded,
                            ))
                            .unwrap(),
                        )
                    }),
                )
                .with_state(pages);
        let base = spawn(router).await;

        run_logs(&client(&base), JobId::new(), None, None, LogOrder::Asc)
            .await
            .expect("logs walk completes");

        // The walk made exactly two requests: the first with no cursor, the
        // second resuming with the cursor page one returned.
        let seen = seen.lock().unwrap();
        assert_eq!(*seen, [None, Some("page2".to_string())]);
    }

    #[tokio::test]
    async fn follow_terminates_when_the_job_is_terminal() {
        let attempt = CoreAttemptId::new();
        let job = JobId::new();
        // One log page (drained to head immediately), and a job that already
        // reads terminal — so follow does its final drain and exits.
        let page = Arc::new(dto::GetJobLogsResponse {
            resume_cursor: None,
            live: false,
            entries: vec![log_entry(attempt, 1_000_000, "only line")],
            sources: vec![available_source(attempt)],
            next_cursor: None,
        });
        let router = Router::new()
            .route(
                "/api/v1/jobs/{job}/logs",
                get(
                    |State(page): State<Arc<dto::GetJobLogsResponse>>| async move {
                        Json(serde_json::to_value(&*page).unwrap())
                    },
                ),
            )
            .route(
                "/api/v1/jobs/{job}",
                get(move |AxumPath(job): AxumPath<String>| async move {
                    let id: CoreJobId = job.parse().unwrap();
                    Json(
                        serde_json::to_value(sample_job_detail(id, dto::JobStateKind::Succeeded))
                            .unwrap(),
                    )
                }),
            )
            .with_state(page);
        let base = spawn(router).await;

        // A tiny interval keeps the test fast; the job is already terminal, so
        // the loop should not actually sleep.
        tokio::time::timeout(
            Duration::from_secs(5),
            run_follow(&client(&base), job, None, None, Duration::from_millis(5)),
        )
        .await
        .expect("follow terminates promptly")
        .expect("follow succeeds");
    }

    // -- follow with resume cursors ------------------------------------------

    type SeenQueries = Arc<Mutex<Vec<std::collections::HashMap<String, String>>>>;

    /// A scripted logs server for `--follow`: the n-th logs request is answered
    /// with `pages[n]` (the last page repeats once exhausted), the n-th
    /// post-drain terminal check with `states[n]` (likewise; the up-front
    /// multiplicity fetch sees `states[0]` too), and every logs query string is
    /// recorded so a test can assert the exact cursor sequence the client sent.
    struct FollowScript {
        pages: Vec<dto::GetJobLogsResponse>,
        states: Vec<dto::JobStateKind>,
        logs_served: Mutex<usize>,
        details_served: Mutex<usize>,
        seen: SeenQueries,
    }

    async fn spawn_follow_script(
        pages: Vec<dto::GetJobLogsResponse>,
        states: Vec<dto::JobStateKind>,
    ) -> (String, SeenQueries) {
        let seen: SeenQueries = Arc::new(Mutex::new(Vec::new()));
        let script = Arc::new(FollowScript {
            pages,
            states,
            logs_served: Mutex::new(0),
            details_served: Mutex::new(0),
            seen: seen.clone(),
        });
        let router =
            Router::new()
                .route(
                    "/api/v1/jobs/{job}/logs",
                    get(
                        |State(script): State<Arc<FollowScript>>,
                         AxumQuery(params): AxumQuery<
                            std::collections::HashMap<String, String>,
                        >| async move {
                            script.seen.lock().unwrap().push(params);
                            let mut served = script.logs_served.lock().unwrap();
                            let page = &script.pages[(*served).min(script.pages.len() - 1)];
                            *served += 1;
                            Json(serde_json::to_value(page).unwrap())
                        },
                    ),
                )
                .route(
                    "/api/v1/jobs/{job}",
                    get(
                        |State(script): State<Arc<FollowScript>>,
                         AxumPath(job): AxumPath<String>| async move {
                            let id: CoreJobId = job.parse().unwrap();
                            let mut served = script.details_served.lock().unwrap();
                            // The first fetch is the multiplicity probe, not a
                            // terminal check; it does not advance the script.
                            let index = served.saturating_sub(1);
                            let state = script.states[index.min(script.states.len() - 1)];
                            *served += 1;
                            // The sample detail lists no attempts, so the
                            // up-front multiplicity probe always says
                            // "single"; `latch_multi` is what a retry exercises.
                            Json(serde_json::to_value(sample_job_detail(id, state)).unwrap())
                        },
                    ),
                )
                .with_state(script);
        (spawn(router).await, seen)
    }

    fn follow_page(
        entries: Vec<dto::LogEntry>,
        sources: Vec<dto::LogSourceRecord>,
        next_cursor: Option<&str>,
        resume_cursor: Option<&str>,
    ) -> dto::GetJobLogsResponse {
        dto::GetJobLogsResponse {
            resume_cursor: resume_cursor.map(str::to_string),
            live: true,
            entries,
            sources,
            next_cursor: next_cursor.map(str::to_string),
        }
    }

    async fn run_follow_script(
        base: &str,
        stream: Option<LogStreamName>,
        attempt: Option<AttemptId>,
    ) {
        tokio::time::timeout(
            Duration::from_secs(5),
            run_follow(
                &client(base),
                JobId::new(),
                stream,
                attempt,
                Duration::from_millis(5),
            ),
        )
        .await
        .expect("follow terminates promptly")
        .expect("follow succeeds");
    }

    fn cursors(seen: &SeenQueries) -> Vec<Option<String>> {
        seen.lock()
            .unwrap()
            .iter()
            .map(|q| q.get("cursor").cloned())
            .collect()
    }

    const ATTEMPT_ONE: &str = "attempt-00000000-0000-0000-0000-000000000001";
    const ATTEMPT_TWO: &str = "attempt-00000000-0000-0000-0000-000000000002";

    /// An exhausted page (`next_cursor` null) still yields a high-water mark;
    /// the next poll resumes from it rather than from the walk's start, and the
    /// final post-terminal drain reuses the latest mark.
    #[tokio::test]
    async fn follow_polls_from_the_resume_cursor_once_a_page_is_exhausted() {
        let a1: CoreAttemptId = ATTEMPT_ONE.parse().unwrap();
        let pages = vec![
            follow_page(
                vec![log_entry(a1, 1_000_000, "one")],
                vec![available_source(a1)],
                None,
                Some("v1:asc:a1:1000000:1"),
            ),
            follow_page(
                vec![log_entry(a1, 2_000_000, "two")],
                vec![available_source(a1)],
                None,
                Some("v1:asc:a1:2000000:1"),
            ),
            follow_page(
                vec![],
                vec![available_source(a1)],
                None,
                Some("v1:asc:a1:2000000:1"),
            ),
        ];
        let (base, seen) = spawn_follow_script(
            pages,
            vec![dto::JobStateKind::Attempting, dto::JobStateKind::Succeeded],
        )
        .await;

        run_follow_script(&base, None, None).await;

        // Drain (no cursor) → still attempting → poll from mark one →
        // succeeded → final drain from mark two.
        assert_eq!(
            cursors(&seen),
            [
                None,
                Some("v1:asc:a1:1000000:1".to_string()),
                Some("v1:asc:a1:2000000:1".to_string()),
            ]
        );
        assert!(
            seen.lock().unwrap().iter().all(|q| !q.contains_key("from")),
            "resumption is by cursor alone, never by `from`"
        );
    }

    /// A truncated page is continued through `next_cursor` (remaining history);
    /// only once the walk reaches the head does `resume_cursor` take over.
    #[tokio::test]
    async fn follow_keeps_next_cursor_for_remaining_history() {
        let a1: CoreAttemptId = ATTEMPT_ONE.parse().unwrap();
        let pages = vec![
            follow_page(
                vec![log_entry(a1, 1_000_000, "one")],
                vec![available_source(a1)],
                Some("v1:asc:a1:2000000:0"),
                Some("v1:asc:a1:1000000:1"),
            ),
            follow_page(
                vec![log_entry(a1, 2_000_000, "two")],
                vec![available_source(a1)],
                None,
                Some("v1:asc:a1:2000000:1"),
            ),
        ];
        let (base, seen) = spawn_follow_script(pages, vec![dto::JobStateKind::Succeeded]).await;

        run_follow_script(&base, None, None).await;

        assert_eq!(
            cursors(&seen),
            [
                None,
                Some("v1:asc:a1:2000000:0".to_string()),
                Some("v1:asc:a1:2000000:1".to_string()),
            ]
        );
    }

    /// Two identical writes at the same microsecond are distinguished by the
    /// server's skip count inside the token; the client relays the token
    /// verbatim and does no de-duplication of its own, so both lines print.
    #[tokio::test]
    async fn follow_relays_the_same_microsecond_skip_through_the_token() {
        let a1: CoreAttemptId = ATTEMPT_ONE.parse().unwrap();
        let pages = vec![
            follow_page(
                vec![log_entry(a1, 1_000_000, "same")],
                vec![available_source(a1)],
                None,
                Some("v1:asc:a1:1000000:1"),
            ),
            follow_page(
                vec![log_entry(a1, 1_000_000, "same")],
                vec![available_source(a1)],
                None,
                Some("v1:asc:a1:1000000:2"),
            ),
            follow_page(
                vec![],
                vec![available_source(a1)],
                None,
                Some("v1:asc:a1:1000000:2"),
            ),
        ];
        let (base, seen) = spawn_follow_script(
            pages,
            vec![dto::JobStateKind::Attempting, dto::JobStateKind::Succeeded],
        )
        .await;

        run_follow_script(&base, None, None).await;

        assert_eq!(
            cursors(&seen),
            [
                None,
                Some("v1:asc:a1:1000000:1".to_string()),
                Some("v1:asc:a1:1000000:2".to_string()),
            ]
        );
    }

    /// A poll that finds nothing new hands back the same mark, and the client
    /// polls from that same mark again — it neither rewinds nor advances.
    #[tokio::test]
    async fn follow_repeats_the_watermark_when_a_poll_finds_no_output() {
        let a1: CoreAttemptId = ATTEMPT_ONE.parse().unwrap();
        let mark = "v1:asc:a1:1000000:1";
        let pages = vec![
            follow_page(
                vec![log_entry(a1, 1_000_000, "one")],
                vec![available_source(a1)],
                None,
                Some(mark),
            ),
            follow_page(vec![], vec![available_source(a1)], None, Some(mark)),
        ];
        let (base, seen) = spawn_follow_script(
            pages,
            vec![
                dto::JobStateKind::Attempting,
                dto::JobStateKind::Attempting,
                dto::JobStateKind::Attempting,
                dto::JobStateKind::Succeeded,
            ],
        )
        .await;

        run_follow_script(&base, None, None).await;

        let mark = Some(mark.to_string());
        assert_eq!(
            cursors(&seen),
            [None, mark.clone(), mark.clone(), mark.clone(), mark]
        );
    }

    /// A job with no attempt yet answers with neither token; the client keeps
    /// polling from the start until a mark appears, then holds on to it.
    #[tokio::test]
    async fn follow_keeps_polling_from_the_start_until_a_mark_appears() {
        let a1: CoreAttemptId = ATTEMPT_ONE.parse().unwrap();
        let pages = vec![
            follow_page(vec![], vec![], None, None),
            follow_page(
                vec![log_entry(a1, 1_000_000, "one")],
                vec![available_source(a1)],
                None,
                Some("v1:asc:a1:1000000:1"),
            ),
        ];
        let (base, seen) = spawn_follow_script(
            pages,
            vec![dto::JobStateKind::Attempting, dto::JobStateKind::Succeeded],
        )
        .await;

        run_follow_script(&base, None, None).await;

        assert_eq!(
            cursors(&seen),
            [None, None, Some("v1:asc:a1:1000000:1".to_string())]
        );
    }

    /// A retry that lands after the first attempt's high-water mark is reached
    /// from that mark: the server walks on to the new attempt, the client
    /// latches multi-attempt prefixing, and the next mark is the new attempt's.
    #[tokio::test]
    async fn follow_continues_into_a_later_attempt_from_the_prior_mark() {
        let a1: CoreAttemptId = ATTEMPT_ONE.parse().unwrap();
        let a2: CoreAttemptId = ATTEMPT_TWO.parse().unwrap();
        let pages = vec![
            follow_page(
                vec![log_entry(a1, 1_000_000, "first attempt")],
                vec![available_source(a1)],
                None,
                Some("v1:asc:a1:1000000:1"),
            ),
            follow_page(
                vec![log_entry(a2, 3_000_000, "second attempt")],
                vec![available_source(a1), available_source(a2)],
                None,
                Some("v1:asc:a2:3000000:1"),
            ),
            follow_page(
                vec![],
                vec![available_source(a2)],
                None,
                Some("v1:asc:a2:3000000:1"),
            ),
        ];
        let (base, seen) = spawn_follow_script(
            pages,
            vec![dto::JobStateKind::Attempting, dto::JobStateKind::Succeeded],
        )
        .await;

        run_follow_script(&base, None, None).await;

        assert_eq!(
            cursors(&seen),
            [
                None,
                Some("v1:asc:a1:1000000:1".to_string()),
                Some("v1:asc:a2:3000000:1".to_string()),
            ]
        );
    }

    /// The stream and attempt filters ride on every poll alongside the
    /// cursor, so resuming never widens the walk beyond what was asked for.
    #[tokio::test]
    async fn follow_preserves_the_stream_and_attempt_filters_on_every_poll() {
        let a1: CoreAttemptId = ATTEMPT_ONE.parse().unwrap();
        let pages = vec![
            follow_page(
                vec![log_entry(a1, 1_000_000, "one")],
                vec![available_source(a1)],
                Some("v1:asc:a1:2000000:0"),
                Some("v1:asc:a1:1000000:1"),
            ),
            follow_page(
                vec![],
                vec![available_source(a1)],
                None,
                Some("v1:asc:a1:2000000:0"),
            ),
        ];
        let (base, seen) = spawn_follow_script(
            pages,
            vec![dto::JobStateKind::Attempting, dto::JobStateKind::Succeeded],
        )
        .await;

        run_follow_script(
            &base,
            Some(LogStreamName::Stderr),
            Some(ATTEMPT_ONE.parse().unwrap()),
        )
        .await;

        let seen = seen.lock().unwrap();
        assert!(seen.len() >= 3, "initial drain, poll, final drain");
        for query in seen.iter() {
            assert_eq!(query.get("order").map(String::as_str), Some("asc"));
            assert_eq!(query.get("stream").map(String::as_str), Some("stderr"));
            assert_eq!(query.get("attempt").map(String::as_str), Some(ATTEMPT_ONE));
        }
    }

    // -- Timeline -----------------------------------------------------------

    /// A three-event window built from the real DTO types: a submission, a
    /// job-state change, and an attempt-state change — enough to exercise the
    /// three main descriptions and `(index, ordinal)` order.
    fn sample_timeline_events(job: CoreJobId) -> Vec<dto::TimelineEvent> {
        let attempt: CoreAttemptId = "attempt-00000000-0000-0000-0000-000000000001"
            .parse()
            .unwrap();
        vec![
            dto::TimelineEvent {
                index: 7,
                ordinal: 0,
                at: CoreTimestamp::from_micros(1_000_000).unwrap(),
                body: dto::TimelineEventBody::JobSubmitted { job },
            },
            dto::TimelineEvent {
                index: 8,
                ordinal: 0,
                at: CoreTimestamp::from_micros(2_000_000).unwrap(),
                body: dto::TimelineEventBody::JobStateChanged {
                    job,
                    from: dto::JobStateKind::Submitted,
                    to: dto::JobStateKind::Accepted,
                },
            },
            dto::TimelineEvent {
                index: 9,
                ordinal: 0,
                at: CoreTimestamp::from_micros(3_000_000).unwrap(),
                body: dto::TimelineEventBody::AttemptStateChanged {
                    attempt,
                    job,
                    node: "node-00000000-0000-0000-0000-000000000001".parse().unwrap(),
                    state: dto::AttemptState::Running,
                },
            },
        ]
    }

    #[test]
    fn timeline_renders_events_in_order() {
        let job = CoreJobId::new();
        let events: Vec<TimelineEvent> = as_client(sample_timeline_events(job));
        let rendered = render_timeline(&events);
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines[0], "timeline:", "{rendered}");
        // Reuses the shared labels, in the order the events arrive.
        assert!(lines[1].ends_with("  submitted"), "{rendered}");
        assert!(
            lines[2].ends_with("  job submitted -> accepted"),
            "{rendered}"
        );
        assert!(
            lines[3].ends_with(
                "  attempt attempt-00000000-0000-0000-0000-000000000001 running on node \
                 node-00000000-0000-0000-0000-000000000001"
            ),
            "{rendered}"
        );
        // Complete-from-submission: no truncation note.
        assert!(
            !rendered.contains("earlier events not retained"),
            "{rendered}"
        );
    }

    #[test]
    fn timeline_without_submission_leads_with_truncation_note() {
        let job = CoreJobId::new();
        // Drop the JobSubmitted event: the window is honestly partial, so the
        // truncation note must come first, before any event line.
        let events: Vec<TimelineEvent> = as_client(sample_timeline_events(job)[1..].to_vec());
        let rendered = render_timeline(&events);
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines[0], "timeline:", "{rendered}");
        assert_eq!(
            lines[1], "  (earlier events not retained on this replica)",
            "{rendered}"
        );
        assert!(
            lines[2].ends_with("  job submitted -> accepted"),
            "{rendered}"
        );
    }

    #[test]
    fn empty_timeline_states_no_events_retained() {
        let rendered = render_timeline(&[]);
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines[0], "timeline:", "{rendered}");
        assert_eq!(
            lines[1], "  (no events retained on this replica)",
            "{rendered}"
        );
    }

    #[test]
    fn compose_status_appends_timeline_after_the_attempts_block() {
        let job = CoreJobId::new();
        let detail: JobDetail = as_client(sample_job_detail(job, dto::JobStateKind::Attempting));
        let events: Vec<TimelineEvent> = as_client(sample_timeline_events(job));
        let (out, warning) = compose_status(&detail, Ok(events));
        assert!(warning.is_none(), "{out}");
        // The whole status body is preserved, and the timeline block follows it.
        let attempts_at = out.find("attempts").expect("attempts block present");
        let timeline_at = out.find("timeline:").expect("timeline block present");
        assert!(attempts_at < timeline_at, "{out}");
        assert!(out.contains("state           attempting"), "{out}");
    }

    #[tokio::test]
    async fn timeline_paginates_across_two_pages() {
        let job = CoreJobId::new();
        let all = sample_timeline_events(job);
        let page_one = dto::GetJobTimelineResponse {
            events: all[..2].to_vec(),
            floor_index: 0,
            next_cursor: Some("v1:9:0".to_string()),
        };
        let page_two = dto::GetJobTimelineResponse {
            events: all[2..].to_vec(),
            floor_index: 0,
            next_cursor: None,
        };
        type SeenCursors = Arc<Mutex<Vec<Option<String>>>>;
        let seen: SeenCursors = Arc::new(Mutex::new(Vec::new()));
        let pages = Arc::new((page_one, page_two, seen.clone()));
        let router =
            Router::new()
                .route(
                    "/api/v1/jobs/{job}/timeline",
                    get(
                        #[allow(clippy::type_complexity)]
                        |State(pages): State<
                            Arc<(
                                dto::GetJobTimelineResponse,
                                dto::GetJobTimelineResponse,
                                SeenCursors,
                            )>,
                        >,
                         AxumQuery(params): AxumQuery<
                            std::collections::HashMap<String, String>,
                        >| async move {
                            let cursor = params.get("cursor").cloned();
                            pages.2.lock().unwrap().push(cursor.clone());
                            let page = if cursor.as_deref() == Some("v1:9:0") {
                                &pages.1
                            } else {
                                &pages.0
                            };
                            Json(serde_json::to_value(page).unwrap())
                        },
                    ),
                )
                .with_state(pages);
        let base = spawn(router).await;

        let events = fetch_timeline(&client(&base), JobId::new())
            .await
            .expect("timeline walk completes");

        // Two requests: the first with no cursor, the second resuming with the
        // cursor page one returned.
        let seen = seen.lock().unwrap();
        assert_eq!(*seen, [None, Some("v1:9:0".to_string())]);
        // Both pages' events, concatenated in order.
        assert_eq!(events.len(), 3);
        assert!(matches!(
            events[0].body,
            TimelineEventBody::JobSubmitted { .. }
        ));
        assert!(matches!(
            events[2].body,
            TimelineEventBody::AttemptStateChanged { .. }
        ));
    }

    // -- Usage metrics ------------------------------------------------------

    /// A usage sample whose counters rise with `at_us` so a test can assert
    /// both order and derived rates. `cpu_usage_total_us` equals `at_us` (so a
    /// one-second wall step over a one-second CPU step is 100%); memory and disk
    /// carry distinguishable byte values.
    fn usage_point(attempt: CoreAttemptId, at_us: i64) -> dto::UsagePoint {
        dto::UsagePoint {
            attempt,
            at: CoreTimestamp::from_micros(at_us).unwrap(),
            cpu_usage_total_us: at_us as u64,
            cpu_throttled_total_us: 0,
            memory_used_bytes: 256 * 1024 * 1024,
            memory_peak_bytes: 512 * 1024 * 1024,
            disk_writable_bytes: 1024 * 1024,
            disk_image_bytes: 1024 * 1024,
            net_rx_bytes_total: 2048,
            net_tx_bytes_total: 4096,
            blkio_read_bytes_total: 8192,
            blkio_write_bytes_total: 16384,
        }
    }

    fn usage_source(attempt: CoreAttemptId) -> dto::UsageSourceRecord {
        dto::UsageSourceRecord {
            attempt,
            node: Some("node-00000000-0000-0000-0000-000000000001".parse().unwrap()),
            availability: dto::UsageAvailability::Available,
            truncated: false,
            earliest_available_at: None,
            reclaimed: None,
            reason: None,
        }
    }

    #[test]
    fn usage_merge_truncation_is_sticky() {
        let attempt = CoreAttemptId::new();
        let mut truncated = usage_source(attempt);
        truncated.truncated = true;
        let mut sources: Vec<UsageSourceRecord> = Vec::new();
        merge_usage_sources(&mut sources, vec![as_client(truncated)]);
        merge_usage_sources(&mut sources, vec![as_client(usage_source(attempt))]);
        assert_eq!(sources.len(), 1);
        assert!(sources[0].truncated);
    }

    #[test]
    fn usage_rates_derive_from_the_chronological_predecessor_in_asc() {
        let attempt = CoreAttemptId::new();
        // Three one-second-apart samples; cpu counter steps 1s each => 100%.
        let samples: Vec<UsagePoint> = as_client(vec![
            usage_point(attempt, 1_000_000),
            usage_point(attempt, 2_000_000),
            usage_point(attempt, 3_000_000),
        ]);
        let rendered = render_usage(&samples, LogOrder::Asc);
        let lines: Vec<&str> = rendered.lines().collect();
        // Header, then oldest-first rows. First data row's cpu% is `-`.
        assert!(lines[0].starts_with("time"), "{rendered}");
        assert!(lines[1].contains("00:00:01"), "{rendered}");
        // The first sample has no predecessor: cpu% and thr% both `-`.
        let first_cols: Vec<&str> = lines[1].split_whitespace().collect();
        assert_eq!(first_cols[1], "-", "{rendered}");
        assert_eq!(first_cols[2], "-", "{rendered}");
        // Later samples: 1s CPU over 1s wall = 100.0%.
        assert!(lines[2].contains("100.0"), "{rendered}");
        assert!(lines[3].contains("100.0"), "{rendered}");
        // Byte columns are humanized, not raw integers.
        assert!(rendered.contains("256 MiB"), "{rendered}");
        assert!(rendered.contains("512 MiB"), "{rendered}");
    }

    #[test]
    fn usage_rates_match_across_both_orders() {
        let attempt = CoreAttemptId::new();
        let asc: Vec<UsagePoint> = as_client(vec![
            usage_point(attempt, 1_000_000),
            usage_point(attempt, 2_000_000),
            usage_point(attempt, 3_000_000),
        ]);
        let mut desc = asc.clone();
        desc.reverse();

        let asc_lines: Vec<String> = render_usage(&asc, LogOrder::Asc)
            .lines()
            .map(str::to_string)
            .collect();
        let desc_lines: Vec<String> = render_usage(&desc, LogOrder::Desc)
            .lines()
            .map(str::to_string)
            .collect();

        // desc is newest-first: its first data row is the chronologically last
        // sample (a defined 100.0% rate), and its last data row is the
        // chronologically first (an undefined `-` rate).
        let desc_first: Vec<&str> = desc_lines[1].split_whitespace().collect();
        assert!(desc_lines[1].contains("00:00:03"), "{desc_lines:?}");
        assert_eq!(desc_first[1], "100.0", "{desc_lines:?}");
        let desc_last: Vec<&str> = desc_lines[3].split_whitespace().collect();
        assert!(desc_lines[3].contains("00:00:01"), "{desc_lines:?}");
        assert_eq!(desc_last[1], "-", "{desc_lines:?}");

        // The chronologically-first sample is `-` in both orders (asc row 1,
        // desc row 3).
        let asc_first: Vec<&str> = asc_lines[1].split_whitespace().collect();
        assert_eq!(asc_first[1], "-", "{asc_lines:?}");
    }

    #[test]
    fn usage_negative_wall_delta_prints_dash() {
        // A non-positive wall-time delta cannot yield a rate.
        let attempt = CoreAttemptId::new();
        let a: UsagePoint = as_client(usage_point(attempt, 2_000_000));
        let b: UsagePoint = as_client(usage_point(attempt, 2_000_000)); // same instant
        assert!(rate_percent(&a, &b, |p| p.cpu_usage_total_us).is_none());
    }

    #[test]
    fn usage_multi_attempt_blocks_get_headers() {
        let a0: CoreAttemptId = "attempt-00000000-0000-0000-0000-000000000001"
            .parse()
            .unwrap();
        let a1: CoreAttemptId = "attempt-00000000-0000-0000-0000-000000000002"
            .parse()
            .unwrap();
        let samples: Vec<UsagePoint> = as_client(vec![
            usage_point(a0, 1_000_000),
            usage_point(a0, 2_000_000),
            usage_point(a1, 3_000_000),
        ]);
        let rendered = render_usage(&samples, LogOrder::Asc);
        assert!(rendered.contains(&format!("attempt: {a0}")), "{rendered}");
        assert!(rendered.contains(&format!("attempt: {a1}")), "{rendered}");
        // The second block is blank-line separated from the first.
        assert!(
            rendered.contains(&format!("\n\nattempt: {a1}")),
            "{rendered}"
        );
    }

    #[test]
    fn usage_single_attempt_has_no_attempt_header() {
        let attempt = CoreAttemptId::new();
        let samples: Vec<UsagePoint> = as_client(vec![usage_point(attempt, 1_000_000)]);
        let rendered = render_usage(&samples, LogOrder::Asc);
        assert!(!rendered.contains("attempt:"), "{rendered}");
    }

    #[test]
    fn usage_empty_series_says_so() {
        let rendered = render_usage(&[], LogOrder::Asc);
        assert_eq!(rendered, "(no samples)\n");
    }

    #[tokio::test]
    async fn usage_encodes_attempt_and_order_and_paginates() {
        let attempt: CoreAttemptId = ATTEMPT_ONE.parse().unwrap();
        let page_one = dto::GetJobUsageResponse {
            samples: vec![usage_point(attempt, 1_000_000)],
            sources: vec![usage_source(attempt)],
            next_cursor: Some("v1:desc:page2".to_string()),
        };
        let page_two = dto::GetJobUsageResponse {
            samples: vec![usage_point(attempt, 2_000_000)],
            sources: vec![usage_source(attempt)],
            next_cursor: None,
        };
        // Capture the (cursor, order, attempt) each request carried.
        type Seen = Arc<Mutex<Vec<(Option<String>, Option<String>, Option<String>)>>>;
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let pages = Arc::new((page_one, page_two, seen.clone()));
        let router =
            Router::new()
                .route(
                    "/api/v1/jobs/{job}/usage",
                    get(
                        #[allow(clippy::type_complexity)]
                        |State(pages): State<
                            Arc<(dto::GetJobUsageResponse, dto::GetJobUsageResponse, Seen)>,
                        >,
                         AxumQuery(params): AxumQuery<
                            std::collections::HashMap<String, String>,
                        >| async move {
                            let cursor = params.get("cursor").cloned();
                            pages.2.lock().unwrap().push((
                                cursor.clone(),
                                params.get("order").cloned(),
                                params.get("attempt").cloned(),
                            ));
                            let page = if cursor.as_deref() == Some("v1:desc:page2") {
                                &pages.1
                            } else {
                                &pages.0
                            };
                            Json(serde_json::to_value(page).unwrap())
                        },
                    ),
                )
                .with_state(pages);
        let base = spawn(router).await;

        run_usage(
            &client(&base),
            JobId::new(),
            Some(ATTEMPT_ONE.parse().unwrap()),
            LogOrder::Desc,
        )
        .await
        .expect("usage walk completes");

        let seen = seen.lock().unwrap();
        // Two requests: the first without a cursor, the second resuming with it;
        // both carried `order=desc` and the `attempt` scope.
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].0, None);
        assert_eq!(seen[1].0, Some("v1:desc:page2".to_string()));
        for (_, order, attempt_param) in seen.iter() {
            assert_eq!(order.as_deref(), Some("desc"));
            assert_eq!(attempt_param.as_deref(), Some(ATTEMPT_ONE));
        }
    }

    #[tokio::test]
    async fn usage_surfaces_an_api_error() {
        let router = Router::new().route(
            "/api/v1/jobs/{job}/usage",
            get(|| async {
                (
                    AxumStatus::NOT_FOUND,
                    Json(error_body("NOT_FOUND", "job not found")),
                )
            }),
        );
        let base = spawn(router).await;

        let err = run_usage(&client(&base), JobId::new(), None, LogOrder::Asc)
            .await
            .expect_err("usage fails");
        let message = format!("{err:#}");
        assert!(message.contains("NOT_FOUND"), "{message}");
        assert!(message.contains("job not found"), "{message}");
    }

    #[tokio::test]
    async fn timeline_501_degrades_to_a_warning() {
        // The shape an older coordinator gives for the route it cannot serve.
        let router = Router::new().route(
            "/api/v1/jobs/{job}/timeline",
            get(|| async {
                (
                    AxumStatus::NOT_IMPLEMENTED,
                    Json(error_body("UNIMPLEMENTED", "job timeline not supported")),
                )
            }),
        );
        let base = spawn(router).await;

        // fetch_timeline surfaces the error code from the wire body.
        let err = fetch_timeline(&client(&base), JobId::new())
            .await
            .expect_err("501 errors");
        assert!(format!("{err:#}").contains("UNIMPLEMENTED"), "{err:#}");

        // compose_status keeps the full status body and routes the failure to a
        // warning — the degradation contract that keeps `job status` working.
        let job = CoreJobId::new();
        let detail: JobDetail = as_client(sample_job_detail(job, dto::JobStateKind::Succeeded));
        let (out, warning) = compose_status(&detail, Err(anyhow::anyhow!("boom")));
        assert!(out.contains("state           succeeded"), "{out}");
        assert!(!out.contains("timeline:"), "{out}");
        let warning = warning.expect("timeline error yields a warning");
        assert!(warning.contains("timeline unavailable"), "{warning}");
        assert!(warning.contains("boom"), "{warning}");
    }
}
