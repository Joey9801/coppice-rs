//! API server (every replica).
//!
//! Implements `coppice_api::ControlPlane` by proposing through consensus —
//! the write path is `Consensus::propose`, mapping an `Applied.outcome`
//! rejection to a user-facing error
//! (`docs/architecture/coordinator-runtime.md`, "API server"). This runs on
//! every replica, including followers: a follower still accepts requests and
//! maps `ConsensusError::NotLeader` to a redirect, per the trait's contract.
//!
//! A follower does not stop there, though: since ADR 0038 it **forwards**
//! the write to the leader over the coordinator mTLS admin channel rather
//! than redirecting, so any replica's address serves the whole API. The
//! redirect survives only as the fallback for the cases forwarding cannot
//! cover — no leader known, no address for the one that is. The write logic
//! itself lives in the `*_here` functions below, which the leader re-runs
//! verbatim for a forwarded request (`crate::admin`).
//!
//! The HTTP transport is `coppice_api::http` (axum, ADR 0031): [`run`]
//! serves that router over the bound `listen.client_addr` listener, with
//! this file owning only the `ControlPlane` implementation behind it.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::watch;

use coppice_api::http::dto::{
    AbortJobsRequest, AbortJobsResponse, AbortOutcome, ConfigureQuotaEntityRequest,
    ConfigureQuotaEntityResponse, EvictNodeRequest, JobOutcome, JobSubmission, PreemptionRequest,
    SetNodeDrainRequest, SubmitJobsRequest, SubmitJobsResponse, UpdateAuthorizationRequest,
    UpdateAuthorizationResponse, UpdateJobMetadataResponse,
};
use coppice_api::{
    ApiError, ClusterUsage, Consistency, ControlPlane, CoordinatorMemberSummary,
    CoordinatorSummary, ItemFault, JobTimelineWindow, LogFetchError, LogFetchOutcome,
    LogFetchRequest, MetricsFetchError, MetricsFetchOutcome, MetricsFetchRequest, QueueWindow,
    ReadOptions, ReadView, RejectionKind, StampedEvent, UpdateJobMetadataCall, UsageSnapshot,
};
use coppice_consensus::{
    Applied, Consensus, ConsensusError, CoordinatorId, NodeHandle, Role, StateView, StateViews,
};
use coppice_core::entity_ref::QuotaEntityRef;
use coppice_core::id::{ClusterId, JobId, NodeId, QuotaEntityId};

use crate::limits::MAX_SUBMISSION_COMMAND_BYTES;
use crate::tasks::node_client::NodeClient;
use coppice_core::job::{
    Job, MAX_ABORTS_PER_COMMAND, MAX_ABORT_REASON_BYTES, MAX_JOBS_PER_COMMAND,
    MAX_JOBS_PER_SUBMISSION,
};
use coppice_core::node::Drain;
use coppice_core::preemption::{NoticeSignal, PreemptionSpec};
use coppice_core::quota::{CostUnits, PriorityClass, PriorityMultiplier};
use coppice_core::time::{Duration, Timestamp};
use coppice_state::command::{
    AbortJobs, ConfigureQuotaEntity, EvictNodes, JobAbort, JobMetadataUpdate,
    JobSubmission as JobSubmissionCommand, SetNodeDrain, SubmitJobs, UpdateAuthorization,
    UpdateJobMetadata,
};
use coppice_state::{Actor, Command};
use prost::Message as _;

use crate::tasks::event_fanout::{EventFilter, FanoutHandle};

/// A boxed future, the shape a dyn-compatible async seam has to take.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Where a follower sends a client write it cannot serve itself (ADR 0038).
///
/// The trait exists so the decision to forward is testable without a
/// network: production plugs in
/// [`crate::clientwrite::AdminForwarder`], which resolves the leader's raft
/// address from membership and calls the `Forward*` admin RPCs; unit tests
/// plug in whatever outcome they want to see mapped.
///
/// Every method takes the raft [`CoordinatorId`] the failed propose named,
/// not an address: which address that id dials is the forwarder's business,
/// and it is the one thing a plane without a [`NodeHandle`] could not
/// answer.
/// Every method also carries the [`Actor`] the originating replica's
/// authentication layer resolved (ADR 0022/0023). It has to cross the hop:
/// the credential was presented *there*, the leader cannot re-verify it, and
/// a write that arrived actorless would apply with the system's own authority
/// — the one failure mode this whole subsystem exists to prevent. The hop is
/// coordinator-to-coordinator over mTLS and no client can reach it, so taking
/// the actor as given is not a weakening: a peer able to forge one could
/// propose the command directly.
///
/// Quota-entity references cross as the client wrote them (ADR 0045): a path
/// is resolved by the leader against its own view, never by the replica that
/// forwards — resolution reads replicated state, which ADR 0038 defers to the
/// leader outright.
pub trait LeaderWrites: Send + Sync + 'static {
    fn submit_jobs<'a>(
        &'a self,
        leader: CoordinatorId,
        req: &'a SubmitJobsRequest,
        actor: &'a Actor,
    ) -> BoxFuture<'a, Result<SubmitJobsResponse, ApiError>>;

    /// The ADR 0049 abort; the single-job route sends a request of one.
    fn abort_jobs<'a>(
        &'a self,
        leader: CoordinatorId,
        req: &'a AbortJobsRequest,
        actor: &'a Actor,
    ) -> BoxFuture<'a, Result<AbortJobsResponse, ApiError>>;

    fn configure_quota_entity<'a>(
        &'a self,
        leader: CoordinatorId,
        req: &'a ConfigureQuotaEntityRequest,
        actor: &'a Actor,
    ) -> BoxFuture<'a, Result<ConfigureQuotaEntityResponse, ApiError>>;

    fn update_authorization<'a>(
        &'a self,
        leader: CoordinatorId,
        req: &'a UpdateAuthorizationRequest,
        actor: &'a Actor,
    ) -> BoxFuture<'a, Result<UpdateAuthorizationResponse, ApiError>>;

    /// The operator's drain (ADR 0044 §5), either direction — the record is
    /// assigned, so one method serves drain and undrain. The drain arrives
    /// already stamped by the follower that took the HTTP request.
    fn set_node_drain<'a>(
        &'a self,
        leader: CoordinatorId,
        node: NodeId,
        drain: Option<Drain>,
        actor: &'a Actor,
    ) -> BoxFuture<'a, Result<(), ApiError>>;

    /// The ADR 0041 removal. Plural because the command is; the HTTP route
    /// sends exactly one node.
    fn evict_nodes<'a>(
        &'a self,
        leader: CoordinatorId,
        nodes: &'a [NodeId],
        actor: &'a Actor,
    ) -> BoxFuture<'a, Result<(), ApiError>>;

    /// The ADR 0042 metadata write, either shape (`replace` or `patch`) —
    /// which one the caller sent is carried in `update`, not a second
    /// method. Unlike a drain, the response carries a log index (the HTTP
    /// handler's `{ job, log_index }` body, so a caller can `?min_index=`
    /// its way to a read-your-write), so this returns `u64` rather than
    /// `()`.
    fn update_job_metadata<'a>(
        &'a self,
        leader: CoordinatorId,
        job: JobId,
        update: &'a JobMetadataUpdate,
        actor: &'a Actor,
    ) -> BoxFuture<'a, Result<u64, ApiError>>;
}

/// Where a replica that does not lead reads the leader's node-liveness marks
/// (ADR 0040) — the one *read* that crosses the admin hop.
///
/// A separate trait from [`LeaderWrites`] rather than a fifth method on it,
/// because the two carry different promises. A forwarded write must never be
/// reported as having succeeded when this replica cannot vouch for it, so
/// every failure there is an error the client sees. This read has the opposite
/// obligation: every failure degrades to an empty map, which renders as health
/// `unknown` — exactly what the replica served before ADR 0040 — so a fetch
/// that fails must never turn a node list into a 503. Production plugs the
/// same [`crate::clientwrite::AdminForwarder`] into both.
///
/// It carries no [`Actor`]: there is no client identity in a health read to
/// hand over, and the hop authenticates as this coordinator's own machine
/// identity, the same as every other verb on that channel.
pub trait LeaderReads: Send + Sync + 'static {
    /// The leader's marks for the term it leads, as it holds them.
    ///
    /// `Err` is "no answer" in every shape — unreachable, timed out, not the
    /// leader after all, undecodable — and the control plane maps all of them
    /// onto the same empty map. The distinctions matter only to the debug log
    /// the transport writes.
    fn node_liveness(
        &self,
        leader: CoordinatorId,
    ) -> BoxFuture<'_, Result<coppice_api::LivenessMarks, ApiError>>;
}

/// How a write attempted on *this* replica ended.
///
/// [`ApiError`] cannot express the one distinction the forwarding decision
/// turns on — a `NotLeader` refusal carries a *dialable* hint or nothing,
/// never the raft id — so the local write path reports that case separately
/// and lets its two callers decide: the control plane forwards, and the
/// leader-side handler of a forwarded write reports "not me" back rather
/// than chaining a second hop (ADR 0038).
pub(crate) enum LocalWriteError {
    /// A final answer for the client: validation refused it, or apply did.
    Api(ApiError),
    /// This replica is not the leader; `leader` is the raft id when it knows
    /// one.
    NotLeader { leader: Option<CoordinatorId> },
}

impl From<ConsensusError> for LocalWriteError {
    fn from(e: ConsensusError) -> Self {
        match e {
            ConsensusError::NotLeader { leader } => LocalWriteError::NotLeader { leader },
            other => LocalWriteError::Api(ApiError::Unavailable(other.to_string())),
        }
    }
}

/// How long [`lookup_linearized`] waits for this replica's published view to
/// reach the [`Consensus::read_index`] barrier before giving up on judging a
/// write whose priority class or quota-entity path it cannot find.
///
/// [`StateViews::at_least`] has no bound of its own — it waits until the
/// apply loop publishes or goes away — and this wait sits inside a client's
/// request. A replica that leads but cannot apply is a real (if rare) state,
/// and the honest answer for it is the retriable "cannot judge this right
/// now", not a held-open connection and not a verdict.
const BARRIER_CATCHUP: std::time::Duration = std::time::Duration::from_secs(5);

/// The ADR 0038 leadership screen, run before a write path reads replicated
/// state: a replica the status watch reports as not leading stops here and
/// hands the request over, so its own lagging view never renders a verdict.
///
/// "Follower"/"Unknown" is conclusive enough to act on — this replica is not
/// going to be able to propose, so there is no point doing the work. "Leader"
/// is not conclusive at all: a watch publishes a fact that was true when it
/// was sampled, and leadership may already have moved. That is why every
/// verdict a *miss* would render goes through [`lookup_linearized`]'s barrier.
fn screen_leadership<C: Consensus>(consensus: &C) -> Result<(), LocalWriteError> {
    match consensus.status().borrow().role {
        Role::Leader { .. } => Ok(()),
        Role::Follower { leader } => Err(LocalWriteError::NotLeader { leader }),
        // Mid-election, with no leader to name. Forwarding has no target, so
        // this is the redirect either way; what it must not be is a verdict
        // minted from a view nobody is currently authoritative for.
        Role::Unknown => Err(LocalWriteError::NotLeader { leader: None }),
    }
}

/// Run `lookup` against replicated state the way ADR 0038 requires of a
/// lookup whose *miss* is a terminal verdict: on the latest published view
/// first, and only on a miss again on a view known to have caught up to a
/// [`Consensus::read_index`] barrier.
///
/// `Ok(Ok(found))` is a hit — on the latest view, at no extra cost, which is
/// sound for the lookups this serves because a hit can never be stale: a
/// priority class is added, not silently redefined, and a quota-entity path
/// names the same entity for good (ADR 0045: name and parent are fixed at
/// creation, and there is no delete). `Ok(Err(view))` is a miss at a
/// linearized point on the confirmed leader, handed back so the caller can
/// say *what* was missing.
///
/// The barrier is leader-only, so a replica whose cached leadership has gone
/// stale learns it there and forwards (`NotLeader`) instead of refusing; any
/// other barrier failure is the retriable `UNAVAILABLE`, never a verdict. The
/// catch-up wait is bounded by [`BARRIER_CATCHUP`], because `at_least` waits
/// as long as it takes and a wedged apply loop must not pin a client's
/// connection open — a replica that leads but cannot apply answers
/// `UNAVAILABLE`.
async fn lookup_linearized<C: Consensus, T>(
    consensus: &C,
    views: &StateViews,
    lookup: impl Fn(&StateView) -> Option<T>,
) -> Result<Result<T, StateView>, LocalWriteError> {
    if let Some(found) = lookup(&views.latest()) {
        return Ok(Ok(found));
    }
    let barrier = consensus.read_index().await?;
    // Leadership is confirmed, but the barrier is a *future* index on a
    // replica that has yet to apply it. Reading before the view catches up
    // would re-run the same stale lookup that motivated the barrier.
    let view = tokio::time::timeout(BARRIER_CATCHUP, views.at_least(barrier))
        .await
        .map_err(|_elapsed| {
            LocalWriteError::Api(ApiError::Unavailable(format!(
                "this replica did not catch up to the read barrier at index {barrier} \
                 within {}s, so it cannot judge the request; retry it",
                BARRIER_CATCHUP.as_secs()
            )))
        })??;
    Ok(match lookup(&view) {
        Some(found) => Ok(found),
        None => Err(view),
    })
}

/// The id a quota-entity reference names in one published view (ADR 0045).
///
/// An id is itself, unchecked — whether it exists is apply's call, at the
/// command's log position — and a path is walked down the tree. Only a path
/// can miss.
fn resolve_ref(view: &StateView, reference: &QuotaEntityRef) -> Option<QuotaEntityId> {
    view.state().resolve_quota_entity_ref(reference)
}

/// The replicated priority-multiplier for `priority` in one published view.
///
/// Factored out because the ADR 0038 write path looks it up twice — once
/// optimistically on the latest view, once on a view known to have caught up
/// to a read barrier — and the two must be the same lookup.
fn multiplier_for(view: &StateView, priority: PriorityClass) -> Option<PriorityMultiplier> {
    view.state()
        .policy
        .priority_multipliers
        .get(&priority)
        .copied()
}

/// The bounds check on a declared preemption notice (ADR 0044 §1) against
/// one published view's policy: `true` when the notice fits, or when the job
/// declared none (apply gives it the floor, which fits by construction).
///
/// Looked up through [`lookup_linearized`] with the entity and multiplier,
/// for the same reason they are: refusing is terminal, so a refusal must not
/// come from a view that has not yet seen a policy update the leader has
/// committed.
fn notice_fits(view: &StateView, notice: Option<Duration>) -> bool {
    let policy = &view.state().policy;
    notice.is_none_or(|n| {
        coppice_core::preemption::validate_notice(
            n,
            policy.preemption_notice_floor,
            policy.preemption_notice_cap,
        )
        .is_ok()
    })
}

/// Shape-check a submission's `[preemption]` table (ADR 0044 §1): the
/// signal against the allowlist, the notice a non-negative, representable
/// number of seconds. The policy bounds are checked later, against the
/// leader's view ([`notice_fits`]).
fn preemption_shape(req: Option<&PreemptionRequest>) -> Result<PreemptionSpec, String> {
    let Some(req) = req else {
        return Ok(PreemptionSpec::default());
    };
    let notice = match req.notice_seconds {
        None => None,
        Some(seconds) if seconds < 0 => {
            return Err("preemption.notice_seconds must not be negative".into());
        }
        Some(seconds) => Some(
            Duration::checked_from_secs(seconds)
                .ok_or_else(|| format!("preemption.notice_seconds {seconds} is out of range"))?,
        ),
    };
    let notice_signal = match &req.notice_signal {
        None => NoticeSignal::default(),
        Some(name) => name.parse::<NoticeSignal>().map_err(|e| e.to_string())?,
    };
    Ok(PreemptionSpec {
        preemptible: req.preemptible,
        notice,
        notice_signal,
    })
}

/// One job of a submission after its shape checks: everything the command
/// needs except what the leader's view resolves.
struct ShapedJob<'a> {
    req: &'a JobSubmission,
    entrypoint: Option<Vec<String>>,
    max_runtime: Option<Duration>,
    preemption: PreemptionSpec,
}

/// The rules serde cannot express, checked on one job of a submission — the
/// same ones the conversion boundary enforces on `core.v1.Job`, plus the
/// ADR 0042 metadata and environment limits and the `[preemption]` table's
/// shape. Reads only the request, so its verdict is the same on every
/// replica, and a follower is entitled to reach it.
fn shape_job(req: &JobSubmission) -> Result<ShapedJob<'_>, String> {
    // ADR 0026 as amended: the id must be a UUIDv7. A pure shape check — a
    // retry of a committed submission carries the same (v7) id, so it is
    // never refused here. Its *timestamp* is judged later, and only for an
    // id the state does not already hold.
    req.job.check_version().map_err(|e| e.to_string())?;
    if req.command.is_empty() {
        return Err("missing command".into());
    }
    let entrypoint = match &req.entrypoint {
        None => None,
        Some(argv) if argv.is_empty() => {
            return Err("entrypoint override must have at least one token".into());
        }
        Some(argv) => Some(argv.clone()),
    };
    let max_runtime = match req.max_runtime_seconds {
        None => None,
        Some(seconds) if seconds <= 0 => {
            return Err("max_runtime_seconds must be positive".into());
        }
        Some(seconds) => match Duration::checked_from_secs(seconds) {
            Some(duration) => Some(duration),
            // Saturating here would accept the request and then run the
            // job to a wildly shorter limit than the one asked for.
            None => {
                return Err(format!(
                    "max_runtime_seconds {seconds} is out of range (at most {})",
                    Duration::MAX.as_secs()
                ));
            }
        },
    };
    // ADR 0042's admission-side check: turns an oversized or malformed
    // metadata object into `Invalid` here rather than letting it reach
    // consensus and come back as the apply-side rejection. Apply re-checks
    // the same limits regardless, so replicated state can never hold an
    // oversized map whatever the proposer did — this is purely for the
    // client's sake. The same goes for the environment overlay.
    coppice_core::metadata::validate(&req.metadata).map_err(|e| e.to_string())?;
    coppice_core::env::validate(&req.env).map_err(|e| e.to_string())?;
    // ADR 0044 §1: the shape of the `[preemption]` table here; its notice
    // against the policy bounds below, on the leader's view.
    let preemption = preemption_shape(req.preemption.as_ref())?;
    Ok(ShapedJob {
        req,
        entrypoint,
        max_runtime,
        preemption,
    })
}

/// Why admission refused one job of a submission (ADR 0048): the class that
/// picks the code its outcome carries, and the reason.
type Refusal = (ItemFault, String);

/// The whole-request shape checks on a submission (ADR 0048): the only
/// admission refusals that are not about any one job.
fn check_submission_size(req: &SubmitJobsRequest) -> Result<(), ApiError> {
    if req.jobs.is_empty() {
        return Err(ApiError::Invalid(
            "a submission must carry at least one job".into(),
        ));
    }
    if req.jobs.len() > MAX_JOBS_PER_SUBMISSION {
        return Err(ApiError::Invalid(format!(
            "a submission carries {} jobs, more than the {MAX_JOBS_PER_SUBMISSION} allowed; \
             split the jobs into several submissions",
            req.jobs.len()
        )));
    }
    Ok(())
}

/// [`shape_job`] on every job of a submission, plus no id twice: a job
/// whose id already appeared earlier in the list is refused, the first
/// occurrence judged as usual. One verdict per job, in request order.
fn shape_jobs(req: &SubmitJobsRequest) -> Vec<Result<ShapedJob<'_>, Refusal>> {
    let mut seen = std::collections::HashSet::with_capacity(req.jobs.len());
    req.jobs
        .iter()
        .map(|job| {
            if seen.insert(job.job) {
                shape_job(job).map_err(|message| (ItemFault::Invalid, message))
            } else {
                Err((
                    ItemFault::Invalid,
                    format!("job {} appears more than once in this submission", job.job),
                ))
            }
        })
        .collect()
}

/// Whether `actor` may charge `entity` on one published view (ADR 0023) —
/// the same decision apply re-checks at the command's log position.
fn may_submit(view: &StateView, actor: &Actor, entity: &QuotaEntityId) -> Result<(), String> {
    let state = view.state();
    coppice_state::authz::evaluate(
        &state.bindings,
        &state.quota_entities,
        actor,
        coppice_state::Verb::Submit { entity },
    )
    .map_err(|denial| {
        coppice_state::RejectionReason::PermissionDenied(denial.to_string()).to_string()
    })
}

/// What one job of a submission resolves to on one published view: the id
/// its entity reference names and its priority's multiplier — or, when the
/// view cannot vouch for it, nothing.
///
/// The actor must hold submit authority over the entity. A fresh job (an id
/// the view does not hold) must also have a notice that fits the policy
/// bounds and an id inside its admission window around `submitted_at`. A job
/// the view already holds is a retry of a committed submission (ADR 0026):
/// it was admitted under the rules of its day, and must reach apply — which
/// judges identity and re-checks authority — even if the policy has since
/// moved or its id has aged.
fn resolve_job(
    view: &StateView,
    job: &ShapedJob<'_>,
    actor: &Actor,
    submitted_at: Timestamp,
) -> Option<(QuotaEntityId, PriorityMultiplier)> {
    let entity = resolve_ref(view, &job.req.quota_entity)?;
    may_submit(view, actor, &entity).ok()?;
    let multiplier = multiplier_for(view, job.req.priority)?;
    let id = job.req.job;
    (view.state().jobs.contains_key(&id)
        || (notice_fits(view, job.preemption.notice) && id.check_fresh(submitted_at).is_ok()))
    .then_some((entity, multiplier))
}

/// Why [`resolve_job`] found nothing for `job` on a view caught up to a read
/// barrier — a terminal verdict for that job, since the leader's own state
/// stands behind it. The entity first, as the 409 an unknown id earns at
/// apply; then submit authority, as the 403 apply's re-check gives; then the
/// class, as the 400 it always was; then a fresh job id outside its admission
/// window (ADR 0026 as amended); then the notice.
fn unresolved_job(
    view: &StateView,
    job: &ShapedJob<'_>,
    actor: &Actor,
    submitted_at: Timestamp,
) -> Refusal {
    let req = job.req;
    let Some(entity) = resolve_ref(view, &req.quota_entity) else {
        return (
            ItemFault::Rejected(RejectionKind::UnknownQuotaEntity),
            ApiError::unknown_quota_entity(&req.quota_entity).to_string(),
        );
    };
    if let Err(denial) = may_submit(view, actor, &entity) {
        return (ItemFault::Rejected(RejectionKind::PermissionDenied), denial);
    }
    if multiplier_for(view, req.priority).is_none() {
        return (
            ItemFault::Invalid,
            format!("no multiplier configured for priority {}", req.priority),
        );
    }
    if let Err(e) = req.job.check_fresh(submitted_at) {
        return (ItemFault::Invalid, e.to_string());
    }
    let policy = &view.state().policy;
    let notice = job.preemption.notice.unwrap_or_default();
    let message = coppice_core::preemption::validate_notice(
        notice,
        policy.preemption_notice_floor,
        policy.preemption_notice_cap,
    )
    .err()
    .map_or_else(
        || "preemption notice is out of bounds".into(),
        |e| e.to_string(),
    );
    (ItemFault::Invalid, message)
}

/// The command form of one admitted job.
fn job_command(
    job: ShapedJob<'_>,
    quota_entity: QuotaEntityId,
    multiplier: PriorityMultiplier,
) -> JobSubmissionCommand {
    let req = job.req;
    JobSubmissionCommand {
        job: Job {
            id: req.job,
            image: req.image.clone(),
            command: req.command.clone(),
            entrypoint: job.entrypoint,
            // Re-checked at apply against the same limits, so a proposer
            // that skipped this admission check still cannot land an
            // oversized or malformed map in replicated state.
            env: req.env.clone(),
            requests: req.requests.into(),
            priority: req.priority,
            max_runtime: job.max_runtime,
            quota_entity,
            retry: req.retry.map(Into::into).unwrap_or_default(),
            abort_requested: None,
            // Never taken from the request: apply stamps it from the
            // command's actor (ADR 0023), so a client cannot submit a job as
            // somebody else and inherit their ownership grant.
            submitted_by: None,
            // Re-checked at apply against the same limits (ADR 0042).
            metadata: req.metadata.clone(),
            // A notice left unset stays unset: apply resolves it to the
            // policy floor at the command's own log position, and re-checks
            // a declared one against the bounds there.
            preemption: job.preemption,
        },
        multiplier,
    }
}

/// The encoded size one job adds to a `SubmitJobs` command: its message plus
/// the field's key and length prefix.
fn encoded_job_bytes(job: &JobSubmissionCommand) -> usize {
    let pb = coppice_proto::pb::command::v1::JobSubmission {
        job: Some((&job.job).into()),
        multiplier_q32_32: job.multiplier.0,
    };
    let len = pb.encoded_len();
    len + prost::length_delimiter_len(len) + 1
}

/// Slack on top of a command's measured envelope, for the version field and
/// any varint that grows with the payload.
const SUBMISSION_ENVELOPE_SLACK: usize = 64;

/// Room left in [`MAX_SUBMISSION_COMMAND_BYTES`] for one command's jobs,
/// after its envelope — the command version, the stamp, and the actor. The
/// actor is measured, not assumed: its groups come from an OIDC claim with no
/// fixed bound, and every command of the submission carries it.
fn job_byte_budget(actor: &Actor, submitted_at: Timestamp, cluster_version: u32) -> usize {
    let envelope = Command::SubmitJobs(SubmitJobs {
        jobs: Vec::new(),
        submitted_at,
        actor: Some(actor.clone()),
    });
    let envelope = coppice_proto::convert::command_to_pb(&envelope, cluster_version).encoded_len();
    MAX_SUBMISSION_COMMAND_BYTES.saturating_sub(envelope + SUBMISSION_ENVELOPE_SLACK)
}

/// Split the admitted jobs, in order, into commands of at most
/// [`MAX_JOBS_PER_COMMAND`] jobs and `budget` encoded bytes of jobs (from
/// [`job_byte_budget`], so each command is within
/// [`MAX_SUBMISSION_COMMAND_BYTES`]; ADR 0048). Each item carries its request
/// index along.
fn chunk_jobs(
    jobs: Vec<(usize, JobSubmissionCommand, usize)>,
    budget: usize,
) -> Vec<Vec<(usize, JobSubmissionCommand)>> {
    let mut chunks: Vec<Vec<(usize, JobSubmissionCommand)>> = Vec::new();
    let mut bytes = 0;
    for (index, job, size) in jobs {
        let fits = chunks
            .last()
            .is_some_and(|chunk| chunk.len() < MAX_JOBS_PER_COMMAND && bytes + size <= budget);
        if !fits {
            chunks.push(Vec::new());
            bytes = 0;
        }
        bytes += size;
        chunks.last_mut().expect("just pushed").push((index, job));
    }
    chunks
}

/// Validate and propose one submission of jobs on this replica (ADR 0031's
/// write class, ADR 0048), with no forwarding of any kind.
///
/// The whole write path for a submission lives here, so the leader running a
/// *forwarded* request runs exactly what it would have run for a direct one:
/// the shape checks, the entity, authority and multiplier lookups against
/// **this** replica's view, this replica's `submitted_at` stamp, and the
/// proposals. That is why forwarding carries the request and never a
/// pre-built [`Command`] (ADR 0038).
///
/// The half of that which reads replicated state runs only on the leader: a
/// replica that is not the leader stops at the whole-request checks and
/// reports [`LocalWriteError::NotLeader`], so its own lagging view can never
/// refuse a job the leader would have accepted. The status watch screens for
/// that cheaply, but it is a cached fact and cannot be trusted when it says
/// "leader"; a job is therefore only refused on a view behind a
/// [`Consensus::read_index`] barrier, which is leader-only and so turns a
/// stale "leader" into the forward it should have been.
///
/// **Each job is judged on its own.** A malformed job, one charging an
/// entity the actor may not submit to, or one naming an entity that does not
/// exist is that job's refused outcome; the rest go ahead. The accepted jobs
/// are proposed as a sequence of small `SubmitJobs` commands — at most
/// [`MAX_JOBS_PER_COMMAND`] jobs and [`MAX_SUBMISSION_COMMAND_BYTES`] each —
/// so no submission ever makes a Raft entry large enough to outlast an
/// AppendEntries timeout. If a later command fails, the jobs already
/// committed are reported as such and the rest as `unknown`; resending the
/// whole submission is safe, since every job's id is its idempotency key.
pub(crate) async fn submit_jobs_here<C: Consensus>(
    consensus: &C,
    views: &StateViews,
    req: &SubmitJobsRequest,
    actor: &Actor,
) -> Result<SubmitJobsResponse, LocalWriteError> {
    check_submission_size(req).map_err(LocalWriteError::Api)?;
    let shaped = shape_jobs(req);

    // Everything above this line reads only the request, so its verdict is
    // the same on every replica. Everything below reads *this replica's*
    // applied state, and a follower's copy of that is by definition behind
    // the leader's — so a follower must not render a verdict from it
    // (ADR 0038). A policy update adding a priority class, a new quota entity
    // path, or a new binding granting submit authority are all committed on
    // the leader before they apply here; a follower judging against its own
    // view would refuse jobs the leader would accept. So leadership is
    // consulted first, and a replica that is not the leader hands the whole
    // request over.
    screen_leadership(consensus)?;

    // The entity reference, submit authority and the priority multiplier,
    // off the latest view (ADR 0019: apply never sees the raw class in
    // arithmetic; ADR 0045: the command carries the id a path names). A hit
    // is final and costs no round trip — the proposals below are themselves
    // the leadership check. A *miss* is the one verdict that cannot be taken
    // from a possibly-stale view, because refusing a job is terminal, so it
    // is only rendered behind a read barrier — one barrier for the whole
    // submission, however many jobs missed.
    //
    // The preemption notice's bounds and the job id's admission window
    // (ADR 0026 as amended) ride the same lookup and bind only a fresh job;
    // the window is judged against the very `submitted_at` the commands will
    // carry, and apply re-checks it there.
    let submitted_at = Timestamp::now();
    let candidates: Vec<&ShapedJob<'_>> = shaped.iter().filter_map(|j| j.as_ref().ok()).collect();
    let judged_at = views.latest().applied_index();
    let found = lookup_linearized(consensus, views, |view| {
        candidates
            .iter()
            .map(|job| resolve_job(view, job, actor, submitted_at))
            .collect::<Option<Vec<_>>>()
            .map(|resolved| (resolved, view.applied_index()))
    })
    .await?;
    let (resolutions, judged_at): (Vec<Result<_, Refusal>>, u64) = match found {
        Ok((resolved, at)) => (resolved.into_iter().map(Ok).collect(), at.max(judged_at)),
        // Authoritative now: at the linearized barrier this replica led. Each
        // job that still does not resolve is refused, the rest go ahead.
        Err(view) => (
            candidates
                .iter()
                .map(|job| {
                    resolve_job(&view, job, actor, submitted_at)
                        .ok_or_else(|| unresolved_job(&view, job, actor, submitted_at))
                })
                .collect(),
            view.applied_index(),
        ),
    };

    // One outcome slot per job; refusals fill theirs now, the commands below
    // fill the rest.
    let mut outcomes: Vec<Option<JobOutcome>> = vec![None; req.jobs.len()];
    let budget = job_byte_budget(actor, submitted_at, views.latest().state().cluster_version);
    let mut resolutions = resolutions.into_iter();
    let mut admitted = Vec::new();
    for (index, verdict) in shaped.into_iter().enumerate() {
        let job_id = req.jobs[index].job;
        let refusal = match verdict {
            Err(refusal) => Some(refusal),
            Ok(job) => match resolutions.next().expect("one resolution per shaped job") {
                Err(refusal) => Some(refusal),
                Ok((entity, multiplier)) => {
                    let command = job_command(job, entity, multiplier);
                    let size = encoded_job_bytes(&command);
                    if size > budget {
                        Some((
                            ItemFault::Invalid,
                            format!(
                                "the job encodes to {size} bytes, more than one log entry has \
                                 room for ({budget} bytes of a {MAX_SUBMISSION_COMMAND_BYTES}-byte \
                                 entry)"
                            ),
                        ))
                    } else {
                        admitted.push((index, command, size));
                        None
                    }
                }
            },
        };
        if let Some((fault, message)) = refusal {
            outcomes[index] = Some(JobOutcome::refused(job_id, fault, message));
        }
    }

    let mut log_index = judged_at;
    let mut committed_any = false;
    let mut chunks = chunk_jobs(admitted, budget).into_iter();
    while let Some(chunk) = chunks.next() {
        let (indexes, jobs): (Vec<usize>, Vec<JobSubmissionCommand>) = chunk.into_iter().unzip();
        let command = Command::SubmitJobs(SubmitJobs {
            jobs,
            submitted_at,
            actor: Some(actor.clone()),
        });
        match consensus.propose(command).await {
            // `log_index` lets the caller pair this write with a strong read
            // (ADR 0007 read-your-writes). Commands commit in order, so the
            // last one's index covers every job before it; for a job that was
            // an idempotent repeat it is ≥ the original commit, so still a
            // valid cursor for that job.
            Ok(Applied {
                outcome: Ok(applied),
                log_index: at,
            }) => {
                committed_any = true;
                log_index = log_index.max(at);
                for (index, outcome) in indexes.into_iter().zip(applied.jobs) {
                    let job = req.jobs[index].job;
                    outcomes[index] = Some(match outcome {
                        coppice_state::JobOutcome::Submitted => JobOutcome::submitted(job),
                        coppice_state::JobOutcome::AlreadySubmitted => {
                            JobOutcome::already_submitted(job)
                        }
                        coppice_state::JobOutcome::Refused(reason) => JobOutcome::refused(
                            job,
                            ItemFault::Rejected(RejectionKind::of(&reason)),
                            reason.to_string(),
                        ),
                        // Never an apply's answer to a submission; reported
                        // as what this replica cannot vouch for.
                        coppice_state::JobOutcome::AbortAccepted => JobOutcome::unknown(
                            job,
                            "apply answered a submission with an abort's outcome",
                        ),
                    });
                }
            }
            // A whole command refused: only its shape can do that, which this
            // path never gets wrong — but if it did, every job in it is
            // refused with the reason, and nothing about it committed.
            Ok(Applied {
                outcome: Err(rejection),
                log_index: at,
            }) => {
                log_index = log_index.max(at);
                for index in indexes {
                    outcomes[index] = Some(JobOutcome::refused(
                        req.jobs[index].job,
                        ItemFault::Rejected(RejectionKind::of(&rejection)),
                        rejection.to_string(),
                    ));
                }
            }
            // Nothing committed yet: the whole request failed, and the
            // caller retries or forwards it exactly as for any other write.
            Err(e) if !committed_any => return Err(e.into()),
            // Partway: what committed stands and is reported; this command's
            // outcome, and every later one's, is unknown. Resending the whole
            // submission resolves them (ADR 0026).
            Err(e) => {
                let message = format!(
                    "the submission stopped before this job's outcome was known ({e}); \
                     resend it"
                );
                for index in indexes
                    .into_iter()
                    .chain(chunks.by_ref().flatten().map(|(index, _)| index))
                {
                    outcomes[index] = Some(JobOutcome::unknown(req.jobs[index].job, &message));
                }
                break;
            }
        }
    }

    Ok(SubmitJobsResponse {
        log_index,
        jobs: outcomes
            .into_iter()
            .map(|outcome| outcome.expect("every job has an outcome"))
            .collect(),
    })
}

/// The reason bound on each job of an abort, read from the request alone.
/// One verdict per job, in request order; `None` is a job that passes.
/// (Whole-request rules — count and repeated ids — are
/// [`AbortJobsRequest::validate`].)
fn shape_aborts(req: &AbortJobsRequest) -> Vec<Option<AbortOutcome>> {
    req.jobs
        .iter()
        .map(|item| match &item.reason {
            Some(reason) if reason.len() > MAX_ABORT_REASON_BYTES => Some(AbortOutcome::refused(
                item.job,
                ItemFault::Invalid,
                format!(
                    "the reason is {} bytes, more than the {MAX_ABORT_REASON_BYTES} allowed",
                    reason.len()
                ),
            )),
            _ => None,
        })
        .collect()
}

/// Screen one job of an abort against one published view: `Ok` when the
/// view says the abort would apply — the job exists, has not ended, and the
/// actor may abort it (ADR 0023, ownership read from the job) — or the
/// outcome a miss stands for. Mirrors apply's own order, so a miss names
/// what apply would have refused.
fn screen_abort(view: &StateView, actor: &Actor, job: JobId) -> Result<(), AbortOutcome> {
    let state = view.state();
    let Some(record) = state.jobs.get(&job) else {
        return Err(AbortOutcome::not_found(job));
    };
    if record.state.is_terminal() {
        return Err(AbortOutcome::already_terminal(job));
    }
    coppice_state::authz::evaluate(
        &state.bindings,
        &state.quota_entities,
        actor,
        coppice_state::Verb::Abort {
            entity: &record.spec.quota_entity,
            submitted_by: record.spec.submitted_by.as_deref(),
        },
    )
    .map_err(|denial| {
        AbortOutcome::from_rejection(
            job,
            &coppice_state::RejectionReason::PermissionDenied(denial.to_string()),
        )
    })
}

/// Validate and propose one abort of jobs on this replica (ADR 0049), with
/// no forwarding of any kind: the abort twin of [`submit_jobs_here`], which
/// a forwarded abort runs on the leader exactly as a direct one does.
///
/// **Each job is judged on its own.** The leader screens every job against
/// its latest view; a job that passes is proposed. A miss — not found,
/// ended, or not the actor's to abort — is never refused on a view that may
/// be stale: every miss is judged again behind one read barrier for the
/// whole request, and only a job that still misses there is answered
/// without being proposed. Apply re-judges every proposed job at its log
/// position, and its verdict is the one reported.
///
/// The proposed jobs go out in request order as `AbortJobs` commands of at
/// most [`MAX_ABORTS_PER_COMMAND`] jobs. A failure before anything commits
/// fails the request; a failure partway reports what committed and marks the
/// rest `unknown` — resending is safe, since a repeated abort changes
/// nothing.
pub(crate) async fn abort_jobs_here<C: Consensus>(
    consensus: &C,
    views: &StateViews,
    req: &AbortJobsRequest,
    actor: &Actor,
) -> Result<AbortJobsResponse, LocalWriteError> {
    // The edge checked these already; a forwarded request is held to them
    // here, where the leader runs it.
    req.validate()
        .map_err(|e| LocalWriteError::Api(ApiError::Invalid(e)))?;
    let mut outcomes = shape_aborts(req);

    // Every job refused from the request alone: the answer is the same on
    // any replica, so it needs no leader — a request that can never succeed
    // gets its 400s mid-election rather than a 421 or a forward.
    if outcomes.iter().all(Option::is_some) {
        return Ok(AbortJobsResponse {
            log_index: views.latest().applied_index(),
            jobs: outcomes.into_iter().flatten().collect(),
        });
    }

    // Everything below reads this replica's view, so only the leader may
    // render a verdict from it (ADR 0038).
    screen_leadership(consensus)?;

    let candidates: Vec<usize> = (0..req.jobs.len())
        .filter(|&index| outcomes[index].is_none())
        .collect();
    let judged_at = views.latest().applied_index();
    let screened = lookup_linearized(consensus, views, |view| {
        candidates
            .iter()
            .all(|&index| screen_abort(view, actor, req.jobs[index].job).is_ok())
            .then(|| view.applied_index())
    })
    .await?;
    let judged_at = match screened {
        Ok(at) => at.max(judged_at),
        // Authoritative now: at the linearized barrier this replica led.
        Err(view) => {
            for &index in &candidates {
                if let Err(outcome) = screen_abort(&view, actor, req.jobs[index].job) {
                    outcomes[index] = Some(outcome);
                }
            }
            view.applied_index()
        }
    };

    let requested_at = Timestamp::now();
    let admitted: Vec<usize> = candidates
        .into_iter()
        .filter(|&index| outcomes[index].is_none())
        .collect();
    let mut log_index = judged_at;
    let mut committed_any = false;
    let mut chunks = admitted.chunks(MAX_ABORTS_PER_COMMAND);
    while let Some(chunk) = chunks.next() {
        let command = Command::AbortJobs(AbortJobs {
            jobs: chunk
                .iter()
                .map(|&index| JobAbort {
                    job: req.jobs[index].job,
                    reason: req.jobs[index].reason.clone(),
                })
                .collect(),
            requested_at,
            actor: Some(actor.clone()),
        });
        match consensus.propose(command).await {
            // Commands commit in order, so the last one's index covers every
            // abort before it.
            Ok(Applied {
                outcome: Ok(applied),
                log_index: at,
            }) => {
                committed_any = true;
                log_index = log_index.max(at);
                // Apply answers one outcome per job; a job it somehow left
                // out stays unset and is reported `unknown` below, never a
                // panic and never a guess.
                for (&index, outcome) in chunk.iter().zip(applied.jobs) {
                    let job = req.jobs[index].job;
                    outcomes[index] = Some(match outcome {
                        coppice_state::JobOutcome::AbortAccepted => AbortOutcome::accepted(job),
                        coppice_state::JobOutcome::Refused(reason) => {
                            AbortOutcome::from_rejection(job, &reason)
                        }
                        // Never an apply's answer to an abort; reported as
                        // what this replica cannot vouch for.
                        coppice_state::JobOutcome::Submitted
                        | coppice_state::JobOutcome::AlreadySubmitted => AbortOutcome::unknown(
                            job,
                            "apply answered an abort with a submission's outcome",
                        ),
                    });
                }
            }
            // A whole command refused: only its shape can do that, which this
            // path never gets wrong — but if it did, nothing about it
            // committed and each of its jobs is refused with the reason.
            Ok(Applied {
                outcome: Err(rejection),
                log_index: at,
            }) => {
                log_index = log_index.max(at);
                for &index in chunk {
                    outcomes[index] = Some(AbortOutcome::refused(
                        req.jobs[index].job,
                        ItemFault::Rejected(RejectionKind::of(&rejection)),
                        rejection.to_string(),
                    ));
                }
            }
            Err(e) if !committed_any => return Err(e.into()),
            Err(e) => {
                let message = format!(
                    "the abort stopped before this job's outcome was known ({e}); resend it"
                );
                for &index in chunk.iter().chain(chunks.by_ref().flatten()) {
                    outcomes[index] = Some(AbortOutcome::unknown(req.jobs[index].job, &message));
                }
                break;
            }
        }
    }

    Ok(AbortJobsResponse {
        log_index,
        jobs: outcomes
            .into_iter()
            .zip(&req.jobs)
            .map(|(outcome, item)| {
                outcome.unwrap_or_else(|| {
                    AbortOutcome::unknown(
                        item.job,
                        "the leader could not account for this job's outcome; resend it",
                    )
                })
            })
            .collect(),
    })
}

/// Propose one metadata update on this replica, with no forwarding
/// (ADR 0042), for either HTTP verb — the caller passes the [`JobMetadataUpdate`] it built (`Replace` for `PUT`,
/// `Patch` for `POST`), so this one function serves both routes.
///
/// Validates nothing against the view: ownership (the job's submitter, or
/// operator-or-higher over its quota entity) and the ADR 0042 limits are
/// both apply-time checks against the authoritative, just-applied record,
/// never this replica's possibly-stale copy — same reasoning as
/// `configure_quota_entity_here`. A limit breach or an authorization
/// refusal both come back through the rejection arm below, the former as a
/// 409 and the latter as a 403.
///
/// Returns the applied log index: the HTTP response is `{ job, log_index }`
/// so a caller can pair the write with a `?min_index=` read (ADR 0007).
pub(crate) async fn update_job_metadata_here<C: Consensus>(
    consensus: &C,
    job: JobId,
    update: JobMetadataUpdate,
    actor: &Actor,
) -> Result<u64, LocalWriteError> {
    let command = Command::UpdateJobMetadata(UpdateJobMetadata {
        job,
        update,
        actor: Some(actor.clone()),
        updated_at: Timestamp::now(),
    });

    match consensus.propose(command).await {
        Ok(Applied {
            outcome: Ok(_),
            log_index,
        }) => Ok(log_index),
        Ok(Applied {
            outcome: Err(rejection),
            ..
        }) => Err(LocalWriteError::Api(ApiError::Rejected(rejection))),
        Err(e) => Err(e.into()),
    }
}

/// Propose one quota-entity upsert on this replica, with no forwarding.
///
/// The client-minted entity id is the upsert's idempotency identity
/// (ADR 0026); the answer is the apply's log index and the entity's path.
/// The id and quota ride the command as-is, with `updated_at` stamped by this
/// proposer (apply never reads a clock). Unknown-parent, name-clash, too-deep
/// and immutable-field refusals come back through the rejection arm as a
/// normal 409, and an ADR 0023 refusal through the same arm as
/// `PermissionDenied` — which the HTTP layer renders as a 403.
///
/// A `parent` — by path or by id — is resolved here, on the leader, and so is
/// its path, from which the response's `path` is built (ADR 0045): that reads
/// replicated state, so a replica that is not the leader forwards instead
/// (ADR 0038), and a parent missing from the latest view is looked for again
/// behind a read barrier before it is refused, so a client that creates
/// `acme` and immediately creates a child under it is never refused by view
/// publication lag. A hit needs no barrier: name and parent are fixed at
/// creation and nothing is deleted, so a parent's path, once seen, is its
/// path for good. A parentless upsert reads nothing and its path is its name.
pub(crate) async fn configure_quota_entity_here<C: Consensus>(
    consensus: &C,
    views: &StateViews,
    req: &ConfigureQuotaEntityRequest,
    actor: &Actor,
) -> Result<ConfigureQuotaEntityResponse, LocalWriteError> {
    let (parent, path) = match &req.parent {
        None => (None, req.name.clone()),
        Some(parent) => {
            screen_leadership(consensus)?;
            let found = lookup_linearized(consensus, views, |view| {
                let id = resolve_ref(view, parent)?;
                Some((id, view.state().quota_entity_path(id)?))
            })
            .await?;
            match found {
                Ok((id, parent_path)) => (Some(id), format!("{parent_path}/{}", req.name)),
                // No such parent at a linearized point on the leader — by
                // path, or by an id apply would refuse as unknown anyway.
                // Either way it is the 409 an unknown parent earns.
                Err(_) => return Err(LocalWriteError::Api(ApiError::unknown_quota_entity(parent))),
            }
        }
    };
    let command = Command::ConfigureQuotaEntity(ConfigureQuotaEntity {
        entity: req.entity,
        parent,
        name: req.name.clone(),
        quota: CostUnits(req.quota_ucu),
        updated_at: Timestamp::now(),
        actor: Some(actor.clone()),
        preemptible: req.preemptible,
    });

    match consensus.propose(command).await {
        Ok(Applied {
            outcome: Ok(_),
            log_index,
        }) => Ok(ConfigureQuotaEntityResponse {
            entity: req.entity,
            path,
            log_index,
        }),
        Ok(Applied {
            outcome: Err(rejection),
            ..
        }) => Err(LocalWriteError::Api(ApiError::Rejected(rejection))),
        Err(e) => Err(e.into()),
    }
}

/// Replace the replicated bindings on this replica, with no forwarding
/// (ADR 0023).
///
/// **One command, always.** The bindings list and
/// `PolicyConfig.groups_claim` live in different places in replicated state,
/// but `UpdateAuthorization` carries both, so apply installs them at a single
/// log position — no follow-up, no read-back of the policy, no window in
/// which a claim rename that also swaps the admin group could be authorized
/// against the bindings it just replaced.
///
/// Two admins editing concurrently still resolve last-writer-wins in log
/// order, like every other policy edit in the system; `UpdatePolicy` remains
/// the other writer of `groups_claim` (as a full replacement) and races this
/// one the same way.
///
/// Binding scopes arrive as the client named them (ADR 0045). A list with no
/// path scope reads no state at all — every id rides the command as-is, for
/// apply to check at its log position — and its `NotLeader` comes from the
/// propose. A list with one is resolved here, on the leader, by the same
/// latest-view-then-barrier rule as a submission's entity, a follower
/// forwarding it untouched (ADR 0038).
pub(crate) async fn update_authorization_here<C: Consensus>(
    consensus: &C,
    views: &StateViews,
    req: &UpdateAuthorizationRequest,
    actor: &Actor,
) -> Result<UpdateAuthorizationResponse, LocalWriteError> {
    // The exactly-one-subject rule the DTO cannot express. The HTTP handler
    // checks it too, so a direct client never reaches this — but a *forwarded*
    // request arrives as pb and this is the leader's own boundary, which must
    // not trust that the follower checked. It is a shape check, so it runs
    // before anything is resolved; the scope is set aside for it.
    for (i, dto) in req.bindings.iter().enumerate() {
        coppice_state::authz::Binding::try_from(&dto.clone().with_scope(None))
            .map_err(|e| LocalWriteError::Api(ApiError::Invalid(format!("binding {i}: {e}"))))?;
    }

    let resolve_all = |view: &StateView| -> Option<Vec<Option<QuotaEntityId>>> {
        req.bindings
            .iter()
            .map(|b| match &b.scope {
                None => Some(None),
                Some(scope) => resolve_ref(view, scope).map(Some),
            })
            .collect()
    };
    let scopes: Vec<Option<QuotaEntityId>> = if req
        .bindings
        .iter()
        .any(|b| matches!(b.scope, Some(QuotaEntityRef::Path(_))))
    {
        screen_leadership(consensus)?;
        match lookup_linearized(consensus, views, resolve_all).await? {
            Ok(scopes) => scopes,
            // The first scope the caught-up view cannot place is the one the
            // refusal names — the 400 an unknown scope id earns on this
            // endpoint.
            Err(view) => {
                let (i, scope) = req
                    .bindings
                    .iter()
                    .enumerate()
                    .find_map(|(i, b)| {
                        let scope = b.scope.as_ref()?;
                        resolve_ref(&view, scope).is_none().then_some((i, scope))
                    })
                    .expect("a miss names an unresolvable scope");
                return Err(LocalWriteError::Api(ApiError::unknown_binding_scope(
                    i, scope,
                )));
            }
        }
    } else {
        req.bindings
            .iter()
            .map(|b| b.scope.as_ref().and_then(QuotaEntityRef::as_id))
            .collect()
    };

    let mut bindings = Vec::with_capacity(req.bindings.len());
    for (i, (dto, scope)) in req.bindings.iter().zip(scopes).enumerate() {
        bindings.push(
            coppice_state::authz::Binding::try_from(&dto.clone().with_scope(scope)).map_err(
                |e| LocalWriteError::Api(ApiError::Invalid(format!("binding {i}: {e}"))),
            )?,
        );
    }

    let command = Command::UpdateAuthorization(UpdateAuthorization {
        bindings,
        actor: Some(actor.clone()),
        updated_at: Timestamp::now(),
        // Absent leaves the claim name alone. Present-and-identical is not
        // filtered out here: this command is a full replacement either way,
        // and comparing against a possibly-stale view is exactly the read
        // this shape exists to avoid.
        groups_claim: req.groups_claim.clone(),
    });
    let log_index = match consensus.propose(command).await {
        Ok(Applied {
            outcome: Ok(_),
            log_index,
        }) => log_index,
        Ok(Applied {
            outcome: Err(rejection),
            ..
        }) => return Err(LocalWriteError::Api(ApiError::Rejected(rejection))),
        Err(e) => return Err(e.into()),
    };

    Ok(UpdateAuthorizationResponse { log_index })
}

/// Propose one drain or undrain on this replica, with no forwarding
/// (ADR 0044 §5).
///
/// The record is assigned rather than toggled, so drain and undrain share
/// this one function, and re-proposing is a no-op: a node already draining
/// keeps its original drain. A node apply does not find rejects
/// `UnknownNode`, which the HTTP layer reads as a 404.
pub(crate) async fn set_node_drain_here<C: Consensus>(
    consensus: &C,
    node: NodeId,
    drain: Option<Drain>,
    actor: &Actor,
) -> Result<(), LocalWriteError> {
    let command = Command::SetNodeDrain(SetNodeDrain {
        node,
        drain,
        actor: Some(actor.clone()),
        updated_at: Timestamp::now(),
    });
    match consensus.propose(command).await {
        Ok(Applied { outcome: Ok(_), .. }) => Ok(()),
        Ok(Applied {
            outcome: Err(rejection),
            ..
        }) => Err(LocalWriteError::Api(ApiError::Rejected(rejection))),
        Err(e) => Err(e.into()),
    }
}

/// Propose one node eviction on this replica, with no forwarding (ADR 0041).
///
/// The same command the leader's retention GC proposes, with an actor
/// attached. Apply skips ids it cannot find — so a retried removal succeeds
/// rather than 404ing — and refuses a node that is not draining or
/// still holds a live allocation. Such refusals arrive wrapped in
/// `InvalidBatch`; [`unwrap_single_item`] reduces that to the one item's own
/// reason before it reaches the operator.
pub(crate) async fn evict_nodes_here<C: Consensus>(
    consensus: &C,
    nodes: Vec<NodeId>,
    actor: &Actor,
) -> Result<(), LocalWriteError> {
    let command = Command::EvictNodes(EvictNodes {
        nodes,
        actor: Some(actor.clone()),
        evicted_at: Timestamp::now(),
    });
    match consensus.propose(command).await {
        Ok(Applied { outcome: Ok(_), .. }) => Ok(()),
        Ok(Applied {
            outcome: Err(rejection),
            ..
        }) => Err(LocalWriteError::Api(ApiError::Rejected(
            unwrap_single_item(rejection),
        ))),
        Err(e) => Err(e.into()),
    }
}

/// A one-item `InvalidBatch` reduced to the item's own reason; anything else
/// unchanged.
///
/// Only safe for a command this process built with exactly one item: the
/// item index is then known to be 0 and carries no information, and the
/// envelope is pure noise in front of the sentence that matters.
fn unwrap_single_item(rejection: coppice_state::RejectionReason) -> coppice_state::RejectionReason {
    match rejection {
        coppice_state::RejectionReason::InvalidBatch(mut items) if items.len() == 1 => {
            items.remove(0).reason
        }
        other => other,
    }
}

/// Implements [`ControlPlane`] by proposing through the consensus seam.
#[allow(dead_code)] // fields are read by submit_job/abort_job, exercised in tests below.
pub struct CoordinatorControlPlane<C> {
    consensus: Arc<C>,
    views: StateViews,
    /// This replica's cluster identity, from node config (ADR 0020). Not
    /// replicated state — a replica knows it before it applies anything —
    /// so reads that report it (`GET /api/v1/overview`) take it from here.
    cluster_id: ClusterId,
    /// The derived-stats task's published window (ADR 0032, tier 3).
    /// Empty until [`with_derived`](Self::with_derived) attaches the real
    /// watch — an honest "no coverage", which is also what tests that never
    /// spawn the task serve.
    queue_window: watch::Receiver<QueueWindow>,
    /// Handle to the fanout's ring for `job_timeline` (ADR 0032, tier 1);
    /// `None` (again: no coverage) until `with_derived`.
    fanout: Option<FanoutHandle>,
    /// Admin handle to the consensus node, for `coordinator_status`'s raft-level
    /// view (leader/term/membership). `None` until [`with_node_handle`] attaches
    /// it — a plane without it answers `GET /api/v1/coordinators` with
    /// `UNAVAILABLE`, the same "no coverage" posture as a missing fanout ring.
    ///
    /// [`with_node_handle`]: Self::with_node_handle
    node_handle: Option<NodeHandle>,
    /// Dials agents' `NodeService` listeners for `fetch_logs` and
    /// `fetch_metrics` (ADR 0034). `None` until [`with_log_client`] attaches it
    /// — a plane without it answers every fetch `Unreachable`, so
    /// `GET /api/v1/jobs/{job}/logs` and `.../usage` degrade to "no node is
    /// reachable" rather than failing. Every replica dials identically; there is
    /// no leader gating.
    ///
    /// [`with_log_client`]: Self::with_log_client
    node_log_client: Option<Arc<NodeClient>>,
    /// Where a write that landed on this replica while it is a follower gets
    /// sent (ADR 0038). `None` until [`with_forwarder`] attaches one — and a
    /// plane without one falls back to exactly the pre-0038 behaviour, the
    /// bare 421 with an empty hint, which is also what a plane *with* one
    /// answers when no leader is known.
    ///
    /// [`with_forwarder`]: Self::with_forwarder
    forwarder: Option<Arc<dyn LeaderWrites>>,
    /// Where the liveness read goes when this replica does not lead
    /// (ADR 0040). `None` — a plane with no seam attached — serves an empty
    /// map while following, which is exactly the pre-0040 behaviour: health
    /// `unknown` for every node.
    leader_reads: Option<Arc<dyn LeaderReads>>,
    /// This daemon's armed `[test_failpoints]` set. Disarmed unless a
    /// debug-build config named a gate, and disarmable at all only in a debug
    /// build — a release binary refuses the section outright, so the check in
    /// [`ControlPlane::submit_job`] is a single `Option` discriminant against
    /// a `None` that nothing can make `Some`.
    failpoints: crate::failpoints::Failpoints,
    /// The leader's heartbeat usage sink (ADR 0039), when
    /// [`with_usage`](Self::with_usage) attached one. `None` — and an empty
    /// `usage_history` watch — is the "nothing measured" posture every read
    /// serves as `used: null`.
    usage: Option<crate::usage::NodeUsage>,
    /// This replica's own liveness marks, when `with_usage` attached them:
    /// the wall-clock side feeds `NodeSummary.last_heartbeat`, the monotonic
    /// side the read-time health derivation. Read only while this replica
    /// leads, and only for the term it leads — a replica that follows fetches
    /// the leader's instead (`leader_reads`, ADR 0040). `None` on a leader
    /// serves an empty map: every heartbeat null and every health `unknown`.
    liveness: Option<crate::liveness::NodeLiveness>,
    /// The usage-history task's published rolling window. Seeded with an empty
    /// `ClusterUsage` whose sender is dropped immediately, exactly as
    /// `queue_window` is.
    usage_history: watch::Receiver<Arc<ClusterUsage>>,
    /// The runtime's shutdown watch, so an open event subscription
    /// (ADR 0043) ends the moment the drain starts rather than holding the
    /// API listener open to its deadline (issue #111's shape). `None` — a
    /// plane assembled without one, which is every test that does not care —
    /// means only the fanout's own shutdown ends a stream, which is the same
    /// instant in the daemon because it is the same watch.
    shutdown: Option<watch::Receiver<bool>>,
    /// The `[api]` byte budget for one batched job read (ADR 0049).
    max_query_response_bytes: usize,
}

impl<C> CoordinatorControlPlane<C> {
    pub fn new(consensus: Arc<C>, views: StateViews, cluster_id: ClusterId) -> Self {
        // A watch whose sender is dropped immediately: borrows keep serving
        // the seeded empty window.
        let (_, queue_window) = watch::channel(QueueWindow::default());
        let (_, usage_history) = watch::channel(Arc::new(ClusterUsage::default()));
        CoordinatorControlPlane {
            consensus,
            views,
            cluster_id,
            queue_window,
            usage: None,
            liveness: None,
            usage_history,
            fanout: None,
            node_handle: None,
            node_log_client: None,
            forwarder: None,
            leader_reads: None,
            shutdown: None,
            max_query_response_bytes: coppice_api::DEFAULT_MAX_QUERY_RESPONSE_BYTES,
            failpoints: crate::failpoints::Failpoints::default(),
        }
    }

    /// Attach the runtime's shutdown watch, which event subscriptions end on
    /// (ADR 0043). The runtime calls this; see the field's doc for what a
    /// plane without one does.
    /// Bound each batched job read's answer at `bytes` of entries (ADR 0049),
    /// the `[api]` table's knob. Without it, the API default.
    pub fn with_max_query_response_bytes(mut self, bytes: usize) -> Self {
        self.max_query_response_bytes = bytes;
        self
    }

    pub fn with_shutdown(mut self, shutdown: watch::Receiver<bool>) -> Self {
        self.shutdown = Some(shutdown);
        self
    }

    /// Arm this plane's write-path gates from the daemon's own config
    /// (see [`crate::failpoints`]). Every caller but `runtime::run` leaves
    /// the disarmed default, which is also what a release build can only
    /// ever have.
    pub(crate) fn with_failpoints(mut self, failpoints: crate::failpoints::Failpoints) -> Self {
        self.failpoints = failpoints;
        self
    }

    /// Attach the best-effort node-usage sources (ADR 0039): the leader's
    /// heartbeat sample sink, this replica's liveness marks (behind
    /// `last_heartbeat` and node health, read locally only while — and for the
    /// term — this replica leads; ADR 0040 fetches the leader's while it
    /// follows), and the usage-history task's published window. The runtime
    /// calls this; a control plane without them serves an empty snapshot,
    /// which renders as `used: null`, `last_heartbeat: null`, and health
    /// `unknown` everywhere rather than as fabricated values.
    pub fn with_usage(
        mut self,
        usage: crate::usage::NodeUsage,
        liveness: crate::liveness::NodeLiveness,
        history: watch::Receiver<Arc<ClusterUsage>>,
    ) -> Self {
        self.usage = Some(usage);
        self.liveness = Some(liveness);
        self.usage_history = history;
        self
    }

    /// Attach the replica-local derived read sources: the derived-stats
    /// task's window watch and the fanout's ring handle. The runtime calls
    /// this; a control plane without them serves honestly empty windows.
    pub fn with_derived(
        mut self,
        queue_window: watch::Receiver<QueueWindow>,
        fanout: FanoutHandle,
    ) -> Self {
        self.queue_window = queue_window;
        self.fanout = Some(fanout);
        self
    }

    /// Attach the consensus admin handle backing `coordinator_status`. The
    /// runtime calls this with the replica's [`NodeHandle`]; a plane without it
    /// answers `GET /api/v1/coordinators` with `UNAVAILABLE`.
    pub fn with_node_handle(mut self, node_handle: NodeHandle) -> Self {
        self.node_handle = Some(node_handle);
        self
    }

    /// Attach the log-fetch client backing `fetch_logs` (ADR 0034). The runtime
    /// builds one from the coordinator's mTLS material and calls this; a plane
    /// without it answers every log fetch `Unreachable`.
    pub fn with_log_client(mut self, client: Arc<NodeClient>) -> Self {
        self.node_log_client = Some(client);
        self
    }

    /// Attach the leader-forwarding seam backing follower writes (ADR 0038).
    /// The runtime builds one over this replica's machine-plane identity; a
    /// plane without one refuses follower writes with the ADR 0031 redirect
    /// instead.
    pub fn with_forwarder(mut self, forwarder: Arc<dyn LeaderWrites>) -> Self {
        self.forwarder = Some(forwarder);
        self
    }

    /// Attach the leader-read seam backing the node-health read on a replica
    /// that does not lead (ADR 0040). The runtime attaches the same
    /// `AdminForwarder` it gives [`with_forwarder`](Self::with_forwarder); a
    /// plane without it serves health `unknown` while following, as it did
    /// before ADR 0040.
    pub fn with_leader_reads(mut self, reads: Arc<dyn LeaderReads>) -> Self {
        self.leader_reads = Some(reads);
        self
    }

    /// The forwarder and the leader to send to, when both are known.
    ///
    /// `None` on either half missing is the ADR 0038 fallback: an election in
    /// progress leaves no id to forward to, and a plane with no seam attached
    /// cannot forward at all. Both answer the client the same way — the
    /// hintless 421 — because both are "ask again", not "ask over there".
    fn forward_to(
        &self,
        leader: Option<CoordinatorId>,
    ) -> Option<(&Arc<dyn LeaderWrites>, CoordinatorId)> {
        match (&self.forwarder, leader) {
            (Some(forwarder), Some(leader)) => Some((forwarder, leader)),
            _ => None,
        }
    }
}

impl<C: Consensus> ControlPlane for CoordinatorControlPlane<C> {
    fn cluster_id(&self) -> ClusterId {
        self.cluster_id
    }

    fn max_query_response_bytes(&self) -> usize {
        self.max_query_response_bytes
    }

    async fn submit_jobs(
        &self,
        req: SubmitJobsRequest,
        actor: Actor,
    ) -> Result<SubmitJobsResponse, ApiError> {
        // ADR 0023's revocation race, staged: the request has reached the
        // write path under whatever bindings held when it arrived, and
        // nothing has been judged or proposed yet, so this is the window a
        // test holds open while it commits a revocation. Disarmed — and
        // unarmable — in every real deployment.
        self.failpoints
            .gate_if_armed(crate::failpoints::API_SUBMIT_BEFORE_PROPOSE)
            .await;
        match submit_jobs_here(&*self.consensus, &self.views, &req, &actor).await {
            Ok(response) => Ok(response),
            Err(LocalWriteError::Api(e)) => Err(e),
            // A follower forwards rather than redirecting (ADR 0038): the
            // request crosses one internal mTLS hop and the leader re-runs
            // the whole write path on it — with the actor this replica
            // resolved, since the credential is not re-presentable there. A
            // forwarding failure is reported as itself — never as a success
            // this replica cannot vouch for.
            Err(LocalWriteError::NotLeader { leader }) => match self.forward_to(leader) {
                Some((forwarder, leader)) => forwarder.submit_jobs(leader, &req, &actor).await,
                None => Err(no_leader_here(leader)),
            },
        }
    }

    async fn abort_jobs(
        &self,
        req: AbortJobsRequest,
        actor: Actor,
    ) -> Result<AbortJobsResponse, ApiError> {
        match abort_jobs_here(&*self.consensus, &self.views, &req, &actor).await {
            Ok(response) => Ok(response),
            Err(LocalWriteError::Api(e)) => Err(e),
            // As for a submission: one internal hop, carrying the request and
            // the actor this replica resolved (ADR 0038).
            Err(LocalWriteError::NotLeader { leader }) => match self.forward_to(leader) {
                Some((forwarder, leader)) => forwarder.abort_jobs(leader, &req, &actor).await,
                None => Err(no_leader_here(leader)),
            },
        }
    }

    async fn set_node_drain(&self, req: SetNodeDrainRequest, actor: Actor) -> Result<(), ApiError> {
        // Stamped once, here, so a forwarded drain carries this replica's
        // clock exactly as `updated_at` does on the direct path.
        let drain = req.drain.then(|| Drain {
            requested_at: Timestamp::now(),
            deadline: req.deadline,
        });
        match set_node_drain_here(&*self.consensus, req.node, drain, &actor).await {
            Ok(()) => Ok(()),
            Err(LocalWriteError::Api(e)) => Err(e),
            Err(LocalWriteError::NotLeader { leader }) => match self.forward_to(leader) {
                Some((forwarder, leader)) => {
                    forwarder
                        .set_node_drain(leader, req.node, drain, &actor)
                        .await
                }
                None => Err(no_leader_here(leader)),
            },
        }
    }

    async fn evict_node(&self, req: EvictNodeRequest, actor: Actor) -> Result<(), ApiError> {
        match evict_nodes_here(&*self.consensus, vec![req.node], &actor).await {
            Ok(()) => Ok(()),
            Err(LocalWriteError::Api(e)) => Err(e),
            Err(LocalWriteError::NotLeader { leader }) => match self.forward_to(leader) {
                Some((forwarder, leader)) => {
                    forwarder.evict_nodes(leader, &[req.node], &actor).await
                }
                None => Err(no_leader_here(leader)),
            },
        }
    }

    async fn configure_quota_entity(
        &self,
        req: ConfigureQuotaEntityRequest,
        actor: Actor,
    ) -> Result<ConfigureQuotaEntityResponse, ApiError> {
        match configure_quota_entity_here(&*self.consensus, &self.views, &req, &actor).await {
            Ok(response) => Ok(response),
            Err(LocalWriteError::Api(e)) => Err(e),
            Err(LocalWriteError::NotLeader { leader }) => match self.forward_to(leader) {
                Some((forwarder, leader)) => {
                    forwarder.configure_quota_entity(leader, &req, &actor).await
                }
                None => Err(no_leader_here(leader)),
            },
        }
    }

    async fn update_job_metadata(
        &self,
        req: UpdateJobMetadataCall,
        actor: Actor,
    ) -> Result<UpdateJobMetadataResponse, ApiError> {
        match update_job_metadata_here(&*self.consensus, req.job, req.update.clone(), &actor).await
        {
            Ok(log_index) => Ok(UpdateJobMetadataResponse {
                job: req.job,
                log_index,
            }),
            Err(LocalWriteError::Api(e)) => Err(e),
            Err(LocalWriteError::NotLeader { leader }) => match self.forward_to(leader) {
                Some((forwarder, leader)) => forwarder
                    .update_job_metadata(leader, req.job, &req.update, &actor)
                    .await
                    .map(|log_index| UpdateJobMetadataResponse {
                        job: req.job,
                        log_index,
                    }),
                None => Err(no_leader_here(leader)),
            },
        }
    }

    async fn update_authorization(
        &self,
        req: UpdateAuthorizationRequest,
        actor: Actor,
    ) -> Result<UpdateAuthorizationResponse, ApiError> {
        match update_authorization_here(&*self.consensus, &self.views, &req, &actor).await {
            Ok(response) => Ok(response),
            Err(LocalWriteError::Api(e)) => Err(e),
            Err(LocalWriteError::NotLeader { leader }) => match self.forward_to(leader) {
                Some((forwarder, leader)) => {
                    forwarder.update_authorization(leader, &req, &actor).await
                }
                None => Err(no_leader_here(leader)),
            },
        }
    }

    async fn read_state(&self, opts: ReadOptions) -> Result<ReadView, ApiError> {
        let view = match opts.consistency {
            Consistency::Strong => {
                let barrier = self
                    .consensus
                    .read_index()
                    .await
                    .map_err(map_consensus_error)?;
                let target = opts.min_index.map_or(barrier, |min| min.max(barrier));
                self.views
                    .at_least(target)
                    .await
                    .map_err(map_consensus_error)?
            }
            Consistency::Bounded | Consistency::Eventual => {
                let latest = self.views.latest();
                match opts.min_index {
                    Some(min) if latest.applied_index() < min => self
                        .views
                        .at_least(min)
                        .await
                        .map_err(map_consensus_error)?,
                    _ => latest,
                }
            }
        };

        // Sampled after the view resolves, and clamped to the applied
        // index: a barrier or `min_index` wait can apply entries past a
        // pre-sampled `known_committed`, and status publication is not
        // atomic with apply publication — either way, telling the caller
        // applied > committed would be a contradiction.
        let committed_index = self
            .consensus
            .status()
            .borrow()
            .known_committed
            .max(view.applied_index());

        // Carry the consensus view's memo table alongside the state it
        // belongs to, so per-view read-model projections (e.g. the accrual
        // `projected_start` sweep) are computed once per publish however
        // many reads the view serves. The indexes travel with it, keeping
        // every read of one view consistent.
        Ok(
            ReadView::new(view.state().clone(), view.applied_index(), committed_index)
                .with_memos(view.memos()),
        )
    }

    fn queue_window(&self) -> QueueWindow {
        self.queue_window.borrow().clone()
    }

    fn usage_window(&self) -> UsageSnapshot {
        UsageSnapshot {
            // Read live rather than from the published window: a node that
            // has just reported should show up now, not at the next 30 s
            // bucket close. The staleness cutoff is applied here so a silent
            // node's last reading turns back into absence.
            current: self
                .usage
                .as_ref()
                .map(|sink| sink.snapshot(Timestamp::now(), crate::limits::USAGE_SAMPLE_MAX_AGE))
                .unwrap_or_default(),
            history: self.usage_history.borrow().clone(),
            total_nodes: self
                .views
                .latest()
                .state()
                .nodes
                .len()
                .try_into()
                .unwrap_or(u32::MAX),
        }
    }

    /// Three cases, one answer shape (ADR 0040).
    ///
    /// **Leading**: read the local map for the term this replica leads *right
    /// now*, per the status watch — the map's own term gate then drops
    /// anything a prior term left behind, so a stepped-down or freshly
    /// re-elected replica serves nothing rather than stale marks. No staleness
    /// cutoff, unlike `usage_window`'s `current`: a silent node's mark is
    /// still a fact, and its monotonic age is exactly what health is derived
    /// from.
    ///
    /// **Following a known leader**, with a seam attached: fetch that leader's
    /// marks over the admin channel. The marks are in-memory on the leader
    /// alone — agent sessions terminate there — so this is the only way a
    /// follower can answer anything but `unknown` (issue #133).
    ///
    /// **Otherwise** — an election in progress, or no seam — the empty map,
    /// which reads as `unknown`. Never an error: a health read must degrade,
    /// not fail.
    async fn node_liveness(&self) -> coppice_api::LivenessMarks {
        // Copied out of the watch before any `.await`: a borrow guard is not
        // `Send` and must never be held across the hop below.
        let role = self.consensus.status().borrow().role.clone();
        match role {
            Role::Leader { term } => match &self.liveness {
                Some(liveness) => liveness.snapshot(term, std::time::Instant::now()),
                None => Default::default(),
            },
            Role::Follower {
                leader: Some(leader),
            } => match &self.leader_reads {
                // Every failure shape collapses here: the transport has
                // already said which it was, at debug level, and the read has
                // nothing better to serve than "nothing to judge by".
                Some(reads) => reads.node_liveness(leader).await.unwrap_or_default(),
                None => Default::default(),
            },
            Role::Follower { leader: None } | Role::Unknown => Default::default(),
        }
    }

    async fn job_timeline(
        &self,
        job: JobId,
        after: Option<(u64, u32)>,
        limit: usize,
    ) -> JobTimelineWindow {
        // "No ring" and "ring unreachable at shutdown" both serve the same
        // honest answer: nothing covered — the exclusive
        // floor sits at everything this replica has applied, with no events
        // and no continuation (there is nothing to continue).
        let uncovered = || JobTimelineWindow {
            floor_index: self.views.latest().applied_index(),
            events: Vec::new(),
            next: None,
        };
        let Some(fanout) = &self.fanout else {
            return uncovered();
        };
        match fanout.window(EventFilter::Job(job), after, limit).await {
            Ok(window) => JobTimelineWindow {
                floor_index: window.floor_index,
                events: window
                    .events
                    .into_iter()
                    .map(|e| StampedEvent {
                        index: e.index,
                        ordinal: e.ordinal,
                        at: e.at,
                        event: e.event,
                    })
                    .collect(),
                next: window.next,
            },
            Err(_closed) => uncovered(),
        }
    }

    async fn subscribe_events(
        &self,
        selector: Arc<coppice_api::events::JobSelector>,
        cursor: Option<u64>,
    ) -> Result<coppice_api::events::EventSubscription, ApiError> {
        // No fanout is no coverage, and here that has to be an error rather
        // than the honestly-empty window `job_timeline` serves: a stream that
        // opened and then delivered nothing forever would be indistinguishable
        // from a quiet cluster.
        let Some(fanout) = &self.fanout else {
            return Err(ApiError::Unavailable(
                "event subscriptions unavailable: no event fanout attached".into(),
            ));
        };
        crate::tasks::event_stream::open(fanout, selector, cursor, self.shutdown.clone()).await
    }

    fn coordinator_status(&self) -> Result<CoordinatorSummary, ApiError> {
        // No handle attached is "no coverage": the replicated-state reads still
        // work, but this raft-level view cannot be produced (mirrors the
        // missing-fanout branch in `job_timeline`, but as an error — the raft
        // view *is* the endpoint, so there is no honest partial answer).
        let Some(handle) = &self.node_handle else {
            return Err(ApiError::Unavailable(
                "coordinator status unavailable: no consensus handle attached".into(),
            ));
        };

        // One point-in-time read of the consensus metrics; the matched-index
        // list is populated only while this replica is leader.
        let summary = handle.cluster_summary();
        let matched: std::collections::BTreeMap<u64, u64> =
            summary.replication.into_iter().collect();
        let members = summary
            .members
            .into_iter()
            .map(|m| CoordinatorMemberSummary {
                id: m.id,
                addr: m.addr,
                voter: m.voter,
                matched_index: matched.get(&m.id).copied(),
            })
            .collect();

        Ok(CoordinatorSummary {
            local_id: summary.local_id,
            leader: summary.leader,
            term: summary.term,
            known_committed: summary.known_committed,
            last_applied: summary.last_applied,
            snapshot_last_index: summary.snapshot_last_index,
            members,
        })
    }

    async fn fetch_logs(
        &self,
        node: NodeId,
        addr: &str,
        req: LogFetchRequest,
    ) -> Result<LogFetchOutcome, LogFetchError> {
        // No leadership gating: every replica dials agents identically so log
        // traffic load-balances (ADR 0034). Without a client attached the honest
        // answer is "unreachable", not an error page — the handler records it
        // per attempt and the walk advances.
        match &self.node_log_client {
            Some(client) => client.fetch_logs(node, addr, req).await,
            None => Err(LogFetchError::Unreachable {
                reason: "log-fetch client not attached to this replica".to_string(),
            }),
        }
    }

    async fn fetch_metrics(
        &self,
        node: NodeId,
        addr: &str,
        req: MetricsFetchRequest,
    ) -> Result<MetricsFetchOutcome, MetricsFetchError> {
        // The metrics twin of `fetch_logs`: same client, same no-leader-gating
        // posture. Without a client attached the honest answer is "unreachable",
        // not an error page — the usage handler records it per attempt and the
        // walk advances.
        match &self.node_log_client {
            Some(client) => client.fetch_metrics(node, addr, req).await,
            None => Err(MetricsFetchError::Unreachable {
                reason: "node-fetch client not attached to this replica".to_string(),
            }),
        }
    }
}

/// Map every non-`NotLeader` consensus failure to an API error.
///
/// Retryable failures (`Timeout`, `MembershipInProgress`, `LearnerNotCaughtUp`)
/// or fatal ones (`Shutdown`, `Fatal`) both surface as `Unavailable`: retryable
/// ones are literally "try again"; fatal ones still mean "this replica cannot
/// serve the write right now," which is the same actionable advice from the
/// caller's side.
fn map_consensus_error(e: ConsensusError) -> ApiError {
    match e {
        ConsensusError::NotLeader { leader } => no_leader_here(leader),
        other => ApiError::Unavailable(other.to_string()),
    }
}

/// The ADR 0031 redirect, now the ADR 0038 *fallback*: what a replica answers
/// when it cannot serve a write and cannot forward it either.
///
/// The hint stays empty. `leader` is the raft CoordinatorId — useful in logs,
/// useless to a client, which needs a dialable client-API address, and raft
/// membership records only the peer-plane one. Rendering the bare integer
/// would hand the caller a retry target it cannot dial. ADR 0038 chose not to
/// advertise client addresses through membership precisely because forwarding
/// makes this path rare: reaching it means no leader is known at all, or this
/// replica has no forwarding seam, and in both cases the honest advice is
/// "ask again", not "ask over there".
fn no_leader_here(leader: Option<CoordinatorId>) -> ApiError {
    tracing::debug!(leader = ?leader, "write refused: not the leader, and not forwarded");
    ApiError::NotLeader { leader_hint: None }
}

/// Serve the public client API (ADR 0031) on the bound listener.
///
/// The router (routes, JSON error contract, consistency parameters) lives
/// in `coppice_api::http`; this task only marries it to this replica's
/// [`ControlPlane`] and the runtime's shutdown order. Most read routes are
/// `UNIMPLEMENTED` stubs until their endpoints land — implementing one
/// swaps a stub handler in `coppice-api`, not anything here.
///
/// The same listener also serves the Prometheus `/metrics` scrape target
/// (issue #46): the runtime installs the recorder once at startup and passes
/// its [`MetricsEndpoint`](coppice_api::http::MetricsEndpoint) here, so the
/// coordinator has no separate metrics port — the endpoint rides the client
/// API edge.
#[allow(clippy::too_many_arguments)] // wiring seam: each is a distinct runtime input
pub async fn run<C: Consensus>(
    listener: crate::bootstrap::ClientListener,
    control_plane: Arc<CoordinatorControlPlane<C>>,
    metrics: coppice_api::http::MetricsEndpoint,
    readyz: coppice_api::http::ReadyzEndpoint,
    enroll: coppice_api::http::EnrollEndpoint,
    cluster_ca: crate::clientedge::ClusterCa,
    // The deployment's authentication posture (ADR 0022), built by the runtime
    // (which owns the JWKS cache's refresh task). This task only hands it to
    // the router, exactly as it does the control plane.
    authn: Arc<coppice_authn::AuthnChain>,
    shutdown: watch::Receiver<bool>,
) {
    let app = coppice_api::http::router(control_plane, metrics, readyz, enroll, authn);
    let (socket, tls) = listener.into_parts();
    tracing::debug!("API server ready");
    // The serving posture (`[client_tls]`, ADR 0037 §4) was decided at config
    // load and carried on the listener; the cluster CA is the client-cert trust
    // anchor, read per accept because it appears at formation and changes on a
    // re-root.
    crate::clientedge::serve(socket, app, tls.map(|store| (store, cluster_ca)), shutdown).await;
    tracing::debug!("API server shut down");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{FakeConsensus, ProposeOutcome, ReadIndexOutcome};
    use coppice_api::http::dto;
    use coppice_core::id::JobId;

    /// What a one-job submission answered, for the tests below that are
    /// about one job's path through admission and forwarding.
    #[derive(Debug)]
    struct OneSubmitted {
        job: JobId,
        log_index: u64,
    }

    /// Submit one job as a one-job submission (ADR 0048), and read the
    /// answer back as one job's.
    ///
    /// A refusal of that job arrives as its `refused` outcome in an `Ok`; it
    /// is read back as the error a whole-request refusal of the same kind
    /// would be — `Invalid` for `INVALID_ARGUMENT`, `ForwardedRejection` (the
    /// variant that carries a classification and rendered text, as an
    /// outcome does) for `PERMISSION_DENIED` and `REJECTED`, `Unavailable` for
    /// an `unknown` outcome — so these tests keep asserting what they did
    /// before. The outcome shape itself is tested by the submission tests.
    trait SubmitOne {
        async fn submit_one(
            &self,
            job: dto::JobSubmission,
            actor: Actor,
        ) -> Result<OneSubmitted, ApiError>;
    }

    impl<C: Consensus> SubmitOne for CoordinatorControlPlane<C> {
        async fn submit_one(
            &self,
            job: dto::JobSubmission,
            actor: Actor,
        ) -> Result<OneSubmitted, ApiError> {
            let request = SubmitJobsRequest { jobs: vec![job] };
            let response = self.submit_jobs(request, actor).await?;
            assert_eq!(response.jobs.len(), 1, "one job in, one outcome out");
            let outcome = response.jobs.into_iter().next().expect("one outcome");
            let message = outcome.message.unwrap_or_default();
            match (outcome.status, outcome.code.as_deref()) {
                (dto::JobStatus::Submitted | dto::JobStatus::AlreadySubmitted, _) => {
                    Ok(OneSubmitted {
                        job: outcome.job,
                        log_index: response.log_index,
                    })
                }
                (dto::JobStatus::Refused, Some("INVALID_ARGUMENT")) => {
                    Err(ApiError::Invalid(message))
                }
                (dto::JobStatus::Refused, Some("PERMISSION_DENIED")) => {
                    Err(ApiError::ForwardedRejection {
                        kind: RejectionKind::PermissionDenied,
                        reason: message,
                    })
                }
                (dto::JobStatus::Refused, _) => Err(ApiError::ForwardedRejection {
                    kind: RejectionKind::Other,
                    reason: message,
                }),
                (dto::JobStatus::Unknown, _) => Err(ApiError::Unavailable(message)),
            }
        }
    }

    /// The single job of the one submission a test proposed.
    fn only_proposed_job(consensus: &FakeConsensus) -> (coppice_state::command::SubmitJobs, Job) {
        match consensus.proposed().as_slice() {
            [Command::SubmitJobs(submit)] => {
                assert_eq!(submit.jobs.len(), 1, "a one-job submission");
                (submit.clone(), submit.jobs[0].job.clone())
            }
            other => panic!("expected exactly one submission, got {other:?}"),
        }
    }

    /// A state machine whose policy configures multipliers for exactly the
    /// listed priorities.
    fn state_with_priorities(priorities: &[i32]) -> coppice_state::StateMachine {
        let mut policy = coppice_state::PolicyConfig::default();
        for priority in priorities {
            policy.priority_multipliers.insert(
                PriorityClass(*priority),
                coppice_core::quota::PriorityMultiplier::ONE,
            );
        }
        coppice_state::StateMachine {
            policy,
            // The test actor's group may submit anywhere: submit authority is
            // judged per job on the leader (ADR 0048), and a test about
            // anything else must not be refused on it.
            bindings: vec![coppice_state::Binding {
                subject: coppice_state::Subject::Group("batch-users".to_string()),
                role: coppice_state::Role::Submitter,
                scope: None,
            }],
            ..coppice_state::StateMachine::default()
        }
    }

    /// The plane plus the publisher half, for tests that advance published
    /// state under a running request.
    ///
    /// Handing the publisher back matters beyond seeding: dropping it closes
    /// the view watch, and `StateViews::at_least` reports `Shutdown` on a
    /// closed watch rather than waiting. A test that means to exercise the
    /// catch-up wait has to keep it alive.
    fn control_plane_and_publisher(
        outcome: ProposeOutcome,
    ) -> (
        CoordinatorControlPlane<FakeConsensus>,
        Arc<FakeConsensus>,
        coppice_consensus::ViewPublisher,
    ) {
        let (consensus, mut publisher) = FakeConsensus::new(outcome);

        // Seed a multiplier for priority 0 so submit_job's synchronous
        // validation passes and the test actually reaches `propose`.
        publisher.publish_now(&state_with_priorities(&[0]), 1);

        let views = consensus.views();
        let consensus = Arc::new(consensus);
        let plane = CoordinatorControlPlane::new(Arc::clone(&consensus), views, ClusterId::new());
        (plane, consensus, publisher)
    }

    fn control_plane(outcome: ProposeOutcome) -> CoordinatorControlPlane<FakeConsensus> {
        control_plane_and_publisher(outcome).0
    }

    /// The marks a **leading** replica serves follow leadership, not the
    /// process: it serves the marks of the term it leads; one that has stepped
    /// down serves none (never a stale `healthy` decaying into `lost`); a
    /// re-elected one serves none until its monitor seeds the new term, and
    /// then only the new term's grace grants and reports.
    ///
    /// The step-down leg here is a plane with *no* leader-read seam — the
    /// pre-ADR-0040 posture, which is still what a plane without one serves.
    /// The forwarding leg is
    /// [`a_follower_serves_the_leaders_marks_over_the_admin_hop`].
    #[tokio::test]
    async fn node_liveness_serves_the_led_terms_marks_locally() {
        use coppice_consensus::Role;
        use std::time::Instant;

        let (plane, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let liveness = crate::liveness::NodeLiveness::new();
        let (_, history) = watch::channel(Arc::new(ClusterUsage::default()));
        let plane = plane.with_usage(crate::usage::NodeUsage::new(), liveness.clone(), history);
        let node = NodeId::new();

        // Leader of term 1 (the fake's default): the marks are served.
        liveness.seed(1, [node], Instant::now());
        liveness.mark(1, node);
        let served = plane.node_liveness().await;
        assert!(served[&node].last_heartbeat.is_some());

        // Step-down: same map, same marks, nothing served — and with no seam
        // attached there is nowhere to fetch the leader's from either.
        consensus.set_role(Role::Follower { leader: Some(2) });
        assert!(plane.node_liveness().await.is_empty());

        // Re-elected for term 3: still nothing until the monitor seeds the
        // term, and then the old term's report is gone — the node is inside
        // its new grace window with no heartbeat, not lost or healthy on
        // term 1's say-so.
        consensus.set_role(Role::Leader { term: 3 });
        assert!(plane.node_liveness().await.is_empty());
        liveness.seed(3, [node], Instant::now());
        let served = plane.node_liveness().await;
        assert_eq!(served[&node].last_heartbeat, None);
        assert!(served[&node].silent_for < std::time::Duration::from_secs(1));

        // A report from the stale term changes nothing; one from the led
        // term is served.
        liveness.mark(1, node);
        assert_eq!(plane.node_liveness().await[&node].last_heartbeat, None);
        liveness.mark(3, node);
        assert!(plane.node_liveness().await[&node].last_heartbeat.is_some());
    }

    /// The ADR 0040 read, end to end through the seam: a replica that follows
    /// a known leader serves the marks that leader answered with, and the
    /// hop's every failure shape degrades to the empty map — health
    /// `unknown` — rather than to an error a node list would have to render.
    ///
    /// The asymmetry with the write path is the whole point: a forwarded write
    /// that fails must reach the client as a failure, and this must not.
    #[tokio::test]
    async fn a_follower_serves_the_leaders_marks_over_the_admin_hop() {
        use coppice_consensus::Role;

        let node = NodeId::new();
        let at = Timestamp::now();
        let marks = coppice_api::LivenessMarks::from([(
            node,
            coppice_api::LivenessMark {
                last_heartbeat: Some(at),
                silent_for: std::time::Duration::from_secs(3),
            },
        )]);

        let reads = FakeLeaderReads::answering(LivenessAnswer::Marks(marks));
        let (plane, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let liveness = crate::liveness::NodeLiveness::new();
        let (_, history) = watch::channel(Arc::new(ClusterUsage::default()));
        let plane = plane
            .with_usage(crate::usage::NodeUsage::new(), liveness.clone(), history)
            .with_leader_reads(Arc::clone(&reads) as Arc<dyn LeaderReads>);

        // Leading: the local map answers and the seam is never asked. A leader
        // that dialled itself would be both absurd and a load amplifier.
        consensus.set_role(Role::Leader { term: 7 });
        liveness.seed(7, [node], std::time::Instant::now());
        assert_eq!(plane.node_liveness().await.len(), 1);
        assert_eq!(reads.calls(), 0);

        // Following a known leader: the seam's answer is served verbatim,
        // wall stamp and monotonic span alike, addressed to that leader.
        consensus.set_role(Role::Follower { leader: Some(4) });
        let served = plane.node_liveness().await;
        assert_eq!(served[&node].last_heartbeat, Some(at));
        assert_eq!(served[&node].silent_for, std::time::Duration::from_secs(3));
        assert_eq!(reads.leaders(), vec![4]);

        // Every failure the transport can report — nothing reached the leader,
        // the answer never came back, the receiver was not the leader either,
        // and a mark this build cannot decode — is the same answer here:
        // nothing to judge by.
        for failure in [
            LivenessAnswer::NotSent,
            LivenessAnswer::LostAnswer,
            LivenessAnswer::NotLeader,
            LivenessAnswer::Undecodable,
        ] {
            reads.answer(failure);
            assert!(
                plane.node_liveness().await.is_empty(),
                "a failed liveness fetch must read as unknown, never as an error"
            );
        }

        // No leader to ask (an election in progress) does not reach the seam
        // at all, and neither does the pre-leadership Unknown role.
        let before = reads.calls();
        consensus.set_role(Role::Follower { leader: None });
        assert!(plane.node_liveness().await.is_empty());
        consensus.set_role(Role::Unknown);
        assert!(plane.node_liveness().await.is_empty());
        assert_eq!(reads.calls(), before, "there is nobody to dial");
    }

    /// What a [`FakeLeaderReads`] pretends the hop produced.
    ///
    /// One arm per shape the real transport can end in, so the control plane's
    /// rule — *every* failure reads as `unknown` — is tested against all of
    /// them rather than against one representative.
    #[derive(Clone)]
    enum LivenessAnswer {
        Marks(coppice_api::LivenessMarks),
        /// Nothing left this replica: no address, or a dial that failed.
        NotSent,
        /// The request went out and no answer came back inside the budget.
        LostAnswer,
        /// The receiver is not the leader either; one hop stops here.
        NotLeader,
        /// A mark this build cannot decode.
        Undecodable,
    }

    /// A [`LeaderReads`] seam that answers from a script and records who it was
    /// asked to dial.
    struct FakeLeaderReads {
        answer: std::sync::Mutex<LivenessAnswer>,
        seen: std::sync::Mutex<Vec<CoordinatorId>>,
    }

    impl FakeLeaderReads {
        fn answering(answer: LivenessAnswer) -> Arc<FakeLeaderReads> {
            Arc::new(FakeLeaderReads {
                answer: std::sync::Mutex::new(answer),
                seen: std::sync::Mutex::new(Vec::new()),
            })
        }

        fn answer(&self, answer: LivenessAnswer) {
            *self.answer.lock().unwrap() = answer;
        }

        fn calls(&self) -> usize {
            self.seen.lock().unwrap().len()
        }

        fn leaders(&self) -> Vec<CoordinatorId> {
            self.seen.lock().unwrap().clone()
        }
    }

    impl LeaderReads for FakeLeaderReads {
        fn node_liveness(
            &self,
            leader: CoordinatorId,
        ) -> BoxFuture<'_, Result<coppice_api::LivenessMarks, ApiError>> {
            Box::pin(async move {
                self.seen.lock().unwrap().push(leader);
                match self.answer.lock().unwrap().clone() {
                    LivenessAnswer::Marks(marks) => Ok(marks),
                    LivenessAnswer::NotSent => Err(ApiError::Unavailable(
                        "nothing was sent to the leader".to_string(),
                    )),
                    LivenessAnswer::LostAnswer => Err(ApiError::Unavailable(
                        "the leader did not answer the liveness fetch in time".to_string(),
                    )),
                    LivenessAnswer::NotLeader => Err(ApiError::NotLeader { leader_hint: None }),
                    LivenessAnswer::Undecodable => Err(ApiError::Invalid(
                        "a mark this build cannot decode".to_string(),
                    )),
                }
            })
        }
    }

    /// What a [`FakeForwarder`] pretends the leader said.
    ///
    /// One answer per outcome the real transport can produce, so the mapping
    /// from "what the leader decided" to "what the client sees" is testable
    /// without a socket. `Timeout` stands for every lost hop: the request may
    /// have committed, and this replica cannot tell.
    #[derive(Clone)]
    enum ForwardAnswer {
        Applied(u64),
        Rejected(String),
        /// A rejection the leader classified (ADR 0023) — the distinction the
        /// follower must preserve so the client sees the right status.
        RejectedAs(coppice_api::RejectionKind, String),
        NotLeader,
        Timeout,
    }

    /// A [`LeaderWrites`] seam that answers from a script and records what
    /// crossed it.
    struct FakeForwarder {
        answer: std::sync::Mutex<ForwardAnswer>,
        seen: std::sync::Mutex<Vec<ForwardedCall>>,
        /// The quota-entity references each forwarded write carried, in call
        /// order (ADR 0045): a submission's entity, an upsert's parent, or a
        /// replacement's binding scopes. Recorded because a follower that
        /// resolved a path before forwarding would still answer 200 — the
        /// only evidence it did not is that the path crossed as a path.
        refs: std::sync::Mutex<Vec<Vec<Option<QuotaEntityRef>>>>,
    }

    /// The path a forwarded upsert's answer carries — the leader's, which the
    /// follower must relay rather than compute.
    const LEADER_COMPUTED_PATH: &str = "computed/by-the-leader";

    /// One hop the fake saw. The actor is recorded because losing it is the
    /// failure this seam can have silently: a forwarded write that arrives
    /// actorless still applies — with the system's own authority.
    struct ForwardedCall {
        leader: CoordinatorId,
        job: Option<JobId>,
        /// The node an ADR 0041 node write named, for the same reason `job`
        /// is here: a forward that reached the leader with the wrong target
        /// is a failure no status assertion catches.
        node: Option<NodeId>,
        actor: Actor,
    }

    impl FakeForwarder {
        fn answering(answer: ForwardAnswer) -> Arc<FakeForwarder> {
            Arc::new(FakeForwarder {
                answer: std::sync::Mutex::new(answer),
                seen: std::sync::Mutex::new(Vec::new()),
                refs: std::sync::Mutex::new(Vec::new()),
            })
        }

        fn record_refs(&self, refs: Vec<Option<QuotaEntityRef>>) {
            self.refs.lock().unwrap().push(refs);
        }

        /// The references every forwarded write carried, in call order.
        fn refs(&self) -> Vec<Vec<Option<QuotaEntityRef>>> {
            self.refs.lock().unwrap().clone()
        }

        fn answer(&self, answer: ForwardAnswer) {
            *self.answer.lock().unwrap() = answer;
        }

        fn record(
            &self,
            leader: CoordinatorId,
            job: Option<JobId>,
            actor: &Actor,
        ) -> Result<u64, ApiError> {
            self.record_call(leader, job, None, actor)
        }

        /// [`record`](Self::record) for a write that names a node instead.
        fn record_node(
            &self,
            leader: CoordinatorId,
            node: NodeId,
            actor: &Actor,
        ) -> Result<u64, ApiError> {
            self.record_call(leader, None, Some(node), actor)
        }

        fn record_call(
            &self,
            leader: CoordinatorId,
            job: Option<JobId>,
            node: Option<NodeId>,
            actor: &Actor,
        ) -> Result<u64, ApiError> {
            self.seen.lock().unwrap().push(ForwardedCall {
                leader,
                job,
                node,
                actor: actor.clone(),
            });
            match self.answer.lock().unwrap().clone() {
                ForwardAnswer::Applied(index) => Ok(index),
                ForwardAnswer::Rejected(reason) => Err(ApiError::ForwardedRejection {
                    kind: coppice_api::RejectionKind::Other,
                    reason,
                }),
                ForwardAnswer::RejectedAs(kind, reason) => {
                    Err(ApiError::ForwardedRejection { kind, reason })
                }
                ForwardAnswer::NotLeader => Err(ApiError::NotLeader { leader_hint: None }),
                ForwardAnswer::Timeout => Err(ApiError::Unavailable(
                    "the leader did not answer in time; the outcome is unknown".to_string(),
                )),
            }
        }

        fn calls(&self) -> usize {
            self.seen.lock().unwrap().len()
        }

        fn leaders(&self) -> Vec<CoordinatorId> {
            self.seen.lock().unwrap().iter().map(|c| c.leader).collect()
        }

        fn jobs(&self) -> Vec<JobId> {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .filter_map(|c| c.job)
                .collect()
        }

        fn nodes(&self) -> Vec<NodeId> {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .filter_map(|c| c.node)
                .collect()
        }

        fn actors(&self) -> Vec<Actor> {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .map(|c| c.actor.clone())
                .collect()
        }
    }

    impl LeaderWrites for FakeForwarder {
        fn submit_jobs<'a>(
            &'a self,
            leader: CoordinatorId,
            req: &'a SubmitJobsRequest,
            actor: &'a Actor,
        ) -> BoxFuture<'a, Result<SubmitJobsResponse, ApiError>> {
            Box::pin(async move {
                self.record_refs(
                    req.jobs
                        .iter()
                        .map(|job| Some(job.quota_entity.clone()))
                        .collect(),
                );
                let log_index = self.record(leader, req.jobs.first().map(|job| job.job), actor)?;
                Ok(SubmitJobsResponse {
                    jobs: req
                        .jobs
                        .iter()
                        .map(|job| JobOutcome::submitted(job.job))
                        .collect(),
                    log_index,
                })
            })
        }

        fn abort_jobs<'a>(
            &'a self,
            leader: CoordinatorId,
            req: &'a AbortJobsRequest,
            actor: &'a Actor,
        ) -> BoxFuture<'a, Result<AbortJobsResponse, ApiError>> {
            Box::pin(async move {
                let log_index = self.record(leader, req.jobs.first().map(|j| j.job), actor)?;
                Ok(AbortJobsResponse {
                    jobs: req
                        .jobs
                        .iter()
                        .map(|j| AbortOutcome::accepted(j.job))
                        .collect(),
                    log_index,
                })
            })
        }

        fn configure_quota_entity<'a>(
            &'a self,
            leader: CoordinatorId,
            req: &'a ConfigureQuotaEntityRequest,
            actor: &'a Actor,
        ) -> BoxFuture<'a, Result<ConfigureQuotaEntityResponse, ApiError>> {
            Box::pin(async move {
                self.record_refs(vec![req.parent.clone()]);
                let log_index = self.record(leader, None, actor)?;
                Ok(ConfigureQuotaEntityResponse {
                    entity: req.entity,
                    path: LEADER_COMPUTED_PATH.to_string(),
                    log_index,
                })
            })
        }

        fn update_authorization<'a>(
            &'a self,
            leader: CoordinatorId,
            req: &'a UpdateAuthorizationRequest,
            actor: &'a Actor,
        ) -> BoxFuture<'a, Result<UpdateAuthorizationResponse, ApiError>> {
            Box::pin(async move {
                self.record_refs(req.bindings.iter().map(|b| b.scope.clone()).collect());
                let log_index = self.record(leader, None, actor)?;
                Ok(UpdateAuthorizationResponse { log_index })
            })
        }

        fn set_node_drain<'a>(
            &'a self,
            leader: CoordinatorId,
            node: NodeId,
            _drain: Option<Drain>,
            actor: &'a Actor,
        ) -> BoxFuture<'a, Result<(), ApiError>> {
            Box::pin(async move {
                self.record_node(leader, node, actor)?;
                Ok(())
            })
        }

        fn evict_nodes<'a>(
            &'a self,
            leader: CoordinatorId,
            nodes: &'a [NodeId],
            actor: &'a Actor,
        ) -> BoxFuture<'a, Result<(), ApiError>> {
            Box::pin(async move {
                for node in nodes {
                    self.record_node(leader, *node, actor)?;
                }
                Ok(())
            })
        }

        fn update_job_metadata<'a>(
            &'a self,
            leader: CoordinatorId,
            job: JobId,
            _update: &'a JobMetadataUpdate,
            actor: &'a Actor,
        ) -> BoxFuture<'a, Result<u64, ApiError>> {
            Box::pin(async move { self.record(leader, Some(job), actor) })
        }
    }

    /// The actor every write test proposes as: a bearer-authenticated
    /// principal with a group, and neither implicit-admin flag set.
    ///
    /// Deliberately not an implicit admin — these tests are about the write
    /// path, and an actor that is authorized for everything would hide a
    /// dropped actor rather than expose one. The `FakeConsensus` applies
    /// nothing, so no binding is needed for them to reach `propose`.
    fn test_actor() -> Actor {
        Actor {
            principal: "user-42".to_string(),
            groups: vec!["batch-users".to_string()],
            operator_cert: false,
            auth_disabled: false,
        }
    }

    fn submit_request(job: JobId) -> dto::JobSubmission {
        dto::JobSubmission {
            image: "busybox".to_string(),
            requests: dto::Resources {
                cpu_millis: 1000,
                memory_bytes: 0,
                disk_bytes: 0,
            },
            priority: PriorityClass(0),
            max_runtime_seconds: None,
            quota_entity: QuotaEntityRef::Id(coppice_core::id::QuotaEntityId::new()),
            retry: None,
            job,
            command: vec!["run".to_string()],
            entrypoint: None,
            metadata: Default::default(),
            env: Default::default(),
            preemption: None,
        }
    }

    #[tokio::test]
    async fn accepted_submit_echoes_the_client_minted_job() {
        let cp = control_plane(ProposeOutcome::Accepted);
        let job = JobId::new();
        let response = cp
            .submit_one(submit_request(job), test_actor())
            .await
            .expect("accepted");
        assert_eq!(response.job, job);
        assert!(response.log_index > 0);
    }

    // ---- Submissions of many jobs (ADR 0048) ------------------------------

    fn submission(jobs: Vec<dto::JobSubmission>) -> SubmitJobsRequest {
        SubmitJobsRequest { jobs }
    }

    /// `(job, status, code)` per outcome, for compact assertions.
    fn statuses(response: &SubmitJobsResponse) -> Vec<(JobId, dto::JobStatus, Option<String>)> {
        response
            .jobs
            .iter()
            .map(|o| (o.job, o.status, o.code.clone()))
            .collect()
    }

    fn code(c: &str) -> Option<String> {
        Some(c.to_string())
    }

    /// Every proposed `SubmitJobs`, as the job ids it carried.
    fn proposed_chunks(consensus: &FakeConsensus) -> Vec<Vec<JobId>> {
        consensus
            .proposed()
            .iter()
            .map(|c| match c {
                Command::SubmitJobs(s) => s.jobs.iter().map(|j| j.job.id).collect(),
                other => panic!("expected only submissions, got {other:?}"),
            })
            .collect()
    }

    #[tokio::test]
    async fn a_small_submission_is_one_command_with_every_job_in_order() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let ids: Vec<JobId> = (0..3).map(|_| JobId::new()).collect();
        let response = cp
            .submit_jobs(
                submission(ids.iter().map(|&id| submit_request(id)).collect()),
                test_actor(),
            )
            .await
            .expect("understood");
        assert_eq!(
            statuses(&response),
            ids.iter()
                .map(|&id| (id, dto::JobStatus::Submitted, None))
                .collect::<Vec<_>>()
        );
        assert_eq!(proposed_chunks(&consensus), vec![ids]);
        match &consensus.proposed()[0] {
            Command::SubmitJobs(s) => assert_eq!(s.actor, Some(test_actor())),
            other => panic!("{other:?}"),
        }
    }

    /// The leader splits a submission into commands of at most
    /// `MAX_JOBS_PER_COMMAND` jobs, in order (ADR 0048), and the response
    /// merges their outcomes with the last command's index.
    #[tokio::test]
    async fn a_large_submission_is_split_into_capped_commands_in_order() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let total = 2 * MAX_JOBS_PER_COMMAND + 5;
        let ids: Vec<JobId> = (0..total).map(|_| JobId::new()).collect();
        let response = cp
            .submit_jobs(
                submission(ids.iter().map(|&id| submit_request(id)).collect()),
                test_actor(),
            )
            .await
            .expect("understood");
        let chunks = proposed_chunks(&consensus);
        assert_eq!(
            chunks.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![MAX_JOBS_PER_COMMAND, MAX_JOBS_PER_COMMAND, 5]
        );
        assert_eq!(chunks.concat(), ids, "every job, once, in request order");
        assert!(response
            .jobs
            .iter()
            .all(|o| o.status == dto::JobStatus::Submitted));
        // FakeConsensus numbers proposals from 1: the third is the last.
        assert_eq!(response.log_index, 3);
    }

    /// The byte cap splits too: jobs that fit the count cap but not the
    /// per-entry byte cap go in more commands, each within it.
    #[tokio::test]
    async fn bulky_jobs_are_split_by_encoded_size() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let jobs: Vec<_> = (0..8)
            .map(|_| {
                let mut job = submit_request(JobId::new());
                job.image = "x".repeat(MAX_SUBMISSION_COMMAND_BYTES / 3);
                job
            })
            .collect();
        cp.submit_jobs(submission(jobs), test_actor())
            .await
            .expect("understood");
        let proposed = consensus.proposed();
        assert!(proposed.len() >= 3, "{} commands", proposed.len());
        for command in proposed {
            let encoded = coppice_proto::convert::command_to_pb(&command, 0).encoded_len();
            assert!(encoded <= MAX_SUBMISSION_COMMAND_BYTES, "{encoded} bytes");
        }
    }

    /// The actor rides every command, and its groups come from an OIDC
    /// claim with no fixed bound: the byte budget is measured from it, so a
    /// heavily grouped actor still never makes a command over the cap.
    #[tokio::test]
    async fn a_heavily_grouped_actor_still_keeps_every_command_under_the_cap() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let mut actor = test_actor();
        actor
            .groups
            .extend((0..4_000).map(|i| format!("group-with-a-longish-name-{i}")));
        // Bind a submitter to one of them so the jobs are admitted.
        let mut state = state_with_priorities(&[0]);
        state.bindings.push(coppice_state::Binding {
            subject: coppice_state::Subject::Group("group-with-a-longish-name-0".into()),
            role: coppice_state::Role::Submitter,
            scope: None,
        });
        publisher.publish_now(&state, 1);
        let jobs: Vec<_> = (0..12)
            .map(|_| {
                let mut job = submit_request(JobId::new());
                job.image = "x".repeat(MAX_SUBMISSION_COMMAND_BYTES / 10);
                job
            })
            .collect();
        let response = cp
            .submit_jobs(submission(jobs), actor)
            .await
            .expect("understood");
        assert!(response
            .jobs
            .iter()
            .all(|o| o.status == dto::JobStatus::Submitted));
        for command in consensus.proposed() {
            let encoded = coppice_proto::convert::command_to_pb(&command, 0).encoded_len();
            assert!(
                encoded <= MAX_SUBMISSION_COMMAND_BYTES,
                "{encoded} bytes, over the {MAX_SUBMISSION_COMMAND_BYTES}-byte cap"
            );
        }
    }

    #[tokio::test]
    async fn a_job_too_large_for_one_entry_is_refused_and_the_rest_go_ahead() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let small = submit_request(JobId::new());
        let mut huge = submit_request(JobId::new());
        huge.image = "x".repeat(MAX_SUBMISSION_COMMAND_BYTES);
        let (small_id, huge_id) = (small.job, huge.job);
        let response = cp
            .submit_jobs(submission(vec![huge, small]), test_actor())
            .await
            .expect("understood");
        assert_eq!(
            statuses(&response),
            vec![
                (huge_id, dto::JobStatus::Refused, code("INVALID_ARGUMENT")),
                (small_id, dto::JobStatus::Submitted, None),
            ]
        );
        assert_eq!(proposed_chunks(&consensus), vec![vec![small_id]]);
    }

    #[tokio::test]
    async fn an_empty_or_oversized_submission_is_invalid_as_a_whole() {
        let cp = control_plane(ProposeOutcome::Accepted);
        assert!(matches!(
            cp.submit_jobs(submission(Vec::new()), test_actor()).await,
            Err(ApiError::Invalid(_))
        ));
        let too_many = (0..=MAX_JOBS_PER_SUBMISSION)
            .map(|_| submit_request(JobId::new()))
            .collect();
        match cp.submit_jobs(submission(too_many), test_actor()).await {
            Err(ApiError::Invalid(m)) => assert!(m.contains("4096"), "{m}"),
            other => panic!("expected the count refusal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn malformed_jobs_and_repeated_ids_are_refused_and_the_rest_go_ahead() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let ids: Vec<JobId> = (0..4).map(|_| JobId::new()).collect();
        let mut jobs: Vec<_> = ids.iter().map(|&id| submit_request(id)).collect();
        jobs[1].command.clear();
        jobs[3].max_runtime_seconds = Some(0);
        jobs.push(submit_request(ids[0]));
        let response = cp
            .submit_jobs(submission(jobs), test_actor())
            .await
            .expect("understood");
        let invalid = code("INVALID_ARGUMENT");
        assert_eq!(
            statuses(&response),
            vec![
                (ids[0], dto::JobStatus::Submitted, None),
                (ids[1], dto::JobStatus::Refused, invalid.clone()),
                (ids[2], dto::JobStatus::Submitted, None),
                (ids[3], dto::JobStatus::Refused, invalid.clone()),
                (ids[0], dto::JobStatus::Refused, invalid),
            ]
        );
        assert_eq!(proposed_chunks(&consensus), vec![vec![ids[0], ids[2]]]);
    }

    #[tokio::test]
    async fn jobs_naming_missing_paths_are_refused_behind_one_barrier() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index(1); // the index the publisher seeded
        let jobs = vec![
            submit_request(JobId::new()),
            submit_by_path("acme/eng"),
            submit_request(JobId::new()),
            submit_by_path("acme/ops"),
        ];
        let ids: Vec<JobId> = jobs.iter().map(|j| j.job).collect();
        let response = cp
            .submit_jobs(submission(jobs), test_actor())
            .await
            .expect("understood");
        let rejected = code("REJECTED");
        assert_eq!(
            statuses(&response),
            vec![
                (ids[0], dto::JobStatus::Submitted, None),
                (ids[1], dto::JobStatus::Refused, rejected.clone()),
                (ids[2], dto::JobStatus::Submitted, None),
                (ids[3], dto::JobStatus::Refused, rejected),
            ]
        );
        assert!(response.jobs[1]
            .message
            .as_deref()
            .unwrap()
            .contains("acme/eng"));
        assert_eq!(proposed_chunks(&consensus), vec![vec![ids[0], ids[2]]]);
    }

    /// Submit authority is judged per job on the leader (ADR 0048): a job
    /// charging an entity the actor may not submit to is refused as that
    /// job's outcome, and the jobs it may charge still go ahead.
    #[tokio::test]
    async fn a_job_the_actor_may_not_charge_is_refused_on_its_own() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        // The grant covers the child `acme/eng` and nothing above it, so the
        // actor may charge the child but not the root `acme`.
        let (denied, allowed) = (QuotaEntityId::new(), QuotaEntityId::new());
        let mut state = state_with_tree(denied, Some(allowed));
        state.bindings = vec![coppice_state::Binding {
            subject: coppice_state::Subject::Group("batch-users".into()),
            role: coppice_state::Role::Submitter,
            scope: Some(allowed),
        }];
        publisher.publish_now(&state, 1);
        consensus.set_read_index(1);
        let mut ok = submit_request(JobId::new());
        ok.quota_entity = QuotaEntityRef::Id(allowed);
        let mut refused = submit_request(JobId::new());
        refused.quota_entity = QuotaEntityRef::Id(denied);
        let (ok_id, refused_id) = (ok.job, refused.job);
        let response = cp
            .submit_jobs(submission(vec![ok, refused]), test_actor())
            .await
            .expect("understood");
        assert_eq!(
            statuses(&response),
            vec![
                (ok_id, dto::JobStatus::Submitted, None),
                (
                    refused_id,
                    dto::JobStatus::Refused,
                    code("PERMISSION_DENIED")
                ),
            ]
        );
        assert_eq!(proposed_chunks(&consensus), vec![vec![ok_id]]);
    }

    /// Apply's own per-job refusals come back as those jobs' outcomes.
    #[tokio::test]
    async fn an_apply_side_refusal_is_that_jobs_outcome() {
        let ids: Vec<JobId> = (0..2).map(|_| JobId::new()).collect();
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let response = cp
            .submit_jobs(
                submission(ids.iter().map(|&id| submit_request(id)).collect()),
                test_actor(),
            )
            .await
            .expect("understood");
        // The fake reports every job submitted; the mapping of apply's own
        // outcomes is what this pins, via the real enum.
        assert_eq!(response.jobs.len(), 2);
        let _ = consensus;
        let reason = coppice_state::RejectionReason::SubmitSpecMismatch(ids[1]);
        let mapped = JobOutcome::refused(
            ids[1],
            ItemFault::Rejected(RejectionKind::of(&reason)),
            reason.to_string(),
        );
        assert_eq!(mapped.code.as_deref(), Some("REJECTED"));
        let denied = coppice_state::RejectionReason::PermissionDenied("no".into());
        assert_eq!(
            JobOutcome::refused(ids[0], ItemFault::Rejected(RejectionKind::of(&denied)), "")
                .code
                .as_deref(),
            Some("PERMISSION_DENIED")
        );
    }

    /// Apply's own per-job outcomes — refusals and idempotent repeats — are
    /// merged back onto the right request indexes across several commands,
    /// and a resend of the whole submission resolves every job again
    /// (ADR 0048).
    #[tokio::test]
    async fn real_apply_outcomes_merge_back_across_commands_and_a_resend_is_safe() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let acme = QuotaEntityId::new();
        let state = state_with_tree(acme, None);
        publisher.publish_now(&state, 1);
        consensus.apply_for_real(state);

        // Jobs charging an id the state does not hold pass admission (an id
        // is taken as given there) and are refused by apply — one in each of
        // the three commands this submission becomes.
        let missing = [5, MAX_JOBS_PER_COMMAND + 2, 2 * MAX_JOBS_PER_COMMAND + 1];
        let total = 2 * MAX_JOBS_PER_COMMAND + 10;
        let jobs: Vec<_> = (0..total)
            .map(|i| {
                let mut job = submit_request(JobId::new());
                job.quota_entity = QuotaEntityRef::Id(if missing.contains(&i) {
                    QuotaEntityId::new()
                } else {
                    acme
                });
                job
            })
            .collect();

        let expect = |fresh: dto::JobStatus| -> Vec<(dto::JobStatus, Option<String>)> {
            (0..total)
                .map(|i| {
                    if missing.contains(&i) {
                        (dto::JobStatus::Refused, code("REJECTED"))
                    } else {
                        (fresh, None)
                    }
                })
                .collect()
        };
        let summary = |r: &SubmitJobsResponse| -> Vec<(dto::JobStatus, Option<String>)> {
            r.jobs.iter().map(|o| (o.status, o.code.clone())).collect()
        };

        let first = cp
            .submit_jobs(submission(jobs.clone()), test_actor())
            .await
            .expect("understood");
        assert_eq!(consensus.proposed().len(), 3, "three commands");
        assert_eq!(summary(&first), expect(dto::JobStatus::Submitted));
        assert_eq!(
            first.jobs.iter().map(|o| o.job).collect::<Vec<_>>(),
            jobs.iter().map(|j| j.job).collect::<Vec<_>>(),
            "outcomes in request order"
        );

        let again = cp
            .submit_jobs(submission(jobs), test_actor())
            .await
            .expect("understood");
        assert_eq!(summary(&again), expect(dto::JobStatus::AlreadySubmitted));
        assert!(again.log_index > first.log_index);
    }

    /// One command rejected whole refuses only its own jobs; the commands
    /// before and after it still commit.
    #[tokio::test]
    async fn a_whole_command_rejection_refuses_only_that_commands_jobs() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.reject_proposal(
            1,
            coppice_state::RejectionReason::InvalidCommand("bad shape".into()),
        );
        let total = 2 * MAX_JOBS_PER_COMMAND + 3;
        let response = cp
            .submit_jobs(
                submission((0..total).map(|_| submit_request(JobId::new())).collect()),
                test_actor(),
            )
            .await
            .expect("understood");
        for (i, outcome) in response.jobs.iter().enumerate() {
            let in_rejected = (MAX_JOBS_PER_COMMAND..2 * MAX_JOBS_PER_COMMAND).contains(&i);
            if in_rejected {
                assert_eq!(outcome.status, dto::JobStatus::Refused, "job {i}");
                assert_eq!(outcome.code.as_deref(), Some("REJECTED"), "job {i}");
            } else {
                assert_eq!(outcome.status, dto::JobStatus::Submitted, "job {i}");
            }
        }
        assert_eq!(consensus.proposed().len(), 3);
    }

    /// A failure before anything committed fails the request as a whole, so
    /// the caller retries (or forwards) it like any other write.
    #[tokio::test]
    async fn a_failure_before_any_commit_fails_the_whole_request() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.time_out_after(0);
        let result = cp
            .submit_jobs(submission(vec![submit_request(JobId::new())]), test_actor())
            .await;
        assert!(
            matches!(result, Err(ApiError::Unavailable(_))),
            "{result:?}"
        );
    }

    /// A failure partway reports what committed and marks the rest unknown;
    /// resending the whole submission is the remedy (ADR 0048).
    #[tokio::test]
    async fn a_failure_partway_reports_the_committed_jobs_and_the_rest_unknown() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.time_out_after(1);
        let total = 2 * MAX_JOBS_PER_COMMAND + 1;
        let ids: Vec<JobId> = (0..total).map(|_| JobId::new()).collect();
        let response = cp
            .submit_jobs(
                submission(ids.iter().map(|&id| submit_request(id)).collect()),
                test_actor(),
            )
            .await
            .expect("partly committed is still an answer");
        let (committed, rest) = response.jobs.split_at(MAX_JOBS_PER_COMMAND);
        assert!(committed
            .iter()
            .all(|o| o.status == dto::JobStatus::Submitted));
        assert!(rest.iter().all(
            |o| o.status == dto::JobStatus::Unknown && o.code.as_deref() == Some("UNAVAILABLE")
        ));
        assert_eq!(response.log_index, 1, "the committed command's index");
        // The third command was never even proposed.
        assert_eq!(consensus.proposed().len(), 2);
    }

    #[tokio::test]
    async fn a_follower_forwards_the_whole_submission_in_one_hop() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);
        let ids: Vec<JobId> = (0..3).map(|_| JobId::new()).collect();
        let response = cp
            .submit_jobs(
                submission(ids.iter().map(|&id| submit_request(id)).collect()),
                test_actor(),
            )
            .await
            .expect("forwarded");
        assert_eq!(response.jobs.iter().map(|o| o.job).collect::<Vec<_>>(), ids);
        assert_eq!(response.log_index, 42);
        assert_eq!(forwarder.calls(), 1, "one hop for the whole submission");
    }

    #[tokio::test]
    async fn submit_with_an_empty_command_is_invalid() {
        let cp = control_plane(ProposeOutcome::Accepted);
        let mut req = submit_request(JobId::new());
        req.command.clear();
        let result = cp.submit_one(req, test_actor()).await;
        assert!(matches!(result, Err(ApiError::Invalid(_))));
    }

    #[tokio::test]
    async fn submit_with_a_malformed_env_is_invalid() {
        // Shape validation, like the empty command above: the request *is*
        // the map that would be stored, so the verdict needs no view and a
        // client learns which limit it broke without a consensus round trip.
        // Apply re-checks it regardless.
        let cp = control_plane(ProposeOutcome::Accepted);
        let mut req = submit_request(JobId::new());
        req.env.insert("1BAD".to_string(), "v".to_string());
        assert!(matches!(
            cp.submit_one(req, test_actor()).await,
            Err(ApiError::Invalid(_))
        ));

        let cp = control_plane(ProposeOutcome::Accepted);
        let mut req = submit_request(JobId::new());
        req.env.insert("BIG".to_string(), "x".repeat(4097));
        assert!(matches!(
            cp.submit_one(req, test_actor()).await,
            Err(ApiError::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn submit_with_an_unrepresentable_max_runtime_is_invalid() {
        // Rejecting beats saturating: accepting this and storing `Duration::MAX`
        // would run the job to a limit ~292 000 years short of the one asked
        // for, and report success while doing it.
        let cp = control_plane(ProposeOutcome::Accepted);
        let mut req = submit_request(JobId::new());
        req.max_runtime_seconds = Some(i64::MAX);
        let result = cp.submit_one(req, test_actor()).await;
        assert!(matches!(result, Err(ApiError::Invalid(_))));
    }

    /// The `[preemption]` table's shape (ADR 0044 §1) is judged on any
    /// replica: a signal outside the allowlist, a negative notice.
    #[tokio::test]
    async fn submit_with_a_malformed_preemption_table_is_invalid() {
        for preemption in [
            dto::PreemptionRequest {
                notice_signal: Some("SIGKILL".to_string()),
                ..Default::default()
            },
            dto::PreemptionRequest {
                notice_seconds: Some(-1),
                ..Default::default()
            },
        ] {
            let cp = control_plane(ProposeOutcome::Accepted);
            let mut req = submit_request(JobId::new());
            req.preemption = Some(preemption);
            let result = cp.submit_one(req, test_actor()).await;
            assert!(matches!(result, Err(ApiError::Invalid(_))), "{result:?}");
        }
    }

    /// The notice bounds are policy, so the leader checks them against its
    /// view — behind the barrier — and a notice inside them, or none at all,
    /// is proposed as the client wrote it: apply resolves an absent one.
    #[tokio::test]
    async fn the_leader_checks_the_notice_against_the_policy_bounds() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index(1); // the index the publisher seeded
        let mut req = submit_request(JobId::new());
        req.preemption = Some(dto::PreemptionRequest {
            preemptible: true,
            notice_seconds: Some(301),
            notice_signal: None,
        });
        match cp.submit_one(req, test_actor()).await {
            Err(ApiError::Invalid(m)) => assert!(m.contains("cap"), "{m}"),
            other => panic!("expected Invalid, got {other:?}"),
        }
        assert!(consensus.proposed().is_empty(), "nothing proposed");

        for (notice_seconds, expected) in
            [(Some(120), Some(Duration::from_secs(120))), (None, None)]
        {
            let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
            let mut req = submit_request(JobId::new());
            req.preemption = Some(dto::PreemptionRequest {
                preemptible: true,
                notice_seconds,
                notice_signal: Some("SIGTERM".to_string()),
            });
            cp.submit_one(req, test_actor()).await.expect("accepted");
            let (_, job) = only_proposed_job(&consensus);
            assert_eq!(
                job.preemption,
                PreemptionSpec {
                    preemptible: true,
                    notice: expected,
                    notice_signal: NoticeSignal::Sigterm,
                }
            );
        }
    }

    /// A retry of an already-committed submission is not refused on the
    /// notice bounds: they may have moved since the original was admitted
    /// (ADR 0044 §1), and apply judges a retry on identity alone.
    #[tokio::test]
    async fn a_committed_retry_is_not_refused_on_the_notice_bounds() {
        use coppice_core::resource::Resources;
        let (consensus, mut publisher) = FakeConsensus::new(ProposeOutcome::Accepted);
        let job = JobId::new();
        let mut state = state_with_priorities(&[0]);
        state.jobs.insert(
            job,
            crate::test_support::job_record(job, "busybox", Resources::default(), None),
        );
        publisher.publish_now(&state, 1);
        let views = consensus.views();
        let consensus = Arc::new(consensus);
        let cp = CoordinatorControlPlane::new(Arc::clone(&consensus), views, ClusterId::new());
        consensus.set_read_index(1);

        // 301 s is over the cap (300 s), as a floor raised past the original
        // notice would leave it.
        let preemption = Some(dto::PreemptionRequest {
            preemptible: true,
            notice_seconds: Some(301),
            notice_signal: None,
        });
        let mut retry = submit_request(job);
        retry.preemption = preemption.clone();
        cp.submit_one(retry, test_actor()).await.expect("proposed");
        assert_eq!(consensus.proposed().len(), 1, "reached apply");

        // The same notice on a fresh id is still refused.
        let mut fresh = submit_request(JobId::new());
        fresh.preemption = preemption;
        let result = cp.submit_one(fresh, test_actor()).await;
        assert!(matches!(result, Err(ApiError::Invalid(_))), "{result:?}");
        assert_eq!(consensus.proposed().len(), 1, "nothing more proposed");
    }

    /// ADR 0026 as amended: a job id that is not a UUIDv7 is refused as
    /// request shape, before any view is consulted or anything proposed.
    #[tokio::test]
    async fn a_non_v7_job_id_is_invalid() {
        for raw in [uuid::Uuid::new_v4(), uuid::Uuid::from_u128(1)] {
            let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
            let result = cp
                .submit_one(submit_request(JobId(raw)), test_actor())
                .await;
            match result {
                Err(ApiError::Invalid(m)) => assert!(m.contains("UUIDv7"), "{m}"),
                other => panic!("expected Invalid, got {other:?}"),
            }
            assert!(consensus.proposed().is_empty(), "nothing proposed");
        }
    }

    /// A fresh id outside the admission window is refused by the leader,
    /// behind the barrier; inside it, the command carries the very
    /// `submitted_at` the window was judged against, for apply to re-check.
    #[tokio::test]
    async fn the_leader_checks_a_fresh_id_against_the_admission_window() {
        use coppice_core::id::{JOB_ID_MAX_AGE, JOB_ID_MAX_AHEAD};
        let now = Timestamp::now();
        let stale = JobId::v7_at(
            now.saturating_sub(JOB_ID_MAX_AGE + Duration::from_mins(1)),
            1,
        );
        let ahead = JobId::v7_at(
            now.saturating_add(JOB_ID_MAX_AHEAD + Duration::from_mins(1)),
            2,
        );
        for (job, needle) in [(stale, "ago"), (ahead, "future")] {
            let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
            consensus.set_read_index(1);
            match cp.submit_one(submit_request(job), test_actor()).await {
                Err(ApiError::Invalid(m)) => assert!(m.contains(needle), "{m}"),
                other => panic!("expected Invalid, got {other:?}"),
            }
            assert!(consensus.proposed().is_empty(), "nothing proposed");
        }

        // Hours old but inside the window: a long retry loop still lands.
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let job = JobId::v7_at(now.saturating_sub(Duration::from_hours(6)), 3);
        cp.submit_one(submit_request(job), test_actor())
            .await
            .expect("accepted");
        let (submit, job) = only_proposed_job(&consensus);
        assert_eq!(job.id.check_fresh(submit.submitted_at), Ok(()));
    }

    /// A retry of an already-committed submission is never refused on its
    /// id's age: apply resolves it by identity however long it took.
    #[tokio::test]
    async fn a_committed_retry_is_not_refused_on_the_id_window() {
        use coppice_core::id::JOB_ID_MAX_AGE;
        use coppice_core::resource::Resources;
        let (consensus, mut publisher) = FakeConsensus::new(ProposeOutcome::Accepted);
        let job = JobId::v7_at(
            Timestamp::now().saturating_sub(JOB_ID_MAX_AGE + Duration::from_hours(1)),
            1,
        );
        let mut state = state_with_priorities(&[0]);
        state.jobs.insert(
            job,
            crate::test_support::job_record(job, "busybox", Resources::default(), None),
        );
        publisher.publish_now(&state, 1);
        let views = consensus.views();
        let consensus = Arc::new(consensus);
        let cp = CoordinatorControlPlane::new(Arc::clone(&consensus), views, ClusterId::new());
        consensus.set_read_index(1);

        cp.submit_one(submit_request(job), test_actor())
            .await
            .expect("proposed");
        assert_eq!(consensus.proposed().len(), 1, "reached apply");
    }

    /// A command apply refused as a whole (only its shape can do that) is
    /// reported as each of its jobs refused, with the reason — never as a
    /// request-level error, since the request itself was understood.
    #[tokio::test]
    async fn a_whole_command_rejection_refuses_each_of_its_jobs() {
        let reason = coppice_state::RejectionReason::InvalidCommand("bad shape".into());
        let cp = control_plane(ProposeOutcome::Rejected(reason));
        let result = cp
            .submit_one(submit_request(JobId::new()), test_actor())
            .await;
        assert!(
            matches!(
                result,
                Err(ApiError::ForwardedRejection {
                    kind: RejectionKind::Other,
                    ref reason,
                }) if reason.contains("bad shape")
            ),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn not_leader_submit_without_a_forwarder_still_redirects_without_a_fake_hint() {
        // The ADR 0038 fallback, and the pre-0038 behaviour unchanged: with
        // no forwarding seam attached there is nowhere to send the write, so
        // the client gets the redirect. The raft CoordinatorId is not a
        // dialable client address, so it must not leak into the hint (which
        // the HTTP layer would render as a retry target).
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)));
        let result = cp
            .submit_one(submit_request(JobId::new()), test_actor())
            .await;
        assert!(matches!(
            result,
            Err(ApiError::NotLeader { leader_hint: None })
        ));
    }

    #[tokio::test]
    async fn a_write_with_no_leader_to_forward_to_is_not_forwarded() {
        // An election in progress: the propose names no leader, so even a
        // plane with a seam attached has no target. Forwarding must not be
        // attempted (the fake would answer, and answering here would mean
        // guessing at a leader).
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(99));
        let cp = control_plane(ProposeOutcome::NotLeader(None))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);
        let result = cp
            .submit_one(submit_request(JobId::new()), test_actor())
            .await;
        assert!(matches!(
            result,
            Err(ApiError::NotLeader { leader_hint: None })
        ));
        assert_eq!(forwarder.calls(), 0, "nothing to forward to");
    }

    #[tokio::test]
    async fn a_follower_forwards_the_submission_and_serves_the_leaders_answer() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let job = JobId::new();
        let response = cp
            .submit_one(submit_request(job), test_actor())
            .await
            .expect("forwarded");
        // The leader's apply index, not one this replica made up, and the
        // client's own job id back.
        assert_eq!(response.log_index, 42);
        assert_eq!(response.job, job);
        // Forwarded to the leader the failed propose named — the one thing
        // `ConsensusError::NotLeader`'s id is now load-bearing for.
        assert_eq!(forwarder.leaders(), vec![7]);
    }

    #[tokio::test]
    async fn a_leader_that_has_moved_on_ends_the_hop_at_the_redirect() {
        // Single hop (ADR 0038): the coordinator this write was forwarded to
        // is no longer the leader, and says so. The follower surfaces its
        // ordinary redirect rather than chasing a second hop.
        let forwarder = FakeForwarder::answering(ForwardAnswer::NotLeader);
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);
        let result = cp
            .submit_one(submit_request(JobId::new()), test_actor())
            .await;
        assert!(matches!(
            result,
            Err(ApiError::NotLeader { leader_hint: None })
        ));
        assert_eq!(forwarder.calls(), 1, "exactly one hop");
    }

    #[tokio::test]
    async fn a_forwarding_timeout_is_reported_as_retriable_and_never_as_success() {
        // The outcome is genuinely unknown — the write may have committed —
        // so the one thing that must not happen is an `Ok`. `Unavailable` is
        // the "did not resolve to a replicated decision" answer, which is
        // exactly what a local propose timeout already produces.
        let forwarder = FakeForwarder::answering(ForwardAnswer::Timeout);
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);
        let result = cp
            .submit_one(submit_request(JobId::new()), test_actor())
            .await;
        match result {
            Err(ApiError::Unavailable(message)) => {
                assert!(message.contains("unknown"), "{message}");
            }
            other => panic!("a lost forwarding hop must be retriable, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn retrying_after_an_unknown_forwarding_outcome_lands_on_the_same_job() {
        // The idempotency contract that makes the retriable error above safe
        // to act on (ADR 0026): the client re-sends the *identical* request,
        // including its own job id, and the leader's apply resolves the
        // repeat as an accepted no-op. Nothing on the forwarding path mints
        // an id or rewrites the request, so the retry cannot become a second
        // job — which is what this asserts by watching what crossed the hop.
        let forwarder = FakeForwarder::answering(ForwardAnswer::Timeout);
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let job = JobId::new();
        let request = submit_request(job);
        let first = cp.submit_one(request.clone(), test_actor()).await;
        assert!(matches!(first, Err(ApiError::Unavailable(_))));

        // The retry: same request, same id. The leader has it now.
        forwarder.answer(ForwardAnswer::Applied(7));
        let second = cp
            .submit_one(request, test_actor())
            .await
            .expect("the retry resolves");
        assert_eq!(second.job, job);
        assert_eq!(
            forwarder.jobs(),
            vec![job, job],
            "both hops carried the client's id, unchanged"
        );
    }

    #[tokio::test]
    async fn a_rejection_from_the_leader_stays_a_rejection() {
        // Apply refused it on the leader; the client must still see the 409,
        // not a redirect and not a server fault.
        let forwarder =
            FakeForwarder::answering(ForwardAnswer::Rejected("job already exists".to_string()));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);
        let result = cp
            .submit_one(submit_request(JobId::new()), test_actor())
            .await;
        match result {
            Err(ApiError::ForwardedRejection { reason, .. }) => {
                assert_eq!(reason, "job already exists")
            }
            other => panic!("expected a relayed rejection, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_follower_forwards_aborts_and_quota_upserts_too() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(11));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let job = JobId::new();
        let response = cp
            .abort_jobs(abort_request(&[job], Some("done with it")), test_actor())
            .await
            .expect("forwarded abort");
        assert_eq!(response.log_index, 11);
        assert_eq!(response.jobs, vec![AbortOutcome::accepted(job)]);

        let response = cp
            .configure_quota_entity(
                configure_request(coppice_core::id::QuotaEntityId::new()),
                test_actor(),
            )
            .await
            .expect("forwarded upsert");
        assert_eq!(response.log_index, 11);
        assert_eq!(response.path, LEADER_COMPUTED_PATH, "relayed, not computed");
        assert_eq!(forwarder.calls(), 2);
    }

    /// The ADR 0041 node writes forward like every other client write.
    /// Checks the forwarded target and actor specifically: either one being
    /// wrong still answers 200 to the client, so a status-code check alone
    /// would not catch it.
    #[tokio::test]
    async fn a_follower_forwards_node_drains_and_removals_too() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(11));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let drained = NodeId::new();
        let removed = NodeId::new();
        cp.set_node_drain(
            SetNodeDrainRequest {
                node: drained,
                drain: true,
                deadline: None,
            },
            test_actor(),
        )
        .await
        .expect("forwarded drain");
        cp.evict_node(EvictNodeRequest { node: removed }, test_actor())
            .await
            .expect("forwarded removal");

        assert_eq!(forwarder.nodes(), vec![drained, removed]);
        assert_eq!(forwarder.leaders(), vec![7, 7]);
        assert_eq!(forwarder.actors(), vec![test_actor(), test_actor()]);
    }

    /// A rejection the leader classified as `UnknownNode` must survive the
    /// hop as that, not as an unlabelled generic rejection.
    #[tokio::test]
    async fn an_unknown_node_rejection_keeps_its_classification_across_the_hop() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::RejectedAs(
            coppice_api::RejectionKind::UnknownNode,
            "node not found".to_string(),
        ));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let result = cp
            .set_node_drain(
                SetNodeDrainRequest {
                    node: NodeId::new(),
                    drain: true,
                    deadline: None,
                },
                test_actor(),
            )
            .await;
        match result {
            Err(ApiError::ForwardedRejection { kind, reason }) => {
                assert_eq!(kind, coppice_api::RejectionKind::UnknownNode);
                assert_eq!(reason, "node not found");
            }
            other => panic!("expected a relayed rejection, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn validation_is_refused_locally_and_never_forwarded() {
        // A follower is not a proxy: a request that cannot be valid anywhere
        // is refused here, before a hop is spent on it. Only whole-request
        // shape qualifies (ADR 0048): a malformed *job* is one outcome of a
        // request the leader answers in full, so it is forwarded with it.
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(1));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);
        assert!(matches!(
            cp.submit_jobs(SubmitJobsRequest { jobs: Vec::new() }, test_actor())
                .await,
            Err(ApiError::Invalid(_))
        ));
        assert_eq!(forwarder.calls(), 0);
    }

    /// A submission at a priority the seeded policy has no multiplier for —
    /// the shape of a request a *lagging* replica cannot judge, because the
    /// class may have been added by a policy update it has not applied yet.
    fn submit_at_an_unconfigured_priority() -> dto::JobSubmission {
        let mut req = submit_request(JobId::new());
        req.priority = PriorityClass(5);
        req
    }

    #[tokio::test]
    async fn a_follower_forwards_a_priority_its_own_view_does_not_know_yet() {
        // The finding this gate exists for: the multiplier table is
        // replicated, so a follower behind a policy update that added
        // priority 5 sees no multiplier for it. Judging that locally would
        // refuse — with INVALID_ARGUMENT, which tells the client to change
        // the request — a submission the leader would accept. It goes to the
        // leader instead, which owns the authoritative table.
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let response = cp
            .submit_one(submit_at_an_unconfigured_priority(), test_actor())
            .await
            .expect("forwarded, not refused");
        assert_eq!(response.log_index, 42);
        assert_eq!(forwarder.leaders(), vec![7]);
    }

    #[tokio::test]
    async fn an_unconfigured_priority_is_still_invalid_on_the_leader() {
        // The converse, and the reason the check is deferred rather than
        // dropped: on the replica that *is* authoritative, an unknown
        // priority is a genuinely malformed request and still gets the 400.
        //
        // Authoritative here means all three agree: the status watch says
        // leader, the read barrier resolves (so leadership is confirmed, not
        // merely cached), and the published view has reached that barrier and
        // still has no such class.
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index(1); // the index the publisher seeded
        let cp = cp.with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let result = cp
            .submit_one(submit_at_an_unconfigured_priority(), test_actor())
            .await;
        assert!(matches!(result, Err(ApiError::Invalid(_))), "{result:?}");
        assert_eq!(forwarder.calls(), 0, "the leader forwards nothing");
    }

    #[tokio::test]
    async fn a_stale_leader_status_never_turns_a_missing_multiplier_into_invalid() {
        // The TOCTOU the read barrier exists for. The status watch is a
        // *cached* fact: it still says `Leader` here, but leadership has
        // already moved to 7. Trusting it would render the one verdict that
        // cannot be walked back — INVALID_ARGUMENT, "change your request" —
        // from a view that is now a follower's, vetoing a submission the real
        // leader would accept. `read_index` is leader-only, so it reveals the
        // move and the write forwards, exactly as if the watch had been
        // current all along.
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index_outcome(ReadIndexOutcome::NotLeader(Some(7)));
        let cp = cp.with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let response = cp
            .submit_one(submit_at_an_unconfigured_priority(), test_actor())
            .await
            .expect("forwarded, not refused");
        assert_eq!(response.log_index, 42);
        assert_eq!(forwarder.leaders(), vec![7], "forwarded to the real leader");
    }

    #[tokio::test]
    async fn the_barrier_waits_for_the_class_that_was_committed_but_not_yet_applied() {
        // Leadership is genuine, but this replica's published view is behind
        // the barrier — and the policy update that added priority 5 is in
        // exactly that gap. Judging on `latest()` would refuse a class the
        // linearized state already has; waiting for the barrier index finds
        // it and the submission proposes normally.
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index(5);

        let (result, ()) = tokio::join!(
            cp.submit_one(submit_at_an_unconfigured_priority(), test_actor()),
            {
                // `join!` polls the submission first, so by the time this runs it
                // is parked in `at_least(5)`. This is the apply catching up under
                // it — no sleeping, no spawning, nothing to flake.
                let publisher = &mut publisher;
                async move { publisher.publish_now(&state_with_priorities(&[0, 5]), 5) }
            }
        );

        let response = result.expect("accepted once the view caught up");
        assert!(response.log_index > 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_replica_that_cannot_reach_the_barrier_is_unavailable_not_a_verdict() {
        // The bound on the catch-up wait. This replica leads and the barrier
        // resolves, but its apply loop never publishes that far, so it never
        // becomes authoritative about the class. The honest answer is the
        // retriable "cannot judge this", never `Invalid` and never a
        // connection held open for as long as the wedge lasts. The publisher
        // is kept alive on purpose: dropping it would end the wait early with
        // `Shutdown` and test nothing.
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index(99);

        let started = tokio::time::Instant::now();
        match cp
            .submit_one(submit_at_an_unconfigured_priority(), test_actor())
            .await
        {
            Err(ApiError::Unavailable(message)) => {
                assert!(message.contains("barrier"), "{message}");
                assert!(started.elapsed() >= BARRIER_CATCHUP);
            }
            other => panic!("a stalled replica must not render a verdict, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_barrier_that_fails_for_any_other_reason_is_retriable() {
        // Not `NotLeader`, so there is nothing to forward to — but equally
        // not a statement about the request. `Unavailable` says "ask again",
        // which is the only thing this replica knows.
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index_outcome(ReadIndexOutcome::Timeout);
        let cp = cp.with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let result = cp
            .submit_one(submit_at_an_unconfigured_priority(), test_actor())
            .await;
        assert!(
            matches!(result, Err(ApiError::Unavailable(_))),
            "{result:?}"
        );
        assert_eq!(forwarder.calls(), 0);
    }

    #[tokio::test]
    async fn a_follower_with_no_leader_redirects_rather_than_refusing_the_priority() {
        // Mid-election there is nothing to forward to, but that does not make
        // this replica's view authoritative: the answer is the redirect
        // ("ask again"), never `Invalid` ("change your request").
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let cp = control_plane(ProposeOutcome::NotLeader(None))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let result = cp
            .submit_one(submit_at_an_unconfigured_priority(), test_actor())
            .await;
        assert!(
            matches!(result, Err(ApiError::NotLeader { leader_hint: None })),
            "{result:?}"
        );
        assert_eq!(forwarder.calls(), 0, "no leader to forward to");
    }

    #[tokio::test]
    async fn read_state_never_reports_applied_ahead_of_committed() {
        // FakeConsensus pins status at known_committed = 0 while its
        // publisher has published applied index 1 — the exact skew the
        // post-resolve clamp exists for.
        let cp = control_plane(ProposeOutcome::Accepted);
        let view = cp
            .read_state(ReadOptions {
                consistency: Consistency::Bounded,
                min_index: None,
            })
            .await
            .expect("bounded read");
        assert_eq!(view.applied_index(), 1);
        assert!(view.committed_index() >= view.applied_index());
    }

    fn abort_request(jobs: &[JobId], reason: Option<&str>) -> AbortJobsRequest {
        AbortJobsRequest {
            jobs: jobs
                .iter()
                .map(|&job| dto::JobAbortRequest {
                    job,
                    reason: reason.map(str::to_string),
                })
                .collect(),
        }
    }

    /// Publish a state holding `jobs`, queued, submitted by the test actor
    /// (so ownership lets it abort them), alongside the usual priorities and
    /// bindings.
    fn publish_jobs(publisher: &mut coppice_consensus::ViewPublisher, jobs: &[JobId]) {
        let mut state = state_with_priorities(&[0]);
        for &job in jobs {
            let mut record = crate::test_support::job_record(
                job,
                "img",
                coppice_core::resource::Resources::default(),
                None,
            );
            record.spec.submitted_by = Some(test_actor().principal);
            state.jobs.insert(job, record);
        }
        publisher.publish_now(&state, 2);
    }

    fn abort_statuses(
        response: &AbortJobsResponse,
    ) -> Vec<(JobId, dto::AbortStatus, Option<String>)> {
        response
            .jobs
            .iter()
            .map(|o| (o.job, o.status, o.code.clone()))
            .collect()
    }

    fn proposed_aborts(consensus: &FakeConsensus) -> Vec<Vec<JobId>> {
        consensus
            .proposed()
            .iter()
            .map(|c| match c {
                Command::AbortJobs(c) => c.jobs.iter().map(|j| j.job).collect(),
                other => panic!("unexpected command {other:?}"),
            })
            .collect()
    }

    /// ADR 0049: each job is judged on its own. Only the jobs that pass the
    /// leader's screen are proposed; a miss is judged behind the barrier and
    /// answered without a log entry, and a malformed item is refused from the
    /// request alone.
    #[tokio::test]
    async fn an_abort_proposes_only_the_jobs_that_pass_and_answers_the_rest() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let [owned, ended, foreign, missing, long] = [(); 5].map(|()| JobId::new());
        publish_jobs(&mut publisher, &[owned, ended, foreign, long]);
        let mut state = consensus.views().latest().state().clone();
        state.jobs.get_mut(&ended).unwrap().state = coppice_core::job::JobState::Succeeded;
        state.jobs.get_mut(&foreign).unwrap().spec.submitted_by = Some("someone-else".into());
        publisher.publish_now(&state, 3);

        let mut request = abort_request(&[owned, ended, foreign, missing, long], None);
        request.jobs[4].reason = Some("x".repeat(MAX_ABORT_REASON_BYTES + 1));
        let response = cp.abort_jobs(request, test_actor()).await.unwrap();
        assert_eq!(
            abort_statuses(&response),
            vec![
                (owned, dto::AbortStatus::Accepted, None),
                (ended, dto::AbortStatus::AlreadyTerminal, None),
                (
                    foreign,
                    dto::AbortStatus::Refused,
                    code("PERMISSION_DENIED")
                ),
                (missing, dto::AbortStatus::NotFound, None),
                (long, dto::AbortStatus::Refused, code("INVALID_ARGUMENT")),
            ]
        );
        assert_eq!(proposed_aborts(&consensus), vec![vec![owned]]);
    }

    #[tokio::test]
    async fn a_large_abort_is_split_into_capped_commands_in_order() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let jobs: Vec<JobId> = (0..300).map(|_| JobId::new()).collect();
        publish_jobs(&mut publisher, &jobs);

        let response = cp
            .abort_jobs(abort_request(&jobs, Some("sweep cancelled")), test_actor())
            .await
            .unwrap();
        assert!(response
            .jobs
            .iter()
            .all(|o| o.status == dto::AbortStatus::Accepted));
        let chunks = proposed_aborts(&consensus);
        assert_eq!(
            chunks.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![MAX_ABORTS_PER_COMMAND, MAX_ABORTS_PER_COMMAND, 44]
        );
        assert_eq!(chunks.concat(), jobs);
    }

    #[tokio::test]
    async fn an_abort_failing_partway_reports_the_committed_jobs_and_the_rest_unknown() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let jobs: Vec<JobId> = (0..200).map(|_| JobId::new()).collect();
        publish_jobs(&mut publisher, &jobs);
        consensus.time_out_after(1);

        let response = cp
            .abort_jobs(abort_request(&jobs, None), test_actor())
            .await
            .unwrap();
        let (committed, rest) = response.jobs.split_at(MAX_ABORTS_PER_COMMAND);
        assert!(committed
            .iter()
            .all(|o| o.status == dto::AbortStatus::Accepted));
        assert!(rest
            .iter()
            .all(|o| o.status == dto::AbortStatus::Unknown
                && o.code.as_deref() == Some("UNAVAILABLE")));
    }

    #[tokio::test]
    async fn an_abort_failing_before_any_commit_fails_whole_and_bad_shapes_are_invalid() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let job = JobId::new();
        publish_jobs(&mut publisher, &[job]);
        consensus.time_out_after(0);
        assert!(matches!(
            cp.abort_jobs(abort_request(&[job], None), test_actor())
                .await,
            Err(ApiError::Unavailable(_))
        ));

        assert!(matches!(
            cp.abort_jobs(abort_request(&[], None), test_actor()).await,
            Err(ApiError::Invalid(_))
        ));
        let over: Vec<JobId> = (0..=coppice_core::job::MAX_JOBS_PER_ABORT)
            .map(|_| JobId::new())
            .collect();
        assert!(matches!(
            cp.abort_jobs(abort_request(&over, None), test_actor())
                .await,
            Err(ApiError::Invalid(_))
        ));
        // A repeated id is malformed as a whole, even forwarded: the leader
        // holds a request to the rules the edge checks.
        match cp
            .abort_jobs(abort_request(&[job, job], None), test_actor())
            .await
        {
            Err(ApiError::Invalid(message)) => assert!(message.contains("more than once")),
            other => panic!("expected a whole-request refusal, got {other:?}"),
        }
    }

    /// A request whose every job is malformed is answered from the request
    /// alone, so a replica that cannot reach a leader still gives the 400s
    /// rather than a redirect.
    #[tokio::test]
    async fn an_abort_with_only_malformed_jobs_needs_no_leader() {
        let cp = control_plane(ProposeOutcome::NotLeader(None));
        let mut request = abort_request(&[JobId::new()], None);
        request.jobs[0].reason = Some("x".repeat(MAX_ABORT_REASON_BYTES + 1));
        let response = cp.abort_jobs(request, test_actor()).await.unwrap();
        assert_eq!(response.jobs[0].status, dto::AbortStatus::Refused);
        assert_eq!(response.jobs[0].code.as_deref(), Some("INVALID_ARGUMENT"));
    }

    /// Apply is the authority: a job that looked abortable to the leader's
    /// screen but had ended, or was gone, by its log position is reported as
    /// apply judged it — and outcomes land on the right request positions
    /// when screen-refused and proposed jobs interleave across commands.
    #[tokio::test]
    async fn apply_outcomes_merge_back_across_commands_in_request_order() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let jobs: Vec<JobId> = (0..MAX_ABORTS_PER_COMMAND + 10)
            .map(|_| JobId::new())
            .collect();
        publish_jobs(&mut publisher, &jobs);
        // What apply sees differs from the screen's view: one job has ended
        // and one was evicted since.
        let ended_at_apply = jobs[3];
        let gone_at_apply = jobs[MAX_ABORTS_PER_COMMAND + 2];
        let mut at_apply = consensus.views().latest().state().clone();
        at_apply.jobs.get_mut(&ended_at_apply).unwrap().state =
            coppice_core::job::JobState::Succeeded;
        at_apply.jobs.remove(&gone_at_apply);
        consensus.apply_for_real(at_apply);

        // Screen-refused jobs sit between proposed ones in both commands.
        let (missing_a, missing_b) = (JobId::new(), JobId::new());
        let mut request = jobs.clone();
        request.insert(1, missing_a);
        request.insert(MAX_ABORTS_PER_COMMAND + 5, missing_b);
        let response = cp
            .abort_jobs(abort_request(&request, None), test_actor())
            .await
            .unwrap();
        assert_eq!(response.jobs.len(), request.len());
        for (position, outcome) in response.jobs.iter().enumerate() {
            assert_eq!(outcome.job, request[position], "position {position}");
            let expected = if [missing_a, missing_b, gone_at_apply].contains(&outcome.job) {
                dto::AbortStatus::NotFound
            } else if outcome.job == ended_at_apply {
                dto::AbortStatus::AlreadyTerminal
            } else {
                dto::AbortStatus::Accepted
            };
            assert_eq!(outcome.status, expected, "position {position}");
        }
        let proposed = proposed_aborts(&consensus);
        assert_eq!(proposed.len(), 2);
        assert_eq!(proposed.concat(), jobs, "screen misses are not proposed");
    }

    /// A command refused whole refuses only its own jobs; an earlier
    /// command's outcomes stand.
    #[tokio::test]
    async fn a_whole_abort_command_rejection_refuses_only_that_commands_jobs() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let jobs: Vec<JobId> = (0..MAX_ABORTS_PER_COMMAND + 3)
            .map(|_| JobId::new())
            .collect();
        publish_jobs(&mut publisher, &jobs);
        consensus.reject_proposal(
            1,
            coppice_state::RejectionReason::InvalidCommand("test".into()),
        );
        let response = cp
            .abort_jobs(abort_request(&jobs, None), test_actor())
            .await
            .unwrap();
        let (first, second) = response.jobs.split_at(MAX_ABORTS_PER_COMMAND);
        assert!(first.iter().all(|o| o.status == dto::AbortStatus::Accepted));
        assert!(second.iter().all(
            |o| o.status == dto::AbortStatus::Refused && o.code.as_deref() == Some("REJECTED")
        ));
    }

    /// A miss on the latest view is not a verdict: a job the view has not
    /// applied yet is judged again behind the barrier, where it is found.
    #[tokio::test]
    async fn a_job_missing_from_a_stale_view_is_found_behind_the_barrier() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let job = JobId::new();
        consensus.set_read_index(2);
        let abort = tokio::spawn(async move {
            let response = cp
                .abort_jobs(abort_request(&[job], None), test_actor())
                .await
                .unwrap();
            (response, cp)
        });
        tokio::task::yield_now().await;
        publish_jobs(&mut publisher, &[job]);
        let (response, _cp) = abort.await.unwrap();
        assert_eq!(response.jobs, vec![AbortOutcome::accepted(job)]);
        assert_eq!(proposed_aborts(&consensus), vec![vec![job]]);
    }

    fn configure_request(entity: coppice_core::id::QuotaEntityId) -> ConfigureQuotaEntityRequest {
        ConfigureQuotaEntityRequest {
            entity,
            parent: None,
            name: "team".to_string(),
            quota_ucu: 1_000_000,
            preemptible: None,
        }
    }

    #[tokio::test]
    async fn accepted_configure_answers_with_the_log_index() {
        let cp = control_plane(ProposeOutcome::Accepted);
        let response = cp
            .configure_quota_entity(
                configure_request(coppice_core::id::QuotaEntityId::new()),
                test_actor(),
            )
            .await
            .expect("accepted");
        assert!(response.log_index > 0);
        assert_eq!(response.path, "team", "a root's path is its name");
    }

    #[tokio::test]
    async fn rejected_configure_maps_to_rejected() {
        // An immutable-field / unknown-parent refusal is a committed-and-
        // refused apply, surfaced as a normal 409, not a server fault.
        let reason = coppice_state::RejectionReason::QuotaEntityImmutable(
            coppice_core::id::QuotaEntityId::new(),
        );
        let cp = control_plane(ProposeOutcome::Rejected(reason));
        let result = cp
            .configure_quota_entity(
                configure_request(coppice_core::id::QuotaEntityId::new()),
                test_actor(),
            )
            .await;
        assert!(matches!(result, Err(ApiError::Rejected(_))));
    }

    #[tokio::test]
    async fn not_leader_configure_without_a_forwarder_still_redirects_without_a_fake_hint() {
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)));
        let result = cp
            .configure_quota_entity(
                configure_request(coppice_core::id::QuotaEntityId::new()),
                test_actor(),
            )
            .await;
        assert!(matches!(
            result,
            Err(ApiError::NotLeader { leader_hint: None })
        ));
    }

    // ---- UpdateJobMetadata (ADR 0042) -------------------------------------

    /// A here-path metadata write: the propose lands, the response echoes
    /// the job and carries a real log index, and the command that reached
    /// consensus carries both the actor and the exact update the caller
    /// asked for — a lost actor here would make the write apply with the
    /// system's own authority instead of the caller's.
    #[tokio::test]
    async fn accepted_metadata_update_proposes_the_actor_and_the_update() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let job = JobId::new();
        let mut metadata = coppice_core::metadata::JobMetadata::new();
        metadata.insert("name".to_string(), "nightly-build".to_string());
        let update = coppice_state::command::JobMetadataUpdate::Replace(metadata.clone());

        let response = cp
            .update_job_metadata(
                UpdateJobMetadataCall {
                    job,
                    update: update.clone(),
                },
                test_actor(),
            )
            .await
            .expect("accepted");
        assert_eq!(response.job, job);
        assert!(response.log_index > 0);

        match &consensus.proposed()[0] {
            Command::UpdateJobMetadata(c) => {
                assert_eq!(c.job, job);
                assert_eq!(c.update, update);
                assert_eq!(c.actor, Some(test_actor()));
            }
            other => panic!("expected an UpdateJobMetadata command, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn rejected_metadata_update_maps_to_rejected() {
        let reason =
            coppice_state::RejectionReason::InvalidJobMetadata("too many keys".to_string());
        let cp = control_plane(ProposeOutcome::Rejected(reason));
        let result = cp
            .update_job_metadata(
                UpdateJobMetadataCall {
                    job: JobId::new(),
                    update: coppice_state::command::JobMetadataUpdate::Replace(
                        coppice_core::metadata::JobMetadata::new(),
                    ),
                },
                test_actor(),
            )
            .await;
        assert!(matches!(result, Err(ApiError::Rejected(_))));
    }

    #[tokio::test]
    async fn not_leader_metadata_update_without_a_forwarder_still_redirects_without_a_fake_hint() {
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)));
        let result = cp
            .update_job_metadata(
                UpdateJobMetadataCall {
                    job: JobId::new(),
                    update: coppice_state::command::JobMetadataUpdate::Replace(
                        coppice_core::metadata::JobMetadata::new(),
                    ),
                },
                test_actor(),
            )
            .await;
        assert!(matches!(
            result,
            Err(ApiError::NotLeader { leader_hint: None })
        ));
    }

    /// A follower forwards a metadata write to the leader the failed propose
    /// named, carrying the caller's own actor and job — the same
    /// forward-and-serve shape every other write has.
    #[tokio::test]
    async fn a_follower_forwards_the_metadata_update_and_serves_the_leaders_answer() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let job = JobId::new();
        let response = cp
            .update_job_metadata(
                UpdateJobMetadataCall {
                    job,
                    update: coppice_state::command::JobMetadataUpdate::Replace(
                        coppice_core::metadata::JobMetadata::new(),
                    ),
                },
                test_actor(),
            )
            .await
            .expect("forwarded");
        assert_eq!(response.job, job);
        assert_eq!(response.log_index, 42);
        assert_eq!(forwarder.leaders(), vec![7]);
        assert_eq!(forwarder.jobs(), vec![job]);
        assert_eq!(forwarder.actors(), vec![test_actor()]);
    }

    /// A rejection the leader classified survives the metadata hop the same
    /// way it does every other forwarded write (ADR 0038).
    #[tokio::test]
    async fn a_classified_rejection_survives_the_metadata_hop() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::RejectedAs(
            coppice_api::RejectionKind::PermissionDenied,
            "not the job's owner".to_string(),
        ));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let result = cp
            .update_job_metadata(
                UpdateJobMetadataCall {
                    job: JobId::new(),
                    update: coppice_state::command::JobMetadataUpdate::Replace(
                        coppice_core::metadata::JobMetadata::new(),
                    ),
                },
                test_actor(),
            )
            .await;
        match result {
            Err(ApiError::ForwardedRejection { kind, reason }) => {
                assert_eq!(kind, coppice_api::RejectionKind::PermissionDenied);
                assert_eq!(reason, "not the job's owner");
            }
            other => panic!("expected a relayed rejection, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn job_timeline_without_a_fanout_is_honestly_empty() {
        // No ring attached (the plane is built without `with_derived`): the
        // honest answer is floor at everything applied (the publisher seeded
        // index 1), no events, no continuation.
        let cp = control_plane(ProposeOutcome::Accepted);
        let window = cp.job_timeline(JobId::new(), None, 100).await;
        assert_eq!(window.floor_index, 1);
        assert!(window.events.is_empty());
        assert_eq!(window.next, None);
    }

    #[tokio::test]
    async fn job_timeline_serves_the_fanout_ring_filtered_to_the_job() {
        use coppice_consensus::EventBatch;
        use coppice_state::Event;

        let (mut tap, tap_rx) = coppice_consensus::EventTap::channel(8);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (fanout, join) = crate::tasks::event_fanout::spawn(tap_rx, 0, shutdown_rx);

        let job = JobId::new();
        let other = JobId::new();
        // A mixed batch then a job-only batch; only `job`'s events return, and
        // the filtered event keeps its batch ordinal (never renumbered).
        tap.emit(EventBatch {
            applied_index: 5,
            at: Timestamp::UNIX_EPOCH,
            events: vec![
                Event::JobSubmitted { job: other },
                Event::JobSubmitted { job },
            ],
            scopes: Vec::new(),
        });
        tap.emit(EventBatch {
            applied_index: 9,
            at: Timestamp::UNIX_EPOCH,
            events: vec![Event::JobSubmitted { job }],
            scopes: Vec::new(),
        });
        // Let the current-thread fanout drain the tap into its ring.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }

        let (_tx, queue_window) = watch::channel(QueueWindow::default());
        let cp = control_plane(ProposeOutcome::Accepted).with_derived(queue_window, fanout);

        let window = cp.job_timeline(job, None, 100).await;
        let ids: Vec<(u64, u32)> = window.events.iter().map(|e| (e.index, e.ordinal)).collect();
        assert_eq!(ids, vec![(5, 1), (9, 0)]);
        assert_eq!(window.floor_index, 0);
        // Reached the newest retained event.
        assert_eq!(window.next, None);

        let _ = shutdown_tx.send(true);
        drop(tap);
        let _ = join.await;
    }

    // ---- The actor on the write path (ADR 0023) --------------------------

    /// Every command an API-originated write proposes carries the actor the
    /// authentication layer resolved.
    ///
    /// This is the whole point of the deliverable, and it is invisible from
    /// the outside: a command proposed with `actor: None` applies with the
    /// system's own authority, skipping apply's re-check entirely and never
    /// stamping `submitted_by`. So the assertion is made against the proposed
    /// command itself, not against the response.
    #[tokio::test]
    async fn api_originated_commands_carry_the_actor() {
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);

        cp.submit_one(submit_request(JobId::new()), test_actor())
            .await
            .expect("accepted");
        let job = JobId::new();
        publish_jobs(&mut publisher, &[job]);
        cp.abort_jobs(abort_request(&[job], None), test_actor())
            .await
            .expect("accepted");
        cp.configure_quota_entity(
            configure_request(coppice_core::id::QuotaEntityId::new()),
            test_actor(),
        )
        .await
        .expect("accepted");
        cp.update_authorization(
            dto::UpdateAuthorizationRequest {
                groups_claim: None,
                bindings: Vec::new(),
            },
            test_actor(),
        )
        .await
        .expect("accepted");
        cp.update_job_metadata(
            UpdateJobMetadataCall {
                job: JobId::new(),
                update: coppice_state::command::JobMetadataUpdate::Replace(
                    coppice_core::metadata::JobMetadata::new(),
                ),
            },
            test_actor(),
        )
        .await
        .expect("accepted");

        let actors: Vec<Option<Actor>> = consensus
            .proposed()
            .iter()
            .map(|c| match c {
                Command::SubmitJobs(c) => c.actor.clone(),
                Command::AbortJobs(c) => c.actor.clone(),
                Command::ConfigureQuotaEntity(c) => c.actor.clone(),
                Command::UpdateAuthorization(c) => c.actor.clone(),
                Command::UpdateJobMetadata(c) => c.actor.clone(),
                other => panic!("unexpected command {other:?}"),
            })
            .collect();
        assert_eq!(actors.len(), 5);
        for actor in actors {
            assert_eq!(actor, Some(test_actor()));
        }
    }

    /// A submission never takes `submitted_by` from the request.
    ///
    /// Apply stamps it from the command's actor, and it has to arrive `None`
    /// for that to be the only source: a client that could set it would
    /// inherit the ownership grant of whoever they named.
    #[tokio::test]
    async fn a_submission_leaves_submitted_by_for_apply_to_stamp() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        cp.submit_one(submit_request(JobId::new()), test_actor())
            .await
            .expect("accepted");
        let (_, job) = only_proposed_job(&consensus);
        assert_eq!(job.submitted_by, None);
    }

    // ---- UpdateAuthorization is one command (ADR 0023) -------------------

    fn authorization_request(groups_claim: Option<&str>) -> dto::UpdateAuthorizationRequest {
        dto::UpdateAuthorizationRequest {
            groups_claim: groups_claim.map(str::to_string),
            bindings: vec![dto::BindingDto {
                group: Some("platform".to_string()),
                principal: None,
                role: dto::BindingRole::Admin,
                scope: None,
            }],
        }
    }

    /// A request without a `groups_claim` proposes exactly one command, and
    /// that command leaves the claim name alone.
    #[tokio::test]
    async fn an_authorization_replacement_alone_proposes_one_command() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);

        let response = cp
            .update_authorization(authorization_request(None), test_actor())
            .await
            .expect("accepted");
        assert!(response.log_index > 0);
        match consensus.proposed().as_slice() {
            [Command::UpdateAuthorization(auth)] => assert_eq!(auth.groups_claim, None),
            other => panic!("expected one command, got {other:?}"),
        }
    }

    /// A `groups_claim` change is still one command — it rides the bindings
    /// replacement instead of following it.
    ///
    /// This is the whole point of the shape: a follow-up `UpdatePolicy` would
    /// be authorized at *its own* log position, against the bindings this
    /// command just installed, with the actor's groups still read under the
    /// old claim name. A claim rename that also swaps the admin group would
    /// therefore deny its own second half and leave the cluster half-updated.
    /// One command cannot half-apply. It also means no read-back of the
    /// policy, so a lagging view cannot feed a stale full-replacement clone
    /// that silently reverts other policy fields.
    #[tokio::test]
    async fn a_changed_groups_claim_rides_the_same_command() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);

        let response = cp
            .update_authorization(authorization_request(Some("entitlements")), test_actor())
            .await
            .expect("accepted");
        assert!(response.log_index > 0);

        match consensus.proposed().as_slice() {
            [Command::UpdateAuthorization(auth)] => {
                assert_eq!(auth.bindings.len(), 1);
                assert_eq!(auth.actor, Some(test_actor()));
                assert_eq!(auth.groups_claim.as_deref(), Some("entitlements"));
            }
            other => panic!("expected exactly one command, got {other:?}"),
        }
    }

    /// A binding naming both subject kinds is refused before anything is
    /// proposed — the leader's own boundary, which must not assume the
    /// forwarding follower checked.
    #[tokio::test]
    async fn a_malformed_binding_is_refused_without_proposing() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        let mut req = authorization_request(None);
        req.bindings[0].principal = Some("svc-ci".to_string());

        assert!(matches!(
            cp.update_authorization(req, test_actor()).await,
            Err(ApiError::Invalid(_))
        ));
        assert!(consensus.proposed().is_empty());
    }

    /// An apply-time refusal surfaces as a rejection, and there is nothing
    /// left half-applied behind it: the claim rename was in the same command.
    #[tokio::test]
    async fn a_rejected_replacement_leaves_nothing_behind() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Rejected(
            coppice_state::RejectionReason::AuthorizationLockout,
        ));

        assert!(matches!(
            cp.update_authorization(authorization_request(Some("roles")), test_actor())
                .await,
            Err(ApiError::Rejected(
                coppice_state::RejectionReason::AuthorizationLockout
            ))
        ));
        assert_eq!(consensus.proposed().len(), 1, "one command, refused");
    }

    // ---- Forwarding (ADR 0038) carries the actor and the classification --

    /// The actor crosses the hop.
    ///
    /// The leader cannot re-verify the credential — it was presented to the
    /// follower — so an actor lost here does not fail loudly: the write
    /// applies, with the system's own authority and no `submitted_by`.
    #[tokio::test]
    async fn a_forwarded_write_carries_the_actor_that_was_authenticated() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        cp.submit_one(submit_request(JobId::new()), test_actor())
            .await
            .expect("forwarded");
        cp.abort_jobs(abort_request(&[JobId::new()], None), test_actor())
            .await
            .expect("forwarded");
        cp.configure_quota_entity(
            configure_request(coppice_core::id::QuotaEntityId::new()),
            test_actor(),
        )
        .await
        .expect("forwarded");
        cp.update_authorization(
            dto::UpdateAuthorizationRequest {
                groups_claim: None,
                bindings: Vec::new(),
            },
            test_actor(),
        )
        .await
        .expect("forwarded");

        assert_eq!(forwarder.calls(), 4);
        assert_eq!(forwarder.actors(), vec![test_actor(); 4]);
    }

    /// The leader's rejection *classification* crosses the hop too, and
    /// arrives as itself.
    ///
    /// Without it the follower would have to decide the status by matching on
    /// the leader's English, and an apply-time ADR 0023 refusal would reach
    /// the client as the 409 "you raced, retry" rather than the 403 "you may
    /// not do this".
    #[tokio::test]
    async fn a_forwarded_rejection_keeps_the_classification_the_leader_gave_it() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::RejectedAs(
            coppice_api::RejectionKind::PermissionDenied,
            "principal \"user-42\" may not submit a job charging quota entity q".to_string(),
        ));
        let cp = control_plane(ProposeOutcome::NotLeader(Some(7)))
            .with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        match cp
            .submit_one(submit_request(JobId::new()), test_actor())
            .await
        {
            Err(ApiError::ForwardedRejection { kind, reason }) => {
                assert_eq!(kind, coppice_api::RejectionKind::PermissionDenied);
                assert!(reason.contains("may not submit"), "{reason}");
            }
            other => panic!("expected a classified relayed rejection, got {other:?}"),
        }

        // And an authorization-shaped one, which the PUT endpoint reads as a
        // 400 rather than a 409 — a distinction that only survives because
        // the kind does.
        forwarder.answer(ForwardAnswer::RejectedAs(
            coppice_api::RejectionKind::AuthorizationLockout,
            "authorization would retain no unscoped admin binding".to_string(),
        ));
        match cp
            .update_authorization(
                dto::UpdateAuthorizationRequest {
                    groups_claim: None,
                    bindings: Vec::new(),
                },
                test_actor(),
            )
            .await
        {
            Err(ApiError::ForwardedRejection { kind, .. }) => {
                assert_eq!(kind, coppice_api::RejectionKind::AuthorizationLockout);
            }
            other => panic!("expected a classified relayed rejection, got {other:?}"),
        }
    }

    // ---- Quota entity paths on the write path (ADR 0045 + ADR 0038) ---------
    //
    // A path is resolved by the leader, inside the write path it runs for a
    // direct request and a forwarded one alike; a follower forwards the path
    // untouched and reads nothing to do it. The leader resolves against its
    // latest view (a hit is final: names and parents never change and nothing
    // is deleted), and only a miss pays for a read barrier before the path is
    // declared unknown.

    fn configure_command(
        entity: QuotaEntityId,
        parent: Option<QuotaEntityId>,
        name: &str,
    ) -> Command {
        Command::ConfigureQuotaEntity(ConfigureQuotaEntity {
            entity,
            parent,
            name: name.to_string(),
            quota: CostUnits(1_000_000),
            updated_at: Timestamp::from_micros(1).expect("in range"),
            actor: None,
            preemptible: None,
        })
    }

    /// Priority 0 configured, plus the root `acme` (and `acme/eng` when
    /// `eng` is given) — the state a leader's view holds once the client's
    /// creates have applied.
    fn state_with_tree(
        acme: QuotaEntityId,
        eng: Option<QuotaEntityId>,
    ) -> coppice_state::StateMachine {
        let mut state = state_with_priorities(&[0]);
        state
            .apply(&configure_command(acme, None, "acme"))
            .expect("root applies");
        if let Some(eng) = eng {
            state
                .apply(&configure_command(eng, Some(acme), "eng"))
                .expect("child applies");
        }
        state
    }

    fn path_ref(path: &str) -> QuotaEntityRef {
        QuotaEntityRef::Path(path.parse().expect("fixture path"))
    }

    fn submit_by_path(path: &str) -> dto::JobSubmission {
        let mut req = submit_request(JobId::new());
        req.quota_entity = path_ref(path);
        req
    }

    /// The quota entity the single proposed submission charged.
    fn proposed_entity(consensus: &FakeConsensus) -> QuotaEntityId {
        only_proposed_job(consensus).1.quota_entity
    }

    /// The parent the single proposed upsert carried.
    fn proposed_parent(consensus: &FakeConsensus) -> Option<QuotaEntityId> {
        match consensus.proposed().as_slice() {
            [Command::ConfigureQuotaEntity(c)] => c.parent,
            other => panic!("expected exactly one upsert, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_path_the_latest_view_holds_resolves_without_a_barrier() {
        // The hit is final, so it must cost nothing extra: a barrier that
        // could not be established is never consulted.
        let acme = QuotaEntityId::new();
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        publisher.publish_now(&state_with_tree(acme, None), 2);
        consensus.set_read_index_outcome(ReadIndexOutcome::Timeout);

        cp.submit_one(submit_by_path("acme"), test_actor())
            .await
            .expect("resolved on the latest view");
        assert_eq!(proposed_entity(&consensus), acme);
    }

    #[tokio::test]
    async fn a_path_missing_from_the_latest_view_is_found_behind_the_barrier() {
        // Read-your-writes across view publication: the client's create of
        // `acme` has committed (the barrier is past it) but this leader has
        // not yet published the view holding it. Refusing on `latest()` would
        // turn "create a parent, then name it" into a race; the barrier finds
        // it and the submission proposes the id it names.
        let acme = QuotaEntityId::new();
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index(5);

        let (result, ()) = tokio::join!(cp.submit_one(submit_by_path("acme"), test_actor()), {
            // `join!` polls the submission first, so it is parked in
            // `at_least(5)` by the time the apply catches up under it.
            let publisher = &mut publisher;
            async move { publisher.publish_now(&state_with_tree(acme, None), 5) }
        });

        result.expect("accepted once the view caught up");
        assert_eq!(proposed_entity(&consensus), acme);
    }

    #[tokio::test]
    async fn a_path_still_missing_at_the_barrier_is_the_unknown_entity_refusal() {
        // Authoritative: this replica leads, the barrier resolved, the view
        // reached it, and no such path exists. That is the terminal
        // unknown-entity answer — the 409 an unknown id earns at apply —
        // naming the path, with nothing proposed.
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index(1); // the index the publisher seeded

        let response = cp
            .submit_jobs(
                SubmitJobsRequest {
                    jobs: vec![submit_by_path("acme/eng")],
                },
                test_actor(),
            )
            .await
            .expect("understood");
        let outcome = &response.jobs[0];
        assert_eq!(outcome.status, dto::JobStatus::Refused);
        // The 409 an unknown id earns at apply.
        assert_eq!(outcome.code.as_deref(), Some("REJECTED"));
        assert!(
            outcome.message.as_deref().unwrap().contains("acme/eng"),
            "{outcome:?}"
        );
        assert!(consensus.proposed().is_empty(), "nothing proposed");
    }

    #[tokio::test]
    async fn a_stale_leader_status_forwards_an_unresolved_path_rather_than_refusing_it() {
        // The watch still says leader, but leadership has moved to 7: the
        // barrier is where that surfaces, and the write forwards — with the
        // path as the client sent it — instead of refusing a path this
        // replica's view merely has not seen.
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index_outcome(ReadIndexOutcome::NotLeader(Some(7)));
        let cp = cp.with_forwarder(Arc::clone(&forwarder) as Arc<dyn LeaderWrites>);

        let response = cp
            .submit_one(submit_by_path("acme/eng"), test_actor())
            .await
            .expect("forwarded, not refused");
        assert_eq!(response.log_index, 42);
        assert_eq!(forwarder.leaders(), vec![7]);
        assert_eq!(forwarder.refs(), vec![vec![Some(path_ref("acme/eng"))]]);
        assert!(consensus.proposed().is_empty());
    }

    #[tokio::test]
    async fn a_child_by_parent_path_resolves_behind_the_barrier_and_answers_its_path() {
        // The submit_retry shape at unit scale: `acme` has just committed
        // but is not yet in this leader's published view, and a child is
        // created under it by path the instant the create returned.
        let acme = QuotaEntityId::new();
        let eng = QuotaEntityId::new();
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index(5);

        let request = ConfigureQuotaEntityRequest {
            entity: eng,
            parent: Some(path_ref("acme")),
            name: "eng".to_string(),
            quota_ucu: 1_000_000,
            preemptible: None,
        };
        let (result, ()) = tokio::join!(cp.configure_quota_entity(request, test_actor()), {
            let publisher = &mut publisher;
            async move { publisher.publish_now(&state_with_tree(acme, None), 5) }
        });

        let response = result.expect("accepted once the view caught up");
        assert_eq!(response.entity, eng);
        assert_eq!(response.path, "acme/eng");
        assert_eq!(proposed_parent(&consensus), Some(acme));
    }

    #[tokio::test]
    async fn a_parent_by_id_carries_the_id_and_answers_the_leaders_path() {
        let acme = QuotaEntityId::new();
        let eng = QuotaEntityId::new();
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        publisher.publish_now(&state_with_tree(acme, Some(eng)), 2);

        let response = cp
            .configure_quota_entity(
                ConfigureQuotaEntityRequest {
                    entity: eng,
                    parent: Some(QuotaEntityRef::Id(acme)),
                    name: "eng".to_string(),
                    quota_ucu: 2_000_000,
                    preemptible: None,
                },
                test_actor(),
            )
            .await
            .expect("a quota-only update");
        assert_eq!(response.path, "acme/eng");
        assert_eq!(proposed_parent(&consensus), Some(acme));
    }

    #[tokio::test]
    async fn an_unknown_parent_at_the_barrier_is_refused_by_path_or_by_id() {
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index(1);
        let unseen = QuotaEntityId::new();

        for parent in [path_ref("acme/nope"), QuotaEntityRef::Id(unseen)] {
            let named = parent.to_string();
            let result = cp
                .configure_quota_entity(
                    ConfigureQuotaEntityRequest {
                        entity: QuotaEntityId::new(),
                        parent: Some(parent),
                        name: "x".to_string(),
                        quota_ucu: 1,
                        preemptible: None,
                    },
                    test_actor(),
                )
                .await;
            match result {
                Err(e @ ApiError::UnresolvedQuotaEntity(_)) => {
                    assert!(e.to_string().contains(&named), "{e}");
                }
                other => panic!("expected the unknown-parent refusal, got {other:?}"),
            }
        }
        assert!(consensus.proposed().is_empty(), "nothing proposed");
    }

    #[tokio::test]
    async fn unscoped_bindings_are_proposed_without_reading_state() {
        // A list with no path scope has nothing to resolve, so it must not
        // touch the barrier or the leadership screen: one that could not be
        // established is never consulted, and the propose decides.
        let (cp, consensus, _publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        consensus.set_read_index_outcome(ReadIndexOutcome::Timeout);
        consensus.set_role(Role::Follower { leader: Some(7) });

        cp.update_authorization(authorization_request(None), test_actor())
            .await
            .expect("proposed without a read");
        assert_eq!(consensus.proposed().len(), 1);
    }

    #[tokio::test]
    async fn a_path_scope_is_resolved_on_the_leader_and_a_miss_names_the_binding() {
        let acme = QuotaEntityId::new();
        let eng = QuotaEntityId::new();
        let (cp, consensus, mut publisher) = control_plane_and_publisher(ProposeOutcome::Accepted);
        publisher.publish_now(&state_with_tree(acme, Some(eng)), 2);
        consensus.set_read_index(2);

        let scoped = |scope: QuotaEntityRef| {
            let mut req = authorization_request(None);
            req.bindings.push(dto::BindingDto {
                group: Some("eng".to_string()),
                principal: None,
                role: dto::BindingRole::Operator,
                scope: Some(scope),
            });
            req
        };

        cp.update_authorization(scoped(path_ref("acme/eng")), test_actor())
            .await
            .expect("resolved");
        match consensus.proposed().as_slice() {
            [Command::UpdateAuthorization(update)] => {
                assert_eq!(update.bindings[0].scope, None);
                assert_eq!(update.bindings[1].scope, Some(eng));
            }
            other => panic!("expected one replacement, got {other:?}"),
        }

        match cp
            .update_authorization(scoped(path_ref("acme/ops")), test_actor())
            .await
        {
            Err(e @ ApiError::UnresolvedQuotaEntity(_)) => {
                let message = e.to_string();
                assert!(message.contains("binding 1"), "{message}");
                assert!(message.contains("acme/ops"), "{message}");
            }
            other => panic!("expected the unknown-scope refusal, got {other:?}"),
        }
        assert_eq!(consensus.proposed().len(), 1, "the miss proposed nothing");
    }

    // ---- The follower's HTTP edge (ADR 0038, reproduced as 421s in review) --
    //
    // Every write naming a quota entity, through the real router on a healthy
    // follower: each must reach the forwarder with its references exactly as
    // the client wrote them and answer 200. The follower's barrier is wired
    // to refuse, so a resolution read sneaking back in front of the forward
    // turns straight into the 421 the review reproduced; and its view holds
    // none of the entities, so a resolution against it would refuse too.

    /// The router, plus the publisher half the test keeps alive for as long
    /// as it uses the router (see `control_plane_and_publisher`).
    fn follower_router(
        forwarder: &Arc<FakeForwarder>,
    ) -> (axum::Router, coppice_consensus::ViewPublisher) {
        let (plane, consensus, publisher) =
            control_plane_and_publisher(ProposeOutcome::NotLeader(Some(7)));
        consensus.set_read_index_outcome(ReadIndexOutcome::NotLeader(Some(7)));
        let plane = plane.with_forwarder(Arc::clone(forwarder) as Arc<dyn LeaderWrites>);
        let router = coppice_api::http::router(
            Arc::new(plane),
            coppice_api::http::MetricsEndpoint::detached_for_tests(),
            coppice_api::http::ReadyzEndpoint::detached_for_tests(),
            coppice_api::http::EnrollEndpoint::detached_for_tests(),
            // Open mode: what is under test is the forward, not authn.
            Arc::new(coppice_authn::AuthnChain::open(coppice_authn::no_ca())),
        );
        (router, publisher)
    }

    async fn send(
        router: &axum::Router,
        method: &str,
        uri: &str,
        body: String,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        use tower::ServiceExt;
        let request = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(body))
            .expect("request");
        let response = router.clone().oneshot(request).await.expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        )
    }

    fn configure_body(parent: &str) -> String {
        format!(
            r#"{{ "entity": "{}", "parent": {parent}, "name": "eng", "quota_ucu": 1000 }}"#,
            QuotaEntityId::new()
        )
    }

    #[tokio::test]
    async fn a_follower_forwards_a_submission_by_path_untouched() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let (router, _publisher) = follower_router(&forwarder);
        let body = format!(
            r#"{{ "jobs": [{{ "job": "{}", "image": "busybox", "command": ["run"],
                 "requests": {{ "cpu_millis": 100, "memory_bytes": 0, "disk_bytes": 0 }},
                 "quota_entity": "acme/eng" }}] }}"#,
            JobId::new()
        );
        let (status, body) = send(&router, "POST", "/api/v1/jobs", body).await;
        assert_eq!(status, axum::http::StatusCode::OK, "{body}");
        assert_eq!(body["log_index"], 42);
        assert_eq!(forwarder.leaders(), vec![7]);
        assert_eq!(forwarder.refs(), vec![vec![Some(path_ref("acme/eng"))]]);
    }

    #[tokio::test]
    async fn a_follower_forwards_a_child_create_with_its_parent_by_id_or_by_path() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let (router, _publisher) = follower_router(&forwarder);
        let acme = QuotaEntityId::new();
        for parent in [QuotaEntityRef::Id(acme), path_ref("acme")] {
            let (status, body) = send(
                &router,
                "POST",
                "/api/v1/quota-entities",
                configure_body(&format!(r#""{parent}""#)),
            )
            .await;
            assert_eq!(status, axum::http::StatusCode::OK, "{parent}: {body}");
            // The path is the leader's, relayed — the follower holds no view
            // of the parent to compute it from.
            assert_eq!(body["path"], LEADER_COMPUTED_PATH);
            assert_eq!(body["log_index"], 42);
        }
        assert_eq!(
            forwarder.refs(),
            vec![
                vec![Some(QuotaEntityRef::Id(acme))],
                vec![Some(path_ref("acme"))]
            ]
        );
    }

    #[tokio::test]
    async fn a_follower_forwards_authorization_updates_scoped_or_not() {
        let forwarder = FakeForwarder::answering(ForwardAnswer::Applied(42));
        let (router, _publisher) = follower_router(&forwarder);

        let unscoped = r#"{ "bindings": [ { "group": "admins", "role": "admin" } ] }"#;
        let (status, body) = send(&router, "PUT", "/api/v1/authorization", unscoped.into()).await;
        assert_eq!(status, axum::http::StatusCode::OK, "{body}");

        let scoped = r#"{ "bindings": [
            { "group": "admins", "role": "admin" },
            { "group": "eng", "role": "operator", "scope": "acme/eng" }
        ] }"#;
        let (status, body) = send(&router, "PUT", "/api/v1/authorization", scoped.into()).await;
        assert_eq!(status, axum::http::StatusCode::OK, "{body}");

        assert_eq!(
            forwarder.refs(),
            vec![vec![None], vec![None, Some(path_ref("acme/eng"))]]
        );
        assert_eq!(forwarder.leaders(), vec![7, 7]);
    }

    #[tokio::test]
    async fn a_follower_relays_the_leaders_unknown_path_answer_with_the_routes_status() {
        // The leader's terminal answer crosses as the classified rejection;
        // each route maps it as it maps an unknown id — 409 on submit, 400 on
        // a binding scope.
        let forwarder = FakeForwarder::answering(ForwardAnswer::RejectedAs(
            coppice_api::RejectionKind::UnknownQuotaEntity,
            "quota entity acme/nope not found".to_string(),
        ));
        let (router, _publisher) = follower_router(&forwarder);
        let submit = format!(
            r#"{{ "jobs": [{{ "job": "{}", "image": "busybox", "command": ["run"],
                 "requests": {{ "cpu_millis": 100, "memory_bytes": 0, "disk_bytes": 0 }},
                 "quota_entity": "acme/nope" }}] }}"#,
            JobId::new()
        );
        let (status, body) = send(&router, "POST", "/api/v1/jobs", submit).await;
        assert_eq!(status, axum::http::StatusCode::CONFLICT, "{body}");
        assert!(body["message"].as_str().unwrap().contains("acme/nope"));

        let scoped = r#"{ "bindings": [
            { "group": "admins", "role": "admin" },
            { "group": "eng", "role": "operator", "scope": "acme/nope" }
        ] }"#;
        let (status, body) = send(&router, "PUT", "/api/v1/authorization", scoped.into()).await;
        assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{body}");
    }
}
