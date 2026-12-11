//! The container-runtime seam: all correctness logic (fencing, journaling,
//! reconciliation, outcome classification) is executor-agnostic and lives
//! above this trait, so a fake in-process runtime can drive the whole agent
//! deterministically in tests while real Docker slots in behind the same
//! methods later.
//!
//! Container identity rides as labels (ADR 0009): every started container is
//! tagged with its allocation, attempt, and job ids, so [`Executor::observe`]
//! can rebuild the running/exited set by label after an agent restart without
//! trusting agent memory.

pub mod docker;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;

use coppice_core::attempt::{AttemptOutcome, PreemptReason};
use coppice_core::id::{AllocationId, AttemptId, JobId};
use coppice_core::preemption::NoticeSignal;
use coppice_core::resource::Resources;
use coppice_core::time::{Duration, Timestamp};
use coppice_proto::pb::agent::v1 as pb;

/// Everything the agent needs to start one container. Ids are carried through
/// as labels so a restarted agent can find the container again (ADR 0009).
#[derive(Debug, Clone)]
pub struct StartSpec {
    pub allocation: AllocationId,
    pub attempt: AttemptId,
    pub job: JobId,
    pub image: String,
    /// The container command line, pre-tokenized (argv semantics). Never
    /// empty — the job spec requires it and StartJob copies it verbatim.
    pub command: Vec<String>,
    /// Entrypoint override; `None` runs the image's own entrypoint.
    pub entrypoint: Option<Vec<String>>,
    /// The job's environment overlay, copied verbatim from `StartJob`;
    /// layered over the image's own `ENV` — a name set here wins, a name it
    /// does not mention keeps the image's value. Names are POSIX portable
    /// (`coppice_core::env`), so the `NAME=value` encoding is unambiguous.
    /// Empty means "no overlay".
    pub env: std::collections::BTreeMap<String, String>,
    pub limits: Resources,
    /// Enforced runtime bound; the agent's watchdog kills the container past
    /// it (outcome `RuntimeLimitExceeded`). `None` = unbounded.
    pub max_runtime: Option<Duration>,
    /// The launch bound (ADR 0044 §5): an executor must refuse to start the
    /// container after this instant, checking the bound's *current* value at
    /// the last point before it starts — after the image pull — with
    /// [`StartError::LaunchBoundPassed`]. Unbounded by default.
    ///
    /// It also bounds how long [`Executor::start`] may block: an executor
    /// must stop waiting on any open-ended pre-start step (the image pull)
    /// once the bound passes, clean up, and refuse — a hung pull past the
    /// bound could only end in a refusal. The bound may change while the
    /// start is in flight (a drain plan arriving, replaced or withdrawn
    /// mid-pull), so a wait goes through [`LaunchBound::wait`], which
    /// re-reads it.
    pub launch_bound: LaunchBound,
}

/// A start's launch bound, as the executor sees it: the latest instant the
/// container may start, which the session re-sets — earlier or later —
/// while the start is in flight (ADR 0044 §5).
///
/// Two sources set it: a drain backfill's `StartJob.latest_start`, fixed at
/// dispatch, and the node's drain plan in force — a container still starting
/// at its plan `T_stop` must not start at all, since the plan stops what
/// remains, "including containers still starting". A start in flight has
/// been given no notice, so a plan withdrawn or replaced by a later one
/// loosens its bound again.
#[derive(Debug, Clone)]
pub struct LaunchBound(tokio::sync::watch::Receiver<Option<Timestamp>>);

/// The session's half of a [`LaunchBound`]: sets it.
#[derive(Debug)]
pub struct LaunchBoundSetter(tokio::sync::watch::Sender<Option<Timestamp>>);

impl LaunchBound {
    /// No bound at all.
    pub fn none() -> LaunchBound {
        LaunchBound::fixed(None)
    }

    /// A bound nothing will change.
    pub fn fixed(at: Option<Timestamp>) -> LaunchBound {
        let (_, rx) = tokio::sync::watch::channel(at);
        LaunchBound(rx)
    }

    /// A bound starting at `at`, with the setter that changes it.
    pub fn channel(at: Option<Timestamp>) -> (LaunchBoundSetter, LaunchBound) {
        let (tx, rx) = tokio::sync::watch::channel(at);
        (LaunchBoundSetter(tx), LaunchBound(rx))
    }

    /// The bound as it stands now.
    pub fn current(&self) -> Option<Timestamp> {
        *self.0.borrow()
    }

    /// Whether the bound has passed at `now` (strictly after it).
    pub fn passed_at(&self, now: Timestamp) -> Option<Timestamp> {
        self.current().filter(|bound| now > *bound)
    }

    /// Await `fut`, giving up once the bound passes — re-reading it, and
    /// recomputing the wait, every time it changes either way — and
    /// answering `Err(bound)` with the bound that passed. `now` is the executor's wall clock; the wait itself is on
    /// tokio's timer. Cancel-safe in the same way `fut` is.
    pub async fn wait<F: std::future::Future>(
        &self,
        fut: F,
        now: impl Fn() -> Timestamp,
    ) -> Result<F::Output, Timestamp> {
        let mut rx = self.0.clone();
        let mut settable = true;
        tokio::pin!(fut);
        loop {
            let bound = *rx.borrow_and_update();
            let expiry = async {
                match bound {
                    Some(at) => tokio::time::sleep(launch_wait_budget(at, now())).await,
                    None => std::future::pending().await,
                }
            };
            // Biased toward the step: one that finished is handed back, and
            // the caller's own pre-start check still holds the bound.
            tokio::select! {
                biased;
                out = &mut fut => return Ok(out),
                _ = expiry => {
                    // Only the bound still in force refuses: one re-set in
                    // the same instant (loosened, say) is waited on afresh.
                    if let Some(at) = bound.filter(|_| *rx.borrow() == bound) {
                        return Err(at);
                    }
                }
                changed = rx.changed(), if settable => {
                    // A dropped setter fixes the bound where it stands.
                    if changed.is_err() {
                        settable = false;
                    }
                }
            }
        }
    }
}

impl LaunchBoundSetter {
    /// Set the bound to `at` — earlier, later, or none — waking a wait in
    /// flight when it changes. Returns whether it changed.
    pub fn set(&self, at: Option<Timestamp>) -> bool {
        self.0.send_if_modified(|bound| {
            if *bound == at {
                return false;
            }
            *bound = at;
            true
        })
    }

    /// The bound as it stands now.
    pub fn current(&self) -> Option<Timestamp> {
        *self.0.borrow()
    }
}

/// How long a start bounded by `latest_start` may still wait at `now` — zero
/// once the bound has passed. The conversion from the wall-clock bound to the
/// monotonic timer an executor waits on.
pub(crate) fn launch_wait_budget(latest_start: Timestamp, now: Timestamp) -> StdDuration {
    latest_start
        .duration_since(now)
        .to_std()
        .unwrap_or(StdDuration::ZERO)
}

/// How a container exited, as observed from the runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExitInfo {
    pub code: i32,
    /// Why the container ended — the evidence the session classifies (ADR
    /// 0013). Replaces the bare `oom_killed` flag so the executor's own disk
    /// kill (§6.2) can be distinguished from a natural exit and a kernel OOM.
    pub cause: ExitCause,
    pub runtime: Duration,
    /// When the container exited (Docker's `FinishedAt`). Feeds the session
    /// janitor's age check when deciding whether an exited container is old
    /// enough to reap (§5); the fake stamps it from its own clock.
    pub finished_at: Timestamp,
}

/// What ended a container, from the runtime's point of view. `classify_exit`
/// maps each to an [`AttemptOutcome`]; only the kernel OOM kill and the
/// executor's disk kill (§6.2) are limit breaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitCause {
    /// The container exited on its own (its exit code stands).
    Natural,
    /// The kernel OOM killer terminated it against the memory limit.
    OomKilled,
    /// The disk enforcer killed it for exceeding its writable-layer budget.
    DiskKilled,
    /// PID 1 died to a SIGKILL that neither we nor the daemon can attribute:
    /// exit 137 under an explicit memory limit, with the cgroup OOM kill
    /// neither confirmed nor excluded by the bounded settle
    /// (docker-executor.md §4).
    ///
    /// This is deliberately **not** `Natural`. A container killed by a signal
    /// did not "exit on its own", and reporting one as if it had is the single
    /// worst answer available here: an operator debugging a job the kernel
    /// killed for memory is shown "exited normally", which is precisely the
    /// diagnosis the cause field exists to give them. It is equally not
    /// `OomKilled`: an external SIGKILL of a memory-limited container (an
    /// operator's `docker kill`, a host-level kill) is indistinguishable from
    /// an OOM whose daemon-side notification was lost, and inventing a limit
    /// breach would put a `MemoryLimitExceeded` on an attempt that never
    /// breached anything.
    ///
    /// So it says only what is known: killed, cause unconfirmed. It is rare by
    /// construction — both the `OOMKilled` flag and the daemon's `oom` event
    /// have to go missing — and metered
    /// ([`AGENT_OOM_UNCONFIRMED_TOTAL`](crate::executor::docker::AGENT_OOM_UNCONFIRMED_TOTAL))
    /// so the rate is observable rather than assumed.
    Killed,
}

/// An allocation's process having exited, with how it ended. Carried from
/// [`Executor::next_exit`] through the session runner's exit-watcher channel
/// to [`crate::session::Session::handle_observed_exit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExitEvent {
    pub allocation: AllocationId,
    pub exit: ExitInfo,
}

/// A container's observed state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContainerState {
    Running {
        runtime: Duration,
    },
    Exited(ExitInfo),
    /// The runtime lists the container, so it exists, but its state could not
    /// be read this time (an inspect failed for a reason other than the
    /// container being gone). It is neither running nor exited as far as the
    /// agent can prove. Consumers must not read it as either: no exit is
    /// claimed from it, and the allocation is not disowned because of it. A
    /// later observe resolves it (issue #195).
    Unresolved,
}

/// One container as seen in the runtime, identified by its labels. This is the
/// runtime half of restart reconciliation: it is trusted over the journal for
/// liveness (ADR 0009 — a survivor is never forgotten).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObservedContainer {
    pub allocation: AllocationId,
    pub attempt: AttemptId,
    pub job: JobId,
    pub state: ContainerState,
}

/// The result of a stop, which drives the truth-wins-the-race classification
/// (ADR 0013): the recorded outcome depends on whether *our* stop terminated
/// the container or it had already exited on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopOutcome {
    /// Our SIGTERM/SIGKILL terminated it. The caller assigns the kill reason
    /// (abort vs max-runtime).
    Stopped(ExitInfo),
    /// It had already exited before the stop took effect — the natural
    /// outcome wins.
    AlreadyExited(ExitInfo),
    /// The executor has no record of this allocation (already reaped, or
    /// never started here).
    Unknown,
}

/// What delivering a notice signal found (ADR 0044 §3). Neither arm fails the
/// notice protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalOutcome {
    Delivered,
    /// Exited, or unknown to the runtime.
    NotRunning,
}

/// Why a container failed to start, mapped to ADR 0013 outcomes. The pull vs.
/// start and user vs. platform distinctions decide the terminal outcome and
/// its default retry policy.
#[derive(Debug, Clone, thiserror::Error)]
pub enum StartError {
    /// The image could not be pulled. `user_error` = bad image reference (no
    /// retry) vs. registry/platform trouble (retry).
    #[error("pull failed (user_error={user_error}): {message}")]
    Pull { user_error: bool, message: String },
    /// The container could not be started after a successful pull.
    #[error("start failed (user_error={user_error}): {message}")]
    Start { user_error: bool, message: String },
    /// The start reached its launch point after its [`LaunchBound`] (ADR
    /// 0044 §5) — a drain backfill's `latest_start`, or the drain plan's
    /// `T_stop` — so the launch is refused at the door. `latest_start` is the
    /// bound that passed; the session tells which source set it.
    #[error("launch refused: now is past the launch bound {latest_start}")]
    LaunchBoundPassed { latest_start: Timestamp },
}

impl StartError {
    /// The ADR 0013 terminal outcome this start failure maps to.
    pub fn outcome(&self) -> AttemptOutcome {
        match self {
            StartError::Pull { user_error, .. } => AttemptOutcome::PullFailed {
                user_error: *user_error,
            },
            StartError::Start { user_error, .. } => AttemptOutcome::StartFailed {
                user_error: *user_error,
            },
            // A revocation at the door: the attempt never ran, and it
            // requeues free of retry budget like a scheduler revocation.
            StartError::LaunchBoundPassed { .. } => AttemptOutcome::Revoked,
        }
    }
}

/// A runtime-level failure not attributable to a specific container start.
#[derive(Debug, Clone, thiserror::Error)]
pub enum ExecutorError {
    #[error("executor operation unimplemented: {0}")]
    Unimplemented(&'static str),
    #[error("executor failure: {0}")]
    Other(String),
}

/// What the journal says about who asked an allocation to end — the durable
/// attribution the runtime's exit evidence cannot carry (ADR 0013, ADR 0044
/// §3). Built by [`crate::journal::JournalState::attribution`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Attribution {
    /// The outcome of the command that wrote the allocation's tombstone.
    pub kill: Option<AttemptOutcome>,
    /// The reason of the allocation's notice intent.
    pub notice: Option<PreemptReason>,
}

/// Classify an observed exit (ADR 0013, ADR 0044 §3): the kernel's OOM kill,
/// the container's own exit code, or an exit the journal attributes to the
/// platform.
///
/// [`ExitCause::Killed`] carries no attribution on its own: it is the shape
/// Docker exposes for either an external SIGKILL or an OOM whose daemon
/// notification was lost. A tombstone supplies the missing attribution,
/// failing that a notice intent. Confirmed limit kills and exit 0 are always
/// runtime truth; an abort tombstone alone does not change a natural exit.
pub fn classify_exit(exit: &ExitInfo, attribution: &Attribution) -> AttemptOutcome {
    let preempted = attribution
        .notice
        .map(|reason| AttemptOutcome::Preempted { reason });
    match exit.cause {
        ExitCause::OomKilled => AttemptOutcome::MemoryLimitExceeded,
        ExitCause::DiskKilled => AttemptOutcome::DiskLimitExceeded,
        // A kill we could not attribute reports the same *outcome* as a plain
        // exit — the code (137) is the only fact we have, and the replicated
        // outcome taxonomy has no "killed, cause unknown" variant to name it.
        // Adding one is a replicated-contract change (core enum + proto +
        // descriptor gate + coordinator + journal) and wants its own ADR; the
        // evidence layer records the distinction now so that decision is a
        // mapping change here and nothing else.
        ExitCause::Killed => attribution
            .kill
            .clone()
            .or(preempted)
            .unwrap_or(AttemptOutcome::Exited { code: exit.code }),
        ExitCause::Natural if exit.code != 0 => {
            preempted.unwrap_or(AttemptOutcome::Exited { code: exit.code })
        }
        ExitCause::Natural => AttemptOutcome::Exited { code: exit.code },
    }
}

/// The container runtime. Every method is executor-agnostic from the agent
/// core's point of view; classification and journaling happen above it.
///
/// Native async-fn-in-trait is used deliberately: the agent runs
/// one session at a time, so the auto-trait leakage the lint warns about is
/// not a concern here.
#[allow(async_fn_in_trait)]
pub trait Executor: Send + Sync + 'static {
    /// Start a container for `spec`. The intent has already been journaled and
    /// fsynced by the caller (ADR 0009), so a running container always has
    /// durable intent behind it.
    ///
    /// With a [`StartSpec::launch_bound`] the call must not block past that
    /// instant — as it stands, however it changed — on an open-ended step such
    /// as the image pull: it gives up there, undoes whatever it set up
    /// (created container, CPU grant, image pin), and returns
    /// [`StartError::LaunchBoundPassed`].
    ///
    /// Desugared with an explicit `Send` bound: the live loop runs starts on
    /// their own tasks.
    fn start(
        &self,
        spec: StartSpec,
    ) -> impl std::future::Future<Output = Result<(), StartError>> + Send;

    /// Stop the container for `allocation` (SIGTERM, `grace`, SIGKILL). The
    /// returned [`StopOutcome`] drives truth-wins classification.
    ///
    /// Desugared with an explicit `Send` bound: the live loop runs stops on
    /// their own tasks.
    fn stop(
        &self,
        allocation: AllocationId,
        grace: Duration,
    ) -> impl std::future::Future<Output = Result<StopOutcome, ExecutorError>> + Send;

    /// Deliver a notice signal to the container's PID 1 (ADR 0044 §3). Not a
    /// stop: the container keeps running unless the workload chooses to exit.
    /// A container that is not running answers [`SignalOutcome::NotRunning`].
    async fn signal(
        &self,
        allocation: AllocationId,
        signal: NoticeSignal,
    ) -> Result<SignalOutcome, ExecutorError>;

    /// The full set of containers this runtime knows about, by label. The
    /// runtime half of restart reconciliation (ADR 0009).
    ///
    /// Failure is scoped as narrowly as the runtime allows. A container whose
    /// state cannot be read comes back as [`ContainerState::Unresolved`], and
    /// the rest of the set is still reported. `Err` means the runtime could
    /// not be enumerated at all: the caller then knows *nothing* about any
    /// container, which is not the same as knowing there are none.
    async fn observe(&self) -> Result<Vec<ObservedContainer>, ExecutorError>;

    /// Remove an exited container's runtime record. Only the session may decide
    /// to reap, and only *after* the exit is durably journaled: exited
    /// containers are evidence and must survive the crash window (§5). Reaping
    /// an allocation the runtime no longer knows about is a no-op (`Ok`).
    ///
    /// Desugared with an explicit `Send` bound (like [`Executor::next_exit`]):
    /// the live loop spawns reaps onto their own task so the telemetry drain
    /// barrier never delays reports or command processing.
    fn reap(
        &self,
        allocation: AllocationId,
    ) -> impl std::future::Future<Output = Result<(), ExecutorError>> + Send;

    /// Await the next natural container exit. The session loop runs this on a
    /// dedicated task, so the returned future must be `Send`; for runtimes with
    /// no containers it never resolves.
    fn next_exit(&self) -> impl std::future::Future<Output = ExitEvent> + Send;

    /// Summarized image-cache inventory (ADR 0010). Empty in v1.
    fn cache_inventory(&self) -> pb::ImageCacheInventory {
        pb::ImageCacheInventory::default()
    }

    /// Advisory `PrepareCache` hint (ADR 0010, docker-executor.md §7): warm
    /// `image` if convenient. Freely ignorable, so the default is a no-op and
    /// the signature is deliberately **sync** fire-and-forget — a hint carries
    /// no result to await, and a sync default body also sidesteps the
    /// async-fn-in-trait default-body `Send` hazard.
    fn prepare_cache(&self, image: String) {
        let _ = image;
    }

    /// Advisory eviction hint (ADR 0010, docker-executor.md §7): evict `digest`
    /// if unpinned. Freely ignorable — same sync fire-and-forget rationale as
    /// [`Executor::prepare_cache`].
    fn evict_image(&self, digest: String) {
        let _ = digest;
    }

    /// This node's **job-attributable** resource usage, folded from whatever
    /// per-container samples the runtime already collects: cpu (milli-CPU),
    /// memory, and disk all count only what this node's containers consumed,
    /// never a host-level reading.
    ///
    /// Best-effort and deliberately cheap — the heartbeat path calls it, so an
    /// implementation reads its own already-collected state and never queries
    /// the container runtime here.
    ///
    /// `None` means **not measured**, never zero: this runtime measures
    /// nothing, or it has live containers and no fresh reading for any of them
    /// (a wedged sampler). An implementation with **no live containers** must
    /// answer `Some(Resources::ZERO)` instead — a healthy idle node has nothing
    /// to attribute, which is a measurement, not an unknown. A zero-usage node
    /// likewise reports `Some(Resources::ZERO)`; the distinction survives all
    /// the way to the wire (`agent.proto`'s `Heartbeat.used`).
    ///
    /// Sync (like the two hint methods) both because the answer is a local read
    /// and because a sync default body sidesteps the async-fn-in-trait
    /// default-body `Send` hazard.
    fn sample_usage(&self) -> Option<Resources> {
        None
    }

    /// The agent is shutting down: finish exit drains quickly rather than
    /// thoroughly, so a reap in flight does not hold the shutdown up. Freely
    /// ignorable, so the default is a no-op; sync for the same reason as the
    /// hint methods above.
    fn expedite_drains(&self) {}
}

// ---- FakeExecutor -------------------------------------------------------

/// The internal, *synchronous* state of the fake runtime. Held behind an
/// `Arc<Mutex<_>>` so a test can keep a handle that outlives the agent — which
/// is exactly what proves containers survive an agent restart (their state
/// lives here, not in the agent).
struct FakeInner {
    /// Live containers, by allocation.
    running: std::collections::BTreeMap<AllocationId, ObservedContainer>,
    /// Exited containers still visible in the runtime (not yet reaped).
    exited: std::collections::BTreeMap<AllocationId, ObservedContainer>,
    /// Pre-programmed start failures, consumed in order per allocation.
    fail_starts: std::collections::BTreeMap<AllocationId, StartError>,
    /// Count of containers actually started per allocation. The direct witness
    /// of ADR 0009 idempotency: a re-delivered or duplicate `StartJob` must
    /// never bump this past 1 for a given allocation.
    start_counts: std::collections::BTreeMap<AllocationId, u32>,
    /// The fake clock reading at each running container's start, so `observe`
    /// reports `Running { runtime: now - started }` like the Docker executor
    /// (`now - StartedAt`) and [`FakeExecutor::advance`] ages containers.
    started_at: std::collections::BTreeMap<AllocationId, Timestamp>,
    /// The environment each allocation's most recent start was handed, so
    /// tests can read what the session injected (ADR 0044 §2's reserved
    /// block) without a real daemon.
    started_env:
        std::collections::BTreeMap<AllocationId, std::collections::BTreeMap<String, String>>,
    /// The fake's clock. Stamped onto stop-synthesized exits' `finished_at` and
    /// advanced by tests via [`FakeExecutor::set_now`]/[`FakeExecutor::advance`].
    /// Read from the real clock once at construction — the fake is an edge.
    now: Timestamp,
    /// Pre-programmed causes for stop-synthesized exits, consumed on `stop`.
    /// Models the daemon answering a stop with limit-kill evidence — the
    /// kernel's OOM kill (or the disk enforcer's) landing as our stop takes
    /// effect (docker-executor.md §4's carve-out on the 204 path).
    stop_causes: std::collections::BTreeMap<AllocationId, ExitCause>,
    /// What [`Executor::sample_usage`] answers. `None` (the default) is the
    /// honest reading for a runtime that measures nothing; tests that drive the
    /// usage pipeline set it via [`FakeExecutor::set_usage`].
    usage: Option<Resources>,
    /// How long [`Executor::observe`] parks before answering. Zero by default;
    /// a test sets it via [`FakeExecutor::set_observe_delay`] to stand in for
    /// the real executor's Docker list/inspect, which can block for the
    /// daemon's own request timeout — the case ADR 0041's `shutdown_grace` has
    /// to be able to preempt.
    observe_delay: StdDuration,
    /// When set, the next [`Executor::observe`] fails with this message and
    /// clears the flag. Lets a test drive the "the daemon went away" readiness
    /// path without a daemon.
    fail_next_observe: Option<String>,
    /// When set, every [`Executor::observe`] fails with this message until
    /// cleared: a daemon that stays unreachable.
    fail_observes: Option<String>,
    /// Containers [`Executor::observe`] reports as
    /// [`ContainerState::Unresolved`] (listed, but their inspect failed) until
    /// cleared.
    unresolved: std::collections::BTreeSet<AllocationId>,
    /// Every notice signal delivered to a running container, in order.
    signals: Vec<(AllocationId, NoticeSignal)>,
    /// A container listed here exits naturally with the given code on the
    /// given signal; unlisted containers ignore notice signals.
    exit_on_signal: std::collections::BTreeMap<AllocationId, (NoticeSignal, i32)>,
    /// When set, every [`Executor::start`] parks at its "pull" until the gate
    /// opens — the fake's stand-in for a slow or hung image pull. Installed
    /// by [`FakeExecutor::gate_pulls`].
    pull_gate: Option<tokio::sync::watch::Receiver<bool>>,
}

impl Default for FakeInner {
    fn default() -> FakeInner {
        FakeInner {
            running: std::collections::BTreeMap::new(),
            exited: std::collections::BTreeMap::new(),
            fail_starts: std::collections::BTreeMap::new(),
            start_counts: std::collections::BTreeMap::new(),
            started_at: std::collections::BTreeMap::new(),
            now: Timestamp::now(),
            stop_causes: std::collections::BTreeMap::new(),
            usage: None,
            observe_delay: StdDuration::ZERO,
            fail_next_observe: None,
            fail_observes: None,
            unresolved: std::collections::BTreeSet::new(),
            started_env: Default::default(),
            signals: Vec::new(),
            exit_on_signal: std::collections::BTreeMap::new(),
            pull_gate: None,
        }
    }
}

/// The test's handle on a [`FakeExecutor`] pull gate: starts park at their
/// pull until [`PullGate::open`] (or until the gate is dropped).
pub struct PullGate(tokio::sync::watch::Sender<bool>);

impl PullGate {
    /// Let every parked and future pull through.
    pub fn open(&self) {
        self.0.send_replace(true);
    }
}

/// An in-process, deterministic [`Executor`] for tests.
///
/// The sync core ([`FakeInner`]) is wrapped in thin async methods, so crash
/// tests can drive the same shared state without a runtime, and session tests
/// can `await` it. Clone shares the same disk-like inner state AND the same
/// natural-exit queue — the session runner's exit-watcher task is a clone, so
/// it must observe the same [`FakeExecutor::finish`] enqueues.
///
/// [`FakeExecutor::fork`] is the one deliberate exception: it shares the
/// persistent container state but takes a fresh exit queue, modelling an agent
/// restart that reattaches to the same containers while the retired instance's
/// detached watcher drains a queue nothing feeds.
#[derive(Clone, Default)]
pub struct FakeExecutor {
    inner: Arc<Mutex<FakeInner>>,
    /// This instance's natural-exit queue, drained by [`Executor::next_exit`].
    /// Separated from [`FakeInner`] so [`FakeExecutor::fork`] can hand a
    /// restarted agent a private queue (see the type docs).
    exits: Arc<Mutex<VecDeque<ExitEvent>>>,
}

impl FakeExecutor {
    pub fn new() -> FakeExecutor {
        FakeExecutor::default()
    }

    /// A fresh handle over the same persistent container state (running/exited
    /// sets, start counts) but with its own natural-exit queue. Models an agent
    /// restart: the new instance reattaches to the surviving containers, while
    /// the retired instance's still-detached exit watcher polls an orphan queue
    /// no one feeds — so the two never race for the same natural exit.
    pub fn fork(&self) -> FakeExecutor {
        FakeExecutor {
            inner: Arc::clone(&self.inner),
            exits: Arc::new(Mutex::new(VecDeque::new())),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, FakeInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Program the next `start` for `allocation` to fail with `err`.
    pub fn fail_next_start(&self, allocation: AllocationId, err: StartError) {
        self.lock().fail_starts.insert(allocation, err);
    }

    /// Finish a running container with `exit`, moving it to the exited set and
    /// queuing a natural-exit notification for [`Executor::next_exit`].
    pub fn finish(&self, allocation: AllocationId, exit: ExitInfo) {
        let mut inner = self.lock();
        if let Some(mut c) = inner.running.remove(&allocation) {
            c.state = ContainerState::Exited(exit);
            inner.exited.insert(allocation, c);
            drop(inner);
            self.exits
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push_back(ExitEvent { allocation, exit });
        }
    }

    /// The environment the most recent start for `allocation` was handed.
    pub fn started_env(
        &self,
        allocation: AllocationId,
    ) -> Option<std::collections::BTreeMap<String, String>> {
        self.lock().started_env.get(&allocation).cloned()
    }

    /// Whether a container for `allocation` is currently running.
    pub fn is_running(&self, allocation: AllocationId) -> bool {
        self.lock().running.contains_key(&allocation)
    }

    /// How many containers were actually started for `allocation`. Stays at 1
    /// across duplicate/re-delivered `StartJob`s and an agent restart — the
    /// idempotency witness for the protocol integration test (ADR 0009).
    pub fn start_count(&self, allocation: AllocationId) -> u32 {
        self.lock()
            .start_counts
            .get(&allocation)
            .copied()
            .unwrap_or(0)
    }

    /// The fake's current clock reading — the value stamped onto stop-synthesized
    /// exits' `finished_at`, so tests can hand-build exits that agree with it.
    pub fn now(&self) -> Timestamp {
        self.lock().now
    }

    /// Set the fake's clock (test control over `finished_at` and janitor aging).
    pub fn set_now(&self, now: Timestamp) {
        self.lock().now = now;
    }

    /// Advance the fake's clock by `delta`.
    pub fn advance(&self, delta: Duration) {
        let mut inner = self.lock();
        inner.now += delta;
    }

    /// Pre-program the cause of the next `stop`-synthesized exit for
    /// `allocation`: the stop still reports `Stopped`, but with limit-kill
    /// evidence — the §4 carve-out race where the kernel's (or the disk
    /// enforcer's) kill lands as our stop takes effect.
    pub fn plan_stop_cause(&self, allocation: AllocationId, cause: ExitCause) {
        self.lock().stop_causes.insert(allocation, cause);
    }

    /// Set what [`Executor::sample_usage`] answers — the test control over the
    /// node-usage pipeline (heartbeat → coordinator) without a docker daemon.
    /// `None` restores the default "not measured" reading; `Some(Resources::ZERO)`
    /// stands in for the docker executor's idle node, which measures zero.
    pub fn set_usage(&self, usage: Option<Resources>) {
        self.lock().usage = usage;
    }

    /// Make every subsequent [`Executor::observe`] park for `delay` before
    /// answering — the fake's stand-in for a Docker list/inspect that has gone
    /// slow (the daemon's own request timeout is 120 s). The shutdown drain's
    /// grace window must be able to cut such a call short, and this is how a
    /// test builds one (ADR 0041).
    pub fn set_observe_delay(&self, delay: StdDuration) {
        self.lock().observe_delay = delay;
    }

    /// Make the next [`Executor::observe`] fail, once.
    pub fn fail_next_observe(&self, message: &str) {
        self.lock().fail_next_observe = Some(message.to_string());
    }

    /// Make every [`Executor::observe`] fail with `message` until called again
    /// with `None`.
    pub fn set_observe_failing(&self, message: Option<&str>) {
        self.lock().fail_observes = message.map(str::to_string);
    }

    /// Report `allocation`'s container as [`ContainerState::Unresolved`] (its
    /// inspect failing) from every [`Executor::observe`] until
    /// [`FakeExecutor::resolve`] clears it.
    pub fn unresolve(&self, allocation: AllocationId) {
        self.lock().unresolved.insert(allocation);
    }

    /// Undo [`FakeExecutor::unresolve`].
    pub fn resolve(&self, allocation: AllocationId) {
        self.lock().unresolved.remove(&allocation);
    }

    /// Program the container for `allocation` to exit with `code` when it
    /// receives `signal`, like a workload that traps its notice signal.
    pub fn exit_on_signal(&self, allocation: AllocationId, signal: NoticeSignal, code: i32) {
        self.lock()
            .exit_on_signal
            .insert(allocation, (signal, code));
    }

    /// The notice signals delivered to `allocation`'s running container, in
    /// order.
    pub fn signals_delivered(&self, allocation: AllocationId) -> Vec<NoticeSignal> {
        self.lock()
            .signals
            .iter()
            .filter(|(alloc, _)| *alloc == allocation)
            .map(|(_, signal)| *signal)
            .collect()
    }

    /// Hold every subsequent start at its "pull" until the returned gate
    /// opens. A start with a launch bound stops waiting once the bound
    /// (re-read as it changes) passes — measured from the fake's clock, waited on tokio's — and is
    /// refused, as the Docker executor gives up on a pull (ADR 0044 §5).
    pub fn gate_pulls(&self) -> PullGate {
        let (tx, rx) = tokio::sync::watch::channel(false);
        self.lock().pull_gate = Some(rx);
        PullGate(tx)
    }
}

impl Executor for FakeExecutor {
    async fn start(&self, spec: StartSpec) -> Result<(), StartError> {
        // The "pull": parks on the test's gate, if any, but never past the
        // launch bound (the `Executor::start` contract). The std mutex is not
        // held across the wait.
        let gate = self.lock().pull_gate.clone();
        if let Some(mut gate) = gate {
            let opened = async {
                // A dropped gate counts as opened.
                let _ = gate.wait_for(|open| *open).await;
            };
            if let Err(latest_start) = spec.launch_bound.wait(opened, || self.now()).await {
                return Err(StartError::LaunchBoundPassed { latest_start });
            }
        }
        let mut inner = self.lock();
        if let Some(err) = inner.fail_starts.remove(&spec.allocation) {
            return Err(err);
        }
        // The launch-bound check at the fake's "after the pull" point, read
        // against the fake's own clock so a test can stand in for a slow pull
        // with `advance`.
        if let Some(latest_start) = spec.launch_bound.passed_at(inner.now) {
            return Err(StartError::LaunchBoundPassed { latest_start });
        }
        *inner.start_counts.entry(spec.allocation).or_insert(0) += 1;
        let now = inner.now;
        inner.started_at.insert(spec.allocation, now);
        inner.started_env.insert(spec.allocation, spec.env.clone());
        inner.running.insert(
            spec.allocation,
            ObservedContainer {
                allocation: spec.allocation,
                attempt: spec.attempt,
                job: spec.job,
                state: ContainerState::Running {
                    runtime: Duration::ZERO,
                },
            },
        );
        Ok(())
    }

    async fn stop(
        &self,
        allocation: AllocationId,
        _grace: Duration,
    ) -> Result<StopOutcome, ExecutorError> {
        let mut inner = self.lock();
        // Already exited before the stop took effect: the natural outcome wins.
        if let Some(c) = inner.exited.get(&allocation) {
            if let ContainerState::Exited(exit) = c.state {
                return Ok(StopOutcome::AlreadyExited(exit));
            }
        }
        if let Some(mut c) = inner.running.remove(&allocation) {
            let cause = inner
                .stop_causes
                .remove(&allocation)
                .unwrap_or(ExitCause::Natural);
            let exit = ExitInfo {
                code: 137,
                cause,
                runtime: Duration::ZERO,
                finished_at: inner.now,
            };
            c.state = ContainerState::Exited(exit);
            inner.exited.insert(allocation, c);
            return Ok(StopOutcome::Stopped(exit));
        }
        Ok(StopOutcome::Unknown)
    }

    async fn signal(
        &self,
        allocation: AllocationId,
        signal: NoticeSignal,
    ) -> Result<SignalOutcome, ExecutorError> {
        let exit = {
            let mut inner = self.lock();
            if !inner.running.contains_key(&allocation) {
                return Ok(SignalOutcome::NotRunning);
            }
            inner.signals.push((allocation, signal));
            match inner.exit_on_signal.get(&allocation) {
                Some((trapped, code)) if *trapped == signal => {
                    let runtime = inner
                        .started_at
                        .get(&allocation)
                        .map(|at| inner.now.duration_since(*at).max(Duration::ZERO))
                        .unwrap_or(Duration::ZERO);
                    Some(ExitInfo {
                        code: *code,
                        cause: ExitCause::Natural,
                        runtime,
                        finished_at: inner.now,
                    })
                }
                _ => None,
            }
        };
        if let Some(exit) = exit {
            self.finish(allocation, exit);
        }
        Ok(SignalOutcome::Delivered)
    }

    async fn observe(&self) -> Result<Vec<ObservedContainer>, ExecutorError> {
        // Read and release the lock before parking: the delay models a slow
        // daemon, not a held mutex, and the test driving it keeps poking the
        // same fake from the outside.
        let delay = self.lock().observe_delay;
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let mut inner = self.lock();
        if let Some(message) = inner.fail_next_observe.take() {
            return Err(ExecutorError::Other(message));
        }
        if let Some(message) = &inner.fail_observes {
            return Err(ExecutorError::Other(message.clone()));
        }
        let now = inner.now;
        let started_at = inner.started_at.clone();
        let unresolved = inner.unresolved.clone();
        Ok(inner
            .running
            .values()
            .map(|c| {
                let mut c = *c;
                if let (ContainerState::Running { runtime }, Some(at)) =
                    (&mut c.state, started_at.get(&c.allocation))
                {
                    *runtime = now.duration_since(*at).max(Duration::ZERO);
                }
                c
            })
            .chain(inner.exited.values().copied())
            .map(|mut c| {
                if unresolved.contains(&c.allocation) {
                    c.state = ContainerState::Unresolved;
                }
                c
            })
            .collect())
    }

    async fn reap(&self, allocation: AllocationId) -> Result<(), ExecutorError> {
        // Idempotent: reaping an absent allocation is a no-op.
        self.lock().exited.remove(&allocation);
        Ok(())
    }

    fn next_exit(&self) -> impl std::future::Future<Output = ExitEvent> + Send {
        let exits = Arc::clone(&self.exits);
        async move {
            loop {
                if let Some(item) = {
                    let mut guard = exits.lock().unwrap_or_else(|e| e.into_inner());
                    guard.pop_front()
                } {
                    return item;
                }
                // No exit pending: yield and poll again. Tests that need a
                // prompt exit call `finish` before awaiting; the live loop
                // runs this on its own task alongside the command pump.
                tokio::time::sleep(StdDuration::from_millis(1)).await;
            }
        }
    }

    /// Whatever [`FakeExecutor::set_usage`] last installed — `None` by default,
    /// since a fake runtime genuinely measures nothing (the idle-node
    /// `Some(Resources::ZERO)` rule belongs to runtimes that do measure; a test
    /// asks for it explicitly).
    fn sample_usage(&self) -> Option<Resources> {
        self.lock().usage
    }
}

// ---- DockerExecutor -----------------------------------------------------

/// The real container runtime lives in the [`docker`] module; re-exported here
/// so `executor::DockerExecutor` keeps resolving for the daemon wiring and the
/// `coppice dev` command.
pub use docker::DockerExecutor;

#[cfg(test)]
mod tests {
    use super::*;

    fn exit(code: i32, cause: ExitCause) -> ExitInfo {
        ExitInfo {
            code,
            cause,
            runtime: Duration::from_micros(1),
            finished_at: Timestamp::UNIX_EPOCH,
        }
    }

    const NONE: Attribution = Attribution {
        kill: None,
        notice: None,
    };
    const ABORT: Attribution = Attribution {
        kill: Some(AttemptOutcome::Aborted),
        notice: None,
    };

    #[test]
    fn classify_distinguishes_cause_from_exit_code() {
        assert_eq!(
            classify_exit(&exit(0, ExitCause::Natural), &NONE),
            AttemptOutcome::Exited { code: 0 }
        );
        assert_eq!(
            classify_exit(&exit(137, ExitCause::OomKilled), &NONE),
            AttemptOutcome::MemoryLimitExceeded
        );
        assert_eq!(
            classify_exit(&exit(137, ExitCause::DiskKilled), &NONE),
            AttemptOutcome::DiskLimitExceeded
        );
    }

    #[test]
    fn abort_attribution_only_resolves_an_unconfirmed_kill() {
        assert_eq!(
            classify_exit(&exit(137, ExitCause::Killed), &ABORT),
            AttemptOutcome::Aborted
        );
        assert_eq!(
            classify_exit(&exit(137, ExitCause::OomKilled), &ABORT),
            AttemptOutcome::MemoryLimitExceeded
        );
        assert_eq!(
            classify_exit(&exit(3, ExitCause::Natural), &ABORT),
            AttemptOutcome::Exited { code: 3 }
        );
    }

    #[test]
    fn a_notice_intent_makes_a_non_zero_exit_preempted() {
        let reason = PreemptReason::Interruption;
        let noticed = Attribution {
            kill: None,
            notice: Some(reason),
        };
        let preempted = AttemptOutcome::Preempted { reason };
        assert_eq!(
            classify_exit(&exit(75, ExitCause::Natural), &noticed),
            preempted
        );
        assert_eq!(
            classify_exit(&exit(137, ExitCause::Killed), &noticed),
            preempted
        );
        // The work finished: exit 0 is the job's own, notice or not.
        assert_eq!(
            classify_exit(&exit(0, ExitCause::Natural), &noticed),
            AttemptOutcome::Exited { code: 0 }
        );
        // A limit kill during the notice window is still the limit.
        assert_eq!(
            classify_exit(&exit(137, ExitCause::OomKilled), &noticed),
            AttemptOutcome::MemoryLimitExceeded
        );
        // A preemption tombstone attributes the unconfirmed kill to itself.
        let stopped = Attribution {
            kill: Some(preempted.clone()),
            notice: Some(reason),
        };
        assert_eq!(
            classify_exit(&exit(137, ExitCause::Killed), &stopped),
            preempted
        );
    }

    #[test]
    fn start_error_maps_to_outcome() {
        assert_eq!(
            StartError::Pull {
                user_error: true,
                message: String::new()
            }
            .outcome(),
            AttemptOutcome::PullFailed { user_error: true }
        );
        assert_eq!(
            StartError::Start {
                user_error: false,
                message: String::new()
            }
            .outcome(),
            AttemptOutcome::StartFailed { user_error: false }
        );
        assert_eq!(
            StartError::LaunchBoundPassed {
                latest_start: Timestamp::UNIX_EPOCH
            }
            .outcome(),
            AttemptOutcome::Revoked
        );
    }

    /// A launch bound re-set while a wait is in flight is re-read either
    /// way: tightened, the wait gives up at the new bound; loosened, a wait
    /// that would have given up keeps going (ADR 0044 §5 — the seam the
    /// Docker executor's pull wait and its pre-start check both go through).
    #[tokio::test(start_paused = true)]
    async fn a_launch_bound_re_set_mid_wait_is_waited_on_afresh() {
        let epoch = tokio::time::Instant::now();
        let base = Timestamp::now();
        let at = move |s: i64| base + Duration::from_secs(s);
        let clock = move || base + Duration::from_micros(epoch.elapsed().as_micros() as i64);

        // Tightened from 60 s to 5 s at 1 s: gives up at 5 s.
        let (setter, bound) = LaunchBound::channel(Some(at(60)));
        let tighten = async {
            tokio::time::sleep(StdDuration::from_secs(1)).await;
            assert!(setter.set(Some(at(5))));
            assert!(!setter.set(Some(at(5))), "the same bound is no change");
        };
        let (waited, ()) = tokio::join!(bound.wait(std::future::pending::<()>(), clock), tighten);
        assert_eq!(waited, Err(at(5)));
        assert_eq!(epoch.elapsed(), StdDuration::from_secs(5));
        assert_eq!(bound.current(), Some(at(5)));
        assert_eq!(bound.passed_at(at(5)), None);
        assert!(bound.passed_at(at(6)).is_some());

        // Loosened from 10 s to 20 s at 6 s, then lifted at 15 s: the step
        // that finishes at 30 s is handed back.
        let (setter, bound) = LaunchBound::channel(Some(at(10)));
        let step = async {
            tokio::time::sleep_until(epoch + StdDuration::from_secs(30)).await;
            "pulled"
        };
        let loosen = async {
            tokio::time::sleep_until(epoch + StdDuration::from_secs(6)).await;
            assert!(setter.set(Some(at(20))));
            tokio::time::sleep_until(epoch + StdDuration::from_secs(15)).await;
            assert!(setter.set(None));
        };
        let (waited, ()) = tokio::join!(bound.wait(step, clock), loosen);
        assert_eq!(waited, Ok("pulled"));
        assert_eq!(epoch.elapsed(), StdDuration::from_secs(30));

        // A bound with no setter left is fixed, and an absent one never
        // expires.
        let fixed = LaunchBound::fixed(Some(base));
        assert_eq!(
            fixed.wait(std::future::ready(7), clock).await,
            Ok(7),
            "a ready step wins even past the bound"
        );
        assert_eq!(LaunchBound::none().wait(async { 8 }, clock).await, Ok(8));
    }

    #[tokio::test]
    async fn fake_start_stop_truth_wins() {
        let exec = FakeExecutor::new();
        let alloc = AllocationId::new();
        exec.start(StartSpec {
            allocation: alloc,
            attempt: AttemptId::new(),
            job: JobId::new(),
            image: "img".into(),
            command: vec!["run".into()],
            entrypoint: None,
            env: Default::default(),
            limits: Resources::ZERO,
            max_runtime: None,
            launch_bound: LaunchBound::none(),
        })
        .await
        .unwrap();
        assert!(exec.is_running(alloc));

        // A natural finish before the stop → AlreadyExited wins.
        exec.finish(
            alloc,
            ExitInfo {
                code: 0,
                cause: ExitCause::Natural,
                runtime: Duration::from_micros(5),
                finished_at: Timestamp::UNIX_EPOCH,
            },
        );
        match exec.stop(alloc, Duration::ZERO).await.unwrap() {
            StopOutcome::AlreadyExited(e) => assert_eq!(e.code, 0),
            other => panic!("expected AlreadyExited, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn fake_stop_of_running_reports_stopped() {
        let exec = FakeExecutor::new();
        let alloc = AllocationId::new();
        exec.start(StartSpec {
            allocation: alloc,
            attempt: AttemptId::new(),
            job: JobId::new(),
            image: "img".into(),
            command: vec!["run".into()],
            entrypoint: None,
            env: Default::default(),
            limits: Resources::ZERO,
            max_runtime: None,
            launch_bound: LaunchBound::none(),
        })
        .await
        .unwrap();
        assert!(matches!(
            exec.stop(alloc, Duration::ZERO).await.unwrap(),
            StopOutcome::Stopped(_)
        ));
        assert!(matches!(
            exec.stop(AllocationId::new(), Duration::ZERO)
                .await
                .unwrap(),
            StopOutcome::Unknown
        ));
    }
}
