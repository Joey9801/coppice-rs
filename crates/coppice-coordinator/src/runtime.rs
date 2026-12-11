//! The coordinator's task topology.
//!
//! Channel construction, task spawning, and shutdown — exactly the topology
//! of `docs/architecture/coordinator-runtime.md` ("Task inventory", "Task
//! and channel topology", "Leader transitions", "Shutdown order").

use std::sync::Arc;

use anyhow::Context;
use tokio::sync::{mpsc, watch};
use tonic::transport::Server;

use coppice_consensus::{Consensus, EventTapReceiver, NodeHandle, StateViews};
use coppice_core::id::ClusterId;
use coppice_scheduler::{HeuristicScheduler, SchedulerConfig};

use crate::bootstrap::{AgentListener, ClientListener};
use crate::limits::AGENT_INBOUND_CAPACITY;
use crate::liveness::NodeLiveness;
use crate::tasks::agent_gateway::{AgentSessionService, Gateway};
use crate::tasks::api_server::{self, CoordinatorControlPlane};
use crate::tasks::housekeeping::HistorySink;
use crate::tasks::node_client::NodeClient;
use crate::tasks::{
    agent_gateway, derived_stats, dispatch, event_fanout, housekeeping, ingestion, learner_gc,
    renewal, scheduler_driver, usage_history,
};

/// The groups-claim name (ADR 0022) as the serving replica sees it *now*, read
/// from replicated policy on every call.
///
/// The same shape, and the same reason, as
/// [`ClusterCa::from_views`](crate::clientedge::ClusterCa::from_views):
/// `PolicyConfig.groups_claim` is replicated state, so it changes under the
/// edge's feet when an operator commits a new policy. A closure over the live
/// views means the *next* request reads the new name — no restart, and no
/// window in which two coordinators disagree about which claim carries a
/// principal's groups.
///
/// Reading it per request costs one `watch` borrow and one `String` clone, on
/// a path that is already about to verify a JWT signature.
pub fn groups_claim_provider(views: StateViews) -> coppice_authn::GroupsClaimProvider {
    Arc::new(move || views.latest().state().policy.groups_claim.clone())
}

/// Build the public edge's authentication chain from the resolved posture
/// (ADR 0022), returning it alongside the JWKS refresh task the OIDC posture
/// needs.
///
/// Nothing replicated is *pinned* here. The cluster CA is the listener's own
/// [`ClusterCa`](crate::clientedge::ClusterCa) closure, so
/// operator-certificate verification tracks a re-root with no restart; the
/// groups-claim name is [`groups_claim_provider`] over the same views, for the
/// same reason. Both reach the chain as closures, so this function decides
/// posture and lifetime only — never policy.
///
/// The remaining ADR 0023 seam is on the *other* side of the edge: attaching
/// the resolved [`Actor`](coppice_state::Actor) to the commands the API layer
/// proposes, so apply can re-check the same identity. The actor this chain
/// produces is already that type; only the attachment is outstanding.
///
/// Startup never blocks on the IdP. The cache begins empty and the refresh task
/// fills it; until it does, bearer authentication fails while operator
/// certificates keep working. That is the intended outage posture (ADR 0022),
/// and the reason no fetch happens on this path.
fn build_authn(
    auth: coppice_authn::AuthMode,
    cluster_ca: &crate::clientedge::ClusterCa,
    views: &StateViews,
    shutdown_rx: &watch::Receiver<bool>,
) -> (
    Arc<coppice_authn::AuthnChain>,
    Option<tokio::task::JoinHandle<()>>,
) {
    let ca = cluster_ca.provider();
    match auth {
        coppice_authn::AuthMode::Open => (Arc::new(coppice_authn::AuthnChain::open(ca)), None),
        coppice_authn::AuthMode::Oidc(config) => {
            let cache = coppice_authn::JwksCache::new(
                coppice_authn::default_http_client(),
                config.issuer.clone(),
            );
            let join = tokio::spawn(Arc::clone(&cache).run(shutdown_rx.clone()));
            let validator = coppice_authn::Validator::new(cache, config.clone());
            let chain = coppice_authn::AuthnChain::oidc(
                validator,
                groups_claim_provider(views.clone()),
                ca,
                config,
            );
            (Arc::new(chain), Some(join))
        }
    }
}

/// How often the detached upkeep task drains the recorder's histogram buckets.
/// Matches the exporter's own default upkeep timeout in its `install` path, so
/// a scrape never sees buckets older than this regardless of scrape cadence.
const METRICS_UPKEEP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// How long the whole shutdown drain gets before the runtime stops waiting on
/// tasks that are not making progress. See [`drain`] and the shutdown block at
/// the end of [`run`].
///
/// This is one budget for the *entire* sequence, not a per-task one: the point
/// is to cap how long `run` can take to return, and a per-task budget
/// multiplies by the number of tasks. The bound is load-bearing rather than
/// defensive. Steps 2-4 of the shutdown order
/// (`docs/architecture/coordinator-runtime.md`, "Shutdown order") wait for
/// in-flight handlers to finish, but a handler parked on a consensus write —
/// `propose`, `change_membership`, `views.at_least` — is released only by
/// openraft's shutdown, which is step 5 and runs *after* this function
/// returns, in `bootstrap`. So a replica that cannot commit at the moment the
/// stop signal arrives (quorum lost, leader unreachable) has an in-flight
/// write that will never complete, and an unbounded wait here is not a slow
/// stop but a permanent one: `systemctl stop` hangs until `TimeoutStopSec`
/// SIGKILLs the daemon (issue #111). Anything still running at the deadline is
/// by definition blocked on something only a later step can unblock, so it is
/// dropped and the sequence moves on.
const SHUTDOWN_DRAIN: std::time::Duration = std::time::Duration::from_secs(10);

/// Await one task's exit against the shared shutdown `deadline`, dropping it
/// if it has not finished by then.
///
/// `label` names the task in the warning, because "which task failed to
/// drain?" is the only question worth asking when this fires and the answer is
/// not otherwise recoverable from a stopped process. The abort handle is taken
/// before the await since the await consumes the join handle.
async fn drain<T>(label: &str, join: tokio::task::JoinHandle<T>, deadline: tokio::time::Instant) {
    let abort = join.abort_handle();
    if tokio::time::timeout_at(deadline, join).await.is_err() {
        tracing::warn!(
            task = label,
            budget = ?SHUTDOWN_DRAIN,
            "runtime: task did not drain within the shutdown budget; dropping it so \
             shutdown can reach consensus (which is what releases a handler parked on \
             a consensus write)"
        );
        abort.abort();
    }
}

/// Install the process-wide Prometheus recorder and return its scrape handle
/// (issue #46).
///
/// The embedder that owns the process lifecycle calls this once, before any
/// task emits a metric, and hands the returned handle to every `/metrics`
/// endpoint it serves. On success this describes every coordinator metric
/// ([`crate::describe_metrics`]) and spawns a detached task that runs
/// `run_upkeep` on a fixed [`METRICS_UPKEEP_INTERVAL`], so histogram buckets
/// drain on a timer rather than only when something scrapes — the recorder
/// records from the first apply whether or not any scraper is connected.
///
/// `set_global_recorder` is a once-per-process operation: installing a second
/// recorder in the same process is a startup bug (a real daemon and `coppice
/// dev` each install exactly one), so a lost race is a hard error, not a
/// warning. The integration tests never call this — they build detached
/// endpoints ([`MetricsEndpoint::detached_for_tests`](coppice_api::http::MetricsEndpoint::detached_for_tests))
/// and local recorders instead.
///
/// **Must be called from within a Tokio runtime**: it `tokio::spawn`s the
/// upkeep task. Both callers (`bootstrap::run` and `dev::run`) are `async`, so
/// this holds even though the function itself is synchronous.
///
/// The returned [`PrometheusHandle`](metrics_exporter_prometheus::PrometheusHandle)
/// is `Clone`, so one install can feed several scrape endpoints — as `coppice
/// dev` does, sharing this handle between its coordinator- and agent-side
/// `/metrics` routes.
pub fn install_metrics_recorder() -> anyhow::Result<metrics_exporter_prometheus::PrometheusHandle> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::set_global_recorder(recorder)
        .map_err(|e| anyhow::anyhow!("{e}"))
        .context("a metrics recorder was already installed in this process")?;
    crate::describe_metrics();
    spawn_upkeep(handle.clone());
    Ok(handle)
}

/// Spawn the detached task that drains the recorder's histogram buckets on a
/// fixed interval (issue #46), independent of scrapes. `tokio::time::interval`
/// ticks immediately on its first `tick`, which is harmless — an upkeep on a
/// fresh recorder is a no-op.
fn spawn_upkeep(handle: metrics_exporter_prometheus::PrometheusHandle) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(METRICS_UPKEEP_INTERVAL);
        loop {
            ticker.tick().await;
            handle.run_upkeep();
        }
    });
}

/// Wire up and run every coordinator task.
///
/// Returns once shutdown has fully drained.
///
/// `metrics` is the `/metrics` endpoint the API server hosts on the client
/// listener (issue #46); the caller builds it over a recorder it installed with
/// [`install_metrics_recorder`], so the runtime never touches the process-global
/// recorder slot itself (that lets `coppice dev` install one shared recorder for
/// its co-hosted coordinator and agent).
///
/// `external_shutdown` selects how the runtime is stopped. `None` is the
/// daemon path: the runtime owns its own shutdown watch and flips it from the
/// signal handler installed below (ctrl-c / SIGTERM). `Some(rx)` is the
/// integration-test path: the caller owns the trigger and flips it directly, so
/// no signal handler is installed and the test never has to raise a real
/// signal. Either way the same watch drives every task's drain, so the
/// documented shutdown join order is identical.
#[allow(clippy::too_many_arguments)] // wiring seam: each is a distinct runtime input
pub async fn run<C>(
    consensus: C,
    views: StateViews,
    event_tap: EventTapReceiver,
    node_handle: NodeHandle,
    agent_listener: AgentListener,
    client_listener: ClientListener,
    cluster_id: ClusterId,
    node_log_client: Arc<NodeClient>,
    // This daemon's data directory: the agent gateway's renewal RPC signs from
    // the CA key it holds (ADR 0037 §4).
    data_dir: std::path::PathBuf,
    metrics: coppice_api::http::MetricsEndpoint,
    readyz: coppice_api::http::ReadyzEndpoint,
    // The serving names this daemon's config declares (`formation::leaf_sans`);
    // renewal re-issues leaves against these rather than copying the old
    // leaf's SANs (ADR 0037 §4/§6). `None` falls back to copying.
    serving_sans: Option<Vec<String>>,
    // How often that task re-examines its conditions, and how hard a failed
    // renewal retries: the `[pacing]` renewal knobs (ADR 0037 §4).
    renewal_pacing: renewal::RenewalPacing,
    // Where terminal-job history goes (ADR 0012): the `[history]` mode the
    // daemon path resolved from config. No default — an embedder driving this
    // seam states it, because "lossy" is a deployment decision and not
    // something a missing argument gets to make (issue #43).
    history: HistorySink,
    // How often a leader sweeps terminal jobs past the retention TTL: the
    // `[pacing]` housekeeping knob (ADR 0012). Liveness only — it decides how
    // promptly a due job is noticed, never which jobs are due.
    housekeeping_interval: std::time::Duration,
    // The `[scheduler]` table (ADR 0044 §4): placement-pass tuning, node-local
    // per ADR 0020. Embedders without a config pass `SchedulerConfig::default()`.
    scheduler: SchedulerConfig,
    // The `[api]` table's byte budget for one batched job read (ADR 0049),
    // node-local per ADR 0020. Embedders without a config pass the default.
    max_query_response_bytes: usize,
    // How the public HTTP edge authenticates its callers (ADR 0022): the
    // posture the daemon path resolved from `[sso]` / `[auth]`. Like
    // `history`, it has no default at either seam — "authentication is off" is
    // a deployment decision, and a missing argument does not get to make it.
    auth: coppice_authn::AuthMode,
    // This daemon's armed `[test_failpoints]` set, carried here for the one
    // gate that sits on the API write path (ADR 0023's revocation race). It is
    // per daemon, not per process, so a fleet in one test process arms one
    // member; it cannot load at all in a release build.
    failpoints: crate::failpoints::Failpoints,
    // The daemon's node-liveness map (ADR 0009), created by the boot path
    // because the admin service needs the *same* handle to serve
    // `FetchNodeLiveness` from (ADR 0040). Ingestion marks it, housekeeping
    // seeds and reads it, and the API's health derivation reads it while this
    // replica leads.
    liveness: NodeLiveness,
    external_shutdown: Option<watch::Receiver<bool>>,
) -> anyhow::Result<()>
where
    C: Consensus,
{
    // The `[pacing]` path already rejects a zero interval at config load, but
    // the embedder seams take a raw `Duration`: a zero here would reach
    // `tokio::time::interval` and panic inside the spawned housekeeping task,
    // whose join result nothing awaits — the runtime would keep serving with
    // terminal eviction and node-loss detection silently dead. Every entry
    // path funnels through here, so this is the one check that keeps that an
    // ordinary startup error instead.
    anyhow::ensure!(
        !housekeeping_interval.is_zero(),
        "housekeeping_interval must be non-zero: a zero tick would busy-spin \
         the sweep (and panics tokio's interval)"
    );

    let consensus = Arc::new(consensus);
    let status = consensus.status();

    // The daemon path owns the watch and drives it from signals; a test passes
    // its own receiver and keeps the sender, so `signal_tx` is `None` and no
    // signal handler is installed.
    let (shutdown_rx, signal_tx) = match external_shutdown {
        Some(rx) => (rx, None),
        None => {
            let (tx, rx) = watch::channel(false);
            (rx, Some(tx))
        }
    };

    // Its ADR 0039 twin: heartbeat `used` readings, peeled off by ingestion
    // and read by the usage-history task, the `/metrics` gather, and the API's
    // usage reads. Same shape, same leader-only lifetime, same reason it is a
    // shared map rather than a channel (`crate::usage`).
    let usage = crate::usage::NodeUsage::new();

    // ---- Channels (capacities from `crate::limits`) ----
    let (inbound_tx, inbound_rx) = mpsc::channel(AGENT_INBOUND_CAPACITY);

    // ---- Every-replica tasks ----
    // Seed the fanout's replay floor with the index the replica recovered at,
    // so a reconnect with a pre-restart cursor gaps instead of silently
    // replaying across the boundary (KOI-3).
    let recovery_index = views.latest().applied_index();
    let (fanout, fanout_join) = event_fanout::spawn(event_tap, recovery_index, shutdown_rx.clone());
    tracing::debug!("runtime: event fanout up");

    // Derived queue stats (ADR 0032, tier 3): counts the event stream into
    // rolling buckets and publishes the window the overview's rates and
    // history are projected from.
    let (queue_window, derived_stats_join) =
        derived_stats::spawn(fanout.clone(), views.clone(), shutdown_rx.clone());
    tracing::debug!("runtime: derived stats up");

    // Rolling node-usage history (ADR 0039): samples capacity/allocated from
    // the published view and `used` from the sink into 30 s buckets, and
    // installs the pair as this process's `/metrics` usage source. Runs on
    // every replica — a follower's sink is simply empty, so its buckets carry
    // honestly-absent `used`.
    let (cluster_usage, usage_history_join) =
        usage_history::spawn(views.clone(), usage.clone(), shutdown_rx.clone());
    tracing::debug!("runtime: usage history up");

    let Gateway {
        router,
        authority,
        join: router_join,
    } = agent_gateway::spawn(
        inbound_tx,
        views.clone(),
        status.clone(),
        crate::enroll::Issuer::new(
            data_dir.clone(),
            views.clone(),
            Arc::clone(&consensus) as Arc<dyn crate::enroll::ReadBarrier>,
        ),
        shutdown_rx.clone(),
    );
    tracing::debug!("runtime: agent gateway up");

    // Agent session mTLS server. The listener is bound early in `bootstrap`;
    // here it starts accepting and stops on shutdown (listeners drain first,
    // `docs/architecture/coordinator-runtime.md`, "Shutdown order").
    let AgentListener { listener, tls } = agent_listener;
    // This replica's machine-plane identity, shared with two more consumers:
    // the `/enroll` proxy hop to the leader, and the renewal task that keeps
    // this very material from expiring (ADR 0037 §4).
    let machine_tls = Arc::clone(&tls);
    let listener = tokio::net::TcpListener::from_std(listener)
        .context("adopting the agent gateway listener into tokio")?;
    let incoming = coppice_tls::serve(listener, tls);
    let agent_service = coppice_net::session::Server::new(AgentSessionService::new(authority));
    let agent_router = Server::builder().add_service(agent_service);
    let mut agent_shutdown = shutdown_rx.clone();
    let agent_server_join = tokio::spawn(async move {
        agent_router
            .serve_with_incoming_shutdown(incoming, async move {
                while !*agent_shutdown.borrow() {
                    if agent_shutdown.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await
    });
    tracing::debug!("runtime: agent session server up");

    // One hop, two directions: the ADR 0038 write forwarder and the ADR 0040
    // liveness read ride the same channel with the same machine identity, so
    // they are one object attached twice rather than two.
    let forwarder =
        crate::clientwrite::AdminForwarder::new(node_handle.clone(), Arc::clone(&machine_tls));
    let control_plane = Arc::new(
        CoordinatorControlPlane::new(Arc::clone(&consensus), views.clone(), cluster_id)
            .with_derived(queue_window, fanout.clone())
            .with_max_query_response_bytes(max_query_response_bytes)
            // Event subscriptions (ADR 0043) end on this watch, so an open
            // SSE stream never holds the listener's drain.
            .with_shutdown(shutdown_rx.clone())
            .with_usage(usage.clone(), liveness.clone(), cluster_usage)
            .with_node_handle(node_handle.clone())
            .with_log_client(node_log_client)
            // Writes that land here while this replica follows go to the
            // leader over the admin channel instead of coming back as a
            // redirect (ADR 0038) — the same hop, and the same machine
            // identity, the `/enroll` proxy below uses.
            .with_forwarder(
                Arc::clone(&forwarder) as Arc<dyn crate::tasks::api_server::LeaderWrites>
            )
            // The same hop in the read direction: node health is derived from
            // the leader's in-memory marks, so a replica that does not lead
            // fetches them instead of answering `unknown` for every node
            // (ADR 0040).
            .with_leader_reads(forwarder as Arc<dyn crate::tasks::api_server::LeaderReads>)
            .with_failpoints(failpoints),
    );
    // `POST /api/v1/enroll` (ADR 0037 §4). Captured by the router directly,
    // not reached through the `ControlPlane`: issuing a certificate needs the
    // CA key on this disk, the leader's address, and this node's own identity
    // for the proxy hop — none of which belong in that trait.
    let enroll = crate::enroll::EnrollService::new(
        Arc::clone(&consensus),
        data_dir.clone(),
        node_handle.clone(),
        Arc::clone(&machine_tls),
    )
    .endpoint();

    // The client listener's two uses of the cluster CA are the same closure:
    // the TLS acceptor reads it per accept to decide whether to *request* a
    // client certificate, and the authn chain reads it per request to decide
    // what a presented one *means* (ADR 0022). One source, so a re-root or a
    // just-formed cluster can never leave the two disagreeing.
    let cluster_ca = crate::clientedge::ClusterCa::from_views(views.clone());
    // The JWKS cache's background refresh, when this deployment validates
    // tokens at all. Spawned here with the other every-replica tasks so it
    // drains on the same shutdown watch; in open mode there is nothing to
    // refresh and nothing is spawned.
    let (authn, jwks_join) = build_authn(auth, &cluster_ca, &views, &shutdown_rx);

    let api_join = tokio::spawn(api_server::run(
        client_listener,
        control_plane,
        metrics,
        readyz,
        enroll,
        cluster_ca,
        authn,
        shutdown_rx.clone(),
    ));
    tracing::debug!("runtime: API server up");

    // Keeps this replica's own machine leaf alive (ADR 0037 §4): renew at ~2/3
    // of its lifetime, signing locally while leader and over the admin channel
    // otherwise. Short leaf lifetimes are only free if this never stops.
    let renewal_join = tokio::spawn(renewal::run(
        machine_tls,
        data_dir,
        Arc::clone(&consensus),
        node_handle,
        serving_sans,
        renewal_pacing,
        shutdown_rx.clone(),
    ));

    // ---- Leader-only tasks (every replica runs the loop; each self-gates
    // on the status watch per `crate::leadership`) ----
    let ingestion_join = tokio::spawn(ingestion::run(
        Arc::clone(&consensus),
        views.clone(),
        router.clone(),
        liveness.clone(),
        usage,
        inbound_rx,
        status.clone(),
        shutdown_rx.clone(),
    ));

    let dispatch_join = tokio::spawn(dispatch::run(
        Arc::clone(&consensus),
        views.clone(),
        fanout.clone(),
        router.clone(),
        status.clone(),
        shutdown_rx.clone(),
    ));

    let scheduler_join = tokio::spawn(scheduler_driver::run(
        Arc::clone(&consensus),
        views.clone(),
        Arc::new(HeuristicScheduler::new(scheduler)),
        status.clone(),
        shutdown_rx.clone(),
    ));

    // Bounds membership records under instance churn (ADR 0037 §7): retires
    // the machine binding of a learner the leader has failed to reach for
    // longer than `learner_expiry`, then releases its seat. Voters are never
    // touched — there is no background voter reaper.
    let learner_gc_join = tokio::spawn(learner_gc::run(
        Arc::clone(&consensus),
        views.clone(),
        status.clone(),
        shutdown_rx.clone(),
    ));

    let housekeeping_join = tokio::spawn(housekeeping::run(
        Arc::clone(&consensus),
        views.clone(),
        history,
        housekeeping_interval,
        liveness.clone(),
        status.clone(),
        shutdown_rx.clone(),
    ));
    tracing::info!(
        "coordinator runtime started (agent sessions, scheduling, dispatch, and housekeeping)"
    );
    // Listeners are serving: signal systemd `READY=1` (ADR 0037 §9). Unit
    // ordering keys off this; cluster/node readiness stays a later concern.
    // Silent no-op when `$NOTIFY_SOCKET` is unset (every non-systemd launch).
    crate::systemd::notify_ready();

    // ---- Shutdown trigger ----
    // The daemon path installs the signal handler; an integration test owns the
    // trigger itself (`signal_tx` is `None`) and never raises a real signal.
    // Both interactive (ctrl-c / SIGINT) and orchestrated (SIGTERM, e.g. a
    // `kill` or a container stop) shutdowns flip the same watch; whichever
    // fires first wins the race and the other arm is dropped.
    if let Some(shutdown_tx) = signal_tx {
        tokio::spawn(async move {
            #[cfg(unix)]
            {
                use tokio::signal::unix::{signal, SignalKind};
                let mut sigterm = match signal(SignalKind::terminate()) {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::error!(error = %e, "runtime: failed to install SIGTERM handler");
                        return;
                    }
                };
                let reason = tokio::select! {
                    res = tokio::signal::ctrl_c() => res.map(|()| "ctrl-c").ok(),
                    _ = sigterm.recv() => Some("SIGTERM"),
                };
                if let Some(reason) = reason {
                    tracing::info!(
                        signal = reason,
                        "runtime: shutdown signal received, shutting down"
                    );
                    // Tell systemd the exit is intentional (ADR 0037 §9).
                    crate::systemd::notify_stopping();
                    let _ = shutdown_tx.send(true);
                }
            }
            #[cfg(not(unix))]
            {
                if tokio::signal::ctrl_c().await.is_ok() {
                    tracing::info!("runtime: ctrl-c received, shutting down");
                    crate::systemd::notify_stopping();
                    let _ = shutdown_tx.send(true);
                }
            }
        });
    }

    // Shutdown order (docs/architecture/coordinator-runtime.md, "Shutdown
    // order"): API/agent listeners stop accepting first, then the
    // leader-only loops drain and exit at their chosen await points, then
    // fanout closes its subscribers. Steps 5-6 of that order — openraft
    // shutdown draining the apply task's request queue, and the storage
    // layer flushing and closing — have no code here yet: they belong to
    // `bootstrap` once the segment storage layer and openraft node exist.
    //
    // The order below is the dependency order and does not change. What is
    // bounded is how long the sequence may take: every step waits on a task
    // that may itself be waiting on an in-flight handler, and a handler parked
    // on a consensus write is released only by step 5 — which `bootstrap` runs
    // after this function returns. Waiting here without a deadline therefore
    // deadlocks a replica that has lost quorum with a write in flight, so all
    // the awaits below share one absolute deadline ([`SHUTDOWN_DRAIN`]) and a
    // task that misses it is named in a warning and dropped ([`drain`]).
    //
    // Step 1 — the watch flips — is waited for EXPLICITLY here, and that is
    // load-bearing rather than tidy: control reaches this line the instant the
    // last task is spawned, seconds into the daemon's life. Before the drain
    // had a deadline the joins below *were* the wait, so there was nothing to
    // start; a budget started here instead of at the flip would expire while
    // the daemon was serving normally and abort its whole runtime out from
    // under it. An `Err` (the sender dropped) means the same thing as `true`
    // and drains the same way.
    let mut flipped = shutdown_rx.clone();
    let _ = flipped.wait_for(|stop| *stop).await;
    let deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN;
    drain("api", api_join, deadline).await;
    drain("agent-server", agent_server_join, deadline).await;
    drain("agent-router", router_join, deadline).await;
    drain("renewal", renewal_join, deadline).await;
    // The JWKS refresh serves the API edge and nothing else, so it drains with
    // it. Its loop watches the same shutdown flag; awaiting the handle just
    // keeps the runtime from returning while a fetch is still in flight.
    if let Some(join) = jwks_join {
        drain("jwks", join, deadline).await;
    }
    tracing::debug!("runtime: API control plane and agent gateway down");

    drain("ingestion", ingestion_join, deadline).await;
    drain("dispatch", dispatch_join, deadline).await;
    drain("scheduler", scheduler_join, deadline).await;
    drain("housekeeping", housekeeping_join, deadline).await;
    drain("learner-gc", learner_gc_join, deadline).await;
    tracing::debug!("runtime: leader-only loops down");

    // Usage history subscribes to nothing, but its watch backs live reads:
    // drain it with the other derived producers, before the fanout.
    drain("usage-history", usage_history_join, deadline).await;
    // Derived stats subscribes to the fanout, so it drains before it.
    drain("derived-stats", derived_stats_join, deadline).await;
    drain("fanout", fanout_join, deadline).await;
    tracing::info!("coordinator runtime stopped");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use coppice_consensus::{ViewPublisher, ViewPublisherConfig};
    use coppice_state::StateMachine;

    /// A state machine whose policy names `claim` as the groups claim.
    fn state_with_groups_claim(claim: &str) -> StateMachine {
        let mut state = StateMachine::default();
        state.policy.groups_claim = claim.to_string();
        state
    }

    /// The provider reads the *live* view, not a value captured when the
    /// chain was built: publishing a new policy changes what the next call
    /// returns, which is what makes `PolicyConfig.groups_claim` (ADR 0022) a
    /// knob an operator can turn without restarting a coordinator.
    #[test]
    fn the_groups_claim_provider_tracks_replicated_policy() {
        let (mut publisher, views) = ViewPublisher::new(
            state_with_groups_claim("roles"),
            0,
            ViewPublisherConfig::default(),
        );
        let provider = groups_claim_provider(views);

        // The seeded view: a non-default name, so this cannot pass by
        // accidentally agreeing with the default.
        assert_eq!(provider(), "roles");
        assert_ne!(provider(), coppice_authn::DEFAULT_GROUPS_CLAIM);

        // A committed policy change, as the apply task would publish it.
        publisher.publish_now(&state_with_groups_claim("entitlements"), 1);
        assert_eq!(provider(), "entitlements");

        // ...and back to the default, through the same closure.
        publisher.publish_now(
            &state_with_groups_claim(coppice_authn::DEFAULT_GROUPS_CLAIM),
            2,
        );
        assert_eq!(provider(), coppice_authn::DEFAULT_GROUPS_CLAIM);
    }

    /// A fresh cluster's policy carries the documented default, so a
    /// deployment that never writes a policy authenticates against `groups`.
    #[test]
    fn an_untouched_policy_yields_the_default_claim_name() {
        let (_publisher, views) =
            ViewPublisher::new(StateMachine::default(), 0, ViewPublisherConfig::default());
        assert_eq!(
            groups_claim_provider(views)(),
            coppice_authn::DEFAULT_GROUPS_CLAIM
        );
    }
}
