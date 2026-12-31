//! # coppice-agent
//!
//! The node agent: an eventually-consistent executor of coordinator intent
//! (ADR 0009, `docs/protocols/agent-coordinator.md`).
//!
//! The agent never trusts its own memory over its journal plus the container
//! runtime: commands are fenced by `(leader_term, node_epoch)` before being
//! acted on, intents are journaled durably before containers start, and on
//! restart the recovered journal is reconciled against the runtime to build
//! the full `ObservedSet` reported before any new work is accepted.

pub mod capacity;
pub mod config;
pub mod executor;
pub mod health;
pub mod hostinfo;
pub mod identity;
pub mod interruption;
pub mod journal;
pub mod metrics_server;
pub mod node_service;
pub mod observed;
pub mod pressure;
pub mod session;
pub mod telemetry;
pub mod usage;

use std::sync::Arc;

use anyhow::{Context, Result};
use coppice_consensus::fs::RealFs;
use coppice_proto::pb::core::v1 as pbcore;
use coppice_tls::TlsStore;

/// Load the agent's shared hot-reload TLS store from the cluster-managed
/// layout under its data directory (ADR 0011, ADR 0037 §4, issue #127). Fails
/// fast, naming the offending path, if any file is missing or unparseable.
/// Shared by the `NodeService` listener and the session client, so one rotation
/// on disk re-arms both; `coppice dev` builds its agent half through this too.
pub fn load_tls_store(config: &config::Config) -> Result<Arc<TlsStore>> {
    let paths = config.tls_paths();
    TlsStore::load(paths).with_context(|| {
        "loading agent TLS material from <data_dir>/pki; the cluster owns it, so it is \
         [enrollment] that puts it there at startup (ADR 0037 §4)"
    })
}

/// Obtain the machine-plane material from the cluster unless there is already a
/// usable leaf on disk (ADR 0037 §4/§8, issue #127).
///
/// Runs before [`load_tls_store`], which is what makes an agent's minimal
/// deployment a token and an address: boot with neither certificate nor key,
/// enroll for a leaf whose CN is `node` (ADR 0011), and register. With a usable
/// leaf already installed this makes no network call at all and never reads the
/// token — restarts are free, and a compromised endpoint sees nothing from an
/// already-enrolled fleet.
///
/// `node` is a parameter rather than a config field because the CN↔NodeId
/// binding now runs the other way (deployment-story A1): the identity is minted
/// and persisted at `<data_dir>/node-identity` *before* this call
/// ([`identity::load_or_mint_node_identity`]), and the leaf is issued **for**
/// it — where a pre-A1 agent read an operator-typed id out of `agent.toml` and
/// hoped the certificate it was handed agreed.
///
/// Public because `coppice dev` assembles its in-process agent from the parts
/// rather than through [`run_daemon`], and must make this same call in this
/// same place — an agent that skipped it would be back to being handed
/// material out of band.
pub async fn ensure_enrolled(
    config: &config::Config,
    node: coppice_core::id::NodeId,
) -> Result<()> {
    let enrollment = &config.enrollment;
    let paths = config.tls_paths();
    // An agent's leaf always carries its node id as a SAN — the cluster adds
    // that itself from the claimed identity, because ADR 0034's id-pinned dial
    // depends on it. What the cluster cannot know is the *host* this agent
    // serves `NodeService` on, so an agent that hosts one declares it; an agent
    // with no `[listen]` table serves nothing and declares nothing.
    let sans: Vec<String> = config
        .listen
        .as_ref()
        .map(|listen| vec![listen.advertise_host.clone()])
        .unwrap_or_default();
    let outcome = coppice_enroll::ensure_enrolled(
        &paths,
        enrollment,
        coppice_enroll::Claim::Node(node),
        &sans,
    )
    .await
    .context("enrolling for a cluster-signed agent leaf (config [enrollment])")?;
    tracing::info!(?outcome, "startup enrollment settled");
    Ok(())
}

/// Register descriptions for every metric the agent process can emit, recursing
/// into each module that exposes metrics (docker-executor.md §8.1). The
/// optional `/metrics` server (issue #46, [`metrics_server`]) calls this once
/// after [`run_daemon`] installs the Prometheus recorder, without knowing any
/// module's internals. [`run_daemon`] calls it at startup regardless — even
/// with no `metrics_addr` configured (no server), the descriptions are cheap
/// and harmless.
pub fn describe_metrics() {
    coppice_tls::describe_metrics();
    executor::docker::describe_metrics();
    telemetry::describe_metrics();
    node_service::describe_metrics();
    // Note the absence of `usage`: the node-usage series are rendered directly
    // onto each scrape rather than recorded, precisely so they can vanish when
    // unmeasured (see [`usage`]), and a recorder that never sees them has
    // nothing to describe.
}

/// Run any point-in-time sampling behind agent metrics, recursing the same
/// modules as [`describe_metrics`]. The `/metrics` server calls this
/// immediately before rendering each scrape.
///
/// Every agent metric today is *pushed* at the event that changes it, so every
/// arm here is a no-op; the one genuinely sampled surface, node usage, cannot
/// live in a recorder at all ([`usage::render_exposition`] explains why) and is
/// appended to the scrape instead.
pub fn gather_metrics() {
    coppice_tls::gather_metrics();
    executor::docker::gather_metrics();
    telemetry::gather_metrics();
    node_service::gather_metrics();
}

/// How often the detached upkeep task drains the recorder's histogram buckets.
/// Matches the exporter's own default upkeep timeout in its `install` path (and
/// the coordinator's `install_metrics_recorder`), so a scrape never sees buckets
/// older than this regardless of scrape cadence.
const METRICS_UPKEEP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// Install the process-wide Prometheus recorder and return its scrape handle
/// (issue #46).
///
/// [`run_daemon`] calls this once, before any counter is emitted. On success it
/// describes every agent metric ([`describe_metrics`]) and spawns a detached
/// task that runs `run_upkeep` on a fixed [`METRICS_UPKEEP_INTERVAL`], so the
/// histogram buckets drain on a timer whether or not anything scrapes — the
/// recorder records from startup even when no `metrics_addr` is configured.
///
/// `set_global_recorder` is a once-per-process operation: a lost race means a
/// recorder was already installed, which is a startup bug that must fail rather
/// than warn-and-continue. **Must be called from within a Tokio runtime** — it
/// `tokio::spawn`s the upkeep task ([`run_daemon`] is `async`). `coppice dev`
/// does not call this: it installs one shared recorder via the coordinator's
/// helper and describes the agent tree explicitly.
fn install_metrics_recorder(
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(
    metrics_exporter_prometheus::PrometheusHandle,
    tokio::task::JoinHandle<()>,
)> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::set_global_recorder(recorder)
        .map_err(|e| anyhow::anyhow!("{e}"))
        .context("a metrics recorder was already installed in this process")?;
    describe_metrics();
    let upkeep_handle = handle.clone();
    let upkeep_join = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(METRICS_UPKEEP_INTERVAL);
        loop {
            tokio::select! {
                // `interval` ticks immediately on its first `tick`; upkeep on a
                // fresh recorder is a no-op, so that first tick is harmless.
                _ = ticker.tick() => upkeep_handle.run_upkeep(),
                // Nothing scrapes a stopping process, so upkeep stops with it
                // (ADR 0041): the daemon joins this task on the way out, and a
                // task that only ever ticks would have to be aborted instead.
                _ = shutdown.changed() => break,
            }
        }
    });
    Ok((handle, upkeep_join))
}

/// Await `join` until `deadline`, then name it in a warning and drop it.
///
/// The agent's copy of the coordinator runtime's `drain`, and for the same
/// reason (issue #111, `docs/agent-notes/architecture-gotchas.md`): every step
/// of a shutdown waits on a task that may itself be waiting on something
/// outside this process — a Docker request, a coordinator that stopped
/// answering — so no step may wait unboundedly.
pub(crate) async fn drain_task<T>(
    label: &str,
    join: tokio::task::JoinHandle<T>,
    deadline: tokio::time::Instant,
) {
    let abort = join.abort_handle();
    if tokio::time::timeout_at(deadline, join).await.is_err() {
        tracing::warn!(
            task = label,
            "agent: task did not drain within the shutdown budget; dropping it"
        );
        abort.abort();
    }
}

/// How long the daemon's post-loop shutdown may take in total: every listener
/// stop and task join below shares this one deadline. Mirrors the
/// coordinator's `SHUTDOWN_DRAIN` — the drain proper is the session loop's
/// `shutdown_grace`, and this is only the teardown after it.
const SHUTDOWN_DRAIN: std::time::Duration = std::time::Duration::from_secs(10);

/// Run the agent daemon from its config file: recover the journal, build the
/// session over the production [`executor::DockerExecutor`], and enter the
/// dial/serve loop until the process is asked to stop.
///
/// This is the whole daemon minus argument parsing and tracing setup, which
/// belong to the `coppice` binary (`coppice agent --config <path>`).
///
/// Installs the SIGTERM/SIGINT handler that begins the drain (ADR 0041); see
/// [`run_daemon_with_shutdown`] for the seam that takes the trigger instead.
pub async fn run_daemon(config_path: &std::path::Path) -> Result<()> {
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    // Both interactive (ctrl-c / SIGINT) and orchestrated (SIGTERM from
    // `systemctl stop`, a container stop, an ASG lifecycle hook) stops flip the
    // same watch; whichever fires first wins and the other arm is dropped. The
    // coordinator's signal task, shape for shape.
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sigterm = match signal(SignalKind::terminate()) {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(error = %e, "agent: failed to install SIGTERM handler");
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
                    "agent: stop requested; draining (ADR 0041)"
                );
                let _ = shutdown_tx.send(true);
            }
        }
        #[cfg(not(unix))]
        {
            if tokio::signal::ctrl_c().await.is_ok() {
                tracing::info!("agent: ctrl-c received; draining (ADR 0041)");
                let _ = shutdown_tx.send(true);
            }
        }
    });
    run_daemon_with_shutdown(config_path, shutdown_rx).await
}

/// [`run_daemon`] with the shutdown trigger supplied by the caller rather than
/// by a signal handler.
///
/// The daemon path is [`run_daemon`]; this is the seam an integration test (or
/// an embedder) drives, so no test ever has to raise a real signal at the
/// process running it. Flipping the watch runs exactly the same drain.
pub async fn run_daemon_with_shutdown(
    config_path: &std::path::Path,
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let config = config::load(config_path)?;
    config.log_effective();

    // The listeners do **not** share the session's shutdown watch (ADR 0041):
    // `/readyz` must keep answering `draining` with a falling `running` count
    // for the whole `shutdown_grace` drain, so the operational surfaces get
    // their own trigger, flipped only once `session::run` has returned.
    let (listeners_tx, listeners_rx) = tokio::sync::watch::channel(false);

    // Install the process-wide Prometheus recorder before any counter is
    // emitted, so the descriptions (§8.1) and every counter after land in the
    // recorder the `/metrics` server renders (issue #46). This also describes
    // every metric and spawns the periodic upkeep task. Keep its handle for the
    // server below. The server itself is bound later, only when `metrics_addr`
    // is configured, but the recorder is installed unconditionally so metrics
    // accrue (and upkeep drains histograms) from the start regardless.
    // On the listeners' trigger too: it drains the recorder's histograms, so it
    // must keep running for as long as anything can scrape `/metrics`.
    let (metrics_handle, upkeep_join) = install_metrics_recorder(listeners_rx.clone())?;

    // The data directory comes first now: the node identity lives in it, and
    // everything downstream — enrollment's claim, the journal's fencing
    // watermark, the session's registration — is issued *for* that identity
    // (deployment-story A1). Minted on a fresh installation, read back on every
    // later boot, and a hard error on a directory that holds a journal but no
    // identity file.
    //
    // The directory's singleton `LOCK` is taken *before* any of that: an
    // accidental overlapping start (a service manager plus a manual
    // invocation) must lose here, not after both processes have minted
    // different identities and enrolled a certificate for the wrong one. The
    // guard's ownership moves into the journal below and lives as long as it
    // does.
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("creating data dir {}", config.data_dir.display()))?;
    let fs = RealFs::new(config.data_dir.clone());
    let dir_lock = journal::lock_data_dir(&fs).with_context(|| {
        format!(
            "locking data dir {} (is another agent already running here?)",
            config.data_dir.display()
        )
    })?;
    let node = identity::load_or_mint_node_identity(&config.data_dir)?;

    // Obtain the machine-plane leaf before anything tries to load it (ADR 0037
    // §4/§8), for the identity just settled. A no-op when a usable leaf is
    // already installed — so this is safe on every restart, not just the
    // first boot.
    ensure_enrolled(&config, node).await?;

    // Load the shared hot-reload TLS store up front (fail-fast on missing or
    // unparseable material, ADR 0011) and drive reloads from an mtime poll plus
    // SIGHUP. Shared by the NodeService listener and the session client, so one
    // rotation on disk re-arms both (ADR 0037 §4).
    let tls_store = load_tls_store(&config)?;
    let tls_reload_join = coppice_tls::spawn_reload_task(
        Arc::clone(&tls_store),
        coppice_tls::ReloadOptions {
            sighup: true,
            ..Default::default()
        },
    );

    // The journal lives directly under the data directory; it inherits the
    // lock taken at the top of startup.
    let (journal, state) =
        journal::Journal::open_locked(fs, dir_lock).context("recovering the agent journal")?;

    // Settle what this host offers (deployment-story A3): read the machine,
    // then let `[capacity]` override per dimension. Startup fails here — before
    // any container work — when a dimension has neither a reading nor an
    // override, or when the reservation leaves nothing to schedule.
    let detected = capacity::detect(&config.data_dir);
    let effective = config.effective_capacity(&detected)?;
    tracing::info!(
        node = %node,
        capacity = ?effective.capacity,
        advertised = ?effective.advertised,
        detected = ?detected,
        "agent identity and capacity settled (deployment-story A1/A3)"
    );

    let labels: Vec<pbcore::Label> = config
        .labels
        .iter()
        .map(|(key, value)| pbcore::Label {
            key: key.clone(),
            value: value.clone(),
        })
        .collect();

    // Build the Docker executor: connect the daemon, learn its data-root (fail
    // fast if unreachable — an agent that cannot reach its daemon is useless),
    // spawn the shared disk-pressure monitor over data_dir + the data-root, then
    // construct the executor and its events task (docker-executor.md §9, §11).
    let docker_host = executor::docker::api::resolve_host(config.executor.docker_host.as_deref())
        .context("resolving the Docker daemon endpoint")?;
    let docker =
        executor::docker::api::connect(&docker_host).context("connecting to the Docker daemon")?;
    let data_root = executor::docker::api::data_root(&docker, &docker_host)
        .await
        .context("querying the Docker daemon for its data-root")?;
    executor::docker::api::warn_on_old_podman(&docker).await;
    let mut pressure_paths = vec![config.data_dir.clone()];
    if let Some(root) = data_root {
        pressure_paths.push(root);
    }
    // The image cache reads the same filesystems the pressure monitor watches
    // for its High-pressure eviction target (§7, §9); clone the vec before it
    // moves into `pressure::spawn`.
    //
    // The telemetry janitors see pressure only as the image cache reports having
    // swept at it, so images always go first (§9).
    let (images_swept_tx, images_swept_rx) =
        tokio::sync::watch::channel(pressure::DiskPressure::Ok);
    let cache_options = executor::docker::cache::CacheOptions {
        config: config.image_cache.clone(),
        state_path: Some(config.data_dir.join("image-cache.json")),
        pressure_paths: pressure_paths.clone(),
        high_pct: config.pressure.high_pct,
        swept: Some(images_swept_tx),
    };
    let pressure_rx = pressure::spawn(pressure_paths, config.pressure);

    // Build the telemetry subsystem (§8): open the configured filesystem sinks,
    // spawn their retention janitors, and get the hub the collectors feed. The
    // returned `Telemetry` is kept alive for the daemon's lifetime — dropping it
    // would drop the janitor handles and stop them.
    let telemetry = telemetry::build(
        &config.telemetry,
        &config.data_dir,
        config.pressure,
        images_swept_rx,
    )
    .await
    .context("building the telemetry subsystem")?;

    // `Some` whenever any sink is configured; per-kind suppression (§8.3) handles
    // partial configs (metrics-only or logs-only). With **zero** sinks there is
    // nothing to consume either stream, so pass `None` and collect nothing rather
    // than stream logs and poll stats only for the hub to discard every batch.
    let telemetry_wiring =
        (!config.telemetry.sinks.is_empty()).then(|| executor::docker::TelemetryWiring {
            hub: telemetry.hub.clone(),
            stores: telemetry.stores.clone(),
            log_store: telemetry.log_store.clone(),
            metrics_interval: config.telemetry.metrics_interval,
            drain_force_after: config.telemetry.drain_force_after,
            log_eof_grace: config.telemetry.log_eof_grace,
        });
    let docker_executor = executor::DockerExecutor::new(
        docker,
        &config.executor,
        &docker_host,
        effective.capacity.cpu_millis,
        config.reservation.cpu_millis,
        node,
        pressure_rx,
        cache_options,
        telemetry_wiring,
    )
    .await
    .context("initializing the Docker executor")?;

    // Bind the NodeService listener eagerly (ADR 0034) before entering the
    // session loop, so a port conflict fails the daemon here rather than after
    // it has registered. Absent `[listen]` config = no listener, no
    // advertisement — a legitimate posture (the agent's logs are unreachable
    // off-node). The handler reads the first LOG-consuming store; with telemetry
    // disabled that is `None` and every fetch answers UnknownAttempt.
    // The snapshot behind `/readyz` (ADR 0041). Built before either the
    // listener or the session, because both hold a handle to it and neither
    // knows about the other: the session writes, the listener reads.
    let health = health::AgentHealth::new(node);

    let mut node_service_join = None;
    if let Some(listen) = &config.listen {
        let listener = node_service::NodeServiceListener::bind(listen.addr, Arc::clone(&tls_store))
            .context("binding the NodeService listener")?;
        tracing::info!(
            service_addr = ?config.service_addr(),
            "NodeService listener bound; coordinators can dial for job logs (ADR 0034)"
        );
        node_service_join = Some(node_service::serve_until(
            listener,
            telemetry.log_store.clone(),
            telemetry.metric_store.clone(),
            listeners_rx.clone(),
        ));
    }

    // Bind and serve the Prometheus `/metrics` server when configured (issue
    // #46), eagerly like the NodeService listener so a port conflict fails the
    // daemon here rather than after registration. Absent `metrics_addr` = no
    // server (the recorder still runs; nothing scrapes it) — a legitimate
    // posture for an agent whose metrics are pulled another way or not at all.
    let mut metrics_join = None;
    if let Some(metrics_addr) = config.metrics_addr {
        let listener = metrics_server::prepare_listener(metrics_addr)
            .await
            .context("binding the metrics server listener")?;
        tracing::info!(
            %metrics_addr,
            "agent operational listener bound: /metrics, /healthz, /readyz (issue #46, ADR 0041)"
        );
        metrics_join = Some(metrics_server::serve_until(
            listener,
            metrics_handle,
            gather_metrics,
            usage::render_exposition,
            health.clone(),
            listeners_rx,
        ));
    }

    let session = session::Session::new(
        node,
        effective.advertised,
        labels,
        journal,
        state,
        docker_executor,
    )
    .with_service_addr(config.service_addr())
    // Spot-only nodes (ADR 0044 §4) announce it at every registration.
    .with_preemptible_only(config.preemption.preemptible_only)
    // An interruption source makes StartJob check notice sizing (ADR 0044 §5).
    .with_interruption_source(
        config.preemption.interruption_source != config::InterruptionSource::None,
    )
    // Static host description + what detection read before `[capacity]`
    // overrides, so the node detail view can explain the advertised vector.
    .with_host_facts(hostinfo::collect(&detected), detected.as_resources())
    // Publish the executor as the `/metrics` node-usage source (usage.rs).
    .with_usage_metrics()
    // What `/readyz` answers from (ADR 0041).
    .with_health(health);

    tracing::info!("coppice agent started; entering the session loop");
    // Not `?`: whichever way the session loop ended, the teardown below still
    // has to run — the listeners are still up, the telemetry sinks still hold
    // unflushed segments, and leaking both on the error path would be a worse
    // exit than the error itself. The outcome is returned after step 4.
    let outcome = session::run(session, &config, tls_store, shutdown_rx).await;

    // The session loop has drained (ADR 0041 step 3); step 4 stops the
    // listeners only now (so `/readyz` can answer `draining` with a falling
    // `running` count throughout), joins every task this function owns, and
    // drops the telemetry sinks LAST so their segment janitors finish their
    // own drains rather than being dropped mid-write.
    //
    // Every join below shares one absolute deadline, and a task that misses it
    // is named and dropped: a shutdown step that waits on a Docker request or a
    // coordinator that stopped answering must not be able to wait forever
    // (issue #111, docs/agent-notes/architecture-gotchas.md).
    tracing::info!("agent: session loop drained; stopping listeners");
    let _ = listeners_tx.send(true);
    let deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN;
    if let Some(join) = node_service_join {
        drain_task("node-service", join, deadline).await;
    }
    if let Some(join) = metrics_join {
        drain_task("metrics-server", join, deadline).await;
    }
    drain_task("metrics-upkeep", upkeep_join, deadline).await;
    // The TLS reload poll has no shutdown watch of its own (it serves every
    // plane, and a reload is never mid-anything that matters), so it is aborted
    // rather than waited out.
    tls_reload_join.abort();
    let _ = tls_reload_join.await;
    tracing::info!("agent: listeners down; flushing telemetry");
    drop(telemetry);
    tracing::info!("coppice agent stopped");
    outcome
}
