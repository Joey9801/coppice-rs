//! Gated real-Docker integration suite for the concrete [`DockerExecutor`]
//! (docker-executor.md §12, S2 deliverable 10).
//!
//! # What this suite proves
//!
//! That the concrete Docker implementation *honors the `Executor` trait
//! contract* end to end against a real daemon: start/exit evidence, the
//! stop-vs-natural-exit race verdict (§4), OOM classification, TERM-trapping
//! stop grace, agent-restart adoption (§5), duplicate-start idempotency, the
//! §6 privilege-escalation posture, the §9 Critical-pressure start refusal, and
//! reap's no-op-on-unknown contract. These are the behaviours that can only be
//! observed against a live kernel/daemon (cgroup OOM kills, `no-new-privileges`,
//! the daemon's atomic race arbitration) — everything *correctness-bearing and
//! pure* (the §3 state table, §4 evidence extraction and start-error mapping,
//! §6 limits/UID translation, §9 threshold arithmetic) is unit-tested WITHOUT a
//! daemon in the modules themselves, per §12. This file deliberately does not
//! re-prove any of that; it only exercises the wired-together whole.
//!
//! # The gate
//!
//! Every test except [`pressure_critical_refuses_start`] begins with
//! `let Some(docker) = harness::docker().await else { return };` — if no Docker
//! daemon is reachable (the default here and in most dev checkouts) the test
//! prints a skip line and returns green. On a Docker-equipped host (or CI with
//! `DOCKER_HOST` pointed at a socket) the body runs for real. The tests are
//! written to be correct on that first real run: generous timeouts, filtered
//! exit draining (a live executor's events task is `coppice.node`-scoped, so
//! it sees die events only for its own node's containers — but a test that
//! runs several allocations under one executor still interleaves them, per
//! §4/§11), and `observe()`-polling where the exit channel is not itself
//! under test.
//!
//! # Reuse (S3–S6)
//!
//! The [`harness`] module is itself a deliverable: later sessions (disk-kill,
//! log-follow, metrics, xfs-quota) reuse `docker()`, `executor()`, `spec()`,
//! the wait/cleanup helpers, and the pinned image consts rather than
//! re-deriving them. Keep additions here backward-compatible.
//!
//! No `bollard` dev-dependency was added: `bollard` is already a normal
//! dependency of `coppice-agent`, and normal dependencies are in scope for a
//! package's integration-test targets (the same way `crash_journal.rs` names
//! `uuid`). The suite drives everything through the public `Executor` API and
//! `executor::docker::api`, reaching for raw `bollard` only to count containers
//! by label as a second, independent witness of idempotency/adoption.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration as StdDuration;

use bollard::query_parameters::ListContainersOptionsBuilder;
use bollard::Docker;
use tokio::sync::watch;

use coppice_agent::config::{DiskEnforcement, ExecutorConfig, ImageCacheConfig, TelemetryConfig};
use coppice_agent::executor::docker::api;
use coppice_agent::executor::docker::cache::CacheOptions;
use coppice_agent::executor::docker::TelemetryWiring;
use coppice_agent::executor::{
    classify_exit, Attribution, ContainerState, DockerExecutor, Executor, ExitCause, ExitInfo,
    ObservedContainer, SignalOutcome, StartError, StartSpec, StopOutcome,
};
use coppice_agent::node_service::{serve as serve_node_service, NodeServiceListener};
use coppice_agent::pressure::DiskPressure;
use coppice_agent::telemetry::{
    FilesystemSink, FilesystemSinkOptions, HubSink, LogQuery, LogStream, MetricSample,
    SinkInstance, SinkKind, StoredLogChunk, Telemetry, TelemetryHub,
};
use coppice_core::attempt::{AttemptOutcome, PreemptReason};
use coppice_core::bytes::ByteSize;
use coppice_core::id::{AllocationId, AttemptId, JobId, NodeId};
use coppice_core::preemption::NoticeSignal;
use coppice_core::resource::Resources;
use coppice_core::time::{Duration as CoreDuration, Timestamp};
use coppice_net::node_service::Client as NodeServiceClient;
use coppice_proto::pb::agent::v1 as node_pb;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose,
};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};

use anyhow::{anyhow, bail, ensure, Context};

/// Shared, S3–S6-reusable scaffolding: the daemon gate, executor construction,
/// spec minting, the exit/observe waiters, and best-effort cleanup.
mod harness {
    use super::*;

    // Every image the suite pulls comes from `mirror.gcr.io`, Google's
    // pull-through cache of Docker Hub's official images, not from Docker Hub
    // itself: GitHub-hosted runners share egress IPs, so anonymous Hub pulls
    // hit Hub's rate limit often enough to fail dozens of tests at once
    // (issue #175). The list in `docker-test-images.txt` is what
    // `scripts/pull-test-images.sh` pre-pulls in CI; `image_list_is_complete`
    // keeps it in step with the consts below.
    /// Pinned busybox image — a small, single-layer image that carries `sh`,
    /// `id`, `su`, `sleep`, and `trap`, everything the suite needs. Pinned to an
    /// exact tag so a daemon that already has it never re-resolves, and so a
    /// registry change never shifts test behaviour under us.
    pub const BUSYBOX: &str = "mirror.gcr.io/library/busybox:1.37.0";
    /// Dedicated tags, each used by exactly one test (see there).
    pub const BUSYBOX_MUSL: &str = "mirror.gcr.io/library/busybox:musl";
    pub const BUSYBOX_UCLIBC: &str = "mirror.gcr.io/library/busybox:uclibc";
    pub const BUSYBOX_GLIBC: &str = "mirror.gcr.io/library/busybox:glibc";
    pub const HELLO_WORLD: &str = "mirror.gcr.io/library/hello-world:latest";

    /// Every image any test here can pull.
    pub const ALL_IMAGES: &[&str] = &[
        BUSYBOX,
        BUSYBOX_MUSL,
        BUSYBOX_UCLIBC,
        BUSYBOX_GLIBC,
        HELLO_WORLD,
    ];

    /// The Docker endpoint under test. Runs the production resolver (which honors
    /// `DOCKER_HOST` and then probes well-known sockets, so CI and local Colima
    /// both connect), falling back to the historical default when resolution
    /// finds nothing — that way a daemonless machine still yields a host string
    /// and the gate below skips silently rather than erroring here.
    pub fn docker_host() -> String {
        api::resolve_host(None).unwrap_or_else(|_| "unix:///var/run/docker.sock".to_string())
    }

    /// The gate. Connects to the daemon and pings it under a 2s timeout; on any
    /// failure (no socket, unreachable, slow) prints a skip line and returns
    /// `None`, so a gated test can `let Some(docker) = harness::docker().await
    /// else { return };` and pass green on a daemon-less machine.
    pub async fn docker() -> Option<Docker> {
        let host = docker_host();
        let docker = match api::connect(&host) {
            Ok(docker) => docker,
            Err(err) => {
                eprintln!("skipping: no reachable Docker daemon (connect {host}: {err})");
                return None;
            }
        };
        match tokio::time::timeout(StdDuration::from_secs(2), docker.ping()).await {
            Ok(Ok(_)) => Some(docker),
            Ok(Err(err)) => {
                eprintln!("skipping: no reachable Docker daemon (ping: {err})");
                None
            }
            Err(_) => {
                eprintln!("skipping: no reachable Docker daemon (ping timed out)");
                None
            }
        }
    }

    /// Build a fresh executor over `docker` with a defaulted [`ExecutorConfig`]
    /// (docker_host auto-discovered via [`docker_host`], default_uid 65534,
    /// pids_limit 4096 — overridden by nothing) and a fresh node identity. Returns the
    /// pressure [`watch::Sender`] so a test can flip host disk pressure (§9).
    ///
    /// Must be called inside a tokio runtime: [`DockerExecutor::new`] spawns the
    /// events task, and dropping the returned executor aborts it (agent death).
    pub async fn executor(docker: Docker) -> (DockerExecutor, watch::Sender<DiskPressure>) {
        executor_as(docker, NodeId::new()).await
    }

    /// [`executor`] under a caller-chosen node identity — the seam a test that
    /// models an *agent restart* needs.
    ///
    /// Production persists the node id (`identity.rs`), so a restarted agent
    /// comes back as the same node; the executor's daemon queries are scoped to
    /// `coppice.node` so that concurrent agents (and this suite's concurrent
    /// executors) never reconcile each other's containers. A successor executor
    /// therefore has to be handed its predecessor's id, or it will not see the
    /// survivor it is meant to adopt.
    pub async fn executor_as(
        docker: Docker,
        node: NodeId,
    ) -> (DockerExecutor, watch::Sender<DiskPressure>) {
        let config = ExecutorConfig {
            whole_core_affinity: false,
            ..Default::default()
        };
        // Existing S2 tests exercise lifecycle behavior and run concurrently;
        // keep them out of the host-global affinity allocator. The dedicated
        // S3 test below opts in explicitly.
        executor_with_node(docker, config, node).await
    }

    /// [`executor`] with a caller-supplied [`ExecutorConfig`] — the seam the S4
    /// disk-kill tests use to force `disk_enforcement = poll` with a short
    /// `disk_poll_interval`. Same fresh node identity and `Ok`-initial pressure
    /// channel as [`executor`]; existing tests are unaffected (they still go
    /// through [`executor`]).
    pub async fn executor_with(
        docker: Docker,
        config: ExecutorConfig,
    ) -> (DockerExecutor, watch::Sender<DiskPressure>) {
        executor_with_node(docker, config, NodeId::new()).await
    }

    /// [`executor_with`] under a caller-chosen node identity (see [`executor_as`]).
    pub async fn executor_with_node(
        docker: Docker,
        config: ExecutorConfig,
        node: NodeId,
    ) -> (DockerExecutor, watch::Sender<DiskPressure>) {
        let (tx, rx) = watch::channel(DiskPressure::Ok);
        // `None` telemetry: these lifecycle tests do not assert on collection, and
        // the docker-gated telemetry suite (a later phase) wires it explicitly.
        let exec = DockerExecutor::new(
            docker,
            &config,
            &docker_host(),
            1000,
            0,
            node,
            rx,
            cache_options(),
            None,
        )
        .await
        .expect("initialize Docker executor");
        (exec, tx)
    }

    /// A default in-memory [`CacheOptions`] for the harness (docker-executor.md
    /// §7): no state file (`None`) since no cache test needs persistence across
    /// an executor restart — the reconcile against `docker image ls` rebuilds
    /// the inventory from reality on every construction — empty pressure paths
    /// (the live janitor stays TTL-only under `Ok` pressure), high_pct 85, and
    /// the default 30m TTL / 2-pull config. A tempdir-backed `state_path` would
    /// add nothing a test asserts on, so it is deliberately omitted.
    pub fn cache_options() -> CacheOptions {
        CacheOptions {
            config: ImageCacheConfig::default(),
            state_path: None,
            pressure_paths: Vec::new(),
            high_pct: 85,
            swept: None,
        }
    }

    /// The busybox image's on-disk size, pulling it first if the daemon does not
    /// already have it. The poll disk-kill test sizes its budget from this so the
    /// enforced writable budget (`disk − image_size`) lands in a known,
    /// small window (§6.2).
    pub async fn image_size(docker: &Docker, image: &str) -> anyhow::Result<ByteSize> {
        if docker
            .inspect_image(
                image,
                None::<bollard::query_parameters::InspectImageOptions>,
            )
            .await
            .is_err()
        {
            let options = bollard::query_parameters::CreateImageOptionsBuilder::new()
                .from_image(image)
                .build();
            let mut stream = docker.create_image(Some(options), None, None);
            use tokio_stream::StreamExt;
            while let Some(item) = stream.next().await {
                item.map_err(|e| anyhow!("pulling {image}: {e}"))?;
            }
        }
        let inspect = docker
            .inspect_image(
                image,
                None::<bollard::query_parameters::InspectImageOptions>,
            )
            .await
            .map_err(|e| anyhow!("inspecting {image}: {e}"))?;
        // Docker reports the size as a signed integer; this is the crossing
        // into a typed size, mirroring what `lifecycle.rs` does with the same
        // field.
        let size = ByteSize::from_bytes(inspect.size.unwrap_or(0).max(0) as u64);
        ensure!(
            !size.is_zero(),
            "image {image} reported a zero on-disk size"
        );
        Ok(size)
    }

    /// Affinity-enabled executor sized to the physical topology the daemon's
    /// cpusets apply to. Mirrors `Topology::discover`: sysfs sibling groups on
    /// Linux, the daemon's NCPU elsewhere (macOS, where the daemon is a Linux
    /// VM and host topology is the wrong numbering). Used only by the
    /// serial-in-itself S3 cpuset integration test.
    pub async fn physical_cores(docker: &Docker) -> u64 {
        if cfg!(target_os = "linux") {
            let mut groups = std::collections::BTreeSet::new();
            for entry in std::fs::read_dir("/sys/devices/system/cpu").expect("read CPU sysfs") {
                let entry = entry.expect("CPU sysfs entry");
                let name = entry.file_name();
                if !name.to_string_lossy().starts_with("cpu") {
                    continue;
                }
                if let Ok(siblings) =
                    std::fs::read_to_string(entry.path().join("topology/thread_siblings_list"))
                {
                    groups.insert(siblings.trim().to_string());
                }
            }
            u64::try_from(groups.len()).expect("physical core count fits u64")
        } else {
            let info = docker.info().await.expect("daemon /info");
            info.ncpu
                .filter(|n| *n > 0)
                .and_then(|n| u64::try_from(n).ok())
                .expect("daemon /info reported no usable NCPU")
        }
    }

    pub async fn affinity_executor(
        docker: Docker,
    ) -> (DockerExecutor, watch::Sender<DiskPressure>) {
        // The config's docker_host must describe the daemon actually under
        // test: on non-Linux hosts topology discovery gates its NCPU
        // fallback on the transport being local.
        let host = docker_host();
        let config = ExecutorConfig {
            docker_host: Some(host.clone()),
            ..Default::default()
        };
        let physical = physical_cores(&docker).await;
        let (tx, rx) = watch::channel(DiskPressure::Ok);
        let exec = DockerExecutor::new(
            docker,
            &config,
            &host,
            physical * 1000,
            0,
            NodeId::new(),
            rx,
            cache_options(),
            None,
        )
        .await
        .expect("initialize affinity executor");
        (exec, tx)
    }

    pub async fn cpuset(docker: &Docker, allocation: AllocationId) -> anyhow::Result<String> {
        let inspect = docker
            .inspect_container(
                &format!("coppice-{allocation}"),
                None::<bollard::query_parameters::InspectContainerOptions>,
            )
            .await?;
        inspect
            .host_config
            .and_then(|host| host.cpuset_cpus)
            .ok_or_else(|| anyhow!("container {allocation} has no CpusetCpus"))
    }

    /// A [`StartSpec`] with fresh v7 ids (`AllocationId::new()` mints
    /// `Uuid::now_v7`), the given image/command, no entrypoint override, no
    /// runtime bound. `limits` is applied verbatim (§6).
    pub fn spec(image: &str, cmd: &[&str], limits: Resources) -> StartSpec {
        StartSpec {
            allocation: AllocationId::new(),
            attempt: AttemptId::new(),
            job: JobId::new(),
            image: image.to_string(),
            command: cmd.iter().map(|s| s.to_string()).collect(),
            entrypoint: None,
            env: Default::default(),
            limits,
            max_runtime: None,
            launch_bound: coppice_agent::executor::LaunchBound::none(),
        }
    }

    /// Await a natural exit for exactly `alloc` via `next_exit`, draining and
    /// discarding exits for *other* allocations. The events task is
    /// `coppice.node`-scoped (§4/§11), so those can only be unrelated
    /// allocations of this same executor's node — never other concurrent
    /// tests'. Fails on a `secs` timeout.
    pub async fn wait_exit(
        exec: &DockerExecutor,
        alloc: AllocationId,
        secs: u64,
    ) -> anyhow::Result<ExitInfo> {
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(secs);
        loop {
            let now = tokio::time::Instant::now();
            ensure!(
                now < deadline,
                "timed out after {secs}s waiting for exit of {alloc}"
            );
            match tokio::time::timeout(deadline - now, exec.next_exit()).await {
                Ok(ev) if ev.allocation == alloc => return Ok(ev.exit),
                Ok(_) => continue, // another allocation's exit — keep draining
                Err(_) => anyhow::bail!("timed out after {secs}s waiting for exit of {alloc}"),
            }
        }
    }

    /// Poll `observe()` every 250ms until `alloc` reports [`ContainerState::Exited`],
    /// returning its evidence. Used where the *exit channel* is not the thing
    /// under test (so a startup-race missed die event, §11, cannot flake it):
    /// `observe()` reads the daemon's own container list directly.
    pub async fn wait_observed_exit(
        exec: &DockerExecutor,
        alloc: AllocationId,
        secs: u64,
    ) -> anyhow::Result<ExitInfo> {
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(secs);
        loop {
            let observed = exec.observe().await.map_err(|e| anyhow!("observe: {e}"))?;
            if let Some(c) = observed.iter().find(|c| c.allocation == alloc) {
                if let ContainerState::Exited(info) = c.state {
                    return Ok(info);
                }
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "timed out after {secs}s waiting for {alloc} to be observed Exited"
            );
            tokio::time::sleep(StdDuration::from_millis(250)).await;
        }
    }

    /// Poll `observe()` every 250ms until `alloc` reports
    /// [`ContainerState::Running`], returning the full [`ObservedContainer`] (so
    /// callers can assert the recovered attempt/job ids, §5).
    pub async fn wait_observed_running(
        exec: &DockerExecutor,
        alloc: AllocationId,
        secs: u64,
    ) -> anyhow::Result<ObservedContainer> {
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(secs);
        loop {
            let observed = exec.observe().await.map_err(|e| anyhow!("observe: {e}"))?;
            if let Some(c) = observed.iter().find(|c| c.allocation == alloc) {
                if matches!(c.state, ContainerState::Running { .. }) {
                    return Ok(*c);
                }
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "timed out after {secs}s waiting for {alloc} to be observed Running"
            );
            tokio::time::sleep(StdDuration::from_millis(250)).await;
        }
    }

    /// Raw-`bollard` count of containers (any state) carrying
    /// `coppice.allocation=<alloc>` — an independent witness of the "exactly one
    /// container per allocation" idempotency/adoption invariant (§5), separate
    /// from what `observe()` reports.
    pub async fn count_containers_by_alloc(
        docker: &Docker,
        alloc: AllocationId,
    ) -> anyhow::Result<usize> {
        let mut filters = HashMap::new();
        filters.insert(
            "label".to_string(),
            vec![format!("coppice.allocation={alloc}")],
        );
        let options = ListContainersOptionsBuilder::new()
            .all(true)
            .filters(&filters)
            .build();
        let list = docker
            .list_containers(Some(options))
            .await
            .map_err(|e| anyhow!("list_containers: {e}"))?;
        Ok(list.len())
    }

    /// The `coppice.image-digest` label a container carries (§5) — the exact
    /// digest the cache pinned for it (§7), so a cache test can name the pin/entry
    /// without re-deriving `digest_of` (which is crate-internal).
    pub async fn image_digest_label(
        docker: &Docker,
        alloc: AllocationId,
    ) -> anyhow::Result<String> {
        let inspect = docker
            .inspect_container(
                &format!("coppice-{alloc}"),
                None::<bollard::query_parameters::InspectContainerOptions>,
            )
            .await
            .map_err(|e| anyhow!("inspect: {e}"))?;
        inspect
            .config
            .and_then(|config| config.labels)
            .and_then(|labels| labels.get("coppice.image-digest").cloned())
            .filter(|digest| !digest.is_empty())
            .ok_or_else(|| anyhow!("container {alloc} has no coppice.image-digest label"))
    }

    /// Best-effort untag/remove of a dedicated test image, so a cache test that
    /// asserts a *pull happened* starts from a known-absent reference. Ignores
    /// every error (the image may not be present at all).
    pub async fn remove_image_best_effort(docker: &Docker, reference: &str) {
        let options = bollard::query_parameters::RemoveImageOptionsBuilder::new()
            .force(true)
            .build();
        let _ = docker.remove_image(reference, Some(options), None).await;
    }

    /// Create an image no registry has, tagged `reference`, the way a user's own
    /// `docker build` would: commit a never-started busybox container.
    pub async fn build_local_image(docker: &Docker, reference: &str) -> anyhow::Result<()> {
        image_size(docker, BUSYBOX).await?; // pulls it if absent
        let container = docker
            .create_container(
                None::<bollard::query_parameters::CreateContainerOptions>,
                bollard::models::ContainerCreateBody {
                    image: Some(BUSYBOX.to_string()),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| anyhow!("create: {e}"))?
            .id;
        let (repo, tag) = reference
            .rsplit_once(':')
            .ok_or_else(|| anyhow!("{reference} has no tag"))?;
        let committed = docker
            .commit_container(
                bollard::query_parameters::CommitContainerOptionsBuilder::new()
                    .container(&container)
                    .repo(repo)
                    .tag(tag)
                    .build(),
                bollard::models::ContainerConfig {
                    // Makes the image id unique, so it shares no tag with another.
                    labels: Some(HashMap::from([(
                        "coppice.test-image".to_string(),
                        reference.to_string(),
                    )])),
                    ..Default::default()
                },
            )
            .await;
        let _ = docker
            .remove_container(
                &container,
                None::<bollard::query_parameters::RemoveContainerOptions>,
            )
            .await;
        committed.map_err(|e| anyhow!("commit: {e}"))?;
        Ok(())
    }

    /// Best-effort teardown: stop (tiny grace) then reap each allocation,
    /// ignoring every error. Called at the end of every test — including via the
    /// `let r = async {…}.await; cleanup(…).await; r.unwrap();` structure — so a
    /// container is removed even when an assertion fails mid-body.
    pub async fn cleanup(exec: &DockerExecutor, allocs: &[AllocationId]) {
        for &alloc in allocs {
            // A sub-second grace still ceils to a 1s SIGTERM→SIGKILL window
            // (grace_to_secs_ceil), which is plenty to tear a test container down.
            let _ = exec.stop(alloc, CoreDuration::from_millis(1)).await;
            let _ = exec.reap(alloc).await;
        }
    }

    // ---- S6b telemetry scaffolding (docker-executor.md §8) ------------------

    /// The [`AGENT_LOG_RESUME_REPLAYED_CHUNKS_TOTAL`] metric name (docker-executor.md
    /// §8.2). The const is `pub(crate)` in `executor::docker`, so the integration
    /// test names the stable public metric string directly.
    pub const REPLAY_COUNTER: &str = "agent_log_resume_replayed_chunks_total";

    /// Build a telemetry-wired executor over `docker`, its filesystem sink rooted
    /// at `root`. Returns the executor, the pressure sender, the shared hub, and
    /// the sink handle (a read handle over the same segments the collectors write).
    /// The metrics interval is a test-fast 1s and `drain_force_after` a long 10m,
    /// so reap's drain barrier always *waits* for the follower's real EOF — the
    /// forced-drain arm is the Part-1 unit matrix, not this suite.
    pub async fn executor_with_telemetry(
        docker: Docker,
        root: &std::path::Path,
    ) -> (
        DockerExecutor,
        watch::Sender<DiskPressure>,
        TelemetryHub,
        FilesystemSink,
    ) {
        executor_with_telemetry_opts(docker, root, |_| {}).await
    }

    /// [`executor_with_telemetry`] with a [`FilesystemSinkOptions`] mutation seam,
    /// mirroring `fs_sink.rs`'s `sink_with` idiom — the segment-roll test forces a
    /// tiny `segment_max`. Defaults otherwise match production
    /// ([`FilesystemSinkOptions::new`]).
    pub async fn executor_with_telemetry_opts(
        docker: Docker,
        root: &std::path::Path,
        mutate: impl FnOnce(&mut FilesystemSinkOptions),
    ) -> (
        DockerExecutor,
        watch::Sender<DiskPressure>,
        TelemetryHub,
        FilesystemSink,
    ) {
        let config = ExecutorConfig {
            whole_core_affinity: false,
            ..Default::default()
        };
        executor_with_telemetry_full(docker, root, config, mutate).await
    }

    /// [`executor_with_telemetry`] over a **caller-supplied** [`ExecutorConfig`] —
    /// the poll-mode disk-metric test needs `disk_enforcement = Poll` with a short
    /// `disk_poll_interval` so the enforcer's container-list sweep populates the
    /// shared `DiskReadings` the samplers read `disk_writable_bytes` from. Same
    /// single both-kinds filesystem sink and fast 1s metrics interval as
    /// [`executor_with_telemetry`]; the `FilesystemSinkOptions` are left at their
    /// production defaults.
    pub async fn executor_with_telemetry_config(
        docker: Docker,
        root: &std::path::Path,
        config: ExecutorConfig,
    ) -> (
        DockerExecutor,
        watch::Sender<DiskPressure>,
        TelemetryHub,
        FilesystemSink,
    ) {
        executor_with_telemetry_full(docker, root, config, |_| {}).await
    }

    /// The shared body behind [`executor_with_telemetry_opts`] and
    /// [`executor_with_telemetry_config`]: build the single both-kinds filesystem
    /// sink (through the `mutate` seam), wire it into a hub, and construct a
    /// telemetry executor over the supplied `config`.
    async fn executor_with_telemetry_full(
        docker: Docker,
        root: &std::path::Path,
        config: ExecutorConfig,
        mutate: impl FnOnce(&mut FilesystemSinkOptions),
    ) -> (
        DockerExecutor,
        watch::Sender<DiskPressure>,
        TelemetryHub,
        FilesystemSink,
    ) {
        let mut opts = FilesystemSinkOptions::new(root.to_path_buf());
        mutate(&mut opts);
        let sink = FilesystemSink::new(opts)
            .await
            .expect("build filesystem telemetry sink");
        // One sink instance for both streams; a small queue is ample for a single
        // test container (§8.3 default is 1024).
        let hub = TelemetryHub::new(
            vec![HubSink {
                sink: SinkInstance::Filesystem(sink.clone()),
                kinds: vec![SinkKind::Metrics, SinkKind::Logs],
            }],
            64,
        );
        let wiring = TelemetryWiring {
            hub: hub.clone(),
            stores: vec![sink.clone()],
            // The single sink consumes logs, so it is also the §8.2 resume authority.
            log_store: Some(sink.clone()),
            metrics_interval: StdDuration::from_secs(1),
            drain_force_after: StdDuration::from_secs(600),
            log_eof_grace: StdDuration::from_secs(30),
        };
        let (tx, rx) = watch::channel(DiskPressure::Ok);
        let exec = DockerExecutor::new(
            docker,
            &config,
            &docker_host(),
            1000,
            0,
            node_for_root(root),
            rx,
            cache_options(),
            Some(wiring),
        )
        .await
        .expect("initialize telemetry executor");
        (exec, tx, hub, sink)
    }

    /// The node identity of the agent whose telemetry lives under `root`.
    ///
    /// The telemetry suite models an agent crash as "drop the executor, build
    /// another over the SAME root", which is a *restart of one agent* — and a
    /// restarted agent keeps its persisted node id (`identity.rs`), which the
    /// `coppice.node`-scoped daemon queries need to see the survivor it adopts.
    /// Keying the id off the root reproduces that without threading an id
    /// through every test: same root ⇒ same node, distinct tempdirs ⇒ distinct
    /// nodes, so concurrent tests stay isolated from each other.
    pub fn node_for_root(root: &std::path::Path) -> NodeId {
        static NODES: std::sync::OnceLock<std::sync::Mutex<HashMap<std::path::PathBuf, NodeId>>> =
            std::sync::OnceLock::new();
        let mut nodes = NODES
            .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
            .lock()
            .expect("node registry lock");
        *nodes.entry(root.to_path_buf()).or_insert_with(NodeId::new)
    }

    /// The daemon's own retained log lines for a container, via raw bollard logs
    /// (`follow=false, timestamps=false, stdout+stderr, tail=all`). The "every
    /// daemon-returned chunk is retained" oracle: what the daemon still holds must
    /// be a subsequence of what the store holds (§8.2). Payloads are concatenated
    /// in delivery order and split on newlines, dropping the trailing empty.
    pub async fn daemon_log_lines(docker: &Docker, name: &str) -> anyhow::Result<Vec<String>> {
        use bollard::container::LogOutput;
        use tokio_stream::StreamExt;
        let options = bollard::query_parameters::LogsOptionsBuilder::new()
            .follow(false)
            .stdout(true)
            .stderr(true)
            .timestamps(false)
            .tail("all")
            .build();
        let mut stream = docker.logs(name, Some(options));
        let mut blob: Vec<u8> = Vec::new();
        while let Some(item) = stream.next().await {
            match item {
                Ok(LogOutput::StdOut { message })
                | Ok(LogOutput::StdErr { message })
                | Ok(LogOutput::Console { message }) => blob.extend_from_slice(&message),
                Ok(LogOutput::StdIn { .. }) => {}
                Err(err) => return Err(anyhow!("daemon logs for {name}: {err}")),
            }
        }
        Ok(lines_of(&blob))
    }

    /// Every stored chunk for `(job, attempt)` across all live segments, in
    /// `(at, insertion order)` — the whole `UNIX_EPOCH..=far-future` range. An
    /// unknown attempt (nothing written yet) reads as empty.
    pub async fn stored_chunks(
        sink: &FilesystemSink,
        job: JobId,
        attempt: AttemptId,
    ) -> Vec<StoredLogChunk> {
        let to = Timestamp::now() + CoreDuration::from_days(3650);
        sink.log_chunks(
            &job,
            &attempt,
            None,
            LogQuery::Range {
                from: Timestamp::UNIX_EPOCH,
                to,
            },
        )
        .await
        .unwrap_or_default()
    }

    /// The stored chunks rendered as log lines (payloads concatenated in stored
    /// order, split on newlines) — the store side of the retention oracle. Chunks
    /// are busybox's whole line-buffered lines; nothing is stripped beyond the
    /// newline framing the split consumes.
    pub fn chunk_lines(chunks: &[StoredLogChunk]) -> Vec<String> {
        let mut blob = Vec::new();
        for chunk in chunks {
            blob.extend_from_slice(&chunk.bytes);
        }
        lines_of(&blob)
    }

    /// Split a payload blob into non-empty newline-delimited lines.
    fn lines_of(blob: &[u8]) -> Vec<String> {
        String::from_utf8_lossy(blob)
            .split('\n')
            .filter(|line| !line.is_empty())
            .map(str::to_string)
            .collect()
    }

    /// `needle` is a subsequence of `haystack`: every element of `needle` appears
    /// in `haystack` in order (the store may hold strictly more). The §8.2
    /// "no daemon-returned chunk is discarded" oracle.
    pub fn is_subsequence(needle: &[String], haystack: &[String]) -> bool {
        first_missing(needle, haystack).is_none()
    }

    /// The first element of `needle` that the in-order walk of `haystack` cannot
    /// match, as `(index into needle, line)` — the diagnostic behind
    /// [`is_subsequence`], so a retention failure names the missing line rather
    /// than just the fact of one.
    pub fn first_missing<'a>(
        needle: &'a [String],
        haystack: &[String],
    ) -> Option<(usize, &'a String)> {
        let mut it = haystack.iter();
        needle
            .iter()
            .enumerate()
            .find(|(_, want)| !it.by_ref().any(|have| have == *want))
    }

    /// The leading token of each line (`tick-N` for the fat printers), so a
    /// diagnostic over kilobyte lines stays readable.
    pub fn line_heads(lines: &[String]) -> Vec<&str> {
        lines
            .iter()
            .map(|line| line.split(' ').next().unwrap_or(line.as_str()))
            .collect()
    }

    /// Poll `sink` every 250ms until `(job, attempt)` holds at least `min` stored
    /// chunks, returning them. Generous deadline — Colima is slow.
    pub async fn wait_for_chunks(
        sink: &FilesystemSink,
        job: JobId,
        attempt: AttemptId,
        min: usize,
        secs: u64,
    ) -> anyhow::Result<Vec<StoredLogChunk>> {
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(secs);
        loop {
            let chunks = stored_chunks(sink, job, attempt).await;
            if chunks.len() >= min {
                return Ok(chunks);
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "timed out after {secs}s waiting for >= {min} stored chunks (have {})",
                chunks.len()
            );
            tokio::time::sleep(StdDuration::from_millis(250)).await;
        }
    }

    /// Poll until at least one metric sample exists for `(job, attempt)`, returning
    /// them all.
    pub async fn wait_for_metric(
        sink: &FilesystemSink,
        job: JobId,
        attempt: AttemptId,
        secs: u64,
    ) -> anyhow::Result<Vec<MetricSample>> {
        let to = Timestamp::now() + CoreDuration::from_days(3650);
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(secs);
        loop {
            let samples = sink
                .metric_samples(&job, &attempt, Timestamp::UNIX_EPOCH, to)
                .await
                .unwrap_or_default();
            if !samples.is_empty() {
                return Ok(samples);
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "timed out after {secs}s waiting for a metric sample"
            );
            tokio::time::sleep(StdDuration::from_millis(250)).await;
        }
    }

    /// The current metric-sample count for `(job, attempt)`.
    pub async fn metric_count(sink: &FilesystemSink, job: JobId, attempt: AttemptId) -> usize {
        let to = Timestamp::now() + CoreDuration::from_days(3650);
        sink.metric_samples(&job, &attempt, Timestamp::UNIX_EPOCH, to)
            .await
            .map(|s| s.len())
            .unwrap_or(0)
    }

    /// The whole-second floor (in micros) of the store's current `MAX(at)` over
    /// the attempt's log rows — the §8.2 resume boundary a fresh executor derives
    /// on adoption. `None` when the attempt has no log rows yet.
    pub async fn boundary_floor_micros(
        sink: &FilesystemSink,
        job: JobId,
        attempt: AttemptId,
    ) -> anyhow::Result<Option<i64>> {
        // A store error is surfaced, never folded into `None`: issue #112 hid a
        // poisoned segment behind a misleading "no log rows" failure this way.
        let Some(max) = sink.max_log_timestamp(&job, &attempt).await? else {
            return Ok(None);
        };
        let micros = max.as_micros();
        Ok(Some(micros - micros.rem_euclid(1_000_000)))
    }

    /// Assert the §8.2 bounded-duplication contract over stored chunks: with
    /// unique `tick-N` payloads any line appearing more than once is a
    /// restart-recovery replay, so (a) it may appear at most `max_copies` times,
    /// and (b) every occurrence's `at` must fall inside one of the recovery
    /// `boundaries` (each a whole-second floor in micros; the boundary second is
    /// `[floor, floor+1s)`). Uninterrupted collection passes `&[]` boundaries with
    /// `max_copies = 1` — no line may repeat at all.
    pub fn assert_bounded_duplicates(
        chunks: &[StoredLogChunk],
        boundaries: &[i64],
        max_copies: usize,
    ) -> anyhow::Result<()> {
        let mut groups: HashMap<String, Vec<i64>> = HashMap::new();
        for chunk in chunks {
            let line = String::from_utf8_lossy(&chunk.bytes)
                .trim_end_matches('\n')
                .to_string();
            groups.entry(line).or_default().push(chunk.at.as_micros());
        }
        for (line, ats) in &groups {
            if ats.len() <= 1 {
                continue;
            }
            ensure!(
                ats.len() <= max_copies,
                "line {line:?} appears {} times, above the {max_copies} the recovery count permits (§8.2)",
                ats.len()
            );
            for &at in ats {
                ensure!(
                    boundaries
                        .iter()
                        .any(|&lo| at >= lo && at < lo + 1_000_000),
                    "duplicated line {line:?} at {at}µs is outside every recovery boundary second {boundaries:?} (§8.2)"
                );
            }
        }
        Ok(())
    }

    /// Whether an attempt is marked ended in the store (§8.4): its `list_attempts`
    /// row carries `ended_at`.
    pub async fn attempt_ended(sink: &FilesystemSink, job: JobId, attempt: AttemptId) -> bool {
        sink.list_attempts(Some(&job))
            .await
            .map(|attempts| {
                attempts
                    .iter()
                    .any(|a| a.attempt == attempt && a.ended_at.is_some())
            })
            .unwrap_or(false)
    }

    /// The number of segment files an attempt has on disk (§8.4).
    pub async fn attempt_segments(sink: &FilesystemSink, job: JobId, attempt: AttemptId) -> usize {
        sink.list_attempts(Some(&job))
            .await
            .ok()
            .and_then(|attempts| {
                attempts
                    .into_iter()
                    .find(|a| a.attempt == attempt)
                    .map(|a| a.segments)
            })
            .unwrap_or(0)
    }

    /// A process-global [`metrics`] debugging recorder, installed once (a metrics
    /// recorder can only be set once per process, and the gated tests share the
    /// binary). Returns the snapshotter, or `None` if another component already
    /// installed a recorder (nothing does today) — callers then skip counter
    /// assertions rather than fail.
    pub fn metrics_snapshotter() -> Option<&'static metrics_util::debugging::Snapshotter> {
        use metrics_util::debugging::DebuggingRecorder;
        use std::sync::OnceLock;
        static SNAP: OnceLock<Option<metrics_util::debugging::Snapshotter>> = OnceLock::new();
        SNAP.get_or_init(|| {
            let recorder = DebuggingRecorder::new();
            let snapshotter = recorder.snapshotter();
            match recorder.install() {
                Ok(()) => Some(snapshotter),
                Err(_) => {
                    eprintln!(
                        "skipping counter assertions: a metrics recorder is already installed"
                    );
                    None
                }
            }
        })
        .as_ref()
    }

    /// The current value of a global counter, or `None` when no recorder could be
    /// installed (counter assertions are then skipped).
    pub fn counter_value(name: &str) -> Option<u64> {
        use metrics_util::debugging::DebugValue;
        metrics_snapshotter().map(|snap| {
            snap.snapshot()
                .into_vec()
                .into_iter()
                .find_map(|(key, _unit, _desc, value)| (key.key().name() == name).then_some(value))
                .map(|value| match value {
                    DebugValue::Counter(n) => n,
                    _ => 0,
                })
                .unwrap_or(0)
        })
    }

    /// Build a [`TelemetryWiring`] from a [`Telemetry`] the exact way `lib.rs`'s
    /// `run_daemon` does — the whole point of the production-path test is that the
    /// wiring the executor runs on is assembled here, not hand-rolled with its
    /// `log_store` pre-chosen. `metrics_interval`/`drain_force_after` come from the
    /// same config the sinks were built from.
    pub fn wiring_of(telemetry: &Telemetry, config: &TelemetryConfig) -> TelemetryWiring {
        TelemetryWiring {
            hub: telemetry.hub.clone(),
            stores: telemetry.stores.clone(),
            log_store: telemetry.log_store.clone(),
            metrics_interval: config.metrics_interval,
            drain_force_after: config.drain_force_after,
            log_eof_grace: config.log_eof_grace,
        }
    }

    /// A telemetry executor over a **caller-supplied** [`TelemetryWiring`] — the
    /// seam the production-build and empty-sinks tests need, where the wiring comes
    /// from [`telemetry::build`](coppice_agent::telemetry::build) or from an empty
    /// config rather than from [`executor_with_telemetry`]'s single-sink shortcut.
    /// The node identity is the caller's (see [`executor_as`]): the production-build
    /// test rebuilds over the same data dir to model a restart, so both halves have
    /// to run as the same node. `Ok`-initial pressure channel and cache options as
    /// the rest of the harness.
    pub async fn executor_from_wiring(
        docker: Docker,
        wiring: TelemetryWiring,
        node: NodeId,
    ) -> (DockerExecutor, watch::Sender<DiskPressure>) {
        let config = ExecutorConfig {
            whole_core_affinity: false,
            ..Default::default()
        };
        let (tx, rx) = watch::channel(DiskPressure::Ok);
        let exec = DockerExecutor::new(
            docker,
            &config,
            &docker_host(),
            1000,
            0,
            node,
            rx,
            cache_options(),
            Some(wiring),
        )
        .await
        .expect("initialize telemetry executor from a supplied wiring");
        (exec, tx)
    }

    /// [`stored_chunks`] restricted to one stream (`Some`) or unfiltered (`None`),
    /// over the whole time range — the read side of the §8.2 stdout/stderr tagging.
    pub async fn stored_chunks_of(
        sink: &FilesystemSink,
        job: JobId,
        attempt: AttemptId,
        stream: Option<LogStream>,
    ) -> Vec<StoredLogChunk> {
        let to = Timestamp::now() + CoreDuration::from_days(3650);
        sink.log_chunks(
            &job,
            &attempt,
            stream,
            LogQuery::Range {
                from: Timestamp::UNIX_EPOCH,
                to,
            },
        )
        .await
        .unwrap_or_default()
    }

    /// Every stored metric sample for `(job, attempt)` over the whole time range.
    pub async fn all_metric_samples(
        sink: &FilesystemSink,
        job: JobId,
        attempt: AttemptId,
    ) -> Vec<MetricSample> {
        let to = Timestamp::now() + CoreDuration::from_days(3650);
        sink.metric_samples(&job, &attempt, Timestamp::UNIX_EPOCH, to)
            .await
            .unwrap_or_default()
    }

    /// The number of stored chunks whose `at` falls inside the boundary second
    /// `[floor, floor + 1s)` — the at-most-one-extra-copy bound the §8.2
    /// indistinguishable-occurrences case is allowed (test 6).
    pub fn chunks_in_boundary_second(chunks: &[StoredLogChunk], floor: i64) -> usize {
        chunks
            .iter()
            .filter(|c| {
                let at = c.at.as_micros();
                at >= floor && at < floor + 1_000_000
            })
            .count()
    }

    /// A container's [`LABEL_IMAGE_BYTES`] value (`coppice.image-bytes`), parsed to a
    /// `u64` — the constant per-attempt `disk_image_bytes` the sampler stamps and
    /// adoption recovers (§8.1). Errors if the label is absent or not decimal.
    pub async fn image_bytes_label(docker: &Docker, alloc: AllocationId) -> anyhow::Result<u64> {
        let inspect = docker
            .inspect_container(
                &format!("coppice-{alloc}"),
                None::<bollard::query_parameters::InspectContainerOptions>,
            )
            .await
            .map_err(|e| anyhow!("inspect: {e}"))?;
        let raw = inspect
            .config
            .and_then(|config| config.labels)
            .and_then(|labels| labels.get("coppice.image-bytes").cloned())
            .ok_or_else(|| anyhow!("container {alloc} has no coppice.image-bytes label"))?;
        raw.parse::<u64>()
            .map_err(|e| anyhow!("image-bytes label {raw:?} is not decimal: {e}"))
    }

    /// Whether a live container of the given name still exists daemon-side (§5) — an
    /// independent witness that a failed reap left the container intact (test 4).
    pub async fn container_exists(docker: &Docker, name: &str) -> bool {
        docker
            .inspect_container(
                name,
                None::<bollard::query_parameters::InspectContainerOptions>,
            )
            .await
            .is_ok()
    }
}

// ---- 1. exit 0 ----------------------------------------------------------

/// A container that exits 0 reports code 0 / `Natural` with a stamped
/// `finished_at`; its evidence is retained by `observe()` until `reap`, and
/// `reap` is idempotent.
#[tokio::test]
async fn exit_zero() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker).await;
    let sp = harness::spec(harness::BUSYBOX, &["sh", "-c", "exit 0"], Resources::ZERO);
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        let info = harness::wait_exit(&exec, alloc, 30).await?;
        ensure!(info.code == 0, "expected code 0, got {}", info.code);
        ensure!(
            info.cause == ExitCause::Natural,
            "expected Natural, got {:?}",
            info.cause
        );
        ensure!(
            info.finished_at > Timestamp::UNIX_EPOCH,
            "finished_at was not stamped from the daemon's FinishedAt"
        );

        // Evidence retained until reap (§5): observe still reports it Exited.
        let observed = exec.observe().await?;
        ensure!(
            observed
                .iter()
                .any(|c| c.allocation == alloc && matches!(c.state, ContainerState::Exited(_))),
            "exit evidence must be retained until reap"
        );

        // Reap removes it from the runtime view.
        exec.reap(alloc).await?;
        let observed = exec.observe().await?;
        ensure!(
            !observed.iter().any(|c| c.allocation == alloc),
            "container must be gone from observe() after reap"
        );

        // Reap again: no-op on an already-gone allocation.
        exec.reap(alloc).await?;
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

/// The job's `env` overlay reaches the container's process environment.
///
/// Only a real daemon can prove this: the create body's `Env` list is
/// encoded here (unit-tested in `lifecycle.rs`), but whether Docker merges
/// it over the image's own `ENV` and hands it to PID 1 is the daemon's
/// behaviour, not ours. The container is its own assertion — `test "$FOO" =
/// bar` exits 0 only if the variable arrived with the right value — so a
/// dropped or mangled overlay shows up as exit 1, and an empty one as the
/// shell's unset-variable comparison failing.
#[tokio::test]
async fn env_overlay_reaches_the_container() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker).await;
    let mut sp = harness::spec(
        harness::BUSYBOX,
        &["sh", "-c", "test \"$FOO\" = bar && test \"$EMPTY\" = \"\""],
        Resources::ZERO,
    );
    sp.env = [
        ("FOO".to_string(), "bar".to_string()),
        // An empty value is legal and must arrive as an empty string, not
        // as an unset variable.
        ("EMPTY".to_string(), String::new()),
    ]
    .into_iter()
    .collect();
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        let info = harness::wait_exit(&exec, alloc, 30).await?;
        ensure!(
            info.code == 0,
            "the container did not see its env overlay (exit {})",
            info.code
        );
        ensure!(
            info.cause == ExitCause::Natural,
            "expected Natural, got {:?}",
            info.cause
        );
        ensure!(
            classify_exit(&info, &Default::default()) == AttemptOutcome::Exited { code: 0 },
            "a clean exit under an env overlay must classify as Exited {{ code: 0 }}"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 2. exit N ----------------------------------------------------------

/// A non-zero natural exit surfaces its exact code with cause `Natural`.
#[tokio::test]
async fn exit_nonzero() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker).await;
    let sp = harness::spec(harness::BUSYBOX, &["sh", "-c", "exit 7"], Resources::ZERO);
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        let info = harness::wait_exit(&exec, alloc, 30).await?;
        ensure!(info.code == 7, "expected code 7, got {}", info.code);
        ensure!(
            info.cause == ExitCause::Natural,
            "expected Natural, got {:?}",
            info.cause
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 3. OOM classification ---------------------------------------------

/// A container that blows a 16 MiB memory limit is kernel-OOM-killed and
/// classified `OomKilled` (§4/§6).
///
/// The hog grows a *shell variable* — `x="$x$x$x$x"` quadruples it each
/// iteration — so the allocation stays in the ash process heap (no external
/// binary, no pipe, nothing that could be accounted elsewhere). With
/// `memory_swap == memory` (§6, no swap headroom) the kernel OOM killer fires
/// against the limit, which is exactly the classification signal. (The
/// documented `cat /dev/zero | head | tail` fallback was not used: it spreads
/// bytes across piped processes and a page cache, a murkier accounting target
/// than a single heap-growing shell.)
///
/// A `Killed` verdict is retried (up to [`OOM_ATTEMPTS`] fresh containers)
/// rather than failed outright. `Killed` means the settle window closed with
/// neither the `OOMKilled` flag committed nor an `oom` event published — the
/// daemon itself lost the OOM notification (a known containerd/cgroup-v2 race
/// on loaded CI runners, seen as a CI-only flake), which no executor-side
/// evidence channel can recover. That loss is rare and independent per
/// container, so a classification bug still fails deterministically on every
/// attempt, while a one-off daemon loss does not fail the suite. Any cause
/// other than `OomKilled`/`Killed` is a real misclassification and fails
/// immediately.
#[tokio::test]
async fn oom_classification() {
    /// Fresh-container attempts before concluding the daemon's OOM signal loss
    /// is not the one-off the retry exists to absorb.
    const OOM_ATTEMPTS: usize = 3;

    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker).await;
    let limits = Resources {
        cpu_millis: 0,
        memory: ByteSize::from_mib(16),
        disk: ByteSize::ZERO,
    };

    let r: anyhow::Result<()> = async {
        for attempt in 1..=OOM_ATTEMPTS {
            let sp = harness::spec(
                harness::BUSYBOX,
                &["sh", "-c", "x=a; while true; do x=\"$x$x$x$x\"; done"],
                limits,
            );
            let alloc = sp.allocation;
            let start = exec.start(sp).await;
            let info = match start {
                Ok(()) => harness::wait_exit(&exec, alloc, 30).await,
                Err(e) => Err(anyhow!("start failed: {e:?}")),
            };
            harness::cleanup(&exec, &[alloc]).await;
            match info?.cause {
                ExitCause::OomKilled => return Ok(()),
                // The daemon lost the OOM notification: flag never committed,
                // no `oom` event. Independent per container — try a fresh one.
                ExitCause::Killed if attempt < OOM_ATTEMPTS => {
                    eprintln!(
                        "attempt {attempt}: daemon lost the OOM notification \
                         (cause Killed); retrying with a fresh container"
                    );
                }
                cause => {
                    bail!("expected OomKilled, got {cause:?} on attempt {attempt}/{OOM_ATTEMPTS}")
                }
            }
        }
        unreachable!("loop returns or bails on the final attempt");
    }
    .await;

    r.unwrap();
}

/// An external SIGKILL of a *memory-limited* container is reported as
/// [`ExitCause::Killed`] — never `Natural` (§4).
///
/// This is the other side of `oom_classification`, and the regression guard for
/// the bug it flushed out: exit 137 under a memory limit is the exact shape a
/// lagging (or lost) `OOMKilled` commit leaves behind, so the settle window has
/// to close on *something*. Reporting `Natural` would tell an operator the
/// container "exited on its own" with a code it never chose — which is the one
/// answer the cause field exists to rule out. Reporting `OomKilled` would be a
/// fabrication: this container is killed from outside with plenty of headroom
/// under its limit, and looks identical to a real OOM whose daemon-side
/// notification went missing.
///
/// The kill is issued straight at the daemon, deliberately bypassing
/// `exec.stop()`, so this runs the natural-exit evidence path (die event →
/// settle → `next_exit`) rather than the stop path.
#[tokio::test]
async fn external_sigkill_under_a_memory_limit_is_killed_not_natural() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker.clone()).await;
    let limits = Resources {
        cpu_millis: 0,
        memory: ByteSize::from_mib(64),
        disk: ByteSize::ZERO,
    };
    let sp = harness::spec(harness::BUSYBOX, &["sleep", "300"], limits);
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        harness::wait_observed_running(&exec, alloc, 30).await?;

        // SIGKILL from outside: no OOM flag will ever commit, and no `oom`
        // event will ever be published, so the settle must run to its deadline.
        docker
            .kill_container(
                &format!("coppice-{alloc}"),
                Some(
                    bollard::query_parameters::KillContainerOptionsBuilder::new()
                        .signal("SIGKILL")
                        .build(),
                ),
            )
            .await?;

        let info = harness::wait_exit(&exec, alloc, 60).await?;
        ensure!(
            info.code == 137,
            "expected an exit code of 137, got {}",
            info.code
        );
        ensure!(
            info.cause == ExitCause::Killed,
            "expected Killed (cause unconfirmed), got {:?}",
            info.cause
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

/// `observe()` neither reports nor removes a container belonging to a *different*
/// node (§5): the daemon can be shared by several agents — and by this suite's
/// own concurrent executors, each with a fresh `NodeId`.
///
/// The flake this guards: another owner's container sits in `created` for a beat
/// between its create and its start. Matched on `coppice.allocation` alone, it
/// looks exactly like our own crash debris — a created container with no
/// in-flight start of ours — so `observe()` would remove it, and the real owner's
/// `start_container` would then fail with a 404. The foreign container here is
/// deliberately left in that state: created, never started.
#[tokio::test]
async fn observe_ignores_other_nodes_containers() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker.clone()).await;
    let sp = harness::spec(harness::BUSYBOX, &["sleep", "300"], Resources::ZERO);
    let alloc = sp.allocation;
    let foreign_alloc = AllocationId::new();
    let foreign_name = format!("coppice-{foreign_alloc}");

    let r: anyhow::Result<()> = async {
        // One normal cycle first: it also guarantees the pinned image is present
        // locally, which the raw create below (no pull of its own) needs.
        exec.start(sp).await?;
        harness::wait_observed_running(&exec, alloc, 30).await?;

        // The foreign container, straight at the daemon: our label set, but
        // another node's id, and left in `created`.
        let mut labels = HashMap::new();
        labels.insert("coppice.allocation".to_string(), foreign_alloc.to_string());
        labels.insert("coppice.attempt".to_string(), AttemptId::new().to_string());
        labels.insert("coppice.job".to_string(), JobId::new().to_string());
        labels.insert("coppice.node".to_string(), NodeId::new().to_string());
        docker
            .create_container(
                Some(
                    bollard::query_parameters::CreateContainerOptionsBuilder::new()
                        .name(&foreign_name)
                        .build(),
                ),
                bollard::models::ContainerCreateBody {
                    image: Some(harness::BUSYBOX.to_string()),
                    cmd: Some(vec!["sleep".to_string(), "300".to_string()]),
                    labels: Some(labels),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| anyhow!("creating the foreign container: {e}"))?;

        for _ in 0..2 {
            let observed = exec.observe().await.map_err(|e| anyhow!("observe: {e}"))?;
            ensure!(
                !observed.iter().any(|c| c.allocation == foreign_alloc),
                "observe reported another node's container {foreign_alloc}"
            );
            ensure!(
                observed.iter().any(|c| c.allocation == alloc),
                "observe lost this node's own container {alloc}"
            );
        }

        docker
            .inspect_container(
                &foreign_name,
                None::<bollard::query_parameters::InspectContainerOptions>,
            )
            .await
            .map_err(|e| anyhow!("observe removed another node's container as debris: {e}"))?;
        Ok(())
    }
    .await;

    let _ = docker
        .remove_container(
            &foreign_name,
            Some(
                bollard::query_parameters::RemoveContainerOptionsBuilder::new()
                    .force(true)
                    .build(),
            ),
        )
        .await;
    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 4. stop grace, TERM-trapping container -----------------------------

/// Stopping a running container that traps SIGTERM and exits 0 during the grace
/// window returns `Stopped` (§4: an exit-0 while handling our TERM is still
/// attributed to the stop), and returns promptly — well under the 10s grace,
/// proving the TERM was honored rather than the container SIGKILL'd at grace
/// expiry.
#[tokio::test]
async fn stop_grace_term_trap() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker).await;
    let sp = harness::spec(
        harness::BUSYBOX,
        &[
            "sh",
            "-c",
            "trap 'exit 0' TERM; while true; do sleep 0.2; done",
        ],
        Resources::ZERO,
    );
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        harness::wait_observed_running(&exec, alloc, 30).await?;

        let t0 = tokio::time::Instant::now();
        let outcome = exec.stop(alloc, CoreDuration::from_secs(10)).await?;
        let elapsed = t0.elapsed();

        ensure!(
            matches!(outcome, StopOutcome::Stopped(_)),
            "expected Stopped, got {outcome:?}"
        );
        ensure!(
            elapsed < StdDuration::from_secs(8),
            "stop took {elapsed:?}; TERM was not honored within the grace"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 4b. preemption notice signal (ADR 0044 §3) --------------------------

/// The notice signal reaches PID 1: a shell trapping SIGUSR1 and exiting 75
/// exits naturally with 75, which classifies as `Preempted` only when the
/// agent attributes a notice, and as a plain `Exited` otherwise. Signalling
/// after the exit answers `NotRunning`.
#[tokio::test]
async fn notice_signal_reaches_pid1_and_a_trapped_exit_classifies_preempted() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker).await;
    let sp = harness::spec(
        harness::BUSYBOX,
        &[
            "sh",
            "-c",
            "trap 'exit 75' USR1; while true; do sleep 0.1; done",
        ],
        Resources::ZERO,
    );
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        harness::wait_observed_running(&exec, alloc, 30).await?;
        // Let the shell install its trap before signalling.
        tokio::time::sleep(StdDuration::from_secs(1)).await;

        let outcome = exec.signal(alloc, NoticeSignal::Sigusr1).await?;
        ensure!(
            outcome == SignalOutcome::Delivered,
            "expected Delivered, got {outcome:?}"
        );

        let info = harness::wait_exit(&exec, alloc, 30).await?;
        ensure!(info.code == 75, "expected exit 75, got {info:?}");
        ensure!(
            info.cause == ExitCause::Natural,
            "expected a natural exit, got {info:?}"
        );

        let noticed = Attribution {
            kill: None,
            notice: Some(PreemptReason::Interruption),
        };
        ensure!(
            classify_exit(&info, &noticed)
                == AttemptOutcome::Preempted {
                    reason: PreemptReason::Interruption
                },
            "noticed exit must classify Preempted"
        );
        ensure!(
            classify_exit(&info, &Attribution::default()) == AttemptOutcome::Exited { code: 75 },
            "un-noticed exit must classify Exited"
        );

        let after = exec.signal(alloc, NoticeSignal::Sigusr1).await?;
        ensure!(
            after == SignalOutcome::NotRunning,
            "expected NotRunning after exit, got {after:?}"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 5. exit races stop: truth wins -------------------------------------

/// A container that has already exited before `stop` is called yields
/// `AlreadyExited` carrying the daemon's real exit code (§4: the natural-exit
/// verdict comes from the daemon's own already-exited answer via the
/// pre-inspect, never from our guess).
#[tokio::test]
async fn exit_races_stop_truth_wins() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker).await;
    let sp = harness::spec(harness::BUSYBOX, &["sh", "-c", "exit 3"], Resources::ZERO);
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        // Let the exit land first (observe-poll, not the exit channel).
        let observed = harness::wait_observed_exit(&exec, alloc, 30).await?;
        ensure!(
            observed.code == 3,
            "observed exit code {} before stop, expected 3",
            observed.code
        );

        let outcome = exec.stop(alloc, CoreDuration::from_secs(1)).await?;
        match outcome {
            StopOutcome::AlreadyExited(info) => {
                ensure!(
                    info.code == 3,
                    "AlreadyExited must carry the real code 3, got {}",
                    info.code
                );
            }
            other => anyhow::bail!("expected AlreadyExited(code 3), got {other:?}"),
        }
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 6. agent-restart adoption ------------------------------------------

/// A container survives the death of the agent that started it; a fresh
/// executor over a fresh connection re-`observe()`s it Running with the same
/// attempt/job ids (§5), and re-`start()`ing the same spec adopts the survivor
/// (Ok) without creating a second container.
///
/// Both executors run under one node identity: this is the *same* agent coming
/// back (production persists the id in `identity.rs`), and observe is scoped to
/// `coppice.node`.
#[tokio::test]
async fn restart_adoption() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let sp = harness::spec(harness::BUSYBOX, &["sleep", "300"], Resources::ZERO);
    let alloc = sp.allocation;
    let node = NodeId::new();

    let r: anyhow::Result<()> = async {
        // Executor A starts the long-lived container, then "dies" (drop).
        let (exec_a, _tx_a) = harness::executor_as(docker.clone(), node).await;
        exec_a.start(sp.clone()).await?;
        let before = harness::wait_observed_running(&exec_a, alloc, 30).await?;
        drop(exec_a); // agent death — the container survives daemon-side.

        // Executor B on a fresh connection adopts the survivor.
        let docker_b = api::connect(&harness::docker_host())
            .map_err(|e| anyhow!("fresh connect for executor B: {e}"))?;
        let (exec_b, _tx_b) = harness::executor_as(docker_b, node).await;

        let observed = exec_b.observe().await?;
        let adopted = observed
            .iter()
            .find(|c| c.allocation == alloc)
            .ok_or_else(|| anyhow!("executor B did not observe the surviving container"))?;
        ensure!(
            matches!(adopted.state, ContainerState::Running { .. }),
            "adopted container should be Running, got {:?}",
            adopted.state
        );
        ensure!(
            adopted.attempt == before.attempt && adopted.job == before.job,
            "adopted ids drifted: attempt/job must survive the restart (§5)"
        );

        // Re-start the same spec: adopt-on-name-conflict returns Ok, no new
        // container.
        exec_b.start(sp.clone()).await?;
        let observed = exec_b.observe().await?;
        let count = observed.iter().filter(|c| c.allocation == alloc).count();
        ensure!(count == 1, "observe reports {count} entries, expected 1");

        let raw = harness::count_containers_by_alloc(&docker, alloc).await?;
        ensure!(
            raw == 1,
            "daemon holds {raw} containers for the alloc, expected 1"
        );
        Ok(())
    }
    .await;

    // Clean up via a fresh executor over the shared client — A and B are owned
    // (and possibly dropped) inside the block above.
    let (cleaner, _tx) = harness::executor(docker.clone()).await;
    harness::cleanup(&cleaner, &[alloc]).await;
    r.unwrap();
}

// ---- 7. duplicate start is idempotent -----------------------------------

/// Two sequential `start`s of one spec on one executor both return Ok and leave
/// exactly one Running container (§5).
#[tokio::test]
async fn duplicate_start_idempotent() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker.clone()).await;
    let sp = harness::spec(harness::BUSYBOX, &["sleep", "300"], Resources::ZERO);
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp.clone()).await?;
        exec.start(sp.clone()).await?; // idempotent — adopt-on-name-conflict.

        let observed = exec.observe().await?;
        let running: Vec<_> = observed.iter().filter(|c| c.allocation == alloc).collect();
        ensure!(
            running.len() == 1,
            "observe reports {} entries, expected 1",
            running.len()
        );
        ensure!(
            matches!(running[0].state, ContainerState::Running { .. }),
            "the single container should be Running, got {:?}",
            running[0].state
        );

        let raw = harness::count_containers_by_alloc(&docker, alloc).await?;
        ensure!(
            raw == 1,
            "daemon holds {raw} containers for the alloc, expected 1"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 8. privilege-escalation denial (§6 posture) ------------------------

/// The §6 posture holds inside a live container: the workload runs as the
/// configured non-root default UID (65534) and cannot regain root. The command
/// exits 0 only if every check passes:
///
/// - `id -u` is 65534 (non-root default UID applied), else exit 10;
/// - `su root -c true` fails (busybox `su` cannot switch UID under
///   `no-new-privileges` with `SETUID`/`SETGID` dropped), else exit 11.
///
/// The setuid-binary variant (build a derived image whose `/suid-busybox` has
/// the setuid bit, and prove `no-new-privileges` neuters it) was **not**
/// implemented: `bollard::build_image` needs a tar-framed build context body,
/// and neither the `tar` crate nor any archive builder is in the workspace, and
/// the brief forbids adding third-party deps beyond the (unneeded) bollard
/// dev-dep. The `su` + euid assertions here are the required core of the posture
/// proof; `no-new-privileges` + dropped `SETUID`/`SETGID` is what defeats a
/// setuid binary too, and `limits.rs` unit tests pin that the flag and CapDrop
/// are actually set on every container.
#[tokio::test]
async fn privilege_escalation_denied() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker).await;
    let sp = harness::spec(
        harness::BUSYBOX,
        &[
            "sh",
            "-c",
            r#"[ "$(id -u)" = "65534" ] || exit 10; su root -c true 2>/dev/null && exit 11; exit 0"#,
        ],
        Resources::ZERO,
    );
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        let info = harness::wait_exit(&exec, alloc, 30).await?;
        ensure!(
            info.cause == ExitCause::Natural,
            "expected Natural, got {:?}",
            info.cause
        );
        ensure!(
            info.code == 0,
            "posture breach: guard exited {} (10 = not uid 65534, 11 = su to root succeeded)",
            info.code
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 9. Critical pressure refuses start (UNGATED) -----------------------

/// Under `DiskPressure::Critical` the executor refuses a new start with a
/// platform (`user_error: false`) `StartError::Start` (§9).
///
/// **Ungated** — it runs even with no daemon, and must actively PASS on a
/// daemon-less machine rather than skip. The `start` pressure gate fires
/// *before* any daemon call, so no reachable daemon is required to prove the
/// refusal — but the client still has to be *built*. A `tcp://` endpoint is
/// used deliberately: bollard's `connect_with_http` builds a lazy client with
/// no connection attempt, whereas `connect_with_unix` eagerly errors when the
/// socket file is absent (as it is here). The placeholder address is never
/// actually dialed by `start` (the gate refuses first); the events task may
/// fail to reach it in the background, which is harmless and aborted on drop.
#[tokio::test]
async fn pressure_critical_refuses_start() {
    let docker =
        api::connect("tcp://127.0.0.1:2375").expect("http/tcp connect builds a lazy client");
    let (exec, tx) = harness::executor(docker).await;

    tx.send(DiskPressure::Critical)
        .expect("pressure receiver lives inside the executor");

    let sp = harness::spec(harness::BUSYBOX, &["true"], Resources::ZERO);
    let err = exec
        .start(sp)
        .await
        .expect_err("Critical pressure must refuse the start");

    match err {
        StartError::Start { user_error, .. } => {
            assert!(!user_error, "Critical-pressure refusal is a platform error");
        }
        other => panic!("expected StartError::Start, got {other:?}"),
    }
}

// ---- 10. reap of an unknown allocation is a no-op -----------------------

/// Reaping an allocation the runtime never knew about returns Ok (the trait's
/// no-op-on-unknown contract; the daemon answers the remove with 404).
#[tokio::test]
async fn reap_unknown_is_noop() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker).await;
    exec.reap(AllocationId::new())
        .await
        .expect("reap of an unknown allocation must be Ok");
}

// ---- 11. whole-core exclusivity and live fractional updates (§6.3) -----

#[tokio::test]
async fn whole_core_grant_shrinks_and_release_grows_fractional_cpuset() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    if cfg!(not(target_os = "linux"))
        && !["unix://", "npipe://"]
            .iter()
            .any(|scheme| harness::docker_host().starts_with(scheme))
    {
        eprintln!(
            "skipping: whole-core affinity needs a local daemon on non-Linux hosts \
             (remote daemons may hide SMT siblings behind NCPU)"
        );
        return;
    }
    if harness::physical_cores(&docker).await < 2 {
        eprintln!("skipping: cpuset integration test needs at least two physical cores");
        return;
    }
    let (exec, _tx) = harness::affinity_executor(docker.clone()).await;
    let fractional = harness::spec(
        harness::BUSYBOX,
        &["sleep", "300"],
        Resources {
            cpu_millis: 500,
            memory: ByteSize::ZERO,
            disk: ByteSize::ZERO,
        },
    );
    let whole = harness::spec(
        harness::BUSYBOX,
        &["sleep", "300"],
        Resources {
            cpu_millis: 1000,
            memory: ByteSize::ZERO,
            disk: ByteSize::ZERO,
        },
    );
    let fractional_id = fractional.allocation;
    let whole_id = whole.allocation;

    let result: anyhow::Result<()> = async {
        exec.start(fractional).await?;
        harness::wait_observed_running(&exec, fractional_id, 30).await?;
        let full_pool = harness::cpuset(&docker, fractional_id).await?;

        exec.start(whole).await?;
        harness::wait_observed_running(&exec, whole_id, 30).await?;
        let exclusive = harness::cpuset(&docker, whole_id).await?;
        let shrunk_pool = harness::cpuset(&docker, fractional_id).await?;
        ensure!(shrunk_pool != full_pool, "fractional cpuset did not shrink");
        let exclusive_cpus: std::collections::BTreeSet<_> = exclusive.split(',').collect();
        let shared_cpus: std::collections::BTreeSet<_> = shrunk_pool.split(',').collect();
        ensure!(
            exclusive_cpus.is_disjoint(&shared_cpus),
            "exclusive cpuset {exclusive} overlaps fractional pool {shrunk_pool}"
        );

        exec.stop(whole_id, CoreDuration::from_millis(1)).await?;
        let grown_pool = harness::cpuset(&docker, fractional_id).await?;
        ensure!(
            grown_pool == full_pool,
            "fractional pool did not grow back: before={full_pool}, after={grown_pool}"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[fractional_id, whole_id]).await;
    result.unwrap();
}

// ---- 12. disk enforcement, poll strategy (§6.2) -------------------------
//
// Native xfs-quota mode is NOT exercised here and has no CI job: CI runs this
// gated suite without a Docker daemon (every test skips green), and the runners
// have no xfs-on-`pquota` data-root to make `storage_opt: size` enforceable.
// The strategy split is behind the `DiskEnforcer` seam either way — its pure
// pieces (budget arithmetic, the config × probe decision, the over-budget
// verdict) are unit-tested in `executor::docker::disk`. Quota mode is verified
// **manually** on an xfs-`pquota` overlay2 host:
//
//   1. run the agent with `[executor] disk_enforcement = "quota"` — startup
//      must log the `quota` strategy (a non-xfs host fails startup, proving the
//      probe refutation path);
//   2. start a job with a small `disk_bytes` and have it `dd` past its budget —
//      the write fails with `ENOSPC` and the container exits on its own,
//      classified `Exited{code}` (the accepted §6.2 asymmetry vs. the poll
//      kill), with `coppice.disk-mode=quota` on the container.

/// Under the poll strategy, a container that fills its writable layer past the
/// enforced budget is killed outright with cause [`ExitCause::DiskKilled`] →
/// [`AttemptOutcome::DiskLimitExceeded`]; its evidence survives (visible via
/// `observe()` as Exited) until `reap` removes it (§5, §6.2).
#[tokio::test]
async fn poll_mode_disk_kill() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let config = ExecutorConfig {
        whole_core_affinity: false,
        disk_enforcement: DiskEnforcement::Poll,
        disk_poll_interval: StdDuration::from_secs(1),
        ..Default::default()
    };
    let (exec, _tx) = harness::executor_with(docker.clone(), config).await;

    let r: anyhow::Result<()> = async {
        // Budget = 8 MiB of writable layer (disk_bytes − image_size); the
        // workload writes 32 MiB, comfortably over, then idles. The write goes
        // to /tmp (mode 1777 in busybox, and no tmpfs mount in our HostConfig,
        // so it lands in the overlay writable layer): containers run as the
        // non-root default_uid (§6), which cannot write at `/`. `&&` so a
        // failed fill exits the container instead of idling to the timeout.
        let image_size = harness::image_size(&docker, harness::BUSYBOX).await?;
        let limits = Resources {
            cpu_millis: 0,
            memory: ByteSize::ZERO,
            disk: image_size + ByteSize::from_mib(8),
        };
        let sp = harness::spec(
            harness::BUSYBOX,
            &[
                "sh",
                "-c",
                "dd if=/dev/zero of=/tmp/fill bs=1M count=32 && sleep 300",
            ],
            limits,
        );
        let alloc = sp.allocation;

        let inner: anyhow::Result<()> = async {
            exec.start(sp).await?;
            // The poller (1s floor) needs a sweep or two to catch the fill.
            let info = harness::wait_exit(&exec, alloc, 60).await?;
            ensure!(
                info.cause == ExitCause::DiskKilled,
                "expected DiskKilled, got {:?} (code {})",
                info.cause,
                info.code
            );
            ensure!(
                classify_exit(&info, &Default::default()) == AttemptOutcome::DiskLimitExceeded,
                "DiskKilled must classify as DiskLimitExceeded, got {:?}",
                classify_exit(&info, &Default::default())
            );

            // Evidence survives until reap (§5): observe still reports it Exited.
            let observed = exec.observe().await?;
            ensure!(
                observed
                    .iter()
                    .any(|c| c.allocation == alloc && matches!(c.state, ContainerState::Exited(_))),
                "disk-killed container must remain as evidence until reap"
            );

            // Reap removes it.
            exec.reap(alloc).await?;
            let observed = exec.observe().await?;
            ensure!(
                !observed.iter().any(|c| c.allocation == alloc),
                "container must be gone from observe() after reap"
            );
            Ok(())
        }
        .await;

        harness::cleanup(&exec, &[alloc]).await;
        inner
    }
    .await;

    r.unwrap();
}

// ---- 13. disk-mode / disk-budget labels are stamped (§5, §6.2) ----------

/// A started container under the poll strategy carries the `coppice.disk-mode`
/// and `coppice.disk-budget` labels, so the poll enforcer can resume for it
/// after an agent restart (§5).
#[tokio::test]
async fn disk_labels_present_on_started_container() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let config = ExecutorConfig {
        whole_core_affinity: false,
        disk_enforcement: DiskEnforcement::Poll,
        disk_poll_interval: StdDuration::from_secs(30),
        ..Default::default()
    };
    let (exec, _tx) = harness::executor_with(docker.clone(), config).await;

    let r: anyhow::Result<()> = async {
        let image_size = harness::image_size(&docker, harness::BUSYBOX).await?;
        let budget = ByteSize::from_mib(8);
        let limits = Resources {
            cpu_millis: 0,
            memory: ByteSize::ZERO,
            disk: image_size + budget,
        };
        let sp = harness::spec(harness::BUSYBOX, &["sleep", "300"], limits);
        let alloc = sp.allocation;

        let inner: anyhow::Result<()> = async {
            exec.start(sp).await?;
            harness::wait_observed_running(&exec, alloc, 30).await?;

            let inspect = docker
                .inspect_container(
                    &format!("coppice-{alloc}"),
                    None::<bollard::query_parameters::InspectContainerOptions>,
                )
                .await
                .map_err(|e| anyhow!("inspect: {e}"))?;
            let labels = inspect
                .config
                .and_then(|c| c.labels)
                .ok_or_else(|| anyhow!("container has no labels"))?;

            ensure!(
                labels.get("coppice.disk-mode").map(String::as_str) == Some("poll"),
                "coppice.disk-mode should be poll, got {:?}",
                labels.get("coppice.disk-mode")
            );
            // The label carries a bare decimal byte count, not a humane
            // rendering: the reaper parses it back after an agent restart.
            // Asserting on that spelling is the point of this check.
            let stamped = ByteSize::from_bytes(
                labels
                    .get("coppice.disk-budget")
                    .ok_or_else(|| anyhow!("coppice.disk-budget label missing"))?
                    .parse()
                    .map_err(|e| anyhow!("disk-budget not decimal: {e}"))?,
            );
            ensure!(
                stamped == budget,
                "disk-budget label {stamped} should equal disk − image_size ({budget})"
            );
            Ok(())
        }
        .await;

        harness::cleanup(&exec, &[alloc]).await;
        inner
    }
    .await;

    r.unwrap();
}

// ---- 14. concurrent starts of one image pull it once (§7 singleflight) ---

/// Three concurrent `start`s of the same image trigger exactly one pull: the
/// cache manager's per-reference singleflight collapses them (§7). A dedicated
/// tag (`busybox:musl`, used by no other test) is removed first so the pull is
/// forced, and `cache_pulls_started()` is the witness.
#[tokio::test]
async fn concurrent_starts_pull_once() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    const IMAGE: &str = harness::BUSYBOX_MUSL;
    // Force the pull: drop the tag before the executor exists so its recover
    // reconcile never adopts it.
    harness::remove_image_best_effort(&docker, IMAGE).await;

    let (exec, _tx) = harness::executor(docker.clone()).await;
    let sp1 = harness::spec(IMAGE, &["true"], Resources::ZERO);
    let sp2 = harness::spec(IMAGE, &["true"], Resources::ZERO);
    let sp3 = harness::spec(IMAGE, &["true"], Resources::ZERO);
    let allocs = [sp1.allocation, sp2.allocation, sp3.allocation];

    let r: anyhow::Result<()> = async {
        let before = exec.cache_pulls_started();
        // Concurrent (tokio::join! polls them on one task without spawning).
        let (r1, r2, r3) = tokio::join!(exec.start(sp1), exec.start(sp2), exec.start(sp3));
        r1?;
        r2?;
        r3?;
        let delta = exec.cache_pulls_started() - before;
        ensure!(
            delta == 1,
            "three concurrent starts of one image must pull exactly once, pulled {delta} times"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &allocs).await;
    r.unwrap();
}

// ---- 15. evict hint respects pins (§7, ADR 0010) ------------------------

/// `EvictImageHint` is honored only when the image is unpinned (§7). A running
/// container pins its image, so the hint is ignored; once the container is
/// stopped and reaped (unpinning it), the same hint is honored. A dedicated tag
/// (`busybox:uclibc`) keeps the eviction from disturbing the shared `busybox`
/// image other tests use: no other test in the workspace names it, and its
/// image id differs from `busybox:1.37.0`'s, so the by-id `remove_image` below
/// cannot trip the multiply-tagged `409`.
///
/// Both phases re-fire the hint on every poll instead of firing once and then
/// waiting out a deadline. `EvictImageHint` is fire-and-forget by contract
/// (§7: `evict_hint` spawns a task, and a pinned, unknown, or daemon-`409`
/// digest is dropped with nothing scheduled to retry), so one hint that lands
/// on a transient skip costs the whole deadline — while the *coordinator*
/// re-hints every heartbeat, so a hint stream is what production actually
/// sends. Repeating strengthens both assertions rather than weakening them:
/// the pinned phase must now survive a stream of hints (what its comment
/// always claimed, though the code fired once), and the unpinned phase still
/// fails if hints are never honored.
///
/// Between the phases the test waits for `cache_hints_inflight()` to reach
/// zero. Re-firing alone does not order the two phases: a pinned-phase hint is
/// only *fired* by the time its sleep elapses, and one still queued on the
/// digest's image lock could resolve after the pin drains and evict the image
/// itself — leaving the unpinned phase to pass on a leftover, proving neither
/// that the pinned hints were ignored nor that a post-unpin hint was honored.
/// Draining them first makes the pinned assertion final rather than
/// not-yet-violated, and makes the unpinned phase's eviction attributable to
/// its own hints.
///
/// The waits carry diagnostics because the failure they guard is contention on
/// a shared daemon (other docker tests pulling and starting concurrently),
/// which does not reproduce on demand: each timeout reports the container
/// count for the allocation and whether the cache still tracks the digest, so
/// one CI failure is enough to tell a slow daemon apart from an unhonored hint.
#[tokio::test]
async fn evict_hint_respects_pins() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    const IMAGE: &str = harness::BUSYBOX_UCLIBC;
    // Only an image the executor pulled itself is evictable (issue #213), so
    // make sure its start has to pull.
    harness::remove_image_best_effort(&docker, IMAGE).await;
    let (exec, _tx) = harness::executor(docker.clone()).await;
    let sp = harness::spec(IMAGE, &["sleep", "300"], Resources::ZERO);
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        if let Err(err) = harness::wait_observed_running(&exec, alloc, 30).await {
            let present = docker
                .inspect_image(
                    IMAGE,
                    None::<bollard::query_parameters::InspectImageOptions>,
                )
                .await
                .is_ok();
            let containers = harness::count_containers_by_alloc(&docker, alloc)
                .await
                .map_or_else(|err| format!("<{err}>"), |n| n.to_string());
            anyhow::bail!("{err} (image {IMAGE} present: {present}, containers: {containers})");
        }
        let digest = harness::image_digest_label(&docker, alloc).await?;

        // Pinned by the running container → the hint is ignored: the image must
        // survive a full second of repeated hints.
        for _ in 0..5 {
            exec.evict_image(digest.clone());
            tokio::time::sleep(StdDuration::from_millis(200)).await;
            ensure!(
                docker
                    .inspect_image(
                        IMAGE,
                        None::<bollard::query_parameters::InspectImageOptions>
                    )
                    .await
                    .is_ok(),
                "a pinned image must not be evicted by a hint"
            );
        }

        // Quiesce before unpinning. `evict_image` is fire-and-forget, so the
        // sleeps above bound when each hint was *fired*, not when it finished:
        // a pinned-phase task still queued on the digest's image lock would
        // otherwise resolve after the pin drains and evict the image itself,
        // and the unpinned phase below would pass on that leftover without
        // ever proving a post-unpin hint was honored.
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(15);
        while exec.cache_hints_inflight() > 0 {
            ensure!(
                tokio::time::Instant::now() < deadline,
                "pinned-phase evict hints did not resolve within 15s ({} still in flight)",
                exec.cache_hints_inflight()
            );
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }
        // Every pinned-phase hint is now resolved, so this is the honest form
        // of the pinned assertion: not "no hint has evicted it *yet*" but "no
        // hint fired while pinned ever will".
        ensure!(
            docker
                .inspect_image(
                    IMAGE,
                    None::<bollard::query_parameters::InspectImageOptions>
                )
                .await
                .is_ok(),
            "a pinned image must survive every hint fired while it was pinned"
        );

        // Stop + reap → the pin drains → the hint is now honored. `reap`
        // releases the pin synchronously before it returns, so every hint from
        // here on sees an unpinned digest — and with the pinned-phase hints
        // drained above, the only hints that can act from here are this
        // phase's own.
        exec.stop(alloc, CoreDuration::from_millis(1)).await?;
        exec.reap(alloc).await?;

        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(15);
        loop {
            exec.evict_image(digest.clone());
            if docker
                .inspect_image(
                    IMAGE,
                    None::<bollard::query_parameters::InspectImageOptions>,
                )
                .await
                .is_err()
            {
                break; // gone — the unpinned hint was honored
            }
            if tokio::time::Instant::now() >= deadline {
                let containers = harness::count_containers_by_alloc(&docker, alloc)
                    .await
                    .map_or_else(|err| format!("<{err}>"), |n| n.to_string());
                let tracked = exec
                    .cache_inventory()
                    .images
                    .iter()
                    .any(|image| image.digest == digest);
                anyhow::bail!(
                    "an unpinned evict hint was not honored within 15s \
                     (containers for {alloc}: {containers}, digest still tracked: {tracked})"
                );
            }
            tokio::time::sleep(StdDuration::from_millis(200)).await;
        }
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 16. TTL eviction removes an idle image (§7) ------------------------

/// An unpinned image idle past the TTL is evicted by a janitor sweep (§7). The
/// sweep is driven through the `cache_sweep_at` seam with an injected +31m
/// `now` rather than a tiny live TTL: the live janitor
/// only ticks every 60s, whereas one injected sweep is a single, controlled
/// reclamation. A dedicated image (`hello-world:latest`)
/// is the assertion target.
///
/// The sweep must evict that image and nothing else: the suite's other tests run
/// concurrently on the same daemon, and an image removed between another
/// executor's resolve and its create fails that start (issue #185).
#[tokio::test]
async fn ttl_eviction_removes_image() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    const IMAGE: &str = harness::HELLO_WORLD;
    // Only an image the executor pulled itself is evictable (issue #213), so
    // make sure its start has to pull.
    harness::remove_image_best_effort(&docker, IMAGE).await;
    let (exec, _tx) = harness::executor(docker.clone()).await;
    let sp = harness::spec(IMAGE, &["/hello"], Resources::ZERO);
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        // hello-world runs and exits at once; wait for the exit, then read its
        // pinned digest before reaping removes the container.
        harness::wait_observed_exit(&exec, alloc, 30).await?;
        let digest = harness::image_digest_label(&docker, alloc).await?;
        exec.reap(alloc).await?; // release stamps last_used_at

        // One sweep 31 minutes in the future: past the 30m TTL for the idle,
        // now-unpinned image.
        let evicted = exec
            .cache_sweep_at(Timestamp::now() + CoreDuration::from_mins(31))
            .await;
        ensure!(
            evicted == 1,
            "the sweep must evict exactly the one image this executor pulled, evicted {evicted}"
        );
        ensure!(
            docker
                .inspect_image(
                    IMAGE,
                    None::<bollard::query_parameters::InspectImageOptions>
                )
                .await
                .is_err(),
            "the idle image must be gone after a past-TTL sweep"
        );
        let inventory = exec.cache_inventory();
        ensure!(
            !inventory.images.iter().any(|image| image.digest == digest),
            "the evicted image must no longer appear in the inventory"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

/// An image the executor did not pull is never evicted (issue #213): not past its
/// TTL, not at `Critical` pressure, not on a hint, and not after a job has used
/// it. It is still reported in the inventory, since a job can start from it.
#[tokio::test]
async fn images_the_agent_did_not_pull_are_never_evicted() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let sp = harness::spec("", &["true"], Resources::ZERO);
    let alloc = sp.allocation;
    let image = format!("localhost/coppice-test-local:{alloc}");
    let sp = StartSpec {
        image: image.clone(),
        ..sp
    };
    harness::build_local_image(&docker, &image).await.unwrap();
    let (exec, tx) = harness::executor(docker.clone()).await;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        harness::wait_observed_exit(&exec, alloc, 30).await?;
        let digest = harness::image_digest_label(&docker, alloc).await?;
        exec.reap(alloc).await?; // unpinned from here on

        for pressure in [DiskPressure::Ok, DiskPressure::High, DiskPressure::Critical] {
            tx.send_replace(pressure);
            let evicted = exec
                .cache_sweep_at(Timestamp::now() + CoreDuration::from_mins(31))
                .await;
            ensure!(evicted == 0, "{pressure:?}: evicted {evicted} images");
        }
        exec.evict_image(digest.clone());
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(15);
        while exec.cache_hints_inflight() > 0 {
            ensure!(
                tokio::time::Instant::now() < deadline,
                "the evict hint did not resolve within 15s"
            );
            tokio::time::sleep(StdDuration::from_millis(50)).await;
        }

        docker
            .inspect_image(
                &image,
                None::<bollard::query_parameters::InspectImageOptions>,
            )
            .await
            .map_err(|e| anyhow!("the local image must survive: {e}"))?;
        ensure!(
            exec.cache_inventory()
                .images
                .iter()
                .any(|image| image.digest == digest),
            "the local image must still be reported in the inventory"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    harness::remove_image_best_effort(&docker, &image).await;
    r.unwrap();
}

// ---- 17. inventory lists a pulled image (§7, ADR 0010) ------------------

/// After a start the cache inventory lists the image with a real size and a sane
/// last-used timestamp (§7) — the snapshot `cache_inventory()` returns for
/// heartbeats (ADR 0010). A dedicated tag (`busybox:glibc`) keeps the assertion
/// independent of whatever else the daemon holds.
#[tokio::test]
async fn inventory_lists_pulled_image() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    const IMAGE: &str = harness::BUSYBOX_GLIBC;
    let (exec, _tx) = harness::executor(docker.clone()).await;
    let sp = harness::spec(IMAGE, &["true"], Resources::ZERO);
    let alloc = sp.allocation;

    let before = Timestamp::now();
    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        let digest = harness::image_digest_label(&docker, alloc).await?;

        let inventory = exec.cache_inventory();
        let cached = inventory
            .images
            .iter()
            .find(|image| image.digest == digest)
            .ok_or_else(|| anyhow!("started image {digest} absent from the inventory"))?;
        ensure!(
            cached.size_bytes > 0,
            "cached image reported a zero size: {}",
            cached.size_bytes
        );
        // last_used_at was stamped at fetch, at or after we started timing.
        let last_used = Timestamp::from_micros(cached.last_used_at_us)
            .ok_or_else(|| anyhow!("last_used_at_us {} is out of range", cached.last_used_at_us))?;
        ensure!(
            last_used >= before,
            "last_used_at {last_used} predates the start of the test"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ========================================================================
// S6b telemetry: gated end-to-end collection, at-least-once restart replay,
// and the reap drain barrier (docker-executor.md §8.2, §8.4, §12).
//
// Every test here uses its own `tempfile::TempDir` telemetry root, the pinned
// `harness::BUSYBOX` image, fresh v7 ids (so container names never collide),
// and the existing skip-gate + cleanup idiom. Assertions are the §8.2 retention
// contract — completeness (every daemon-returned line reaches the store) and
// *bounded* duplication (a replayed occurrence only in the boundary second) —
// never exact counts, since the at-least-once rule permits extra copies.
// ========================================================================

/// A container that prints a unique `tick-N` marker roughly every 200ms, forever.
const PRINTER: &[&str] = &[
    "sh",
    "-c",
    "i=0; while true; do echo tick-$i; i=$((i+1)); sleep 0.2; done",
];

/// A fat, fast printer: ~1KiB unique lines every 50ms, to force frequent segment
/// rolls under a tiny `segment_max` (test 3). The pad is built by doubling so no
/// `seq`/`tr`/`/dev/zero` dependency is assumed of busybox.
const FAT_PRINTER: &[&str] = &[
    "sh",
    "-c",
    "p=x; for k in 1 2 3 4 5 6 7 8 9 10; do p=\"$p$p\"; done; \
     i=0; while true; do echo \"tick-$i $p\"; i=$((i+1)); sleep 0.05; done",
];

/// [`FAT_PRINTER`] bounded to `n` lines and then parked: the container stays
/// running (so it is adoptable as a live one) while its log files stop
/// changing, which lets a test observe the daemon's retained window without a
/// rotation racing the observer (issue #139).
fn finite_fat_printer(n: usize) -> Vec<String> {
    vec![
        "sh".to_string(),
        "-c".to_string(),
        format!(
            "p=x; for k in 1 2 3 4 5 6 7 8 9 10; do p=\"$p$p\"; done; \
             i=0; while [ $i -lt {n} ]; do echo \"tick-$i $p\"; i=$((i+1)); sleep 0.05; done; \
             exec sleep 3600"
        ),
    ]
}

/// A printer whose every line is the SAME literal `same-line` (~150ms cadence) —
/// the §8.2 indistinguishable-occurrences case: identical user writes are
/// semantically distinct, never deduplicated, so completeness is a count invariant
/// (test 6), not a set one.
const SAME_PRINTER: &[&str] = &[
    "sh",
    "-c",
    "while true; do echo same-line; sleep 0.15; done",
];

/// Interleaves a unique `out-N` on stdout and `err-N` on stderr each ~200ms, so the
/// store's stream tagging can be checked per stream (test 7).
const INTERLEAVED_PRINTER: &[&str] = &[
    "sh",
    "-c",
    "i=0; while true; do echo out-$i; echo err-$i 1>&2; i=$((i+1)); sleep 0.2; done",
];

// ---- 18. logs + metrics flow end to end (§8.1/§8.2/§8.4) -----------------

/// A running container's logs and metrics reach the filesystem store; a clean
/// stop→reap marks the attempt ended and preserves every daemon-returned line
/// exactly once (uninterrupted collection, §8.2).
#[tokio::test]
async fn telemetry_logs_and_metrics_flow_end_to_end() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let (exec, _tx, _hub, sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    let sp = harness::spec(harness::BUSYBOX, PRINTER, Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;
    let name = format!("coppice-{alloc}");

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        harness::wait_for_chunks(&sink, job, attempt, 5, 60).await?;
        let samples = harness::wait_for_metric(&sink, job, attempt, 60).await?;
        ensure!(
            samples.iter().any(|s| s.memory_used_bytes > 0),
            "expected at least one metric sample with nonzero memory (§12 metrics sanity)"
        );
        // The counting side of the empty-sinks suppression seam: a live sink
        // spawns exactly one collector slot for this running container. (This test
        // proves the seam can count > 0; #26 proves it stays 0 when suppressed.)
        ensure!(
            exec.collector_slots() == 1,
            "a telemetry-wired executor must hold one collector slot per running \
             container, found {}",
            exec.collector_slots()
        );

        // The daemon's retained lines, captured before teardown — the oracle.
        let daemon = harness::daemon_log_lines(&docker, &name).await?;

        // Stop blocks until exit and claims it (so `next_exit` is intentionally
        // suppressed, §4); reap then runs the §8.2/§8.4 drain barrier.
        let outcome = exec.stop(alloc, CoreDuration::from_millis(1)).await?;
        ensure!(
            matches!(
                outcome,
                StopOutcome::Stopped(_) | StopOutcome::AlreadyExited(_)
            ),
            "unexpected stop outcome {outcome:?}"
        );
        exec.reap(alloc).await?;

        ensure!(
            harness::attempt_ended(&sink, job, attempt).await,
            "attempt must be marked ended after reap (§8.4)"
        );

        let stored = harness::stored_chunks(&sink, job, attempt).await;
        let stored_lines = harness::chunk_lines(&stored);
        ensure!(
            harness::is_subsequence(&daemon, &stored_lines),
            "a daemon-returned line is missing from the store (§8.2)\n daemon={daemon:?}\n stored={stored_lines:?}"
        );
        // Uninterrupted collection appends each delivered chunk exactly once.
        let distinct: std::collections::HashSet<&String> = stored_lines.iter().collect();
        ensure!(
            distinct.len() == stored_lines.len(),
            "uninterrupted collection must not duplicate any line (§8.2): {stored_lines:?}"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 19. at-least-once log replay across a restart (§8.2) ----------------

/// A crash mid-collection followed by adoption over the same root replays only
/// the boundary second (at-least-once): every daemon line survives, duplicates
/// are confined to the single recovery's boundary second (≤2 copies), and the
/// replay counter advances.
#[tokio::test]
async fn log_replay_after_restart_is_at_least_once() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let sp = harness::spec(harness::BUSYBOX, PRINTER, Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;
    let name = format!("coppice-{alloc}");

    let r: anyhow::Result<()> = async {
        // Executor A: start and collect, then crash (drop aborts collectors mid-flight).
        let (exec_a, _txa, hub_a, sink) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        exec_a.start(sp.clone()).await?;
        let pre = harness::wait_for_chunks(&sink, job, attempt, 10, 60)
            .await?
            .len();
        drop((exec_a, hub_a, _txa));

        // Executor B over the SAME root adopts the survivor and resumes collection.
        let replay_before = harness::counter_value(harness::REPLAY_COUNTER);
        let (exec_b, _txb, _hub_b, _sink_b) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        // The boundary B will derive == store MAX(at) floored; A is gone, so nothing
        // writes between this read and the follower's own read during observe.
        let boundary = harness::boundary_floor_micros(&sink, job, attempt)
            .await?
            .ok_or_else(|| anyhow!("pre-crash store had no log rows to derive a boundary from"))?;
        exec_b.observe().await?; // adopt → resume the follower from `boundary`
        harness::wait_for_chunks(&sink, job, attempt, pre + 10, 60).await?;

        // Capture daemon retention (post-stop is stable), then drain + reap through B.
        exec_b.stop(alloc, CoreDuration::from_millis(1)).await?;
        let daemon = harness::daemon_log_lines(&docker, &name).await?;
        exec_b.reap(alloc).await?;

        let stored = harness::stored_chunks(&sink, job, attempt).await;
        let stored_lines = harness::chunk_lines(&stored);
        // (a) completeness: every daemon line present, in order.
        ensure!(
            harness::is_subsequence(&daemon, &stored_lines),
            "a daemon line is missing from the store after restart (§8.2)"
        );
        // (b) duplicates confined to the single recovery's boundary second, ≤2 copies.
        harness::assert_bounded_duplicates(&stored, &[boundary], 2)?;
        // (c) the replay counter advanced over the restart.
        if let (Some(before), Some(after)) = (
            replay_before,
            harness::counter_value(harness::REPLAY_COUNTER),
        ) {
            ensure!(
                after > before,
                "replay counter did not advance over the restart (§8.2): {before} -> {after}"
            );
        }
        Ok(())
    }
    .await;

    // A and B are owned (and dropped) inside the block; clean up via a fresh one.
    let (cleaner, _tx, _hub, _sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    harness::cleanup(&cleaner, &[alloc]).await;
    r.unwrap();
}

// ---- 20. boundary second split across a segment roll (§8.2) --------------

/// The same restart shape, but a tiny `segment_max` rolls segments mid-stream so
/// the boundary second's chunks straddle a roll. The §8.2 boundary is the
/// *global* MAX(at) across segments, so recovery still confines duplicates to the
/// boundary second and loses nothing — proven here with ≥2 segment files present.
#[tokio::test]
async fn boundary_second_split_across_a_segment_roll() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let sp = harness::spec(harness::BUSYBOX, FAT_PRINTER, Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;
    let name = format!("coppice-{alloc}");
    // Tiny segments so the fat/fast printer rolls every ~32 lines (~1.6s).
    let tiny = |opts: &mut FilesystemSinkOptions| opts.segment_max = ByteSize::from_kib(32);

    let r: anyhow::Result<()> = async {
        let (exec_a, _txa, hub_a, sink) =
            harness::executor_with_telemetry_opts(docker.clone(), root.path(), tiny).await;
        exec_a.start(sp.clone()).await?;
        // Wait for enough to guarantee at least one roll before the crash.
        let pre = harness::wait_for_chunks(&sink, job, attempt, 60, 60).await?.len();
        drop((exec_a, hub_a, _txa));

        let (exec_b, _txb, _hub_b, _sink_b) =
            harness::executor_with_telemetry_opts(docker.clone(), root.path(), tiny).await;
        let boundary = harness::boundary_floor_micros(&sink, job, attempt)
            .await?
            .ok_or_else(|| anyhow!("pre-crash store had no log rows to derive a boundary from"))?;
        exec_b.observe().await?;
        harness::wait_for_chunks(&sink, job, attempt, pre + 60, 60).await?;

        exec_b.stop(alloc, CoreDuration::from_millis(1)).await?;
        let daemon = harness::daemon_log_lines(&docker, &name).await?;
        exec_b.reap(alloc).await?;

        let stored = harness::stored_chunks(&sink, job, attempt).await;
        let stored_lines = harness::chunk_lines(&stored);
        ensure!(
            harness::is_subsequence(&daemon, &stored_lines),
            "a daemon line is missing from the store after a rolling restart (§8.2)"
        );
        harness::assert_bounded_duplicates(&stored, &[boundary], 2)?;
        // The boundary derivation had to span segments: prove there is more than one.
        let segments = harness::attempt_segments(&sink, job, attempt).await;
        ensure!(
            segments >= 2,
            "expected ≥2 segment files (a roll) so the boundary derivation crossed segments (§8.2), got {segments}"
        );
        Ok(())
    }
    .await;

    let (cleaner, _tx, _hub, _sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    harness::cleanup(&cleaner, &[alloc]).await;
    r.unwrap();
}

// ---- 21. metrics-only open segment resumes from container start (§8.2) ----

/// A container with no output has only metric rows, so the resume boundary is
/// `None` (no log rows) and adoption must fall back to the container start time
/// without wedging. B's collectors run (a new metric lands post-restart),
/// `max_log_timestamp` stays `None`, and a clean reap marks the attempt ended.
#[tokio::test]
async fn metrics_only_open_segment_resumes_from_container_start() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let sp = harness::spec(harness::BUSYBOX, &["sleep", "300"], Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;

    let r: anyhow::Result<()> = async {
        let (exec_a, _txa, hub_a, sink) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        exec_a.start(sp.clone()).await?;
        harness::wait_for_metric(&sink, job, attempt, 60).await?;
        let pre_metrics = harness::metric_count(&sink, job, attempt).await;
        drop((exec_a, hub_a, _txa));

        // Executor B adopts. `max_log_timestamp` is None → the container-start
        // fallback path; adoption must not wedge.
        let (exec_b, _txb, _hub_b, _sink_b) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        exec_b.observe().await?;

        // A NEW metric sample must land post-restart (collectors resumed).
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(60);
        loop {
            if harness::metric_count(&sink, job, attempt).await > pre_metrics {
                break;
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "no new metric sample after adoption; collectors did not resume"
            );
            tokio::time::sleep(StdDuration::from_millis(250)).await;
        }

        // No log rows ever existed for this attempt.
        ensure!(
            sink.max_log_timestamp(&job, &attempt).await?.is_none(),
            "a container with no output must have no log timestamp (§8.2)"
        );

        exec_b.stop(alloc, CoreDuration::from_millis(1)).await?;
        exec_b.reap(alloc).await?;
        ensure!(
            harness::attempt_ended(&sink, job, attempt).await,
            "the metrics-only attempt must be marked ended after a clean reap (§8.4)"
        );
        Ok(())
    }
    .await;

    let (cleaner, _tx, _hub, _sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    harness::cleanup(&cleaner, &[alloc]).await;
    r.unwrap();
}

// ---- 22. repeated crashes during replay keep every daemon chunk (§8.2) ----

/// Crashing and re-adopting several times still loses no daemon-returned line;
/// any line with more than one copy is bounded by `1 + recoveries` (each recovery
/// permits one boundary-second copy), and the replay counter advances.
#[tokio::test]
async fn repeated_crashes_during_replay_keep_every_daemon_chunk() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    const RECOVERIES: usize = 3;
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let sp = harness::spec(harness::BUSYBOX, PRINTER, Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;
    let name = format!("coppice-{alloc}");

    let r: anyhow::Result<()> = async {
        let replay_before = harness::counter_value(harness::REPLAY_COUNTER);
        let mut boundaries: Vec<i64> = Vec::new();

        // Executor A: start and collect, then crash.
        let (exec_a, _txa, hub_a, sink) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        exec_a.start(sp.clone()).await?;
        let mut prev = harness::wait_for_chunks(&sink, job, attempt, 10, 60)
            .await?
            .len();
        drop((exec_a, hub_a, _txa));

        // A number of crash/adopt cycles, each deriving its own boundary second.
        let mut adoptions = 0usize;
        for _ in 0..RECOVERIES {
            let (exec, _tx, hub, _s) =
                harness::executor_with_telemetry(docker.clone(), root.path()).await;
            if let Some(b) = harness::boundary_floor_micros(&sink, job, attempt).await? {
                boundaries.push(b);
            }
            exec.observe().await?;
            adoptions += 1;
            harness::wait_for_chunks(&sink, job, attempt, prev + 5, 60).await?;
            prev = harness::stored_chunks(&sink, job, attempt).await.len();
            drop((exec, hub, _tx));
        }

        // Final executor adopts, grows, then stops + drains + reaps.
        let (exec_f, _txf, _hub_f, _sink_f) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        if let Some(b) = harness::boundary_floor_micros(&sink, job, attempt).await? {
            boundaries.push(b);
        }
        exec_f.observe().await?;
        adoptions += 1;
        harness::wait_for_chunks(&sink, job, attempt, prev + 5, 60).await?;
        exec_f.stop(alloc, CoreDuration::from_millis(1)).await?;
        let daemon = harness::daemon_log_lines(&docker, &name).await?;
        exec_f.reap(alloc).await?;

        let stored = harness::stored_chunks(&sink, job, attempt).await;
        let stored_lines = harness::chunk_lines(&stored);
        ensure!(
            harness::is_subsequence(&daemon, &stored_lines),
            "a daemon line is missing from the store after repeated crashes (§8.2)"
        );
        // Each adoption over stored data permits one boundary-second copy.
        harness::assert_bounded_duplicates(&stored, &boundaries, 1 + adoptions)?;
        if let (Some(before), Some(after)) = (
            replay_before,
            harness::counter_value(harness::REPLAY_COUNTER),
        ) {
            ensure!(
                after > before,
                "replay counter did not advance over the recoveries (§8.2): {before} -> {after}"
            );
        }
        Ok(())
    }
    .await;

    let (cleaner, _tx, _hub, _sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    harness::cleanup(&cleaner, &[alloc]).await;
    r.unwrap();
}

// ---- 23. daemon log rotation bounds catch-up (§8.2, §12) ------------------

/// A container created out-of-band with a rotating json-file log driver loses its
/// earliest lines to rotation *before* an executor adopts it. Catch-up from the
/// container-start boundary then captures only what the daemon still retains: the
/// §12 "partial and full daemon-log rotation" case — the pre-adoption gap is
/// simply absent, never an error, and every line the daemon still holds is in the
/// store.
#[tokio::test]
async fn daemon_log_rotation_bounds_catchup() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    // Fresh ids; the out-of-band container is named the coppice way so the
    // executor can adopt and reap it by allocation.
    let alloc = AllocationId::new();
    let attempt = AttemptId::new();
    let job = JobId::new();
    let name = format!("coppice-{alloc}");
    /// Lines the printer emits before parking; see step 1 for the sizing.
    const PRINTED: usize = 90;

    let r: anyhow::Result<()> = async {
        harness::image_size(&docker, harness::BUSYBOX).await?; // ensure image present

        // 1. Create out-of-band with the full coppice label set and a small
        //    rotating json-file log driver (max-size 32k, max-file 2), running a
        //    fat printer that emits a fixed number of lines and then parks, so
        //    the files rotate several times and then hold still.
        //
        //    Holding still matters (issue #139): the daemon's own follower skips
        //    a whole file whenever it falls two rotations behind between reads
        //    (moby logs "file rotations were missed while following logs; some
        //    log messages have been skipped over"), and nothing on the logs API
        //    reports it. While the printer ran through adoption and stop, a
        //    sub-second daemon stall skipped a still-retained file and the
        //    retention oracle below blamed the executor. Adopting only once the
        //    files are final means the follower's tail read is the whole
        //    retained window and no rotation can race it. At ~1.1 KiB per json
        //    line, 32k holds ~29 lines, so on Docker 90 lines rotate three times
        //    and leave 30–58 retained. Podman's compatible API takes the same
        //    options but ignores `max-file` and empties its single `k8s-file`
        //    log whenever it reaches `max-size`, leaving only the lines since
        //    the last truncation (Podman 5.7: 3). Step 3 therefore awaits what
        //    the daemon actually retains, not a fixed count.
        let mut labels = HashMap::new();
        labels.insert("coppice.allocation".to_string(), alloc.to_string());
        labels.insert("coppice.attempt".to_string(), attempt.to_string());
        labels.insert("coppice.job".to_string(), job.to_string());
        // The node the adopting executor below will run under: observe is
        // `coppice.node`-scoped, and this container is meant to be *ours*.
        labels.insert(
            "coppice.node".to_string(),
            harness::node_for_root(root.path()).to_string(),
        );
        // Adoption reads ids + start time for telemetry; disk-mode is stamped the
        // way a real container carries it (§5), harmless to the poll enforcer here.
        labels.insert("coppice.disk-mode".to_string(), "quota".to_string());

        let mut log_opts = HashMap::new();
        log_opts.insert("max-size".to_string(), "32k".to_string());
        log_opts.insert("max-file".to_string(), "2".to_string());
        let host_config = bollard::models::HostConfig {
            log_config: Some(bollard::models::HostConfigLogConfig {
                typ: Some("json-file".to_string()),
                config: Some(log_opts),
            }),
            ..Default::default()
        };
        let body = bollard::models::ContainerCreateBody {
            image: Some(harness::BUSYBOX.to_string()),
            cmd: Some(finite_fat_printer(PRINTED)),
            labels: Some(labels),
            host_config: Some(host_config),
            ..Default::default()
        };
        docker
            .create_container(
                Some(
                    bollard::query_parameters::CreateContainerOptionsBuilder::new()
                        .name(&name)
                        .build(),
                ),
                body,
            )
            .await
            .map_err(|e| anyhow!("create out-of-band container: {e}"))?;
        docker
            .start_container(
                &name,
                None::<bollard::query_parameters::StartContainerOptions>,
            )
            .await
            .map_err(|e| anyhow!("start out-of-band container: {e}"))?;

        // 2. Wait until the printer has parked (its last line is retained) and
        //    the first line it printed has rotated away — the "partial history"
        //    (in fact a full-rotation gap relative to the very start) that
        //    catch-up can never recover. From here the files are final.
        let last = format!("tick-{} ", PRINTED - 1);
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(60);
        loop {
            let lines = harness::daemon_log_lines(&docker, &name).await?;
            if lines.last().is_some_and(|l| l.starts_with(&last))
                && !lines.iter().any(|l| l.starts_with("tick-0 "))
            {
                break;
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "the printer never finished with its first line rotated away"
            );
            tokio::time::sleep(StdDuration::from_millis(250)).await;
        }

        // 3. Adopt with a telemetry executor over an EMPTY root: catch-up/follow
        //    from container start, capturing only what the daemon still retains
        //    (the container is still running, parked on its final line). The
        //    files are final, so the retained count is fixed from here on.
        let retained = harness::daemon_log_lines(&docker, &name).await?.len();
        ensure!(retained > 0, "the daemon retained no lines to catch up");
        let (exec, _tx, _hub, sink) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        exec.observe().await?;
        harness::wait_for_chunks(&sink, job, attempt, retained, 60).await?;

        // 4. Stop out-of-band, let the executor see the exit, reap.
        docker
            .stop_container(
                &name,
                Some(
                    bollard::query_parameters::StopContainerOptionsBuilder::new()
                        .t(1)
                        .build(),
                ),
            )
            .await
            .map_err(|e| anyhow!("stop out-of-band container: {e}"))?;
        let daemon = harness::daemon_log_lines(&docker, &name).await?;
        exec.reap(alloc).await?;

        // Assert: every line the daemon STILL retains is in the store; the earlier,
        // rotated-away lines are simply absent (a gap, never an error, §8.2/§12).
        let stored = harness::stored_chunks(&sink, job, attempt).await;
        let stored_lines = harness::chunk_lines(&stored);
        ensure!(
            !stored_lines.is_empty(),
            "catch-up collected nothing from a live, rotating container"
        );
        if let Some((index, line)) = harness::first_missing(&daemon, &stored_lines) {
            bail!(
                "a still-retained daemon line is missing from the store (§8.2)\n \
                 missing daemon[{index}]={:?}\n daemon={:?}\n stored={:?}",
                line.split(' ').next().unwrap_or(line),
                harness::line_heads(&daemon),
                harness::line_heads(&stored_lines),
            );
        }
        ensure!(
            harness::attempt_ended(&sink, job, attempt).await,
            "the adopted-then-reaped attempt must be marked ended (§8.4)"
        );
        Ok(())
    }
    .await;

    let (cleaner, _tx, _hub, _sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    harness::cleanup(&cleaner, &[alloc]).await;
    r.unwrap();
}

// ---- 24. drain completes before reap removes the container (§8.2, §12) ----

/// The healthy drain-before-reap ordering: after a stop, reap rides out its
/// drain wait (`log_eof_grace` plus a margin) for the follower's EOF drain, so
/// the very last line the daemon returned is preserved in the store and the
/// attempt is marked ended.
/// (The forced-drain retry path against a healthy daemon is unreachable here and
/// is covered by the Part-1 `drain_verdict` unit matrix.)
#[tokio::test]
async fn drain_completes_before_reap_removes_the_container() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let (exec, _tx, _hub, sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    let sp = harness::spec(harness::BUSYBOX, PRINTER, Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;
    let name = format!("coppice-{alloc}");

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        harness::wait_for_chunks(&sink, job, attempt, 5, 60).await?;

        // Stop (blocks until exit), capture the daemon's tail, then reap — which
        // must wait out the follower's EOF drain before removing the container.
        exec.stop(alloc, CoreDuration::from_millis(1)).await?;
        let daemon = harness::daemon_log_lines(&docker, &name).await?;
        let tail = daemon
            .last()
            .cloned()
            .ok_or_else(|| anyhow!("the daemon returned no lines to tail"))?;
        exec.reap(alloc).await?; // Ok proves the drain rode out within the reap drain wait

        let stored = harness::stored_chunks(&sink, job, attempt).await;
        let stored_lines = harness::chunk_lines(&stored);
        ensure!(
            stored_lines.contains(&tail),
            "the drain-before-reap barrier lost the tail line {tail:?} (§8.2)"
        );
        ensure!(
            harness::attempt_ended(&sink, job, attempt).await,
            "the attempt must be marked ended after the drain barrier (§8.4)"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ========================================================================
// S6b review-gap closers: the production `telemetry::build` wiring path, the
// empty-sinks suppression seam, the §8.2 catch-up-on-reap and marker-failure
// retryable paths, image-bytes label recovery, indistinguishable-payload replay
// bounds, and stdout/stderr stream tagging. Same gate + cleanup + fresh-id
// idioms as the suite above.
// ========================================================================

// ---- 25. the production build path wires collection end to end (§8.2/§8.3) --

/// The PRODUCTION assembly — `telemetry::build` over a serde-parsed
/// [`TelemetryConfig`], wired exactly as `run_daemon` does — collects logs and
/// metrics correctly *and* survives an agent restart without mass-replay. The
/// config lists a **metrics-only** sink FIRST (dir A) and a **logs+metrics** sink
/// SECOND (dir B); `build` must therefore pick sink B as the §8.2 `log_store`
/// (the first LOG-consuming sink), never `stores[0]`. This is the exact shape of
/// the metrics-only-first resume bug: had the boundary been derived from the
/// metrics-only `stores[0]` (whose log `MAX(at)` never advances), adoption would
/// replay the container's whole retained history into sink B and blow the ≤2
/// bounded-duplication contract wide open.
#[tokio::test]
async fn production_build_wires_collection_end_to_end() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let dir_a = root.path().join("metrics-only");
    let dir_b = root.path().join("logs-and-metrics");
    let data_dir = root.path().join("data");

    // TOML → serde → `TelemetryConfig`, the operator-facing surface. Single-quoted
    // TOML literal strings take the dir paths verbatim (no escape processing). A
    // metrics-only sink first, a logs+metrics sink second: the ordering the resume
    // regression needs.
    let cfg_toml = format!(
        "metrics_interval = \"1s\"\n\
         drain_force_after = \"10m\"\n\
         \n\
         [[sinks]]\n\
         type = \"filesystem\"\n\
         kinds = [\"metrics\"]\n\
         dir = '{a}'\n\
         \n\
         [[sinks]]\n\
         type = \"filesystem\"\n\
         kinds = [\"metrics\", \"logs\"]\n\
         dir = '{b}'\n",
        a = dir_a.display(),
        b = dir_b.display(),
    );
    let config: TelemetryConfig = toml::from_str(&cfg_toml).expect("telemetry config parses");

    let sp = harness::spec(harness::BUSYBOX, PRINTER, Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;
    let name = format!("coppice-{alloc}");

    let r: anyhow::Result<()> = async {
        // Build the subsystem the production way and wire it like `run_daemon`.
        let (ptx_a, prx_a) = watch::channel(DiskPressure::Ok);
        let telemetry_a =
            coppice_agent::telemetry::build(&config, &data_dir, Default::default(), prx_a)
                .await
                .map_err(|e| anyhow!("telemetry build A: {e}"))?;
        ensure!(telemetry_a.stores.len() == 2, "two sinks configured");
        let store_a = telemetry_a.stores[0].clone(); // metrics-only
        let store_b = telemetry_a.stores[1].clone(); // logs + metrics (the log_store)
                                                     // A and B are one agent restarting over the same data dir: one node id.
        let node = harness::node_for_root(&data_dir);
        let (exec_a, _txa) = harness::executor_from_wiring(
            docker.clone(),
            harness::wiring_of(&telemetry_a, &config),
            node,
        )
        .await;

        exec_a.start(sp.clone()).await?;
        let pre = harness::wait_for_chunks(&store_b, job, attempt, 10, 60)
            .await?
            .len();
        harness::wait_for_metric(&store_b, job, attempt, 60).await?;
        harness::wait_for_metric(&store_a, job, attempt, 60).await?;

        // Fan-out (checked while the container runs): logs land ONLY under dir B,
        // metrics land under BOTH sinks.
        ensure!(
            harness::stored_chunks(&store_a, job, attempt)
                .await
                .is_empty(),
            "the metrics-only sink A must hold no log chunks (§8.3 routing)"
        );
        ensure!(
            harness::metric_count(&store_a, job, attempt).await > 0,
            "sink A (metrics) must hold metric samples"
        );
        ensure!(
            harness::metric_count(&store_b, job, attempt).await > 0,
            "sink B (metrics + logs) must hold metric samples"
        );

        // Crash: drop the executor and the subsystem (all hub handles + janitors).
        drop((exec_a, telemetry_a, ptx_a));

        // Rebuild over the SAME config/dirs and adopt. The boundary is read after A
        // has stopped writing and before B observes — the point B itself derives it.
        let (ptx_b, prx_b) = watch::channel(DiskPressure::Ok);
        let telemetry_b =
            coppice_agent::telemetry::build(&config, &data_dir, Default::default(), prx_b)
                .await
                .map_err(|e| anyhow!("telemetry build B: {e}"))?;
        let (exec_b, _txb) = harness::executor_from_wiring(
            docker.clone(),
            harness::wiring_of(&telemetry_b, &config),
            node,
        )
        .await;
        let boundary = harness::boundary_floor_micros(&store_b, job, attempt)
            .await?
            .ok_or_else(|| anyhow!("sink B had no log rows to derive a boundary from"))?;
        exec_b.observe().await?; // adopt → resume the follower from `boundary`
        harness::wait_for_chunks(&store_b, job, attempt, pre + 10, 60).await?;

        // Stop, capture the daemon's retained lines, then reap through B.
        exec_b.stop(alloc, CoreDuration::from_millis(1)).await?;
        let daemon = harness::daemon_log_lines(&docker, &name).await?;
        exec_b.reap(alloc).await?;

        // The ended marker persisted on BOTH stores (§8.4).
        ensure!(
            harness::attempt_ended(&store_a, job, attempt).await,
            "sink A must be marked ended after reap (§8.4)"
        );
        ensure!(
            harness::attempt_ended(&store_b, job, attempt).await,
            "sink B must be marked ended after reap (§8.4)"
        );

        // Completeness + bounded duplication under the single recovery (§8.2). The
        // metrics-only-first resume bug would have driven duplicates far past ≤2.
        let stored = harness::stored_chunks(&store_b, job, attempt).await;
        let stored_lines = harness::chunk_lines(&stored);
        ensure!(
            harness::is_subsequence(&daemon, &stored_lines),
            "a daemon line is missing from sink B after adoption (§8.2)"
        );
        harness::assert_bounded_duplicates(&stored, &[boundary], 2)?;
        ensure!(
            harness::stored_chunks(&store_a, job, attempt)
                .await
                .is_empty(),
            "sink A must never receive log chunks across the whole cycle"
        );
        // exec_b / telemetry_b live until here (kept for the whole cycle).
        drop((exec_b, telemetry_b, ptx_b));
        Ok(())
    }
    .await;

    let (cleaner, _tx) = harness::executor(docker.clone()).await;
    harness::cleanup(&cleaner, &[alloc]).await;
    r.unwrap();
}

// ---- 26. an empty-sinks config collects nothing (§8.3 suppression) ----------

/// A [`TelemetryConfig`] with `sinks: vec![]` yields a hub consuming neither
/// stream. Passed as `Some(TelemetryWiring)` (not the `run_daemon` `None`
/// shortcut), it exercises the *per-kind* suppression seam inside
/// `spawn_collectors`: with no consumer for either stream, no collector is
/// reserved or spawned, nothing is written, and stop→reap still succeeds because
/// the drain barrier degrades to a no-op (no follower to await, an empty `stores`
/// list to mark, a hub with no queues to flush).
///
/// The `collector_slots() == 0` assertion (taken while the container is Running)
/// is what proves *no collector spawned* — absence is otherwise hard to witness,
/// because a wasteful collector feeding an empty hub would also write no files.
/// The no-files assertion is kept as a second, independent witness.
#[tokio::test]
async fn empty_sinks_config_spawns_no_collectors() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry data dir");
    let config = TelemetryConfig {
        sinks: vec![],
        ..Default::default()
    };
    let (ptx, prx) = watch::channel(DiskPressure::Ok);
    let telemetry = coppice_agent::telemetry::build(&config, root.path(), Default::default(), prx)
        .await
        .expect("empty telemetry config builds");
    assert!(telemetry.stores.is_empty(), "no sinks ⇒ no stores");
    let wiring = harness::wiring_of(&telemetry, &config);
    assert!(
        !wiring.hub.consumes(SinkKind::Metrics),
        "no sink consumes metrics"
    );
    assert!(
        !wiring.hub.consumes(SinkKind::Logs),
        "no sink consumes logs"
    );

    let (exec, _tx) = harness::executor_from_wiring(docker.clone(), wiring, NodeId::new()).await;
    let sp = harness::spec(harness::BUSYBOX, PRINTER, Resources::ZERO);
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        // Prove no collector was spawned *positively*, while the container is
        // demonstrably RUNNING: the per-kind suppression seam leaves zero slots
        // (neither Reserved nor Active). This is the assertion the pre-fix
        // wasteful-collector implementation would fail — it would hold a slot per
        // container even with an empty hub, yet still write nothing.
        harness::wait_observed_running(&exec, alloc, 30).await?;
        ensure!(
            exec.collector_slots() == 0,
            "empty-sinks config must spawn no collector, found {} slot(s)",
            exec.collector_slots()
        );

        // Give any collector that would have spawned time to write something.
        tokio::time::sleep(StdDuration::from_secs(3)).await;
        ensure!(
            exec.collector_slots() == 0,
            "a collector slot appeared after the container settled: {}",
            exec.collector_slots()
        );

        // Nothing collected: `build` opened no sink roots and no default
        // <data_dir>/telemetry, so the data dir has no job directories.
        let entries: Vec<std::path::PathBuf> = std::fs::read_dir(root.path())
            .map(|rd| rd.filter_map(Result::ok).map(|e| e.path()).collect())
            .unwrap_or_default();
        ensure!(
            entries.is_empty(),
            "an empty-sinks config must write no telemetry, found: {entries:?}"
        );

        // Stop + reap still succeed (drain barrier no-op).
        exec.stop(alloc, CoreDuration::from_millis(1)).await?;
        exec.reap(alloc).await?;
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    drop((telemetry, ptx));
    r.unwrap();
}

// ---- 27. reap catch-up-drains an already-dead container (§8.2) --------------

/// A container started under a NON-telemetry executor, left dead (never reaped),
/// is adopted by a telemetry executor whose `observe()` reports it but spawns NO
/// collector (collectors are queued only for *running* containers). `reap` must
/// then take the §8.2 absent-entry **catch-up drain** path — the one no other
/// gated test reaches — capturing every line the daemon still retains and marking
/// the attempt ended.
#[tokio::test]
async fn already_dead_container_gets_catch_up_drain_on_reap() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let sp = harness::spec(
        harness::BUSYBOX,
        &["sh", "-c", "for i in 1 2 3 4 5; do echo line-$i; done"],
        Resources::ZERO,
    );
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;
    let name = format!("coppice-{alloc}");
    let root = tempfile::TempDir::new().expect("telemetry tempdir");

    let r: anyhow::Result<()> = async {
        // Executor A (no telemetry) starts the short-lived container, waits for its
        // exit, and drops WITHOUT reaping — the container stays dead daemon-side.
        let (exec_a, _txa) = harness::executor(docker.clone()).await;
        exec_a.start(sp.clone()).await?;
        harness::wait_exit(&exec_a, alloc, 30).await?;
        drop(exec_a);

        // Executor B (telemetry, fresh empty root) adopts. observe() reports the
        // dead container but creates no collector for it.
        let (exec_b, _txb, _hub_b, sink) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        exec_b.observe().await?;

        // The daemon's retained lines, captured BEFORE reaping (the oracle).
        let daemon = harness::daemon_log_lines(&docker, &name).await?;
        ensure!(!daemon.is_empty(), "the dead container returned no lines");

        // reap runs the absent-entry catch-up drain, then finalises the attempt.
        exec_b.reap(alloc).await?;

        let stored = harness::stored_chunks(&sink, job, attempt).await;
        let stored_lines = harness::chunk_lines(&stored);
        ensure!(
            harness::is_subsequence(&daemon, &stored_lines),
            "catch-up drain must store every daemon-returned line (§8.2)\n daemon={daemon:?}\n stored={stored_lines:?}"
        );
        ensure!(
            harness::attempt_ended(&sink, job, attempt).await,
            "the catch-up-drained attempt must be marked ended (§8.4)"
        );
        Ok(())
    }
    .await;

    let (cleaner, _tx) = harness::executor(docker.clone()).await;
    harness::cleanup(&cleaner, &[alloc]).await;
    r.unwrap();
}

// ---- 28. a marker-write failure keeps reap retryable (§8.4) -----------------

/// When the attempt directory is read-only the ended marker (temp-file + rename,
/// `fs_sink::write_marker`) cannot persist, so `attempt_ended` returns `Err` and
/// `reap` surfaces it retryably — leaving the container intact for the janitor's
/// retry. Restoring permissions and reaping again persists the marker and removes
/// the container. Unix-only (relies on `chmod`); if run as root (chmod
/// ineffective — not this Mac) the first reap would succeed, so the test
/// eprintln-skips rather than false-failing.
#[cfg(unix)]
#[tokio::test]
async fn marker_write_failure_keeps_reap_retryable() {
    use std::os::unix::fs::PermissionsExt;

    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let (exec, _tx, _hub, sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    let sp = harness::spec(harness::BUSYBOX, PRINTER, Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;
    let name = format!("coppice-{alloc}");
    let attempt_dir = root.path().join(job.to_string()).join(attempt.to_string());

    /// Restores the attempt dir to writable on drop, so a panicking assertion can
    /// never leave the tempdir undeletable.
    struct RestorePerms(std::path::PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        harness::wait_for_chunks(&sink, job, attempt, 5, 60).await?;

        // Stop so the follower drains and the only remaining reap step is the marker.
        exec.stop(alloc, CoreDuration::from_millis(1)).await?;

        // Make the attempt dir read-only (0o555 forbids creating the marker's temp
        // file). Guarded so any later panic still restores it.
        let _restore = RestorePerms(attempt_dir.clone());
        std::fs::set_permissions(&attempt_dir, std::fs::Permissions::from_mode(0o555))
            .map_err(|e| anyhow!("chmod 0o555 {}: {e}", attempt_dir.display()))?;

        // reap must fail (the marker cannot persist) and leave the container intact.
        let first = exec.reap(alloc).await;
        if first.is_ok() {
            eprintln!(
                "skipping: reap unexpectedly succeeded under a read-only attempt dir \
                 (running as root?)"
            );
            return Ok(());
        }
        ensure!(
            harness::container_exists(&docker, &name).await,
            "a failed reap must leave the container intact for the retry (§8.4)"
        );
        ensure!(
            !harness::attempt_ended(&sink, job, attempt).await,
            "the ended marker must not have persisted through the failed reap"
        );

        // Restore permissions and retry: the marker persists, the container is gone.
        std::fs::set_permissions(&attempt_dir, std::fs::Permissions::from_mode(0o755))
            .map_err(|e| anyhow!("restore 0o755 {}: {e}", attempt_dir.display()))?;
        exec.reap(alloc).await?;
        ensure!(
            harness::attempt_ended(&sink, job, attempt).await,
            "the ended marker must persist after permissions are restored (§8.4)"
        );
        ensure!(
            !harness::container_exists(&docker, &name).await,
            "the retried reap must remove the container"
        );
        Ok(())
    }
    .await;

    // Ensure writable for teardown regardless of where we bailed.
    let _ = std::fs::set_permissions(&attempt_dir, std::fs::Permissions::from_mode(0o755));
    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 28b. the ended marker records how the attempt went (§8.4) ---------------

/// Retention keeps a failed attempt's log tail longest under disk pressure, so
/// reap must record a clean exit and a failing one differently.
#[tokio::test]
async fn reap_records_the_attempt_outcome_in_the_ended_marker() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let (exec, _tx, _hub, _sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    let mut allocs = Vec::new();

    let r: anyhow::Result<()> = async {
        for (script, outcome) in [
            ("echo hi; exit 0", "succeeded"),
            ("echo hi; exit 3", "failed"),
        ] {
            let sp = harness::spec(harness::BUSYBOX, &["sh", "-c", script], Resources::ZERO);
            let alloc = sp.allocation;
            let marker = root
                .path()
                .join(sp.job.to_string())
                .join(sp.attempt.to_string())
                .join("ended");
            allocs.push(alloc);
            exec.start(sp).await?;
            harness::wait_exit(&exec, alloc, 60).await?;
            exec.reap(alloc).await?;
            let recorded = std::fs::read_to_string(&marker)?;
            ensure!(
                recorded.ends_with(&format!(" {outcome}")),
                "`{script}` should be recorded as {outcome}, got {recorded:?}"
            );
        }
        Ok(())
    }
    .await;
    harness::cleanup(&exec, &allocs).await;
    r.unwrap();
}

// ---- 29. the image-bytes label flows into metric samples and survives adoption -

/// The resolved image's on-disk size rides the `coppice.image-bytes` label (§5)
/// and becomes each metric sample's constant `disk_image_bytes` (§8.1). After an
/// agent restart the sampler must recover it from the label (not lose it to 0), so
/// post-adoption samples still carry the same nonzero value. Finally the sampler
/// must stop at exit: after stop→reap the sample count does not grow.
#[tokio::test]
async fn image_bytes_label_flows_into_metric_samples() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let sp = harness::spec(harness::BUSYBOX, &["sleep", "300"], Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;

    let r: anyhow::Result<()> = async {
        let (exec_a, _txa, hub_a, sink_a) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        exec_a.start(sp.clone()).await?;
        harness::wait_for_metric(&sink_a, job, attempt, 60).await?;

        let label_bytes = harness::image_bytes_label(&docker, alloc).await?;
        ensure!(label_bytes > 0, "the image-bytes label must be nonzero");
        let samples = harness::all_metric_samples(&sink_a, job, attempt).await;
        ensure!(
            samples.iter().all(|s| s.disk_image_bytes == label_bytes),
            "every metric sample must carry disk_image_bytes == the label ({label_bytes})"
        );
        let pre = harness::metric_count(&sink_a, job, attempt).await;
        drop((exec_a, hub_a, _txa));

        // Rebuild over the same root and adopt: the sampler recovers the image size
        // from the label, so post-adoption samples still carry it.
        let (exec_b, _txb, _hub_b, sink_b) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        exec_b.observe().await?;
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(60);
        loop {
            if harness::metric_count(&sink_b, job, attempt).await > pre {
                break;
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "no new metric sample after adoption; the sampler did not resume"
            );
            tokio::time::sleep(StdDuration::from_millis(250)).await;
        }
        let post = harness::all_metric_samples(&sink_b, job, attempt).await;
        ensure!(
            post.iter().all(|s| s.disk_image_bytes == label_bytes),
            "post-adoption samples must still carry disk_image_bytes == the label \
             ({label_bytes}) — the label was recovered on adoption"
        );

        // Sampler shutdown after exit: no new samples once stopped and reaped.
        exec_b.stop(alloc, CoreDuration::from_millis(1)).await?;
        exec_b.reap(alloc).await?;
        let count = harness::metric_count(&sink_b, job, attempt).await;
        // 1s metrics interval; wait 2× to catch a sampler that failed to abort.
        tokio::time::sleep(StdDuration::from_millis(2500)).await;
        let count2 = harness::metric_count(&sink_b, job, attempt).await;
        ensure!(
            count2 == count,
            "the sampler kept emitting after exit/reap: {count} -> {count2}"
        );
        Ok(())
    }
    .await;

    let (cleaner, _tx) = harness::executor(docker.clone()).await;
    harness::cleanup(&cleaner, &[alloc]).await;
    r.unwrap();
}

// ---- 30. identical payloads survive a restart within count bounds (§8.2) ----

/// The §8.2 indistinguishable-occurrences case: a container printing the SAME
/// literal `same-line` forever. Identical user writes are never deduplicated, so
/// completeness is a COUNT invariant, and the single recovery may double-store
/// only the pre-crash boundary-second chunks.
#[tokio::test]
async fn identical_payloads_survive_restart_within_bounds() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let sp = harness::spec(harness::BUSYBOX, SAME_PRINTER, Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;
    let name = format!("coppice-{alloc}");

    let r: anyhow::Result<()> = async {
        let (exec_a, _txa, hub_a, sink) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        exec_a.start(sp.clone()).await?;
        harness::wait_for_chunks(&sink, job, attempt, 10, 60).await?;
        drop((exec_a, hub_a, _txa));

        // Adopt over the same root. Snapshot the pre-adoption count, the resume
        // boundary (floored MAX(at) — exactly what B derives), and the number of
        // stored chunks in the boundary second — all read after A stopped writing
        // and before B observes.
        let (exec_b, _txb, _hub_b, _sink_b) =
            harness::executor_with_telemetry(docker.clone(), root.path()).await;
        let pre_chunks = harness::stored_chunks(&sink, job, attempt).await;
        let stored_count_pre = pre_chunks.len();
        let boundary = harness::boundary_floor_micros(&sink, job, attempt)
            .await?
            .ok_or_else(|| anyhow!("pre-crash store had no log rows"))?;
        let n_boundary = harness::chunks_in_boundary_second(&pre_chunks, boundary);
        exec_b.observe().await?;
        harness::wait_for_chunks(&sink, job, attempt, stored_count_pre + 10, 60).await?;

        exec_b.stop(alloc, CoreDuration::from_millis(1)).await?;
        let daemon = harness::daemon_log_lines(&docker, &name).await?;
        exec_b.reap(alloc).await?;

        let stored = harness::stored_chunks(&sink, job, attempt).await;
        let stored_total = harness::chunk_lines(&stored).len();
        let daemon_total = daemon.len();
        // Arithmetic (no rotation here — short runtime — so the daemon retains every
        // line it emitted): every daemon-retained line is stored at least once (no
        // dedup) ⇒ stored_total >= daemon_total; only the pre-crash boundary-second
        // chunks can be double-stored by the single recovery's replay ⇒
        // stored_total <= daemon_total + n_boundary.
        ensure!(
            stored_total >= daemon_total,
            "completeness by count failed: stored {stored_total} < daemon {daemon_total}"
        );
        ensure!(
            stored_total <= daemon_total + n_boundary,
            "duplication past the boundary-second bound: stored {stored_total} > \
             daemon {daemon_total} + n_boundary {n_boundary}"
        );
        Ok(())
    }
    .await;

    let (cleaner, _tx) = harness::executor(docker.clone()).await;
    harness::cleanup(&cleaner, &[alloc]).await;
    r.unwrap();
}

// ---- 31. stdout and stderr are tagged and per-stream order is preserved (§8.2) -

/// A container interleaving unique `out-N` on stdout and `err-N` on stderr: the
/// store must tag each chunk with its stream, so a stream-filtered read returns
/// only that stream's lines, an unfiltered read returns both, and each stream's
/// relative order is preserved (the numeric suffixes ascend).
///
/// "Preserved" is the §8.2 at-least-once order, not exactly-once (issue #196):
/// when the dead container's follow stream does not EOF within the follower's
/// `DIED_EOF_GRACE`, the drain falls back to a `follow=false` catch-up from the
/// last forwarded second and stores that boundary second's lines again.
/// Podman routinely misses the grace; Docker can too on a loaded runner. So
/// each stream may repeat lines (see `check_stream_order` for the shapes), and
/// every repeated line must be a single extra copy inside one whole boundary
/// second. A stream-error reconnect is a second recovery with its own
/// boundary second; it is not expected on a local socket, so this test does
/// not allow for it.
#[tokio::test]
async fn interleaved_stdout_stderr_streams_are_tagged() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let (exec, _tx, _hub, sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    let sp = harness::spec(harness::BUSYBOX, INTERLEAVED_PRINTER, Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        harness::wait_for_chunks(&sink, job, attempt, 10, 60).await?;
        exec.stop(alloc, CoreDuration::from_millis(1)).await?;
        exec.reap(alloc).await?;

        let stdout = harness::chunk_lines(
            &harness::stored_chunks_of(&sink, job, attempt, Some(LogStream::Stdout)).await,
        );
        let stderr = harness::chunk_lines(
            &harness::stored_chunks_of(&sink, job, attempt, Some(LogStream::Stderr)).await,
        );
        let all = harness::chunk_lines(&harness::stored_chunks_of(&sink, job, attempt, None).await);

        ensure!(
            !stdout.is_empty() && !stderr.is_empty(),
            "both streams must have lines"
        );
        ensure!(
            stdout.iter().all(|l| l.starts_with("out-")),
            "the stdout stream leaked a non-out line: {stdout:?}"
        );
        ensure!(
            stderr.iter().all(|l| l.starts_with("err-")),
            "the stderr stream leaked a non-err line: {stderr:?}"
        );
        ensure!(
            all.iter().any(|l| l.starts_with("out-")) && all.iter().any(|l| l.starts_with("err-")),
            "the unfiltered read must contain both streams"
        );
        check_stream_order(&stdout, "out-").context("stdout")?;
        check_stream_order(&stderr, "err-").context("stderr")?;
        // Lines are unique across both streams, so any repeat is a replay: the
        // stop-path catch-up is one recovery, confined to one boundary second.
        // `replay_boundary` checks the one-second confinement; with the
        // boundary taken from the repeats themselves, the helper below adds
        // only the two-copy cap.
        let stored = harness::stored_chunks_of(&sink, job, attempt, None).await;
        let boundary = replay_boundary(&stored)?;
        harness::assert_bounded_duplicates(&stored, boundary.as_slice(), 2)?;
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ---- 32. poll-mode disk_writable_bytes reaches stored metric samples (§8.1/§6.2) -

/// Under the poll disk strategy the enforcer's container-list sweep records
/// each container's writable-layer `SizeRw` into the shared `DiskReadings`, and
/// the metrics sampler reads that as `disk_writable_bytes`. This exercises the
/// whole chain end to end — poll sweep → DiskReadings → sampler → filesystem store.
/// A container writes ~2 MiB into its writable layer then idles; a stored metric
/// sample must eventually carry `disk_writable_bytes > 0`. `disk_image_bytes > 0`
/// rides along on the same sample (the constant per-attempt image size the
/// sampler stamps, §8.1). The disk request is a large 1 GiB — far above the
/// ~2 MiB written — so this never trips the poll disk kill; only the *reading*
/// path is under test.
#[tokio::test]
async fn poll_mode_disk_reading_reaches_metric_samples() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let config = ExecutorConfig {
        whole_core_affinity: false,
        disk_enforcement: DiskEnforcement::Poll,
        disk_poll_interval: StdDuration::from_secs(2),
        ..Default::default()
    };
    let (exec, _tx, _hub, sink) =
        harness::executor_with_telemetry_config(docker.clone(), root.path(), config).await;
    // 1 GiB disk request: the enforced writable budget (disk − image) is ~1 GiB,
    // so the ~2 MiB fill never trips the poll kill — only the reading path runs.
    let limits = Resources {
        cpu_millis: 0,
        memory: ByteSize::ZERO,
        disk: ByteSize::from_mib(1024),
    };
    let sp = harness::spec(
        harness::BUSYBOX,
        &[
            "sh",
            "-c",
            // /tmp is world-writable (1777) in busybox and, with no tmpfs mount in
            // our HostConfig, lands in the overlay writable layer SizeRw counts;
            // the container runs as a non-root uid and cannot write at `/`.
            "dd if=/dev/zero of=/tmp/fill bs=1024 count=2048 2>/dev/null; sleep 300",
        ],
        limits,
    );
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        // Poll until a stored sample shows a nonzero writable-layer reading. The
        // deadline is generous: recording SizeRw needs a poll sweep (2s floor)
        // AFTER the fill lands, then a sampler tick to store it, and Colima's
        // size accounting can lag. Do NOT weaken this to `>= 0` — a zero would mean the
        // sweep → DiskReadings → sampler wiring is broken (e.g. a wrong disk-mode
        // label), which is exactly what this test exists to catch.
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(60);
        let sample = loop {
            let samples = harness::all_metric_samples(&sink, job, attempt).await;
            if let Some(sample) = samples.iter().find(|s| s.disk_writable_bytes > 0) {
                break sample.clone();
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "no metric sample reported disk_writable_bytes > 0 within 60s \
                 (poll sweep → DiskReadings → sampler wiring); {} sample(s) seen so far",
                samples.len()
            );
            tokio::time::sleep(StdDuration::from_millis(500)).await;
        };
        ensure!(
            sample.disk_image_bytes > 0,
            "the same sample must carry the constant image size as disk_image_bytes, got {}",
            sample.disk_image_bytes
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

// ========================================================================
// S6 whole-loop: a real container's logs, collected into the store, served
// back over the agent-hosted NodeService (ADR 0034) via an id-pinned mTLS dial.
//
// This closes the loop the in-process `tests/node_service.rs` opens with a
// hand-seeded sink: here the sink is populated by real telemetry collection off
// a live container, and the same lines come back through `FetchLogs`.
// ========================================================================

/// A throwaway CA plus a NodeService server leaf (its dNSName SAN is the typed
/// node id, so an id-pinned dial validates) and a coordinator client leaf, both
/// dual-EKU — the same shape `pki::issue_agent` gives an enrolled node leaf,
/// and the same fixture `tests/node_service.rs` builds.
struct ServicePki {
    ca_pem: Vec<u8>,
    server_cert: Vec<u8>,
    server_key: Vec<u8>,
    client_cert: Vec<u8>,
    client_key: Vec<u8>,
}

fn mint_service_pki(node_id: NodeId) -> ServicePki {
    let ca_key = KeyPair::generate().expect("ca key");
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).expect("ca params");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "coppice-test-ca");
    ca_params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let ca_cert = ca_params.self_signed(&ca_key).expect("self-sign ca");

    let leaf = |cn: &str, sans: Vec<String>| -> (Vec<u8>, Vec<u8>) {
        let key = KeyPair::generate().expect("leaf key");
        let mut params = CertificateParams::new(sans).expect("leaf params");
        params.distinguished_name.push(DnType::CommonName, cn);
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyEncipherment,
        ];
        let cert = params
            .signed_by(&key, &rcgen::Issuer::from_params(&ca_params, &ca_key))
            .expect("sign leaf");
        (cert.pem().into_bytes(), key.serialize_pem().into_bytes())
    };

    let (server_cert, server_key) = leaf("node-service", vec![node_id.to_string()]);
    let (client_cert, client_key) = leaf("coordinator", vec!["coordinator".to_string()]);
    ServicePki {
        ca_pem: ca_cert.pem().into_bytes(),
        server_cert,
        server_key,
        client_cert,
        client_key,
    }
}

/// Dial `addr`'s NodeService with `pki`'s client identity, pinning the TLS
/// server-name to the typed node id (matching the server leaf's SAN, ADR 0034).
async fn dial_service(
    pki: &ServicePki,
    node_id: NodeId,
    addr: std::net::SocketAddr,
) -> anyhow::Result<Channel> {
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(&pki.ca_pem))
        .identity(Identity::from_pem(&pki.client_cert, &pki.client_key))
        .domain_name(node_id.to_string());
    // The socket is bound before `serve` starts accepting; retry the handshake.
    let mut last_err = None;
    for _ in 0..50 {
        match Channel::from_shared(format!("https://127.0.0.1:{}", addr.port()))
            .expect("uri")
            .tls_config(tls.clone())
            .expect("client tls")
            .connect()
            .await
        {
            Ok(channel) => return Ok(channel),
            Err(err) => {
                last_err = Some(err);
                tokio::time::sleep(StdDuration::from_millis(20)).await;
            }
        }
    }
    Err(anyhow!("mTLS dial never connected: {:?}", last_err))
}

/// A live container's stdout reaches the store and is then served back verbatim
/// over the NodeService: every daemon-returned line is retrievable through an
/// id-pinned mTLS `FetchLogs` (§8.2 + ADR 0034).
#[tokio::test]
async fn node_service_serves_live_container_logs_over_mtls() {
    let Some(docker) = harness::docker().await else {
        return;
    };
    let root = tempfile::TempDir::new().expect("telemetry tempdir");
    let (exec, _tx, _hub, sink) =
        harness::executor_with_telemetry(docker.clone(), root.path()).await;
    let sp = harness::spec(harness::BUSYBOX, PRINTER, Resources::ZERO);
    let alloc = sp.allocation;
    let job = sp.job;
    let attempt = sp.attempt;
    let name = format!("coppice-{alloc}");

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        // Let real telemetry collection populate the store off the live container.
        harness::wait_for_chunks(&sink, job, attempt, 5, 60).await?;
        // The daemon's retained lines — the oracle for what must come back —
        // captured before the stop that fences further output.
        let daemon = harness::daemon_log_lines(&docker, &name).await?;

        // Stop→reap runs the §8.2/§8.4 drain barrier, so the store holds every
        // daemon-returned line before we serve it (without this, collection lags
        // the still-running container and the oracle races ahead of the store).
        let outcome = exec.stop(alloc, CoreDuration::from_millis(1)).await?;
        ensure!(
            matches!(
                outcome,
                StopOutcome::Stopped(_) | StopOutcome::AlreadyExited(_)
            ),
            "unexpected stop outcome {outcome:?}"
        );
        exec.reap(alloc).await?;

        // Stand up the NodeService over mTLS and dial it id-pinned.
        let node_id = NodeId::new();
        let pki = mint_service_pki(node_id);
        let listener = NodeServiceListener::bind(
            "127.0.0.1:0".parse().expect("addr"),
            coppice_tls::TlsStore::from_pem(
                // `root` is this node's real data dir (the telemetry sink lives
                // under it too), so the store's paths are the fixed layout the
                // cluster would install into rather than placeholders (#127).
                coppice_tls::TlsPaths::cluster_managed(root.path()),
                pki.ca_pem.clone(),
                pki.server_cert.clone(),
                pki.server_key.clone(),
            )?,
        )?;
        let addr = listener.local_addr();
        let _server = serve_node_service(listener, Some(sink.clone()), Some(sink.clone()));

        let channel = dial_service(&pki, node_id, addr).await?;
        let mut client = NodeServiceClient::new(channel);
        let response = client
            .fetch_logs(node_pb::FetchLogsRequest {
                job: Some(job.into()),
                attempt: Some(attempt.into()),
                from_us: None,
                until_us: None,
                stream: node_pb::LogStream::Unspecified as i32,
                resume: None,
                ascending: true,
                max_chunks: 10_000,
                max_bytes: 1 << 20,
            })
            .await?
            .into_inner();

        let chunks = match response.outcome {
            Some(node_pb::fetch_logs_response::Outcome::Chunks(c)) => c.chunks,
            other => return Err(anyhow!("expected Chunks, got {other:?}")),
        };
        ensure!(!chunks.is_empty(), "NodeService returned no chunks");
        // Reassemble the served payloads into lines and confirm every daemon line
        // survives the collect→store→serve round-trip.
        let mut blob = Vec::new();
        for chunk in &chunks {
            blob.extend_from_slice(&chunk.payload);
        }
        let served: Vec<String> = String::from_utf8_lossy(&blob)
            .split('\n')
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect();
        ensure!(
            harness::is_subsequence(&daemon, &served),
            "a daemon-returned line is missing from the NodeService answer\n daemon={daemon:?}\n served={served:?}"
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

/// The per-stream ordering witness for the interleaved-streams test, under the
/// §8.2 at-least-once contract (issue #196). Every line is `prefix` + an integer.
/// The first occurrences of those integers must strictly ascend, so no line is
/// ever stored ahead of an earlier one.
///
/// A stop-path replay copies a line with its original's daemon timestamp, and
/// the store reads back in `at` order with ties in write order. Where that
/// copy lands depends on the daemon's timestamp precision:
/// - Docker stamps nanoseconds, so each copy sits right after its original
///   (`1, 1, 2, 2`). An immediate repeat is never a step back.
/// - Podman's compat API stamps whole seconds, so the boundary second's copies
///   follow all of its originals as a repeated tail (`1, 2, 1, 2`). That is one
///   step back to a lower value.
///
/// One catch-up therefore allows at most one strict step back. A step back to
/// an unseen value is a reorder, and the first-occurrence check catches it.
/// The copy count is checked separately, by `assert_bounded_duplicates`.
fn check_stream_order(lines: &[String], prefix: &str) -> anyhow::Result<()> {
    let mut seen = HashSet::new();
    let mut last_first: Option<u64> = None;
    let mut last: Option<u64> = None;
    let mut step_backs = 0usize;
    for line in lines {
        let n = line
            .strip_prefix(prefix)
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| anyhow!("line {line:?} is not {prefix}<N>: {lines:?}"))?;
        if last.is_some_and(|prev| n < prev) {
            step_backs += 1;
        }
        last = Some(n);
        if seen.insert(n) {
            ensure!(
                last_first.is_none_or(|prev| n > prev),
                "relative order not preserved: {line:?} first stored after a later line: {lines:?}"
            );
            last_first = Some(n);
        }
    }
    ensure!(
        step_backs <= 1,
        "{step_backs} replayed runs, above the one a stop-path catch-up permits (§8.2): {lines:?}"
    );
    Ok(())
}

/// The whole-second floor (µs) that every repeated line's occurrences fall in,
/// or `None` when no line repeats. Errors if the repeats span more than one
/// second: a single catch-up replays only its own boundary second (§8.2).
fn replay_boundary(chunks: &[StoredLogChunk]) -> anyhow::Result<Option<i64>> {
    let mut groups: HashMap<&[u8], Vec<i64>> = HashMap::new();
    for chunk in chunks {
        groups
            .entry(&chunk.bytes[..])
            .or_default()
            .push(chunk.at.as_micros());
    }
    let floors: BTreeSet<i64> = groups
        .values()
        .filter(|ats| ats.len() > 1)
        .flatten()
        .map(|at| at - at.rem_euclid(1_000_000))
        .collect();
    ensure!(
        floors.len() <= 1,
        "replayed lines span more than one boundary second (§8.2): {floors:?}"
    );
    Ok(floors.first().copied())
}

/// The reserved resumption-identity block (ADR 0044 §2) reaches PID 1.
///
/// Built by the session's own `resumption_env` from a `StartJob` — the exact
/// function the live start path calls before the `StartSpec` exists — and
/// laid over the job's env the same way. The container checks every value
/// itself, and that the previous pair is unset rather than empty for a first
/// attempt, so exit 0 is the whole assertion.
#[tokio::test]
async fn resumption_identity_reaches_the_container() {
    use coppice_proto::pb::agent::v1 as pbagent;
    use coppice_proto::pb::core::v1 as pbcore;

    let Some(docker) = harness::docker().await else {
        return;
    };
    let (exec, _tx) = harness::executor(docker).await;
    let mut sp = harness::spec(harness::BUSYBOX, &["true"], Resources::ZERO);
    let sj = pbagent::StartJob {
        job: Some(sp.job.into()),
        attempt: Some(sp.attempt.into()),
        attempt_index: 0,
        preemptible: true,
        notice_signal: pbcore::NoticeSignal::Sigusr2 as i32,
        notice_us: 90_000_000,
        ..Default::default()
    };
    let block = coppice_agent::session::resumption_env(&sj).expect("well-formed StartJob");
    sp.env = [("USER_VAR".to_string(), "kept".to_string())]
        .into_iter()
        .chain(block.into_iter().map(|(k, v)| (k.to_string(), v)))
        .collect();
    let script = format!(
        "test \"$COPPICE_JOB_ID\" = {job} && test \"$COPPICE_ATTEMPT_ID\" = {attempt} \
         && test \"$COPPICE_ATTEMPT_INDEX\" = 0 && test \"$COPPICE_PREEMPTIBLE\" = 1 \
         && test \"$COPPICE_NOTICE_SIGNAL\" = SIGUSR2 && test \"$COPPICE_NOTICE_S\" = 90 \
         && test -z \"${{COPPICE_PREVIOUS_ATTEMPT_ID+set}}\" \
         && test -z \"${{COPPICE_PREVIOUS_ATTEMPT_OUTCOME+set}}\" \
         && test \"$USER_VAR\" = kept",
        job = sp.job,
        attempt = sp.attempt,
    );
    sp.command = vec!["sh".into(), "-c".into(), script];
    let alloc = sp.allocation;

    let r: anyhow::Result<()> = async {
        exec.start(sp).await?;
        let info = harness::wait_exit(&exec, alloc, 30).await?;
        ensure!(
            info.code == 0,
            "the container did not see the resumption identity (exit {})",
            info.code
        );
        Ok(())
    }
    .await;

    harness::cleanup(&exec, &[alloc]).await;
    r.unwrap();
}

/// `check_stream_order` accepts the §8.2 boundary-second replay (issue #196's
/// exact Podman sequence) and still rejects a real reorder or a second replay.
/// Needs no daemon.
#[test]
fn stream_order_check_accepts_one_boundary_replay_only() {
    let lines = |ns: &[u64]| -> Vec<String> { ns.iter().map(|n| format!("out-{n}")).collect() };
    // Issue #196: a complete stream with `out-10..12` replayed once.
    let replayed = lines(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 10, 11, 12]);
    check_stream_order(&replayed, "out-").unwrap();
    // Two real Podman sequences captured with the grace forced to zero.
    check_stream_order(&lines(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 11]), "out-").unwrap();
    check_stream_order(
        &lines(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 11, 12]),
        "out-",
    )
    .unwrap();
    // Docker's nanosecond stamps put each copy right after its original.
    check_stream_order(&lines(&[0, 1, 1, 2, 2, 3]), "out-").unwrap();
    check_stream_order(&lines(&[0, 1, 2, 2, 3, 3, 4]), "out-").unwrap();
    // The replay can be followed by lines the catch-up had not yet forwarded.
    check_stream_order(&lines(&[0, 1, 2, 1, 2, 3, 4]), "out-").unwrap();
    check_stream_order(&lines(&[0, 1, 2, 3]), "out-").unwrap();
    // A line stored ahead of an earlier one is a reorder, not a replay.
    check_stream_order(&lines(&[0, 2, 1, 3]), "out-").unwrap_err();
    // Two replays need two recoveries; the stop path has only one.
    check_stream_order(&lines(&[0, 1, 0, 1, 0, 1]), "out-").unwrap_err();
    // A foreign line fails the parse.
    check_stream_order(&["out-0".to_string(), "err-1".to_string()], "out-").unwrap_err();
}

/// `replay_boundary` finds the one second a stop-path replay re-stores and
/// rejects repeats spread over two seconds; `assert_bounded_duplicates` then
/// rejects a third copy. The chunks are synthetic, in Podman's whole-second
/// shape (issue #196) and Docker's sub-second one. Needs no daemon.
#[test]
fn replay_boundary_confines_repeats_to_one_second() {
    let chunk = |secs: i64, line: &str| StoredLogChunk {
        id: String::new(),
        at: Timestamp::from_micros(secs * 1_000_000).expect("in range"),
        stream: LogStream::Stdout,
        bytes: bytes::Bytes::from(format!("{line}\n")),
        truncated: false,
    };
    let clean = [chunk(9, "out-0"), chunk(10, "out-1")];
    assert_eq!(replay_boundary(&clean).unwrap(), None);
    let replayed = [
        chunk(9, "out-0"),
        chunk(10, "out-1"),
        chunk(10, "out-2"),
        chunk(10, "out-1"),
        chunk(10, "out-2"),
    ];
    assert_eq!(replay_boundary(&replayed).unwrap(), Some(10_000_000));
    let two_seconds = [
        chunk(9, "out-0"),
        chunk(10, "out-1"),
        chunk(9, "out-0"),
        chunk(10, "out-1"),
    ];
    replay_boundary(&two_seconds).unwrap_err();

    // Docker: sub-second stamps, each copy keeps its original's `at`.
    let at = |micros: i64| Timestamp::from_micros(micros).expect("in range");
    let fine = |micros: i64, line: &str| StoredLogChunk {
        at: at(micros),
        ..chunk(0, line)
    };
    let docker = [
        fine(9_800_000, "out-0"),
        fine(10_200_000, "out-1"),
        fine(10_200_000, "out-1"),
        fine(10_400_000, "out-2"),
        fine(10_400_000, "out-2"),
    ];
    let boundary = replay_boundary(&docker).unwrap();
    assert_eq!(boundary, Some(10_000_000));
    harness::assert_bounded_duplicates(&docker, boundary.as_slice(), 2).unwrap();

    // A third copy needs a second recovery; the stop path has only one.
    let thrice = [chunk(10, "out-1"), chunk(10, "out-1"), chunk(10, "out-1")];
    let boundary = replay_boundary(&thrice).unwrap();
    harness::assert_bounded_duplicates(&thrice, boundary.as_slice(), 2).unwrap_err();
}

/// `docker-test-images.txt` is the one list `scripts/pull-test-images.sh` reads
/// to pre-pull the suite's images in CI; it must name exactly the images the
/// tests use, or CI would either miss a pull or fetch dead weight. Needs no
/// daemon.
#[test]
fn image_list_is_complete() {
    let mut listed: Vec<&str> = include_str!("docker-test-images.txt")
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect();
    let mut used: Vec<&str> = harness::ALL_IMAGES.to_vec();
    listed.sort_unstable();
    used.sort_unstable();
    assert_eq!(
        listed, used,
        "tests/docker-test-images.txt is out of step with harness::ALL_IMAGES"
    );
}
