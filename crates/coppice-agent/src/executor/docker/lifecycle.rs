//! The container lifecycle: the start phase machine, stop's daemon-arbitrated
//! race discrimination, observe's reconciliation snapshot, and reap
//! (docker-executor.md §3–§5). The pure decisions (adopt-on-conflict,
//! grace→seconds) are factored out and unit-tested; the I/O around them talks
//! to the daemon through bollard.
//!
//! Classification proper stays *above* the trait (ADR 0013): these functions
//! only produce evidence (`StopOutcome`, `ObservedContainer`) and start-error
//! shapes. They never touch the journal or session state.

use std::collections::{BTreeMap, HashMap};

use bollard::container::StopContainerResult;
use bollard::models::{ContainerCreateBody, ContainerStateStatusEnum, ContainerUpdateBody};
use bollard::query_parameters::{
    CreateContainerOptionsBuilder, KillContainerOptionsBuilder, ListContainersOptionsBuilder,
    RemoveContainerOptions, RemoveContainerOptionsBuilder, StopContainerOptionsBuilder,
};

use coppice_core::bytes::ByteSize;
use coppice_core::id::AllocationId;
use coppice_core::preemption::NoticeSignal;
use coppice_core::time::{Duration, Timestamp};

use super::state::Mapped;
use super::{
    api, cache, classify, container_name, cpuset, disk, limits, lock_state, logs, state,
    CollectorSlot, ContainerIds, Inner, TelemetryWiring, AGENT_LOG_DRAIN_FORCED_TOTAL,
    LABEL_ALLOCATION, LABEL_ATTEMPT, LABEL_CPU_EXCLUSIVE, LABEL_DISK_BUDGET, LABEL_DISK_MODE,
    LABEL_IMAGE_BYTES, LABEL_IMAGE_DIGEST, LABEL_JOB, LABEL_NODE,
};
use crate::executor::{
    ContainerState, ExecutorError, ExitInfo, ObservedContainer, SignalOutcome, StartError,
    StartSpec, StopOutcome,
};
use crate::pressure::DiskPressure;
use crate::telemetry::{AttemptOutcome, FilesystemSink};

// ---- start (docker-executor.md §3 phase machine, §4 error mapping) ------

/// Ensures the allocation leaves the `starting` set on *every* exit path from
/// [`start`] — success, error, or panic. `observe` treats a `created` container
/// whose allocation is in `starting` as our in-flight create and must not
/// remove it, so the membership has to be exact.
struct StartingGuard<'a> {
    inner: &'a Inner,
    allocation: AllocationId,
}

impl Drop for StartingGuard<'_> {
    fn drop(&mut self) {
        lock_state(&self.inner.state)
            .starting
            .remove(&self.allocation);
    }
}

/// Releases the image pin taken right after `fetch` on every failure path out of
/// [`start_inner`] (docker-executor.md §7). The pin must be established before
/// the container is created so an assigned-but-not-yet-running allocation still
/// pins its image (ADR 0010), but a create/adopt/start failure has no container
/// to re-pin from — so unless the start commits, the pin has to be handed back
/// here. On the success paths (`AlreadyStarted`, and a clean start) the running
/// container owns the pin until reap, so the guard is [`commit`](PinGuard::commit)ted
/// and does nothing on drop.
struct PinGuard<'a> {
    inner: &'a Inner,
    allocation: AllocationId,
    committed: bool,
}

impl PinGuard<'_> {
    /// Keep the pin: a container now owns it and `reap` will release it.
    fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for PinGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.inner.cache.release(self.allocation);
        }
    }
}

/// Start a container for `spec` (docker-executor.md §3: Resolving → Pulling →
/// Creating → Starting). A start is refused once past its launch bound (ADR
/// 0044 §5: a drain backfill's `latest_start`, or a drain plan's `T_stop`,
/// which may change mid-pull): the pull is abandoned at the bound, and the
/// bound is checked again just before Starting. Idempotent per allocation (§5): a
/// duplicate delivery racing an in-flight start returns `Ok(())`, and the
/// deterministic name plus adopt-on-conflict is the real backstop.
/// `max_runtime` is the session watchdog's concern and is ignored here.
pub(crate) async fn start(inner: &Inner, spec: StartSpec) -> Result<(), StartError> {
    // 1. Pressure gate (§9): refuse new starts under Critical host disk pressure
    //    rather than wedging the node.
    if *inner.pressure.borrow() == DiskPressure::Critical {
        return Err(StartError::Start {
            user_error: false,
            message: "host disk pressure critical; refusing new starts".to_string(),
        });
    }

    // 2. Idempotency short-circuit + in-flight registration. A duplicate racing
    //    the in-flight start returns Ok best-effort; the guard guarantees
    //    removal on every path below.
    {
        let mut st = lock_state(&inner.state);
        if st.starting.contains(&spec.allocation) {
            return Ok(());
        }
        st.starting.insert(spec.allocation);
    }
    let _guard = StartingGuard {
        inner,
        allocation: spec.allocation,
    };

    start_inner(inner, &spec).await
}

async fn start_inner(inner: &Inner, spec: &StartSpec) -> Result<(), StartError> {
    // 3. Resolve the image through the cache manager (§7): local wins, 404 →
    //    per-reference-singleflight pull under the global concurrency limit,
    //    then re-inspect. The digest fallback (repo-digest else id) lives in
    //    cache::digest_of, so label and cache key can never diverge. Passing
    //    the allocation makes `fetch` place the pin itself, under the digest's
    //    image lock — the only ordering that excludes a concurrent eviction
    //    (which cannot rely on a daemon 409: no container exists yet).
    //
    //    A drain backfill (ADR 0044 §5) waits on the fetch no later than its
    //    `latest_start`: past it the launch can only be refused, so a hung
    //    pull must not keep the attempt from requeueing. Dropping the fetch
    //    mid-way is cancel-safe: the pull's HTTP
    //    stream closes (dockerd abandons the pull and keeps or discards the
    //    layers it has — no image is tagged, and this cache records nothing
    //    for it), the pull permit and the singleflight slot are RAII-released
    //    (a follower, if any, finds no result and pulls itself), and the pin
    //    is placed with no await between it and `fetch`'s return, so a
    //    cancelled fetch has placed none. (Nothing is released here on
    //    purpose: a pin this allocation already holds — a survivor container
    //    re-pinned from its label — is not this call's to hand back.) No
    //    container or CPU grant exists yet.
    let fetch = inner.cache.fetch(&spec.image, Some(spec.allocation));
    //    The bound may change while the pull runs (a drain plan landing,
    //    replaced or withdrawn mid-pull); `LaunchBound::wait` re-reads it.
    let cache::FetchedImage {
        inspect, digest, ..
    } = match spec.launch_bound.wait(fetch, Timestamp::now).await {
        Ok(fetched) => fetched?,
        Err(latest_start) => return Err(StartError::LaunchBoundPassed { latest_start }),
    };
    // The pin is placed; every failure path below must release it (the guard's
    // Drop). A running/exited container re-pins itself from its label; a failed
    // start must not leak a pin that no container will ever release (§7).
    let _pin = PinGuard {
        inner,
        allocation: spec.allocation,
        committed: false,
    };
    // Pin the exact bytes we resolved: create with the image `id`, not the
    // movable tag (tag-drift re-resolution is future work, §7).
    let image_id = inspect.id.clone().unwrap_or_default();
    let image_digest = digest;

    // 4. User (§6): honor a non-root image `USER`, else the config default;
    //    reject UID 0 as a user error.
    let image_user = inspect.config.as_ref().and_then(|cfg| cfg.user.as_deref());
    let user = limits::resolve_user(image_user, inner.default_uid)?;

    // Disk plan (§6.2): decide the create-time storage-opt/labels behind the
    // DiskEnforcer seam, using the already-resolved image size. An image that
    // alone exceeds the job's disk request fails here as a user error, before
    // the container (or any CPU grant) is created.
    // Docker reports the image size as a signed integer; this is where it
    // becomes a typed size. A negative reading is nonsense rather than a real
    // image, so it clamps to zero and the plan treats it as "no image cost".
    let image_size = ByteSize::from_bytes(inspect.size.map(|size| size.max(0) as u64).unwrap_or(0));
    let disk_plan = inner.disk.plan(&spec.limits, image_size)?;

    // Serialize the affinity-plan/create boundary. Without this, a concurrent
    // exclusive grant could try to `docker update` a fractional allocation
    // after it entered the allocator but before its container existed.
    let _cpu_start = inner.cpu_start.lock().await;
    let cpu = prepare_cpu(inner, spec).await?;

    // 5. Create, with adopt-on-name-conflict (§5).
    let name = container_name(spec.allocation);
    let body = build_create_body(
        inner,
        spec,
        &image_id,
        &image_digest,
        image_size.as_u64(),
        &user,
        cpu.as_ref().map(|allocation| &allocation.affinity),
        &disk_plan,
    );
    match inner
        .docker
        .create_container(
            Some(CreateContainerOptionsBuilder::new().name(&name).build()),
            body,
        )
        .await
    {
        Ok(_) => {}
        Err(err) if api::is_name_conflict(&err) => {
            match adopt(inner, &name, spec).await {
                Ok(AdoptOutcome::StartExisting) => {
                    // The survivor was created by the previous agent process
                    // with that process's then-current cpuset. Refresh it to
                    // the newly allocated grant/shared pool before starting,
                    // otherwise the runtime and allocator can silently disagree.
                    if let Some(cpu) = cpu.as_ref() {
                        if let Err(err) = update_created_affinity(inner, &name, &cpu.affinity).await
                        {
                            rollback_cpu(inner, spec.allocation, Some(cpu)).await;
                            return Err(err);
                        }
                    }
                }
                Ok(AdoptOutcome::AlreadyStarted(inspect)) => {
                    // The container already started; its pin stands until reap.
                    _pin.commit();
                    // Release the plan/create serialization before the async
                    // boundary derivation (which reads the store).
                    drop(_cpu_start);
                    // Adoption: resume telemetry collection (§8.2) from the
                    // surviving container's labels and start time.
                    let ids = ContainerIds {
                        allocation: spec.allocation,
                        attempt: spec.attempt,
                        job: spec.job,
                    };
                    let labels = inspect.config.as_ref().and_then(|cfg| cfg.labels.as_ref());
                    let image_bytes = super::image_bytes_from_labels(labels);
                    let started_at = inspect
                        .state
                        .as_ref()
                        .and_then(|st| st.started_at.as_deref())
                        .and_then(classify::parse_docker_time);
                    super::spawn_collectors(inner, ids, &name, true, image_bytes, started_at).await;
                    return Ok(());
                }
                Err(err) => {
                    rollback_cpu(inner, spec.allocation, cpu.as_ref()).await;
                    return Err(err);
                }
            }
        }
        Err(err) => {
            rollback_cpu(inner, spec.allocation, cpu.as_ref()).await;
            return Err(classify::classify_start_error(&err));
        }
    }

    // 6. Launch bound (ADR 0044 §5): drain backfill may not start after its
    //    `latest_start`, nor anything after its drain plan's `T_stop` — the
    //    bound's current value, however it changed. Checked again here, after the pull and the create —
    //    the last point before the container actually starts — so a pull
    //    that finished just inside the bound, plus the create, cannot carry
    //    it past the draining node's horizon. Refused like a failed start:
    //    remove the created container and release the grant (the pin guard
    //    hands the image pin back).
    if let Some(latest_start) = spec.launch_bound.passed_at(Timestamp::now()) {
        remove_best_effort(inner, &name, false).await;
        rollback_cpu(inner, spec.allocation, cpu.as_ref()).await;
        return Err(StartError::LaunchBoundPassed { latest_start });
    }

    // 7. Start. 204 and 304 (already started) are both success: either way
    //    the container is running, which is all step 8 needs. On failure, best-effort remove the created container (observe
    //    would eventually clear it as debris anyway), then classify.
    if let Err(err) = inner.docker.start_container(&name, START_OPTS).await {
        remove_best_effort(inner, &name, false).await;
        rollback_cpu(inner, spec.allocation, cpu.as_ref()).await;
        return Err(classify::classify_start_error(&err));
    }

    // 8. Success: record running, push the gauge. The running container holds
    //    the image pin until reap, so commit the guard (do not release). The
    //    starting-guard clears `starting`.
    {
        let mut st = lock_state(&inner.state);
        st.running.insert(spec.allocation);
        st.push_running_gauge();
    }
    _pin.commit();
    // Fresh start: spawn the telemetry collectors (§8). A brand-new container has
    // no earlier logs, so this derives no boundary and does no store I/O — but the
    // call stays after the lock block regardless (the never-across-await rule).
    let ids = ContainerIds {
        allocation: spec.allocation,
        attempt: spec.attempt,
        job: spec.job,
    };
    super::spawn_collectors(inner, ids, &name, false, image_size.as_u64(), None).await;
    Ok(())
}

async fn update_created_affinity(
    inner: &Inner,
    name: &str,
    affinity: &cpuset::Affinity,
) -> Result<(), StartError> {
    inner
        .docker
        .update_container(
            name,
            ContainerUpdateBody {
                cpuset_cpus: Some(affinity.cpuset_cpus.clone()),
                nano_cpus: (affinity.nano_cpus > 0).then_some(affinity.nano_cpus),
                ..Default::default()
            },
        )
        .await
        .map_err(|err| StartError::Start {
            user_error: false,
            message: format!("updating adopted created container {name} CPU affinity: {err}"),
        })
}

/// `None` start options, spelled with the concrete type so the `Option<impl
/// Into<…>>` parameter can infer.
const START_OPTS: Option<bollard::query_parameters::StartContainerOptions> = None;
/// `None` inspect options.
const INSPECT_OPTS: Option<bollard::query_parameters::InspectContainerOptions> = None;

/// Assemble the create body: the resolved image bytes, the job's command and
/// (optional) entrypoint, the resolved user, the full label set (§5), and the
/// always-on [`limits::host_config`] posture (§6).
#[allow(clippy::too_many_arguments)]
fn build_create_body(
    inner: &Inner,
    spec: &StartSpec,
    image_id: &str,
    image_digest: &str,
    image_bytes: u64,
    user: &str,
    affinity: Option<&cpuset::Affinity>,
    disk_plan: &disk::DiskPlan,
) -> ContainerCreateBody {
    let mut labels = HashMap::new();
    labels.insert(LABEL_ALLOCATION.to_string(), spec.allocation.to_string());
    labels.insert(LABEL_ATTEMPT.to_string(), spec.attempt.to_string());
    labels.insert(LABEL_JOB.to_string(), spec.job.to_string());
    labels.insert(LABEL_NODE.to_string(), inner.node.to_string());
    labels.insert(LABEL_IMAGE_DIGEST.to_string(), image_digest.to_string());
    // The image's on-disk size, so the metrics sampler can report it as the
    // constant per-attempt `disk_image_bytes` and adoption/observe can recover it
    // without re-inspecting the image (§8.1).
    labels.insert(LABEL_IMAGE_BYTES.to_string(), image_bytes.to_string());
    if affinity.is_some_and(|affinity| affinity.exclusive) {
        labels.insert(LABEL_CPU_EXCLUSIVE.to_string(), "true".to_string());
    }
    // Disk-enforcement facts, so the poll enforcer can resume after a restart
    // (§5, §6.2): the strategy always, the enforced budget when there is one.
    labels.insert(
        LABEL_DISK_MODE.to_string(),
        disk_plan.mode_label.to_string(),
    );
    if let Some(budget) = &disk_plan.budget_label {
        labels.insert(LABEL_DISK_BUDGET.to_string(), budget.clone());
    }

    let mut host_config = limits::host_config(&spec.limits, inner.pids_limit);
    if let Some(affinity) = affinity {
        host_config.cpuset_cpus = Some(affinity.cpuset_cpus.clone());
        host_config.nano_cpus = (affinity.nano_cpus > 0).then_some(affinity.nano_cpus);
    }
    // Native quotas: cap the writable layer at create time (§6.2).
    host_config.storage_opt = disk_plan.storage_opt.clone();

    ContainerCreateBody {
        // Pin the resolved bytes, not the tag (§7).
        image: Some(image_id.to_string()),
        cmd: Some(spec.command.clone()),
        // `None` runs the image's own entrypoint (StartSpec contract).
        entrypoint: spec.entrypoint.clone(),
        env: env_list(&spec.env),
        user: Some(user.to_string()),
        labels: Some(labels),
        host_config: Some(host_config),
        ..Default::default()
    }
}

/// The create body's `Env`, encoded from the job's overlay (§10).
///
/// Ascending name order comes free from the `BTreeMap`, so two agents
/// building the same spec send byte-identical bodies. `None` for an empty
/// overlay rather than an empty list: there is nothing to layer, and the
/// image's own `ENV` is what the container should run with. Docker merges
/// this list over the image's `ENV` either way, so a name the job sets wins
/// and a name it omits keeps the image's value — which is exactly the
/// overlay contract `StartSpec::env` promises. The name charset
/// (`coppice_core::env`) admits neither `=` nor NUL, so the first `=` here
/// is always the separator.
fn env_list(env: &BTreeMap<String, String>) -> Option<Vec<String>> {
    if env.is_empty() {
        return None;
    }
    Some(
        env.iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect(),
    )
}

async fn prepare_cpu(
    inner: &Inner,
    spec: &StartSpec,
) -> Result<Option<cpuset::Allocation>, StartError> {
    let Some(cpuset) = &inner.cpuset else {
        return Ok(None);
    };
    let mut allocator = cpuset.lock().await;
    let allocation = allocator
        .allocate(spec.allocation, spec.limits.cpu_millis)
        .map_err(|message| StartError::Start {
            user_error: false,
            message,
        })?;
    if allocation.newly_assigned && allocation.affinity.exclusive {
        if let Err(message) =
            super::update_fractional_containers(&inner.docker, &mut allocator).await
        {
            allocator.release(spec.allocation);
            let _ = super::update_fractional_containers(&inner.docker, &mut allocator).await;
            return Err(StartError::Start {
                user_error: false,
                message,
            });
        }
    }
    Ok(Some(allocation))
}

async fn rollback_cpu(inner: &Inner, allocation: AllocationId, cpu: Option<&cpuset::Allocation>) {
    if !cpu.is_some_and(|cpu| cpu.newly_assigned) {
        return;
    }
    if let Err(err) = super::release_cpu(&inner.docker, &inner.cpuset, allocation).await {
        tracing::warn!(%allocation, error = %err, "failed to roll back CPU allocation after start failure");
    }
}

/// The disposition of a create-time name conflict (docker-executor.md §5),
/// decided purely from the survivor's inspect so it can be unit-tested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdoptDecision {
    /// Same allocation, still `created`: a prior process crashed between create
    /// and start. Config is deterministic, so start *this* container.
    StartExisting,
    /// Same allocation, already past `created` (running/exited/…): the start
    /// already happened — adopt and report success.
    AlreadyStarted,
    /// A different or missing allocation label: a conflict we can't resolve →
    /// platform `StartError` (§4).
    Unresolvable,
}

/// Decide a name conflict from the survivor's `coppice.allocation` label and
/// state, against the allocation we are starting.
pub(crate) fn adopt_decision(
    survivor_allocation: Option<&str>,
    survivor_status: Option<ContainerStateStatusEnum>,
    ours: AllocationId,
) -> AdoptDecision {
    match survivor_allocation {
        Some(label) if label == ours.to_string() => match survivor_status {
            Some(ContainerStateStatusEnum::CREATED) => AdoptDecision::StartExisting,
            _ => AdoptDecision::AlreadyStarted,
        },
        _ => AdoptDecision::Unresolvable,
    }
}

enum AdoptOutcome {
    StartExisting,
    /// The survivor already started; carries its inspect so the adopter can
    /// resume telemetry collection (§8.2) from its labels/started_at without a
    /// second round-trip. Boxed to keep the enum small.
    AlreadyStarted(Box<bollard::models::ContainerInspectResponse>),
}

/// Inspect the name-conflict survivor and apply [`adopt_decision`].
async fn adopt(inner: &Inner, name: &str, spec: &StartSpec) -> Result<AdoptOutcome, StartError> {
    let inspect = inner
        .docker
        .inspect_container(name, INSPECT_OPTS)
        .await
        .map_err(|err| StartError::Start {
            user_error: false,
            message: format!("inspecting name-conflict survivor {name}: {err}"),
        })?;
    let survivor_allocation = inspect
        .config
        .as_ref()
        .and_then(|cfg| cfg.labels.as_ref())
        .and_then(|labels| labels.get(LABEL_ALLOCATION))
        .map(String::as_str);
    let survivor_status = inspect.state.as_ref().and_then(|st| st.status);
    match adopt_decision(survivor_allocation, survivor_status, spec.allocation) {
        AdoptDecision::StartExisting => Ok(AdoptOutcome::StartExisting),
        AdoptDecision::AlreadyStarted => Ok(AdoptOutcome::AlreadyStarted(Box::new(inspect))),
        AdoptDecision::Unresolvable => Err(StartError::Start {
            user_error: false,
            message: format!(
                "container name {name} conflicts with a foreign or unlabeled container \
                 (docker-executor.md §5)"
            ),
        }),
    }
}

// ---- stop (docker-executor.md §4: daemon-arbitrated race) ---------------

/// Stop the container for `allocation`. The daemon's answer is the sole source
/// of truth for the stop-vs-natural-exit race — never inferred from timestamps
/// or ordering (docker-executor.md §4).
///
/// The daemon answers the race in `POST /containers/{id}/stop`'s status:
/// 304 Not Modified iff the container had already exited when the stop took
/// effect (`AlreadyExited`), 204 iff our stop terminated it (`Stopped`).
/// bollard surfaces that as [`StopContainerResult`]. The pre-inspect (step 1)
/// short-circuits a container that had exited before we act; the 304 arm
/// covers a natural exit landing between that inspect and the stop.
pub(crate) async fn stop(
    inner: &Inner,
    allocation: AllocationId,
    grace: Duration,
) -> Result<StopOutcome, ExecutorError> {
    let name = container_name(allocation);

    // 1. Pre-inspect: already exited with usable evidence → the natural
    //    outcome wins.
    match inspect_container(inner, &name).await? {
        None => return Ok(StopOutcome::Unknown),
        Some(inspect) => {
            if let Some(info) = natural_exit_info(inner, allocation, &name, inspect).await {
                claim_exit(inner, allocation).await;
                return Ok(StopOutcome::AlreadyExited(info));
            }
            // Running (or exited-without-evidence): proceed to the stop.
        }
    }

    // 2. Issue the stop with grace ceiled to whole seconds. Mark the kill in
    //    flight first so a die event that beats our own claim knows the 137 it
    //    is about to see is ours, and skips the OOM settle (§4).
    //
    //    The marker clears itself unless the stop actually took effect. A stop
    //    that failed killed nothing, so leaving it set would make some later,
    //    unrelated exit for this allocation skip its OOM settle — reinstating
    //    the very Natural(137) misclassification this path exists to prevent.
    //    Only a stop that took effect (204) keeps it, deliberately: its own die
    //    event may still be in flight, and `reap` clears it (§5). A 304 killed
    //    nothing either, so it clears too.
    let mut kill_marker = KillMarker::arm(inner, allocation);
    let options = StopContainerOptionsBuilder::new()
        .t(grace_to_secs_ceil(grace))
        .build();
    let stopped = inner.docker.stop_container(&name, Some(options)).await;
    match stopped {
        Ok(StopContainerResult::Stopped) => {
            kill_marker.keep();
            // Post-inspect for the terminal evidence. Deliberately *not*
            // settled via settle_oom_flag: a 137 here is expected from our own
            // grace-expiry SIGKILL, so the settle would burn its full budget on
            // every hard stop of a memory-limited container. The §4 OOM
            // carve-out stays best-effort single-inspect (a kill this close to
            // our own stop is attributed to the stop per ADR 0013 anyway).
            let inspect = match inspect_container(inner, &name).await? {
                Some(inspect) => inspect,
                None => return Ok(StopOutcome::Unknown),
            };
            match inspect.state.as_ref().and_then(classify::exit_info) {
                Some(info) => {
                    // `info.cause` already carries the §4 OOM carve-out: a kernel
                    // OOM kill lands as `ExitCause::OomKilled` (classify::exit_info),
                    // and the session's Stopped-with-limit-cause arm handles it.
                    // A plain stop is `ExitCause::Natural`; the caller assigns
                    // abort vs max-runtime attribution.
                    claim_exit(inner, allocation).await;
                    Ok(StopOutcome::Stopped(info))
                }
                // A stop that left no usable evidence is rare (a torn inspect);
                // surface it so the session can retry rather than fabricate.
                None => Err(ExecutorError::Other(format!(
                    "stop of {name} left no usable exit evidence"
                ))),
            }
        }
        Ok(StopContainerResult::AlreadyStopped) => {
            // 304: the daemon says the container had already exited when our
            // stop took effect — the natural outcome wins (§4 step 2). This is
            // a natural-exit verdict, so it gets the full OOM settle.
            drop(kill_marker);
            let inspect = match inspect_container(inner, &name).await? {
                Some(inspect) => inspect,
                None => return Ok(StopOutcome::Unknown),
            };
            match natural_exit_info(inner, allocation, &name, inspect).await {
                Some(info) => {
                    claim_exit(inner, allocation).await;
                    Ok(StopOutcome::AlreadyExited(info))
                }
                None => Err(ExecutorError::Other(format!(
                    "{name} had already stopped but left no usable exit evidence"
                ))),
            }
        }
        Err(err) if api::is_no_such_container(&err) => Ok(StopOutcome::Unknown),
        Err(err) => Err(ExecutorError::Other(format!(
            "stopping container {name}: {err}"
        ))),
    }
    // Never remove here: an exited container is evidence until the session
    // journals its exit and calls reap (§5).
}

/// The exit evidence in `inspect`, settled for a natural-exit verdict: a
/// lagging `OOMKilled` commit is waited out first (issue #34). `None` for a
/// container still running, or exited without usable evidence.
async fn natural_exit_info(
    inner: &Inner,
    allocation: AllocationId,
    name: &str,
    inspect: bollard::models::ContainerInspectResponse,
) -> Option<ExitInfo> {
    let (inspect, verdict) =
        super::settle_oom_flag(&inner.docker, &inner.oom_witness, allocation, name, inspect).await;
    inspect
        .state
        .as_ref()
        .and_then(classify::exit_info)
        .map(|info| classify::apply_oom_verdict(info, verdict))
}

// ---- signal (ADR 0044 §3: the notice signal) ----------------------------

/// Deliver `signal` to the container's PID 1 (`POST /containers/{id}/kill
/// ?signal=…`). Docker signals PID 1 only, so the shell-wrapper caveat of
/// `SIGTERM` applies to every notice signal too.
///
/// A container that is gone or not running (409) is
/// [`SignalOutcome::NotRunning`], not an error. The signal is not a kill, so
/// no kill-in-flight marker is armed: an exit the workload chooses in response
/// is its own and keeps the ordinary OOM settle.
pub(crate) async fn signal(
    inner: &Inner,
    allocation: AllocationId,
    signal: NoticeSignal,
) -> Result<SignalOutcome, ExecutorError> {
    let name = container_name(allocation);
    let options = KillContainerOptionsBuilder::new()
        .signal(signal.name())
        .build();
    match inner.docker.kill_container(&name, Some(options)).await {
        Ok(()) => Ok(SignalOutcome::Delivered),
        Err(err) if api::is_no_such_container(&err) || api::is_state_conflict(&err) => {
            Ok(SignalOutcome::NotRunning)
        }
        Err(err) => Err(ExecutorError::Other(format!(
            "signalling container {name} with {}: {err}",
            signal.name()
        ))),
    }
}

/// The kill-in-flight marker (§4), cleared on drop unless [`keep`](Self::keep)
/// is called.
///
/// Default-clear is the safe polarity: a marker wrongly cleared costs one
/// unnecessary settle, while a marker wrongly *kept* silences the settle for a
/// later exit and can misreport a real OOM as a plain exit.
struct KillMarker<'a> {
    inner: &'a Inner,
    allocation: AllocationId,
    keep: bool,
}

impl<'a> KillMarker<'a> {
    fn arm(inner: &'a Inner, allocation: AllocationId) -> Self {
        lock_state(&inner.state).killing.insert(allocation);
        Self {
            inner,
            allocation,
            keep: false,
        }
    }

    /// Leave the marker set past this scope — the stop took effect, so its die
    /// event is ours whenever it lands. `reap` is what finally clears it.
    fn keep(&mut self) {
        self.keep = true;
    }
}

impl Drop for KillMarker<'_> {
    fn drop(&mut self) {
        if !self.keep {
            lock_state(&self.inner.state)
                .killing
                .remove(&self.allocation);
        }
    }
}

/// Whole seconds to wait before SIGKILL, rounding a sub-second grace *up* so a
/// e.g. 500 ms grace is not collapsed to an instant SIGKILL (docker-executor.md
/// §4). Clamped into `i32` for the query param; a zero/negative grace is 0.
fn grace_to_secs_ceil(grace: Duration) -> i32 {
    let micros = grace.as_micros();
    if micros <= 0 {
        return 0;
    }
    let secs = micros.saturating_add(999_999) / 1_000_000;
    secs.clamp(0, i32::MAX as i64) as i32
}

// ---- observe (docker-executor.md §5) ------------------------------------

/// The full set of *this node's* labeled containers, mapped by the §3 table into
/// the runtime half of restart reconciliation. Debris is removed (best-effort)
/// and not reported; the running snapshot is replaced wholesale and the gauge
/// pushed.
///
/// Only a failed *list* fails the call. A container whose inspect fails for any
/// reason but "no such container" is reported [`ContainerState::Unresolved`]
/// (§5), never allowed to fail the whole observation.
///
/// The `coppice.node` scope is load-bearing, not hygiene: a daemon can be shared
/// with other agents (and, in the integration suite, other executors), and their
/// containers are not ours to reconcile — least of all to remove as debris. One
/// briefly sitting in `created`, between its owner's create and start, looks
/// exactly like our own crash debris.
pub(crate) async fn observe(inner: &Inner) -> Result<Vec<ObservedContainer>, ExecutorError> {
    let mut filters = HashMap::new();
    filters.insert(
        "label".to_string(),
        vec![
            LABEL_ALLOCATION.to_string(),
            format!("{LABEL_NODE}={}", inner.node),
        ],
    );
    let options = ListContainersOptionsBuilder::new()
        .all(true)
        .filters(&filters)
        .build();
    let summaries = inner
        .docker
        .list_containers(Some(options))
        .await
        .map_err(|err| ExecutorError::Other(format!("listing containers: {err}")))?;

    let now = Timestamp::now();
    let mut observed = Vec::new();
    let mut running = std::collections::HashSet::new();
    // Running containers not yet tracked by a collector — resumed as adoptions
    // (§8.2) after the state lock is released (the boundary derivation is async).
    let mut to_spawn: Vec<(ContainerIds, String, u64, Option<Timestamp>)> = Vec::new();

    for summary in summaries {
        let Some(ids) = super::parse_container_ids(summary.labels.as_ref()) else {
            tracing::warn!(
                container = summary.id.as_deref().unwrap_or("<unknown>"),
                "skipping container with missing or foreign coppice labels"
            );
            continue;
        };
        // Inspect by id where available (the name is a fallback).
        let cname = container_name(ids.allocation);
        let target = summary.id.as_deref().unwrap_or(&cname);
        let inspect = match inspect_container(inner, target).await {
            Ok(Some(inspect)) => inspect,
            // Vanished between list and inspect — nothing to report.
            Ok(None) => continue,
            // Listed, so it exists, but its state is unreadable this time.
            // Report exactly that for this one container and carry on: one
            // bad inspect must not blind the agent to every other container
            // (issue #195). It keeps whatever running-set membership it had,
            // so the gauge does not flap either.
            Err(err) => {
                tracing::warn!(
                    allocation = %ids.allocation,
                    error = %err,
                    "observe could not read one container's state; reporting it unresolved"
                );
                if lock_state(&inner.state).running.contains(&ids.allocation) {
                    running.insert(ids.allocation);
                }
                observed.push(report(ids, ContainerState::Unresolved));
                continue;
            }
        };
        // Recovery evidence feeds journaling like any natural exit, so give a
        // lagging OOMKilled commit its bounded window too (issue #34); almost
        // always a no-op this long after the exit.
        let (inspect, verdict) = super::settle_oom_flag(
            &inner.docker,
            &inner.oom_witness,
            ids.allocation,
            target,
            inspect,
        )
        .await;
        let Some(cstate) = inspect.state.as_ref() else {
            continue;
        };

        match state::map_container(cstate, now) {
            Mapped::Report(runtime_state) => {
                // The §3 table reads the `OOMKilled` flag alone; re-stamp an
                // exit with what the settle actually concluded (§4).
                let runtime_state = match runtime_state {
                    ContainerState::Exited(info) => {
                        ContainerState::Exited(classify::apply_oom_verdict(info, verdict))
                    }
                    running => running,
                };
                if matches!(runtime_state, ContainerState::Running { .. }) {
                    running.insert(ids.allocation);
                    // Queue a collector resume for a running container we are not
                    // yet tracking (§8.2). The brief lock is released at once.
                    if inner.telemetry.is_some()
                        && !lock_state(&inner.state)
                            .collectors
                            .contains_key(&ids.allocation)
                    {
                        let image_bytes = super::image_bytes_from_labels(
                            inspect.config.as_ref().and_then(|cfg| cfg.labels.as_ref()),
                        );
                        let started_at = cstate
                            .started_at
                            .as_deref()
                            .and_then(classify::parse_docker_time);
                        to_spawn.push((ids, cname.clone(), image_bytes, started_at));
                    }
                }
                observed.push(report(ids, runtime_state));
            }
            Mapped::StartDebris => {
                // A `created` container: OUR in-flight create (skip silently) or
                // crash debris (remove; the journaled intent with no evidence
                // reports AgentError via observed.rs rule 3).
                let ours = lock_state(&inner.state).starting.contains(&ids.allocation);
                if !ours {
                    remove_best_effort(inner, target, false).await;
                    // Removing debris ends this allocation's life here, so drop
                    // its image pin too — a pin cannot leak past the reconciler
                    // (§7).
                    inner.cache.release(ids.allocation);
                }
            }
            Mapped::ReapInFlight => {
                // A reap already in flight; terminal evidence was captured.
            }
            Mapped::DeadUnusable => {
                // Force-remove; report nothing (same AgentError channel, §3).
                remove_best_effort(inner, target, true).await;
                // Same as the debris arm: the allocation is gone, so release its
                // image pin so the reconciler cannot leak one (§7).
                inner.cache.release(ids.allocation);
            }
        }
    }

    // Replace the running snapshot wholesale and push the gauge. Reported
    // containers are NOT filtered by `claimed`: observe is the full-state
    // reconciliation snapshot, and the session's idempotent exit handling is
    // the §4 backstop.
    {
        let mut st = lock_state(&inner.state);
        st.running = running;
        st.push_running_gauge();
    }
    // Resume the collectors for surviving running containers (§8.2), now that the
    // state lock is released — `spawn_collectors` re-checks the map itself.
    for (ids, cname, image_bytes, started_at) in to_spawn {
        super::spawn_collectors(inner, ids, &cname, true, image_bytes, started_at).await;
    }
    Ok(observed)
}

fn report(ids: ContainerIds, state: ContainerState) -> ObservedContainer {
    ObservedContainer {
        allocation: ids.allocation,
        attempt: ids.attempt,
        job: ids.job,
        state,
    }
}

// ---- reap (docker-executor.md §5, §8.2/§8.4) ----------------------------

/// Reap's allowance, on top of the follower's exit grace, for the catch-up
/// fetch and final flush (docker-executor.md §8.2). See [`reap_drain_wait`].
const REAP_DRAIN_MARGIN: std::time::Duration = std::time::Duration::from_secs(2);

/// How long reap awaits a live follower's drain before failing retryably
/// (docker-executor.md §8.2): the longest exit grace the follower can be in
/// (`log_eof_grace`, the `Ok`-pressure value) plus [`REAP_DRAIN_MARGIN`]. A
/// shorter wait would fail every slow-closing drain's reap and leave the
/// container for the janitor's much later sweep. Most drains end in
/// milliseconds, so the bound is rarely reached; a genuinely wedged follower
/// is caught by `drain_force_after`.
fn reap_drain_wait(log_eof_grace: std::time::Duration) -> std::time::Duration {
    log_eof_grace.saturating_add(REAP_DRAIN_MARGIN)
}

/// How long reap awaits the hub flush before failing retryably (docker-executor.md
/// §8.4): "hub drained" must be ordered before the attempt-ended marker, but a
/// wedged sink must not block reap forever.
const REAP_FLUSH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// How old a [`CollectorSlot::Reserved`] may grow before reap treats it as
/// abandoned. Activation normally follows its reservation within milliseconds
/// (one store query), so a reservation this old means the initializing caller
/// was cancelled mid-await and will never activate — without this bound its
/// reap would return "still initializing" forever and the container would never
/// be removed. Generous by three orders of magnitude over the normal case.
pub(crate) const RESERVATION_STALE_AFTER: std::time::Duration = std::time::Duration::from_secs(60);

/// Remove an exited container's runtime record. The contract is no-op-safe:
/// "no such container" (already gone) and 409 (removal already in progress) are
/// `Ok`. Other errors surface so the session's janitor retries. Anonymous volumes go with
/// the evidence (`v: true`); never force (`force: false`) — an exited container
/// is the terminal evidence, never a live one to kill.
///
/// When telemetry is configured, reap first runs the §8.2/§8.4 **drain barrier**
/// ([`drain_telemetry`]): it waits (bounded) for the follower to reach
/// end-of-stream, flushes the hub, and persists the attempt-ended marker — all
/// *before* the container is removed. Any of those failing (or timing out)
/// returns an `Err` that leaves the container intact, so the session's periodic
/// sweep retries and a slow drain never costs tail logs (the existing retryable
/// contract). The backstop for a wedged follower is forced past
/// `drain_force_after`, metered — never silent.
pub(crate) async fn reap(inner: &Inner, allocation: AllocationId) -> Result<(), ExecutorError> {
    let name = container_name(allocation);

    // Telemetry drain barrier (§8.2/§8.4), before the container is removed. A
    // retryable error here leaves the container intact for the janitor's retry.
    if let Some(telemetry) = inner.telemetry.as_ref() {
        drain_telemetry(inner, telemetry, allocation, &name).await?;
    }

    let options = RemoveContainerOptionsBuilder::new()
        .v(true)
        .force(false)
        .build();
    match inner.docker.remove_container(&name, Some(options)).await {
        Ok(()) => {}
        // Already gone — the contract says no-op.
        Err(err) if api::is_no_such_container(&err) => {}
        Err(err) if api::is_state_conflict(&err) => {
            tracing::debug!(container = %name, "reap: removal already in progress");
        }
        Err(err) => {
            return Err(ExecutorError::Other(format!("reaping {name}: {err}")));
        }
    }
    // Clear all tracking for the allocation and push the gauge. The collector
    // entry is removed here and its tasks aborted defensively (the follower has
    // usually ended at EOF already, and the sampler at exit claim).
    {
        let mut st = lock_state(&inner.state);
        if let Some(CollectorSlot::Active(collectors)) = st.collectors.remove(&allocation) {
            if let Some(sampler) = collectors.sampler {
                sampler.abort();
            }
            if let Some(follower) = collectors.follower {
                follower.abort();
            }
        }
        st.claimed.remove(&allocation);
        st.running.remove(&allocation);
        st.starting.remove(&allocation);
        // Usually already gone (the exit claim drops it with the sampler); this
        // is the backstop for a container reaped without one.
        st.live_usage.remove(&allocation);
        // The kill marker is deliberately not cleared when `stop` returns: the
        // die event it exists for can land after that, and the entry is
        // meaningless once the container is gone anyway.
        st.killing.remove(&allocation);
        st.push_running_gauge();
    }
    // Reap is the terminal cleanup: drop the image pin here (evidence retention
    // kept it through the container's exited life, §7). This stamps
    // `last_used_at` on the image when its last pin drains, starting the TTL
    // clock from the end of the last attempt that used it.
    inner.cache.release(allocation);
    // Reap is also the last moment any evidence path can ask about this
    // allocation's OOM witness (§4), so drop it here rather than leaving it to
    // the registry's TTL.
    inner.oom_witness.forget(allocation);
    Ok(())
}

/// How reap resolves a live follower's drain state (docker-executor.md §8.2), the
/// pure decision behind [`drain_telemetry`]'s step 2 so its matrix is unit-tested
/// without a daemon. An integration test cannot exercise the [`DrainVerdict::Force`]
/// arm through the public trait surface — it would need a follower wedged mid-drain,
/// and a real follower reaches EOF in milliseconds (far too fast to race a
/// `drain_force_after` clock reliably), so the wedged-drain case is deliberately
/// unit-level here while the healthy drain-before-reap ordering is proven in the
/// gated suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainVerdict {
    /// The follower already signalled EOF: nothing to wait on, remove the
    /// container.
    Proceed,
    /// The follower is not drained and its exit was claimed at least
    /// `force_after` ago: abort it and proceed, metering the tail loss.
    Force,
    /// The follower is not drained and the force clock has not elapsed (or no
    /// exit was ever claimed, so there is no force clock): wait, bounded by
    /// [`reap_drain_wait`], and fail retryably on timeout.
    Wait,
}

/// Decide reap's drain disposition from the follower's drained flag and the exit
/// claim clock (docker-executor.md §8.2). Drained always wins, regardless of the
/// clock. An *unclaimed* exit has no force clock — it can only [`Wait`], never
/// [`Force`] — because `drain_force_after` is measured from the exit claim.
///
/// [`Wait`]: DrainVerdict::Wait
/// [`Force`]: DrainVerdict::Force
fn drain_verdict(
    drained: bool,
    exit_claimed_at: Option<Timestamp>,
    now: Timestamp,
    force_after: Duration,
) -> DrainVerdict {
    if drained {
        return DrainVerdict::Proceed;
    }
    match exit_claimed_at {
        Some(claimed) if (now - claimed) >= force_after => DrainVerdict::Force,
        _ => DrainVerdict::Wait,
    }
}

/// The §8.2/§8.4 telemetry drain barrier reap runs before removing a container.
///
/// Steps, in order: (1) snapshot the collector entry; (2) await the live
/// follower's drain, bounded by [`reap_drain_wait`], forcing past
/// `drain_force_after` per [`drain_verdict`]; (3) with no entry, catch-up drain a
/// still-dead container; (4) flush the hub, bounded by [`REAP_FLUSH_TIMEOUT`]; (5)
/// persist the attempt-ended marker on every store. Steps 2 and 4 return retryable
/// `Err`s that leave the container intact; step 5's first failure does too
/// (`attempt_ended` is idempotent, so retrying is safe).
async fn drain_telemetry(
    inner: &Inner,
    telemetry: &TelemetryWiring,
    allocation: AllocationId,
    name: &str,
) -> Result<(), ExecutorError> {
    // 1. Snapshot the collector slot under the lock (never held across await).
    // Three shapes: Active (drive the drain), Reserved (collectors still
    // initializing — retry), absent (catch-up drain a dead container). A
    // reservation older than [`RESERVATION_STALE_AFTER`] was abandoned by a
    // cancelled initializer and will never activate: it is removed here and
    // treated as absent, so the catch-up path finalises the container instead of
    // reap retrying "still initializing" forever. A late activation then finds
    // its reservation gone and aborts its fresh tasks.
    enum Snapshot {
        Active(
            ContainerIds,
            tokio::sync::watch::Receiver<bool>,
            Option<Timestamp>,
        ),
        Initializing,
        Absent,
    }
    let snapshot = {
        let mut st = lock_state(&inner.state);
        match st.collectors.get(&allocation) {
            Some(CollectorSlot::Active(collectors)) => Snapshot::Active(
                collectors.ids,
                collectors.drained.clone(),
                collectors.exit_claimed_at,
            ),
            Some(CollectorSlot::Reserved { reserved_at, .. }) => {
                let stale =
                    (Timestamp::now() - *reserved_at) >= Duration::from(RESERVATION_STALE_AFTER);
                if stale {
                    tracing::warn!(
                        %allocation,
                        "collector reservation abandoned (initializer cancelled?); \
                         removing it and falling back to the catch-up drain (§8.2)"
                    );
                    st.collectors.remove(&allocation);
                    Snapshot::Absent
                } else {
                    Snapshot::Initializing
                }
            }
            None => Snapshot::Absent,
        }
    };

    let ids = match snapshot {
        // Activation is imminent — the boundary query is fast — so fail retryably
        // and let the janitor's periodic sweep pick the container up once the slot
        // is Active. Removing it now would orphan the initializing tasks.
        Snapshot::Initializing => {
            return Err(ExecutorError::Other(format!(
                "telemetry collectors still initializing for {allocation}; reap will retry"
            )));
        }
        Snapshot::Active(ids, mut drained, exit_claimed_at) => {
            // 2. Await the follower's drain, or force past drain_force_after.
            // Read both flags into locals so the `watch::Ref` guard is dropped
            // (each on its own statement) before any await — never held across one
            // (§11) — and before the `Wait` arm borrows `drained` for `wait_for`.
            let is_drained = *drained.borrow();
            let channel_closed = drained.has_changed().is_err();
            // A closed channel (the follower ended/panicked/was aborted without
            // signalling `drained`) is detected up front, not only after the Wait
            // timeout: removing the container now would lose the tail unmetered, so
            // recover it via a one-shot catch-up drain, then proceed. This is also
            // where a *prior forced* reap lands on its next attempt — the Force arm
            // aborted the follower (closing its channel), so the follow-up reap runs
            // catch-up and recovers whatever the daemon still retains (§8.2).
            if !is_drained && channel_closed {
                catch_up_lost_follower(inner, telemetry, ids, name).await?;
            } else {
                match drain_verdict(
                    is_drained,
                    exit_claimed_at,
                    Timestamp::now(),
                    Duration::from(telemetry.drain_force_after),
                ) {
                    DrainVerdict::Proceed => {}
                    DrainVerdict::Force => {
                        // Abort + meter + error-log only the FIRST time this slot is
                        // forced (`forced` latch under the lock): a reap retry loop
                        // after a forced drain (e.g. a later flush timeout) must not
                        // double-count `agent_log_drain_forced_total`. The follower's
                        // channel closes on the abort, so the next reap attempt takes
                        // the closed-channel catch-up path above rather than this arm.
                        let newly_forced = {
                            let mut st = lock_state(&inner.state);
                            match st.collectors.get_mut(&allocation) {
                                Some(CollectorSlot::Active(collectors)) if !collectors.forced => {
                                    if let Some(follower) = collectors.follower.take() {
                                        follower.abort();
                                    }
                                    collectors.forced = true;
                                    true
                                }
                                _ => false,
                            }
                        };
                        if newly_forced {
                            metrics::counter!(AGENT_LOG_DRAIN_FORCED_TOTAL).increment(1);
                            tracing::error!(
                                %allocation,
                                "forced log drain past drain_force_after; tail logs may be lost (§8.2)"
                            );
                        }
                    }
                    DrainVerdict::Wait => {
                        // Reduce the `wait_for` outcome to a Send `bool` *before* the
                        // catch-up await: `wait_for` resolves to a `watch::Ref` guard,
                        // and awaiting while it is still the match scrutinee would hold
                        // that non-Send guard across the await (§11).
                        let closed = match tokio::time::timeout(
                            reap_drain_wait(telemetry.log_eof_grace),
                            drained.wait_for(|d| *d),
                        )
                        .await
                        {
                            Ok(Ok(_)) => false,
                            // The sender dropped without `true` (the follower panicked
                            // or was aborted mid-wait): recover the tail via catch-up.
                            Ok(Err(_)) => true,
                            Err(_elapsed) => {
                                return Err(ExecutorError::Other(format!(
                                    "log drain still in flight for {allocation}; reap will retry"
                                )));
                            }
                        };
                        if closed {
                            catch_up_lost_follower(inner, telemetry, ids, name).await?;
                        }
                    }
                }
            }
            ids
        }
        // 3. No entry: catch-up drain a still-existing dead container (§8.2).
        Snapshot::Absent => match catch_up_drain(inner, telemetry, name).await? {
            Some(ids) => ids,
            // Container gone AND untracked: without ids there is no attempt to
            // mark, and observe/journal recovery owns those (§5) — nothing to do.
            None => return Ok(()),
        },
    };

    // 4. Flush the hub so every popped batch is persisted before the marker.
    if tokio::time::timeout(REAP_FLUSH_TIMEOUT, telemetry.hub.flush())
        .await
        .is_err()
    {
        return Err(ExecutorError::Other(format!(
            "telemetry hub flush timed out for {allocation}; reap will retry"
        )));
    }

    // 5. Persist the ended marker on every store in wiring order. Idempotent, so
    //    a retry after a partial failure is safe.
    let ended_at = Timestamp::now();
    let outcome = attempt_outcome(inner, name).await;
    for store in &telemetry.stores {
        store
            .attempt_ended(&ids.job, &ids.attempt, ended_at, outcome)
            .await
            .map_err(|err| {
                ExecutorError::Other(format!(
                    "telemetry ended marker not persisted for {}/{}: {err}; reap will retry",
                    ids.job, ids.attempt
                ))
            })?;
    }
    Ok(())
}

/// How the attempt went, for the ended marker: a failed attempt's logs score
/// higher (docker-executor.md §8.4). Only a container that has exited with a
/// clean code counts as success: one that never ran also reports code 0. One
/// that cannot be inspected counts as failed, which errs towards keeping its
/// logs, and never holds up the reap.
async fn attempt_outcome(inner: &Inner, name: &str) -> AttemptOutcome {
    use bollard::models::ContainerStateStatusEnum as S;

    let state = match inspect_container(inner, name).await {
        Ok(inspect) => inspect.and_then(|inspect| inspect.state),
        Err(err) => {
            tracing::debug!(container = %name, error = %err, "exit code unknown at reap");
            None
        }
    };
    match state {
        Some(state)
            if matches!(state.status, Some(S::EXITED | S::STOPPED | S::DEAD))
                && state.exit_code == Some(0)
                && state.oom_killed != Some(true) =>
        {
            AttemptOutcome::Succeeded
        }
        _ => AttemptOutcome::Failed,
    }
}

/// Reap step 3 (docker-executor.md §8.2): a one-shot at-least-once catch-up drain
/// of a container reap found already dead with no live follower (an
/// adopted-already-exited container, or a pre-telemetry one). Inspect for ids and
/// start time, derive the boundary from the primary store, and drain the logs.
/// Returns the ids to finalise with, or `None` when the container is gone or
/// unidentifiable (nothing to finalise).
async fn catch_up_drain(
    inner: &Inner,
    telemetry: &TelemetryWiring,
    name: &str,
) -> Result<Option<ContainerIds>, ExecutorError> {
    let Some(inspect) = inspect_container(inner, name).await? else {
        return Ok(None); // the container is gone
    };
    let Some(ids) =
        super::parse_container_ids(inspect.config.as_ref().and_then(|cfg| cfg.labels.as_ref()))
    else {
        return Ok(None); // unidentifiable — not ours to finalise
    };
    let started_at = inspect
        .state
        .as_ref()
        .and_then(|st| st.started_at.as_deref())
        .and_then(classify::parse_docker_time);
    let (boundary, replay_max) =
        derive_catchup_boundary(&telemetry.log_store, ids, started_at).await;
    logs::catch_up(
        &inner.docker,
        &telemetry.hub,
        ids,
        name,
        boundary,
        replay_max,
    )
    .await?;
    Ok(Some(ids))
}

/// A one-shot catch-up drain for a container whose live follower vanished before
/// signalling `drained` (docker-executor.md §8.2): reap knows the ids and name, so
/// it recovers the tail via [`logs::catch_up`] rather than removing the container
/// and losing it unmetered. The boundary is derived from `log_store` with
/// `started_at: None` — with no stored logs the boundary is then `None` ⇒
/// `since = 0`, a full replay of whatever the daemon still retains, the safe
/// at-least-once direction. A catch-up `Err` stays retryable (propagated).
async fn catch_up_lost_follower(
    inner: &Inner,
    telemetry: &TelemetryWiring,
    ids: ContainerIds,
    name: &str,
) -> Result<(), ExecutorError> {
    let (boundary, replay_max) = derive_catchup_boundary(&telemetry.log_store, ids, None).await;
    logs::catch_up(
        &inner.docker,
        &telemetry.hub,
        ids,
        name,
        boundary,
        replay_max,
    )
    .await?;
    tracing::warn!(
        allocation = %ids.allocation,
        "log follower vanished before signalling drained; ran catch-up drain (§8.2)"
    );
    Ok(())
}

/// Derive the §8.2 catch-up resume boundary from the log store (the resume
/// authority, Fix 1): the newest stored log timestamp is the boundary (floored)
/// and its raw value the replay window; with no store, an empty store, or a store
/// error, fall back to `started_at` (floored) with no replay window. Shared by
/// [`catch_up_drain`] and [`catch_up_lost_follower`].
async fn derive_catchup_boundary(
    log_store: &Option<FilesystemSink>,
    ids: ContainerIds,
    started_at: Option<Timestamp>,
) -> (Option<Timestamp>, Option<Timestamp>) {
    match log_store {
        Some(store) => match store.max_log_timestamp(&ids.job, &ids.attempt).await {
            Ok(Some(max)) => (Some(logs::floor_to_second(max)), Some(max)),
            Ok(None) => (started_at.map(logs::floor_to_second), None),
            Err(err) => {
                tracing::debug!(
                    job = %ids.job,
                    attempt = %ids.attempt,
                    error = %err,
                    "catch-up boundary from the store failed; using the container start time"
                );
                (started_at.map(logs::floor_to_second), None)
            }
        },
        None => (started_at.map(logs::floor_to_second), None),
    }
}

// ---- shared helpers -----------------------------------------------------

/// Inspect a container by name or id, folding "no such container" into `None`
/// (vanished / never existed; [`api::is_no_such_container`]). Other errors surface as [`ExecutorError`].
async fn inspect_container(
    inner: &Inner,
    target: &str,
) -> Result<Option<bollard::models::ContainerInspectResponse>, ExecutorError> {
    match inner.docker.inspect_container(target, INSPECT_OPTS).await {
        Ok(inspect) => Ok(Some(inspect)),
        Err(err) if api::is_no_such_container(&err) => Ok(None),
        Err(err) => Err(ExecutorError::Other(format!("inspecting {target}: {err}"))),
    }
}

/// Best-effort container removal: log a failure and move on. Used for start-
/// failure cleanup and observe's debris removal, where the reconciliation loop
/// (or a later observe) is the backstop.
async fn remove_best_effort(inner: &Inner, target: &str, force: bool) {
    let options = RemoveContainerOptions {
        v: true,
        force,
        link: false,
    };
    if let Err(err) = inner.docker.remove_container(target, Some(options)).await {
        tracing::debug!(container = %target, error = %err, "best-effort container removal failed");
    }
}

/// Mark an exit as surfaced: claim it (duplicate suppression, §4), drop it from
/// the running set, and push the gauge. Called on both stop evidence paths —
/// each holds terminal exit evidence from an inspect, so the container is
/// proven dead and the follower's fast drain fires here too (§8.2).
async fn claim_exit(inner: &Inner, allocation: AllocationId) {
    {
        let mut st = lock_state(&inner.state);
        st.claimed.insert(allocation);
        // Stop this container's sampler and start its drain clock (§8.2).
        st.note_exit_claimed(allocation, Timestamp::now());
        st.note_container_dead(allocation);
        st.running.remove(&allocation);
        st.push_running_gauge();
    }
    if let Err(err) = super::release_cpu(&inner.docker, &inner.cpuset, allocation).await {
        tracing::warn!(%allocation, error = %err, "failed to grow fractional cpuset after stop");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grace_ceils_subsecond_up_and_floors_zero() {
        assert_eq!(grace_to_secs_ceil(Duration::ZERO), 0);
        // Sub-second grace must not collapse to an instant SIGKILL.
        assert_eq!(grace_to_secs_ceil(Duration::from_millis(1)), 1);
        assert_eq!(grace_to_secs_ceil(Duration::from_millis(500)), 1);
        assert_eq!(grace_to_secs_ceil(Duration::from_millis(999)), 1);
        assert_eq!(grace_to_secs_ceil(Duration::from_secs(1)), 1);
        // Exact whole seconds are not rounded up past themselves.
        assert_eq!(grace_to_secs_ceil(Duration::from_secs(30)), 30);
        // A hair over a whole second rounds to the next.
        assert_eq!(
            grace_to_secs_ceil(Duration::from_secs(30).saturating_add(Duration::from_micros(1))),
            31
        );
        // Negative grace floors at zero.
        assert_eq!(grace_to_secs_ceil(Duration::from_micros(-5)), 0);
    }

    #[test]
    fn grace_clamps_enormous_spans_to_i32_max() {
        assert_eq!(grace_to_secs_ceil(Duration::MAX), i32::MAX);
    }

    #[test]
    fn empty_env_leaves_the_create_body_field_unset() {
        // Nothing to overlay: the image's own `ENV` is what should run, and
        // an empty list would say the same thing more noisily.
        assert_eq!(env_list(&BTreeMap::new()), None);
    }

    #[test]
    fn env_encodes_as_name_value_in_ascending_name_order() {
        let mut env = BTreeMap::new();
        // Inserted out of order on purpose: the encoding is the map's order,
        // not the caller's.
        env.insert("C".to_string(), "3".to_string());
        env.insert("A".to_string(), "1".to_string());
        env.insert("B".to_string(), String::new());
        assert_eq!(
            env_list(&env),
            Some(vec!["A=1".to_string(), "B=".to_string(), "C=3".to_string()])
        );
    }

    #[test]
    fn an_env_value_may_carry_its_own_equals_sign() {
        // Only the *name* is charset-restricted; a value holding `=` encodes
        // verbatim, because the first `=` is the separator.
        let mut env = BTreeMap::new();
        env.insert("OPTS".to_string(), "a=b".to_string());
        assert_eq!(env_list(&env), Some(vec!["OPTS=a=b".to_string()]));
    }

    #[test]
    fn adopt_same_alloc_created_starts_existing() {
        let ours = AllocationId::new();
        assert_eq!(
            adopt_decision(
                Some(&ours.to_string()),
                Some(ContainerStateStatusEnum::CREATED),
                ours
            ),
            AdoptDecision::StartExisting
        );
    }

    #[test]
    fn adopt_same_alloc_running_or_exited_is_already_started() {
        let ours = AllocationId::new();
        for status in [
            ContainerStateStatusEnum::RUNNING,
            ContainerStateStatusEnum::EXITED,
            ContainerStateStatusEnum::PAUSED,
            ContainerStateStatusEnum::DEAD,
        ] {
            assert_eq!(
                adopt_decision(Some(&ours.to_string()), Some(status), ours),
                AdoptDecision::AlreadyStarted,
                "{status:?} for our own allocation is an already-started adopt"
            );
        }
    }

    // ---- drain_verdict matrix (docker-executor.md §8.2) ------------------
    //
    // The wedged-follower `Force` arm is proven here rather than in the gated
    // integration suite: an integration test cannot inject a follower that never
    // reaches EOF through the public `Executor` trait, and a real follower EOFs in
    // milliseconds — far too fast to race a `drain_force_after` clock reliably. The
    // pure verdict is therefore the level at which the force/wait boundary is
    // asserted; the healthy drain-before-reap ordering is proven in
    // `docker_executor.rs`'s `drain_completes_before_reap_removes_the_container`.

    /// A concrete `now`, and helpers for a claim at a given age.
    fn t(secs: i64) -> Timestamp {
        Timestamp::UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[test]
    fn drained_proceeds_regardless_of_the_clock() {
        let force_after = Duration::from_mins(10);
        // Drained wins even with a claim well past the force window...
        assert_eq!(
            drain_verdict(true, Some(t(0)), t(10_000), force_after),
            DrainVerdict::Proceed
        );
        // ...and even with no exit claim at all.
        assert_eq!(
            drain_verdict(true, None, t(10_000), force_after),
            DrainVerdict::Proceed
        );
    }

    #[test]
    fn undrained_and_unclaimed_waits_never_forces() {
        // An unclaimed exit has no force clock: it can only wait, never force,
        // no matter how far `now` has advanced.
        let force_after = Duration::from_mins(10);
        assert_eq!(
            drain_verdict(false, None, t(10_000), force_after),
            DrainVerdict::Wait
        );
    }

    #[test]
    fn undrained_claimed_just_now_waits() {
        let force_after = Duration::from_mins(10);
        let now = t(1_000);
        // Claimed at `now`: zero elapsed, below the force window → wait.
        assert_eq!(
            drain_verdict(false, Some(now), now, force_after),
            DrainVerdict::Wait
        );
        // A hair under the window still waits.
        assert_eq!(
            drain_verdict(
                false,
                Some(t(1)),
                t(1) + force_after - Duration::from_micros(1),
                force_after
            ),
            DrainVerdict::Wait
        );
    }

    #[test]
    fn undrained_claimed_past_the_window_forces() {
        let force_after = Duration::from_mins(10);
        // Claimed well past the window → force.
        assert_eq!(
            drain_verdict(false, Some(t(0)), t(1_000), force_after),
            DrainVerdict::Force
        );
    }

    #[test]
    fn undrained_claimed_exactly_at_the_window_forces() {
        // The boundary is inclusive (`>= force_after`): now − claimed == force_after
        // forces rather than waits.
        let force_after = Duration::from_mins(10);
        let claimed = t(1);
        assert_eq!(
            drain_verdict(false, Some(claimed), claimed + force_after, force_after),
            DrainVerdict::Force
        );
    }

    #[test]
    fn adopt_foreign_or_missing_label_is_unresolvable() {
        let ours = AllocationId::new();
        let other = AllocationId::new();
        assert_eq!(
            adopt_decision(
                Some(&other.to_string()),
                Some(ContainerStateStatusEnum::CREATED),
                ours
            ),
            AdoptDecision::Unresolvable
        );
        assert_eq!(
            adopt_decision(None, Some(ContainerStateStatusEnum::RUNNING), ours),
            AdoptDecision::Unresolvable
        );
        assert_eq!(
            adopt_decision(Some("garbage"), None, ours),
            AdoptDecision::Unresolvable
        );
    }
}
