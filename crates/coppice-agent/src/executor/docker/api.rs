//! Thin bollard convenience layer (docker-executor.md §2).
//!
//! Deliberately **not** a mock seam: correctness testing stays on
//! [`crate::executor::FakeExecutor`] above the trait plus the gated real-Docker
//! integration suite. This module only owns connection setup, the couple of
//! daemon queries `run_daemon` needs before the executor exists, and small
//! error-shape helpers the rest of the module shares. Everything lifecycle-
//! shaped lives in `lifecycle.rs`/`events.rs`.

use std::path::{Path, PathBuf};

use bollard::Docker;

use crate::executor::ExecutorError;

/// bollard's default per-request timeout, in seconds. bollard keeps its own
/// `DEFAULT_TIMEOUT` private, so it is pinned here to match the library default
/// rather than inventing a new one.
const DOCKER_TIMEOUT: u64 = 120;

/// The first Podman release whose Docker-compatible logs API stamps lines
/// with sub-second precision (containers/podman#27696). Earlier releases stamp
/// whole seconds.
const PODMAN_SUBSECOND_LOGS: (u64, u64) = (5, 8);

/// Warn once at startup if the daemon is a Podman release older than 5.8
/// (docker-executor.md §8.2). Those releases stamp log lines with whole
/// seconds over the Docker-compatible API. When a dead container's log stream
/// does not close within the follower's exit grace, the catch-up fetch then
/// stores the lines from the last second before the exit twice. Never fails:
/// a version query error is only logged at debug level.
pub async fn warn_on_old_podman(docker: &Docker) {
    let version = match docker.version().await {
        Ok(version) => version,
        Err(err) => {
            tracing::debug!(error = %err, "querying the daemon version failed; skipping the Podman check");
            return;
        }
    };
    let components = version.components.unwrap_or_default();
    if let Some(version) = old_podman_version(
        components
            .iter()
            .map(|c| (c.name.as_str(), c.version.as_str())),
    ) {
        tracing::warn!(
            podman_version = version,
            "Podman before 5.8 stamps log lines with whole seconds; lines from the last \
             second before a container exits may be stored twice (§8.2). Upgrade to \
             Podman 5.8 or later to avoid this"
        );
    }
}

/// The version of a `Podman Engine` component older than 5.8, if the daemon
/// reports one. Unparseable versions are treated as current: the warning is
/// advisory, and a false alarm is worse than a missed one.
fn old_podman_version<'a>(
    mut components: impl Iterator<Item = (&'a str, &'a str)>,
) -> Option<&'a str> {
    let (_, version) = components.find(|(name, _)| *name == "Podman Engine")?;
    let mut parts = version.split(['.', '-', '+']);
    let major = parts.next()?.parse::<u64>().ok()?;
    let minor = parts.next()?.parse::<u64>().ok()?;
    ((major, minor) < PODMAN_SUBSECOND_LOGS).then_some(version)
}

/// Resolve the Docker daemon endpoint the executor should dial, filling in a
/// sensible default when `[executor] docker_host` is left unset.
///
/// Precedence, highest first:
///  1. `configured` — the explicit `[executor] docker_host` value, verbatim.
///  2. the `DOCKER_HOST` environment variable when set and non-empty, verbatim.
///  3. a probe of well-known local Unix sockets, yielding `unix://<path>` for
///     the first candidate that exists, is a socket, **and accepts a
///     connection** — a stale socket file left by an uninstalled daemon (or one
///     this process may not open) must not shadow a usable one later in the
///     list.
///  4. otherwise an error naming every probed path.
///
/// The default socket (`/var/run/docker.sock`) is absent on macOS under Colima
/// (`~/.colima/default/docker.sock`) or Docker Desktop without the privileged
/// symlink (`~/.docker/run/docker.sock`), so probing the well-known locations
/// lets the agent connect wherever the `docker` CLI already does.
///
/// Docker CLI *context* files (`~/.docker/contexts/…`) are deliberately **not**
/// consulted — parsing them is out of scope. An operator on a non-default
/// context can export `DOCKER_HOST` or set `[executor] docker_host` instead.
pub fn resolve_host(configured: Option<&str>) -> Result<String, ExecutorError> {
    let env_docker_host = std::env::var("DOCKER_HOST").ok();
    resolve_host_core(
        configured,
        env_docker_host.as_deref(),
        &default_candidates(),
    )
}

/// The well-known local socket paths probed by [`resolve_host`], in precedence
/// order. Entries gated on an env var are skipped when it is unset.
fn default_candidates() -> Vec<PathBuf> {
    let mut candidates = vec![PathBuf::from("/var/run/docker.sock")];
    if let Some(home) = std::env::var_os("HOME") {
        let home = PathBuf::from(home);
        // Docker Desktop for macOS (unprivileged install), then Colima, then
        // Rancher Desktop.
        candidates.push(home.join(".docker/run/docker.sock"));
        candidates.push(home.join(".colima/default/docker.sock"));
        candidates.push(home.join(".rd/docker.sock"));
    }
    // Rootless dockerd publishes its socket under the user runtime dir.
    if let Some(runtime) = std::env::var_os("XDG_RUNTIME_DIR") {
        candidates.push(PathBuf::from(runtime).join("docker.sock"));
    }
    candidates
}

/// The pure core of [`resolve_host`]: precedence over explicit inputs so the
/// env and candidate list can be supplied by a test rather than the process
/// environment.
fn resolve_host_core(
    configured: Option<&str>,
    env_docker_host: Option<&str>,
    candidates: &[PathBuf],
) -> Result<String, ExecutorError> {
    if let Some(host) = configured {
        tracing::info!(
            docker_host = host,
            source = "config",
            "resolved Docker endpoint"
        );
        return Ok(host.to_string());
    }
    // An empty `DOCKER_HOST` is treated as unset (as the docker CLI does).
    if let Some(host) = env_docker_host.filter(|value| !value.is_empty()) {
        tracing::info!(
            docker_host = host,
            source = "env",
            "resolved Docker endpoint"
        );
        return Ok(host.to_string());
    }
    for path in candidates {
        if usable_socket(path) {
            let host = format!("unix://{}", path.display());
            tracing::info!(docker_host = %host, source = "probe", "resolved Docker endpoint");
            return Ok(host);
        }
    }
    let probed = candidates
        .iter()
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>()
        .join(", ");
    Err(ExecutorError::Other(format!(
        "no reachable Docker daemon: probed {probed}; set DOCKER_HOST or \
         [executor] docker_host to the daemon endpoint"
    )))
}

/// Whether `path` is a Unix socket that accepts a connection. Follows symlinks
/// (Docker Desktop's socket is often a link to the real one). The connect
/// check is what lets the probe walk past debris: a socket file whose daemon
/// is gone (ECONNREFUSED) or that this process may not open (EACCES) would
/// otherwise win on filesystem shape alone and abort startup at the first API
/// call, with usable candidates still unprobed. Only the probe pays this cost
/// — explicit config/`DOCKER_HOST` values are taken verbatim.
fn usable_socket(path: &Path) -> bool {
    use std::os::unix::fs::FileTypeExt;
    let is_socket = std::fs::metadata(path)
        .map(|meta| meta.file_type().is_socket())
        .unwrap_or(false);
    is_socket && std::os::unix::net::UnixStream::connect(path).is_ok()
}

/// The Docker Engine API version the agent requests: 1.44 (Docker 25.0), the
/// oldest that every endpoint, parameter and field the agent uses exists in,
/// so Docker 25.0 is the documented minimum daemon.
const DOCKER_API_VERSION: &bollard::ClientVersion = &bollard::ClientVersion {
    major_version: 1,
    minor_version: 44,
};

/// Connect to the Docker daemon named by `docker_host`.
///
/// `unix://…` dials a local socket; `tcp://…`/`http://…` a remote daemon over
/// **plaintext** HTTP (bollard's `connect_with_http` is the unsecured
/// transport). `https://` is rejected outright rather than silently downgraded:
/// TLS to a daemon needs bollard's `ssl` feature plus client-certificate
/// configuration that the agent does not carry yet — advertising it would
/// connect in the clear while claiming otherwise. Anything else is a clear
/// configuration error (we never guess a scheme). Uses bollard's default
/// timeout and speaks [`DOCKER_API_VERSION`].
///
/// Public (not `pub(crate)`) so both `run_daemon` and `coppice dev` can build a
/// client before constructing a [`super::DockerExecutor`] with
/// [`super::DockerExecutor::new`]; the integration harness holds its own client
/// the same way.
pub fn connect(docker_host: &str) -> Result<Docker, ExecutorError> {
    let result = if docker_host.starts_with("unix://") {
        Docker::connect_with_unix(docker_host, DOCKER_TIMEOUT, DOCKER_API_VERSION)
    } else if docker_host.starts_with("tcp://") || docker_host.starts_with("http://") {
        Docker::connect_with_http(docker_host, DOCKER_TIMEOUT, DOCKER_API_VERSION)
    } else if docker_host.starts_with("https://") {
        return Err(ExecutorError::Other(format!(
            "docker_host {docker_host:?}: TLS to the daemon is not supported yet \
             (needs bollard's ssl feature + client certificates); use unix:// for a \
             local daemon or tcp:// for an explicitly-plaintext remote one"
        )));
    } else {
        return Err(ExecutorError::Other(format!(
            "unsupported docker_host scheme in {docker_host:?}: expected unix:// or \
             tcp:// (plaintext)"
        )));
    };
    result.map_err(|err| {
        ExecutorError::Other(format!("connecting to Docker at {docker_host:?}: {err}"))
    })
}

/// Probe the daemon and return its data-root directory (`docker info` →
/// `DockerRootDir`) as a *local* path for the disk-pressure monitor (§9) —
/// `None` unless `docker_host` names a local Unix-socket daemon.
///
/// This call is double-duty and the `info()` is unconditional on purpose: it is
/// startup's **reachability probe**. `connect` builds the client lazily (for
/// `tcp://`, no connection is attempted at all), so skipping `info()` here
/// would let an agent with an unreachable remote daemon sail through startup,
/// register capacity, and accept jobs it can never run — callers rely on this
/// `Err` to fail fast instead.
///
/// The path gate matters separately: `DockerRootDir` is a path in the
/// **daemon's** filesystem namespace. For a `tcp://` daemon that path is not
/// ours — and if the same string happens to exist on the agent host, statvfs
/// would sample an unrelated local filesystem and could wrongly refuse (or
/// wrongly permit) starts. A daemon reached via `unix://` is the one case worth
/// sampling; remote daemons need daemon-side pressure reporting, which v1 does
/// not have — for them the monitor covers `data_dir` only. (A VM-backed local
/// socket, e.g. Docker Desktop, still yields a non-existent local path;
/// `pressure.rs` skips-and-warns on it.)
pub async fn data_root(
    docker: &Docker,
    docker_host: &str,
) -> Result<Option<PathBuf>, ExecutorError> {
    let info = docker
        .info()
        .await
        .map_err(|err| ExecutorError::Other(format!("querying docker info: {err}")))?;
    // Log collection and §8.2 restart-resume need the `local`/`json-file` driver;
    // warn (never fail) if the daemon defaults to anything else, so telemetry is
    // best-effort rather than silently empty.
    if let Some(driver) = info.logging_driver.as_deref() {
        if !matches!(driver, "json-file" | "local") {
            tracing::warn!(
                driver,
                "Docker log driver is not local/json-file; log collection and §8.2 resume need those drivers"
            );
        }
    }
    if !docker_host.starts_with("unix://") {
        tracing::debug!(
            docker_host,
            "remote daemon reachable; its data-root is not a local path, so the \
             pressure monitor will cover data_dir only"
        );
        return Ok(None);
    }
    Ok(info
        .docker_root_dir
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from))
}

/// Read the daemon's own view of cpu/memory (`docker info` → `NCPU`/`MemTotal`)
/// as an override for capacity detection.
///
/// This exists because host detection is *wrong* for these two dimensions on a
/// VM-backed local daemon (Docker Desktop, Colima on macOS): containers are
/// scheduled inside the VM, whose cpu/mem allotment is normally much smaller
/// than the host it runs on, so a host reading overcommits. The daemon reports
/// what the VM (or, on native Linux, the host itself) actually has, which is
/// always the right number for containers scheduled through it. Disk is not
/// covered here — `data_root`'s caveats about the daemon's path namespace
/// apply just as much to a size reading, so disk stays on `statvfs` detection
/// of the agent's own `data_dir`.
///
/// Returns `None` on any missing/unusable field rather than erring — callers
/// treat this as one more optional reading, falling back to whatever they'd
/// otherwise use.
pub async fn daemon_capacity(docker: &Docker) -> Option<(u32, u64)> {
    let info = match docker.info().await {
        Ok(info) => info,
        Err(err) => {
            tracing::warn!(%err, "querying docker info for capacity detection");
            return None;
        }
    };
    let cpu_millis = match info.ncpu {
        Some(ncpu) if ncpu > 0 => (ncpu as u32) * 1000,
        _ => {
            tracing::warn!("docker info reported no usable NCPU for capacity detection");
            return None;
        }
    };
    let memory_bytes = match info.mem_total {
        Some(mem_total) if mem_total > 0 => mem_total as u64,
        _ => {
            tracing::warn!("docker info reported no usable MemTotal for capacity detection");
            return None;
        }
    };
    Some((cpu_millis, memory_bytes))
}

// ---- daemon error dialects ----------------------------------------------
//
// The agent talks to two daemons through one API: Docker, and Podman's
// Docker-compatible service. They agree on the common answers — a plain miss is
// 404 on both, killing a stopped container is 409 on both — but not on every
// one. Podman answers some races with a 500 whose message names the real cause
// (issue #195). So the rest of the executor never matches a raw status code:
// it asks one of the predicates below, and each one owns both dialects. The raw
// [`status_code`] stays private to this module for exactly that reason.

/// The HTTP status code carried by a bollard error, when it is a server-side
/// response error. 304 never surfaces here — bollard returns it as an `Ok`
/// variant (see `lifecycle::stop`).
fn status_code(err: &bollard::errors::Error) -> Option<u16> {
    match err {
        bollard::errors::Error::DockerResponseServerError { status_code, .. } => Some(*status_code),
        _ => None,
    }
}

/// Whether a container-scoped call failed because the container does not exist
/// (never created, already removed, or removed while the call was in flight).
///
/// Docker answers 404. Podman answers 404 for a name it cannot resolve at all,
/// but when the container goes away *between* resolving the name and reading
/// its record — the race a high exit rate hits constantly — it answers 500 with
/// `no container with ID … found in database: no such container` (Podman 5.7).
/// Both mean the same thing, so both count. Any other 500 stays a platform
/// error.
pub(crate) fn is_no_such_container(err: &bollard::errors::Error) -> bool {
    match err {
        bollard::errors::Error::DockerResponseServerError {
            status_code: 404, ..
        } => true,
        bollard::errors::Error::DockerResponseServerError {
            status_code: 500,
            message,
        } => message.contains("no such container"),
        _ => false,
    }
}

/// Whether an image-scoped call failed because the image does not exist.
/// Docker and Podman both answer 404 (Podman with `image not known`).
pub(crate) fn is_no_such_image(err: &bollard::errors::Error) -> bool {
    status_code(err) == Some(404)
}

/// Whether a call was refused because the object is in the wrong state for it:
/// a kill of a container that is not running, a removal already in progress,
/// an image removal while a container still uses it. Docker answers 409, and so
/// does Podman 5.7 for the one of these the agent hits routinely (killing an
/// exited container: `container state improper`).
pub(crate) fn is_state_conflict(err: &bollard::errors::Error) -> bool {
    status_code(err) == Some(409)
}

/// Whether a create failed because a container with that name already exists —
/// the §5 adopt-on-name-conflict trigger.
///
/// Docker answers 409. Podman's Docker-compatible API answers 500 with
/// `the container name "…" is already in use by <id>` (Podman 5.7), so a 500
/// carrying that phrase counts too. Any other 500 stays a platform error.
pub(crate) fn is_name_conflict(err: &bollard::errors::Error) -> bool {
    match err {
        bollard::errors::Error::DockerResponseServerError {
            status_code: 409, ..
        } => true,
        bollard::errors::Error::DockerResponseServerError {
            status_code: 500,
            message,
        } => message.contains("is already in use"),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixListener;

    use super::*;

    /// A real bound Unix socket in `dir`; the returned listener must be kept
    /// alive for the socket file to stay present.
    fn bind(dir: &Path, name: &str) -> (PathBuf, UnixListener) {
        let path = dir.join(name);
        let listener = UnixListener::bind(&path).expect("bind unix socket");
        (path, listener)
    }

    #[test]
    fn configured_wins_over_everything() {
        let dir = tempfile::tempdir().unwrap();
        let (sock, _listener) = bind(dir.path(), "docker.sock");
        let host = resolve_host_core(
            Some("tcp://explicit:2375"),
            Some("unix:///env/docker.sock"),
            std::slice::from_ref(&sock),
        )
        .unwrap();
        assert_eq!(host, "tcp://explicit:2375");
    }

    #[test]
    fn env_wins_over_candidates() {
        let dir = tempfile::tempdir().unwrap();
        let (sock, _listener) = bind(dir.path(), "docker.sock");
        let host = resolve_host_core(
            None,
            Some("tcp://from-env:2375"),
            std::slice::from_ref(&sock),
        )
        .unwrap();
        assert_eq!(host, "tcp://from-env:2375");
    }

    #[test]
    fn empty_env_is_unset() {
        let dir = tempfile::tempdir().unwrap();
        let (sock, _listener) = bind(dir.path(), "docker.sock");
        let host = resolve_host_core(None, Some(""), std::slice::from_ref(&sock)).unwrap();
        assert_eq!(host, format!("unix://{}", sock.display()));
    }

    #[test]
    fn first_existing_socket_wins() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.sock");
        let (first, _f) = bind(dir.path(), "first.sock");
        let (second, _s) = bind(dir.path(), "second.sock");
        let host = resolve_host_core(None, None, &[missing, first.clone(), second]).unwrap();
        assert_eq!(host, format!("unix://{}", first.display()));
    }

    #[test]
    fn dead_socket_file_is_skipped_for_a_live_one() {
        let dir = tempfile::tempdir().unwrap();
        let (dead, listener) = bind(dir.path(), "dead.sock");
        // Dropping the listener leaves the socket file behind with nothing
        // accepting — the uninstalled-daemon shape the probe must walk past.
        drop(listener);
        let (live, _live_listener) = bind(dir.path(), "live.sock");
        let host = resolve_host_core(None, None, &[dead, live.clone()]).unwrap();
        assert_eq!(host, format!("unix://{}", live.display()));
    }

    #[test]
    fn plain_file_is_not_a_socket() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("docker.sock");
        std::fs::write(&file, b"not a socket").unwrap();
        let err = resolve_host_core(None, None, std::slice::from_ref(&file)).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains(&file.display().to_string()), "message: {msg}");
    }

    #[test]
    fn no_match_errors_with_every_probed_path() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.sock");
        let b = dir.path().join("b.sock");
        let err = resolve_host_core(None, None, &[a.clone(), b.clone()]).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains(&a.display().to_string()), "message: {msg}");
        assert!(msg.contains(&b.display().to_string()), "message: {msg}");
    }

    fn server_err(status_code: u16, message: &str) -> bollard::errors::Error {
        bollard::errors::Error::DockerResponseServerError {
            status_code,
            message: message.to_string(),
        }
    }

    #[test]
    fn old_podman_is_flagged_below_5_8_only() {
        let check = |name: &'static str, version: &'static str| {
            old_podman_version([("Conmon", "conmon version 2.1.13"), (name, version)].into_iter())
        };
        assert_eq!(check("Podman Engine", "5.7.0"), Some("5.7.0"));
        assert_eq!(check("Podman Engine", "4.9.3"), Some("4.9.3"));
        assert_eq!(check("Podman Engine", "5.8.0"), None);
        assert_eq!(check("Podman Engine", "5.8.0-rc1"), None);
        assert_eq!(check("Podman Engine", "6.2.1"), None);
        assert_eq!(check("Podman Engine", "5.10.0"), None);
        // Docker reports an `Engine` component, never `Podman Engine`.
        assert_eq!(check("Engine", "28.0.0"), None);
        // An unparseable version is not flagged.
        assert_eq!(check("Podman Engine", "dev"), None);
    }

    #[test]
    fn no_such_container_is_docker_404_or_podman_race_500() {
        // Docker's miss, and Podman's miss on a name it cannot resolve.
        assert!(is_no_such_container(&server_err(
            404,
            "No such container: coppice-alloc-x"
        )));
        assert!(is_no_such_container(&server_err(
            404,
            "no container with name or ID \"nope\" found: no such container"
        )));
        // Podman 5.7's answer when the container is removed mid-inspect (#195).
        assert!(is_no_such_container(&server_err(
            500,
            "no container with ID f30bc8d3 found in database: no such container"
        )));
        // Any other 500 is a platform failure, never a vanished container.
        assert!(!is_no_such_container(&server_err(
            500,
            "unknown container state: dead: invalid argument"
        )));
        assert!(!is_no_such_container(&server_err(409, "no such container")));
        assert!(!is_no_such_container(
            &bollard::errors::Error::RequestTimeoutError
        ));
    }

    #[test]
    fn image_miss_and_state_conflict_match_their_codes_only() {
        assert!(is_no_such_image(&server_err(
            404,
            "failed to find image x: image not known"
        )));
        assert!(!is_no_such_image(&server_err(500, "image not known")));
        assert!(is_state_conflict(&server_err(
            409,
            "can only kill running containers. abc is in state exited: container state improper"
        )));
        assert!(!is_state_conflict(&server_err(
            500,
            "container state improper"
        )));
    }

    #[test]
    fn name_conflict_is_docker_409_or_podman_in_use_500() {
        assert!(is_name_conflict(&server_err(
            409,
            "Conflict. The container name is already in use"
        )));
        // Podman 5.7's compat create answer for a taken name.
        assert!(is_name_conflict(&server_err(
            500,
            "container create: creating container storage: the container name \"coppice-alloc-x\" \
             is already in use by edab0872aa7e. You have to remove (or rename) that container \
             to be able to reuse that name: that name is already in use",
        )));
        // Any other 500 is a platform failure, never an adoption trigger.
        assert!(!is_name_conflict(&server_err(
            500,
            "cgroup: something the daemon botched"
        )));
        assert!(!is_name_conflict(&server_err(404, "is already in use")));
    }
}
