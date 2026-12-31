//! Node agent configuration file (`agent.toml`, ADR 0020 conventions).
//!
//! The agent reads exactly one TOML file at startup: the data directory the
//! durable journal lives in, the `[discovery]` section that seeds coordinator
//! endpoints, mTLS material (by path only), optional capacity overrides, and a
//! handful of timing knobs. Everything here is node-local; anything two
//! replicas must agree on is cluster policy and never appears in this file
//! (ADR 0020's litmus test).
//!
//! Two things are deliberately *not* typed here:
//!
//! * **Identity.** The node id is self-minted and persisted at
//!   `<data_dir>/node-identity` (deployment-story A1, [`crate::identity`]), so
//!   a fleet's machines run byte-identical files.
//! * **Capacity.** `[capacity]` is detected from the host at startup
//!   (deployment-story A3, [`crate::capacity`]); the section is only a
//!   per-dimension override, and an absent section is the ordinary shape.
//!
//! Coordinator endpoints come from the same `[discovery]` section the
//! coordinator parses (ADR 0037 §2, `coppice-discovery`), so an address change
//! reaches the agent by the same mechanism and with the same spelling.
//!
//! The conventions mirror the coordinator's config module exactly:
//! `deny_unknown_fields` so a typo'd knob fail-stops naming the offending key;
//! durations are humane strings (`"10s"`, `"500ms"`) via `humantime_serde`,
//! which rejects bare integers by construction; secrets are referenced by
//! path so the file stays safe to commit, diff, and attach to support bundles.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use coppice_core::bytes::ByteSize;
use coppice_core::resource::Resources;
use serde::Deserialize;

use crate::telemetry::{BudgetConfig, FilesystemSinkConfig, ScoreConfig, SinkConfig, SinkKind};

/// The agent's fully-parsed configuration file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Root of this node's on-disk state: the durable journal (`journal`), its
    /// `LOCK`, and the persisted `node-identity` live directly under here.
    pub data_dir: PathBuf,

    /// Where coordinator endpoints come from (ADR 0037 §2): the same
    /// `[discovery]` section the coordinator parses, minus its coordinator-only
    /// knobs. Required — an agent that cannot name a coordinator cannot
    /// register at all, so a `static` backend with an empty `addrs` is rejected
    /// at load rather than dialing nothing forever (issue #48).
    ///
    /// The list is consulted **per reconnect**, not once at startup, so a DNS
    /// record or ASG membership change reaches a running agent without a
    /// restart ([`crate::session::run`]).
    pub discovery: coppice_discovery::SeedConfig,

    /// How this agent obtains its machine-plane mTLS material (ADR 0037 §4/§8,
    /// issue #127). **Required**: the cluster owns that material outright and
    /// enrollment is the only thing that ever puts a leaf on a worker, so an
    /// agent without this table could never register at all.
    ///
    /// Enrolling is not a per-boot cost: with a usable leaf already installed
    /// at [`Config::tls_paths`] the startup step makes no network call and
    /// never reads the token, so restarts are free.
    ///
    /// The table's shape and its posture rules live in `coppice-enroll` rather
    /// than here: the coordinator parses the identical table, and `insecure`
    /// must mean exactly one thing on both sides.
    pub enrollment: coppice_enroll::EnrollmentConfig,

    /// Per-dimension **overrides** over what the host reports
    /// (deployment-story A3). Optional whole, and optional per field: capacity
    /// is detected at startup ([`crate::capacity::detect`]) and a dimension set
    /// here wins over its reading. The system reservation is deducted from the
    /// settled vector before it is advertised
    /// ([`Config::effective_capacity`]).
    #[serde(default)]
    pub capacity: CapacityConfig,

    /// Capacity withheld for the agent, daemon, kernel, and transient system
    /// work (§6.4). Defaults are fixed values, never capacity-scaled.
    #[serde(default)]
    pub reservation: ReservationConfig,

    /// Heartbeat cadence: `Heartbeat` (capacity, running set, image-cache
    /// inventory) is sent this often once registered.
    #[serde(default = "default_heartbeat_interval", with = "humantime_serde")]
    pub heartbeat_interval: Duration,

    /// Minimum reconnect backoff after a stream break (exponential up to
    /// [`Config::reconnect_backoff_max`]).
    #[serde(default = "default_backoff_min", with = "humantime_serde")]
    pub reconnect_backoff_min: Duration,

    /// Maximum reconnect backoff.
    #[serde(default = "default_backoff_max", with = "humantime_serde")]
    pub reconnect_backoff_max: Duration,

    /// How long a SIGTERM'd agent waits for its running work to finish before
    /// exiting anyway (ADR 0041). The clock starts at the signal; the agent
    /// announces `draining` on its next report and then waits for the work it
    /// is already accountable for.
    ///
    /// Work still running when the window closes is **left running**, not
    /// stopped (ADR 0041). Size this (and the unit's `TimeoutStopSec`, and any
    /// ASG lifecycle-hook heartbeat) to the longest job this node should be
    /// allowed to finish.
    #[serde(default = "default_shutdown_grace", with = "humantime_serde")]
    pub shutdown_grace: Duration,

    /// Placement labels advertised at registration. `BTreeMap` keeps the
    /// canonical ascending-key ordering the wire form requires.
    #[serde(default)]
    pub labels: BTreeMap<String, String>,

    /// Executor-side knobs. Defaulted whole, so a bare v1 config stays valid.
    #[serde(default)]
    pub executor: ExecutorConfig,

    /// Host disk-pressure thresholds (docker-executor.md §9). Defaulted whole,
    /// so a bare v1 config stays valid.
    #[serde(default)]
    pub pressure: PressureConfig,

    /// Image-cache policy (docker-executor.md §7). A top-level `[image_cache]`
    /// table per §10, not under `[executor]`. Defaulted whole, so a bare v1
    /// config stays valid.
    #[serde(default)]
    pub image_cache: ImageCacheConfig,

    /// Job-telemetry policy (docker-executor.md §8). A top-level `[telemetry]`
    /// table per §10, not under `[executor]`: telemetry is executor-agnostic
    /// (§2) — sampling cadence, drain backstop, segment roll bounds, live
    /// retention, and the configured sinks are the same regardless of which
    /// runtime executes a job, so they do not belong to `[executor]`. Defaulted
    /// whole, so a bare v1 config stays valid.
    #[serde(default)]
    pub telemetry: TelemetryConfig,

    /// The agent-hosted `NodeService` listener (ADR 0034). Optional and absent
    /// by default: an agent with no `[listen]` table hosts no service, advertises
    /// no `service_addr` at registration, and its logs are simply unreachable
    /// off-node — a legitimate deployment posture. When present, the agent binds
    /// this listener eagerly at startup (fail-fast on a port conflict) and
    /// advertises the derived address so coordinators can dial it for job logs.
    #[serde(default)]
    pub listen: Option<ListenConfig>,

    /// The address the agent's Prometheus `/metrics` server binds (issue #46).
    /// Optional and absent by default, mirroring [`listen`](Self::listen): an
    /// agent with no `metrics_addr` starts no metrics server. Unlike the
    /// `NodeService` listener this is a plain, unauthenticated HTTP endpoint (a
    /// scrape target, never a control surface), so it is a bare `SocketAddr`
    /// rather than a table — nothing here needs advertising or TLS. When set,
    /// the server binds eagerly at startup (fail-fast on a port conflict).
    #[serde(default)]
    pub metrics_addr: Option<SocketAddr>,

    /// Preemption posture of this node (ADR 0044 §4/§6). Defaulted whole, so
    /// a bare config describes an ordinary node.
    #[serde(default)]
    pub preemption: PreemptionConfig,
}

/// The agent's `[preemption]` table (ADR 0044 §6).
///
/// ```toml
/// [preemption]
/// preemptible_only = true            # this node takes only effectively preemptible work
/// interruption_source = "aws-imds"   # watch EC2 metadata for spot reclaim notices
/// ```
///
/// `preemptible_only` rides `Register` onto the replicated node record, where
/// the scheduler and apply both gate placements on it: a job is placed here
/// only if it declared `preemptible = true` and no quota entity on its path
/// switched preemption off. It is a node fact, not a cluster one, so it lives
/// in the node config file (ADR 0020).
///
/// `interruption_source` (ADR 0044 §5) names where this host learns it is
/// about to be reclaimed. A notice from it starts the node's drain plan: every
/// running attempt is notified at once and stopped before the provider's
/// deadline ([`crate::interruption`]).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreemptionConfig {
    /// Accept only effectively preemptible work (spot capacity). Default
    /// `false`.
    #[serde(default)]
    pub preemptible_only: bool,
    /// Where interruption notices come from. Default `"none"`.
    #[serde(default)]
    pub interruption_source: InterruptionSource,
    /// Override of the instance-metadata endpoint `aws-imds` polls (default:
    /// the SDK's resolution, normally `http://169.254.169.254`). A test seam
    /// and an escape hatch for IPv6-only hosts.
    #[serde(default)]
    pub imds_endpoint: Option<String>,
    /// How often `aws-imds` polls `spot/instance-action`. Default `5s`.
    #[serde(default = "default_imds_poll_interval", with = "humantime_serde")]
    pub imds_poll_interval: Duration,
}

impl Default for PreemptionConfig {
    fn default() -> PreemptionConfig {
        PreemptionConfig {
            preemptible_only: false,
            interruption_source: InterruptionSource::None,
            imds_endpoint: None,
            imds_poll_interval: default_imds_poll_interval(),
        }
    }
}

fn default_imds_poll_interval() -> Duration {
    Duration::from_secs(5)
}

/// The `[preemption] interruption_source` enum (ADR 0044 §5). Other providers
/// are further variants.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InterruptionSource {
    /// No source: the agent learns of no interruption.
    #[default]
    None,
    /// EC2 instance metadata (IMDSv2) `spot/instance-action`.
    AwsImds,
}

/// Bind/advertise addresses for the agent-hosted `NodeService` listener
/// (ADR 0034), mirroring the coordinator's `ListenConfig` split: a `0.0.0.0`
/// bind is never a dialable address, so the advertise host is explicit and has
/// no default.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListenConfig {
    /// The address the `NodeService` mTLS listener binds. Defaults to
    /// `0.0.0.0:7073` (any interface) — dialability is the advertise host's job,
    /// not the bind address's.
    #[serde(default = "default_service_addr")]
    pub addr: SocketAddr,

    /// The hostname coordinators dial. No default: `0.0.0.0` binds are never
    /// dialable, so an operator enabling the listener must state the reachable
    /// name explicitly. Composed with the bind port into the advertised
    /// `service_addr` ([`ListenConfig::advertised_service_addr`]).
    pub advertise_host: String,
}

impl ListenConfig {
    /// The `NodeService` address this agent advertises at registration:
    /// `advertise_host` combined with the port half of
    /// [`addr`](ListenConfig::addr).
    ///
    /// A method rather than a stored field so bind and advertisement can never
    /// silently drift when either is edited (the coordinator's
    /// `advertised_raft_addr` precedent).
    pub fn advertised_service_addr(&self) -> String {
        format!("{}:{}", self.advertise_host, self.addr.port())
    }
}

/// Container-executor configuration (docker-executor.md §10). Node-local knobs
/// for the Docker runtime: the daemon endpoint, the fallback UID for images
/// that don't pin a non-root `USER`, the PID ceiling, and the reap-janitor
/// backstop.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutorConfig {
    /// The Docker daemon endpoint the executor dials. Optional: when omitted the
    /// endpoint is auto-discovered at startup, resolving in order an explicit
    /// value here → the `DOCKER_HOST` environment variable → a probe of
    /// well-known local sockets (`/var/run/docker.sock`, Docker Desktop, Colima,
    /// Rancher Desktop, rootless dockerd). A `tcp://host:port` form reaches a
    /// remote daemon over **plaintext** HTTP (`https://` is rejected until daemon
    /// TLS is wired), in which case the daemon's data-root is not a local
    /// filesystem and the §9 pressure monitor covers `data_dir` only.
    #[serde(default)]
    pub docker_host: Option<String>,

    /// The UID a container runs as when its image does not set a non-root
    /// `USER` (§6). `65534` (`nobody`) by default. UID 0 is rejected at load:
    /// the whole point of the rule is that workloads never run as root, so a
    /// root default would silently defeat it. A job may still request its own
    /// non-root UID; UID 0 from a job is rejected at start as user error.
    #[serde(default = "default_default_uid")]
    pub default_uid: u32,

    /// The `PidsLimit` applied to every container (§6): fork-bomb hygiene, not
    /// user-visible policy. Must be positive.
    #[serde(default = "default_pids_limit")]
    pub pids_limit: i64,

    /// Age past which the session janitor reaps an exited container whose exit
    /// is already journaled (`now − finished_at`, §5). A generous backstop —
    /// the exit-path reap normally removes containers promptly; this only
    /// catches ones whose reap was lost to a crash or a transient error.
    #[serde(default = "default_reap_janitor_after", with = "humantime_serde")]
    pub reap_janitor_after: Duration,

    /// Give whole-physical-core requests exclusive SMT sibling groups (§6.3).
    /// When disabled Docker receives only `NanoCpus`.
    #[serde(default = "default_whole_core_affinity")]
    pub whole_core_affinity: bool,

    /// Which disk-enforcement strategy the executor uses (docker-executor.md
    /// §6.2). `auto` (the default) probes the daemon at startup and picks native
    /// xfs project quotas when available, else the poll fallback; `quota` and
    /// `poll` pin one strategy. The choice is behind the `DiskEnforcer` seam —
    /// per-job creation and the poll loop are the only code that differs.
    #[serde(default = "default_disk_enforcement")]
    pub disk_enforcement: DiskEnforcement,

    /// How often the poll-fallback disk enforcer sweeps writable-layer usage
    /// (docker-executor.md §6.2). A floor, not a deadline — the sweep runs
    /// serially and never overlaps, so a slow daemon just lengthens the gap.
    /// Ignored under the native-quota strategy (the kernel enforces there).
    #[serde(default = "default_disk_poll_interval", with = "humantime_serde")]
    pub disk_poll_interval: Duration,
}

/// The disk-enforcement strategy selector (docker-executor.md §6.2, §10).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskEnforcement {
    /// Probe the daemon at startup: native xfs project quotas when supported,
    /// else the poll fallback.
    Auto,
    /// Operator assertion of native xfs project quotas. Startup fails if a probe
    /// refutes support.
    Quota,
    /// Force the poll fallback regardless of daemon capabilities.
    Poll,
}

impl Default for ExecutorConfig {
    fn default() -> ExecutorConfig {
        ExecutorConfig {
            docker_host: None,
            default_uid: default_default_uid(),
            pids_limit: default_pids_limit(),
            reap_janitor_after: default_reap_janitor_after(),
            whole_core_affinity: default_whole_core_affinity(),
            disk_enforcement: default_disk_enforcement(),
            disk_poll_interval: default_disk_poll_interval(),
        }
    }
}

/// Host disk-pressure thresholds (docker-executor.md §9). Percent of a watched
/// filesystem's space used at which the shared pressure signal escalates to
/// `High` (the image cache sweeps early, then the telemetry budget starts to
/// shrink) and `Critical` (images sweep to floor, the telemetry budget is at its
/// smallest, and the agent refuses new `StartJob`s). Node-local: a
/// smaller node may want to react sooner than a larger one.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PressureConfig {
    /// Percent used at or above which pressure is `High`. Must satisfy
    /// `0 < high_pct < critical_pct`.
    #[serde(default = "default_high_pct")]
    pub high_pct: u8,

    /// Percent used at or above which pressure is `Critical`. Must satisfy
    /// `high_pct < critical_pct <= 100`.
    #[serde(default = "default_critical_pct")]
    pub critical_pct: u8,
}

impl Default for PressureConfig {
    fn default() -> PressureConfig {
        PressureConfig {
            high_pct: default_high_pct(),
            critical_pct: default_critical_pct(),
        }
    }
}

/// Image-cache policy (docker-executor.md §7, §10). Node-local: the TTL a node
/// keeps idle images for, and how many pulls it runs at once. Both are
/// operational tuning, never cluster policy (ADR 0020), so they live here.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageCacheConfig {
    /// How long an unpinned image may sit idle before the janitor evicts it
    /// (docker-executor.md §7). `last_used_at` is the end of the last attempt
    /// that used it (or its pull time if never used). Must be nonzero — a zero
    /// TTL would evict every image the instant its last pin drops, defeating the
    /// cache. Default 30m.
    #[serde(default = "default_image_cache_ttl", with = "humantime_serde")]
    pub ttl: Duration,

    /// The global concurrent-pull limit (docker-executor.md §7): at most this
    /// many image pulls run at once across all in-flight starts, so a burst of
    /// cold starts cannot saturate the registry or the local disk. Must be at
    /// least 1. Default 2.
    #[serde(default = "default_max_concurrent_pulls")]
    pub max_concurrent_pulls: usize,
}

impl Default for ImageCacheConfig {
    fn default() -> ImageCacheConfig {
        ImageCacheConfig {
            ttl: default_image_cache_ttl(),
            max_concurrent_pulls: default_max_concurrent_pulls(),
        }
    }
}

/// Job-telemetry policy (docker-executor.md §8, §10). Node-local operational
/// tuning — sampling cadence, the forced-drain backstop, segment roll bounds,
/// the live-attempt retention cap, per-sink queue depth, and the configured
/// sinks. Executor-agnostic (§2), so it is a top-level `[telemetry]` table, not
/// nested under `[executor]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    /// How often the collectors sample per-container resource usage
    /// (docker-executor.md §8.1). Must be nonzero. Default 10s.
    #[serde(default = "default_metrics_interval", with = "humantime_serde")]
    pub metrics_interval: Duration,

    /// The forced-drain backstop (docker-executor.md §8.2): past this age a
    /// wedged log follower's reap proceeds without draining, metering the tail
    /// loss (`agent_log_drain_forced_total`) rather than blocking reap forever.
    /// Must be nonzero. Default 10m.
    #[serde(default = "default_drain_force_after", with = "humantime_serde")]
    pub drain_force_after: Duration,

    /// How long a log follower waits for the daemon to close a dead
    /// container's log stream while host disk pressure is `Ok`
    /// (docker-executor.md §8.2, §9). A close inside this window stores every
    /// line exactly once; past it the follower switches to a catch-up fetch
    /// that stores the last second's lines twice. Waiting holds only the exited
    /// container's disk, so under `High` or `Critical` pressure the follower
    /// waits just 250 ms instead (or this value, if shorter). Must be nonzero
    /// and below `drain_force_after`. Default 30s.
    #[serde(default = "default_log_eof_grace", with = "humantime_serde")]
    pub log_eof_grace: Duration,

    /// Segment size at which the filesystem sink rolls to a fresh segment
    /// (docker-executor.md §8.4) — retention deletes whole segments, never rows,
    /// so this is the step a long log is trimmed in. Must be nonzero. Default 32 MiB.
    #[serde(default = "default_segment_max")]
    pub segment_max: ByteSize,

    /// Age at which the filesystem sink rolls to a fresh segment even below
    /// [`Self::segment_max`] (docker-executor.md §8.4), so a low-volume attempt
    /// still bounds how long a segment stays open. Must be nonzero. Default 6h.
    #[serde(default = "default_segment_max_age", with = "humantime_serde")]
    pub segment_max_age: Duration,

    /// The live-attempt cap (docker-executor.md §8.4): the maximum age of a
    /// *running* attempt's closed segments, measured from the successor
    /// segment's start — the open segment is never swept. Must be nonzero.
    /// Default 72h, like a finished attempt's `retention`.
    #[serde(default = "default_live_retention", with = "humantime_serde")]
    pub live_retention: Duration,

    /// How much of its filesystem each filesystem sink may fill, shrinking as
    /// the disk fills (docker-executor.md §8.4, ADR 0050).
    #[serde(default)]
    pub budget: BudgetConfig,

    /// Which segments go first when a sink is over its budget
    /// (docker-executor.md §8.4, ADR 0050).
    #[serde(default)]
    pub score: ScoreConfig,

    /// Depth of each sink instance's bounded queue, in batches
    /// (docker-executor.md §8.3). The hub gives every sink its own queue and
    /// drain task so a slow sink never backpressures container execution; a full
    /// queue drops oldest (a metered defect signal, never policy). Must be at
    /// least 1. Default 1024.
    #[serde(default = "default_queue_depth")]
    pub queue_depth: usize,

    /// The configured sink instances (docker-executor.md §8.3). Each
    /// `[[telemetry.sinks]]` entry names its `type` and carries that variant's
    /// own fields. Defaults to a single filesystem sink consuming both streams
    /// with 72h retention under `<data_dir>/telemetry` — the documented default.
    /// An empty array is valid: an operator may deliberately disable job
    /// telemetry.
    #[serde(default = "default_sinks")]
    pub sinks: Vec<SinkConfig>,
}

impl Default for TelemetryConfig {
    fn default() -> TelemetryConfig {
        TelemetryConfig {
            metrics_interval: default_metrics_interval(),
            drain_force_after: default_drain_force_after(),
            log_eof_grace: default_log_eof_grace(),
            segment_max: default_segment_max(),
            segment_max_age: default_segment_max_age(),
            live_retention: default_live_retention(),
            budget: BudgetConfig::default(),
            score: ScoreConfig::default(),
            queue_depth: default_queue_depth(),
            sinks: default_sinks(),
        }
    }
}

impl TelemetryConfig {
    /// Reject semantically invalid values `serde` alone cannot catch — zero
    /// durations, a zero segment bound, a zero queue depth — and delegate each
    /// sink entry to its own [`SinkConfig::validate`]. Errors name the offending
    /// key, matching the rest of this module. An empty `sinks` array is valid
    /// (job telemetry deliberately disabled).
    fn validate(&self) -> Result<()> {
        if self.metrics_interval.is_zero() {
            anyhow::bail!("telemetry.metrics_interval must be greater than zero (§8.1)");
        }
        if self.drain_force_after.is_zero() {
            anyhow::bail!("telemetry.drain_force_after must be greater than zero (§8.2)");
        }
        if self.log_eof_grace.is_zero() {
            anyhow::bail!("telemetry.log_eof_grace must be greater than zero (§8.2)");
        }
        if self.log_eof_grace >= self.drain_force_after {
            anyhow::bail!(
                "telemetry.log_eof_grace must be below telemetry.drain_force_after (§8.2)"
            );
        }
        if self.segment_max.is_zero() {
            anyhow::bail!("telemetry.segment_max must be greater than zero (§8.4)");
        }
        if self.segment_max_age.is_zero() {
            anyhow::bail!("telemetry.segment_max_age must be greater than zero (§8.4)");
        }
        if self.live_retention.is_zero() {
            anyhow::bail!("telemetry.live_retention must be greater than zero (§8.4)");
        }
        self.budget.validate()?;
        self.score.validate()?;
        if self.queue_depth == 0 {
            anyhow::bail!("telemetry.queue_depth must be at least 1 (§8.3)");
        }
        for sink in &self.sinks {
            sink.validate()?;
        }
        Ok(())
    }
}

/// Capacity overrides (deployment-story A3: detected at startup, configured
/// only to override).
///
/// Every field is optional and defaults to "take the host's reading". A set
/// field wins over detection for *that dimension only*, which is what makes an
/// override useful on a host where one reading is wrong or unavailable without
/// forcing the operator to hand-type the other two.
#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityConfig {
    /// Milli-CPU units (1000 = one core). Overrides the detected host
    /// parallelism (∩ cgroup quota).
    pub cpu_millis: Option<u64>,
    /// Total RAM the node offers, before the system reservation. Overrides the
    /// detected total memory.
    pub memory: Option<ByteSize>,
    /// Total scratch disk the node offers, before the system reservation.
    /// Overrides the detected size of the filesystem holding `data_dir`.
    pub disk: Option<ByteSize>,
}

/// The settled capacity vector for this host: what the node *has*, and what it
/// advertises after the system reservation (§6.4).
///
/// Both halves are returned because both have live call sites — the executor's
/// CPU accounting works from full capacity, registration advertises the
/// remainder — and deriving one from the other at each site would put the same
/// subtraction in two places.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EffectiveCapacity {
    /// Full physical capacity after detection and overrides.
    pub capacity: Resources,
    /// `capacity` minus [`ReservationConfig`] — the vector registered upstream.
    pub advertised: Resources,
}

/// Fixed resources withheld from scheduling (§6.4).
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReservationConfig {
    #[serde(default = "default_reservation_cpu_millis")]
    pub cpu_millis: u64,
    #[serde(default = "default_reservation_memory")]
    pub memory: ByteSize,
    #[serde(default = "default_reservation_disk")]
    pub disk: ByteSize,
}

impl Default for ReservationConfig {
    fn default() -> Self {
        Self {
            cpu_millis: default_reservation_cpu_millis(),
            memory: default_reservation_memory(),
            disk: default_reservation_disk(),
        }
    }
}

impl Config {
    /// Where this agent's machine-plane mTLS material lives (issue #127).
    ///
    /// Not configurable: the cluster is the sole owner of the agent's leaf,
    /// key, and trust anchor, so enrollment and renewal write the one fixed
    /// `<data_dir>/pki` layout the reload store reads.
    pub fn tls_paths(&self) -> coppice_tls::TlsPaths {
        coppice_tls::TlsPaths::cluster_managed(&self.data_dir)
    }

    /// Settle this host's capacity: detection, then overrides, then the
    /// reservation (deployment-story A3, §6.4).
    ///
    /// Per dimension, [`crate::capacity::resolve`] applies the
    /// override-beats-detection rule and errors only where there is neither a
    /// reading nor an override — the one path on which a missing reading fails
    /// startup. The reservation is then checked against the *settled* capacity
    /// (it cannot be checked at load: config alone no longer knows what the
    /// host has). A CPU override above the host's reading is oversubscription
    /// and only warns here; the affinity path refuses it outright (see below).
    ///
    /// Takes `detected` rather than detecting itself so this stays a pure
    /// function of (config, host reading) — the same reason
    /// [`crate::capacity::detect`] is separate from [`crate::capacity::resolve`].
    pub fn effective_capacity(
        &self,
        detected: &crate::capacity::DetectedCapacity,
    ) -> Result<EffectiveCapacity> {
        let cpu_millis =
            crate::capacity::resolve(&detected.cpu_millis, self.capacity.cpu_millis)
                .context("settling capacity.cpu_millis; set it in [capacity] to override")?;
        let memory =
            crate::capacity::resolve(&detected.memory, self.capacity.memory.map(ByteSize::as_u64))
                .context("settling capacity.memory; set it in [capacity] to override")?;
        let disk =
            crate::capacity::resolve(&detected.disk, self.capacity.disk.map(ByteSize::as_u64))
                .context("settling capacity.disk; set it in [capacity] to override")?;
        let capacity = Resources {
            cpu_millis,
            memory: ByteSize::from_bytes(memory),
            disk: ByteSize::from_bytes(disk),
        };

        // The reservation must leave something to schedule on every dimension.
        // CPU and the two sizes are checked separately because they are not the
        // same type — the sizes report themselves in IEC units, so the error
        // names the same quantity the operator wrote in the file.
        if self.reservation.cpu_millis >= capacity.cpu_millis {
            anyhow::bail!(
                "reservation.cpu_millis ({}) must be less than the node's cpu capacity ({}); \
                 lower the reservation or set capacity.cpu_millis to override detection",
                self.reservation.cpu_millis,
                capacity.cpu_millis
            );
        }
        for (key, reservation, settled) in [
            ("memory", self.reservation.memory, capacity.memory),
            ("disk", self.reservation.disk, capacity.disk),
        ] {
            if reservation >= settled {
                anyhow::bail!(
                    "reservation.{key} ({reservation}) must be less than the node's {key} \
                     capacity ({settled}); lower the reservation or set capacity.{key} to \
                     override detection"
                );
            }
        }

        // `validate_cpu_capacity`'s rule against the detected host, which can
        // only trip when an override claims more CPU than the machine reports.
        //
        // A warning, not a failure, and deliberately so: an override above the
        // reading is how an operator *oversubscribes* on purpose, and the
        // reading is logical parallelism (∩ cgroup quota), not a core count —
        // so this cannot tell a considered oversubscription from a typo. Where
        // the rule is load-bearing it still fails hard: whole-core affinity
        // hands out real SMT sibling groups, and its call site in
        // `executor::docker` runs the same check against the daemon's actual
        // topology and refuses to start (docker-executor.md §6.3).
        if let Ok(detected_cpu_millis) = detected.cpu_millis {
            let detected_cores = usize::try_from(detected_cpu_millis / 1000).unwrap_or(usize::MAX);
            if let Err(message) = validate_cpu_capacity(capacity.cpu_millis, detected_cores) {
                tracing::warn!(
                    detected_cpu_millis,
                    configured_cpu_millis = capacity.cpu_millis,
                    "{message}; the node is oversubscribed. With \
                     executor.whole_core_affinity enabled this is refused outright at executor \
                     startup (§6.3)"
                );
            }
        }

        Ok(EffectiveCapacity {
            capacity,
            advertised: Resources {
                cpu_millis: capacity.cpu_millis - self.reservation.cpu_millis,
                memory: capacity.memory - self.reservation.memory,
                disk: capacity.disk - self.reservation.disk,
            },
        })
    }

    /// The advertised `NodeService` address (ADR 0034), or `None` when no
    /// `[listen]` table is configured — in which case nothing is advertised and
    /// the agent hosts no service.
    pub fn service_addr(&self) -> Option<String> {
        self.listen
            .as_ref()
            .map(ListenConfig::advertised_service_addr)
    }

    /// Reject semantically invalid values that `serde` alone cannot catch:
    /// bounds and cross-field ordering. `serde`'s `deny_unknown_fields` and
    /// the humane-duration codec handle shape and typos; this handles meaning.
    /// Errors name the offending key so the operator can fix it directly.
    fn validate(&self) -> Result<()> {
        self.discovery
            .validate()
            .map_err(|e| anyhow::anyhow!("[discovery]: {e}"))?;
        // An agent with no seeds has nothing to dial and would spin on an empty
        // candidate list forever, so — unlike the coordinator, which may
        // legitimately start with no peers and be joined — an empty static list
        // is a config error at load (issue #48, ADR 0037 §2).
        if self.discovery.backend == coppice_discovery::BackendKind::Static
            && self.discovery.static_addrs().is_empty()
        {
            anyhow::bail!(
                "[discovery.static] addrs is empty: an agent with no coordinator seeds can \
                 never register. List at least one coordinator endpoint (\"host:port\"), or \
                 select a backend that discovers them (issue #48, ADR 0037 §2)"
            );
        }
        // Zero is not "stop immediately": a drain that cannot wait at all is a
        // config mistake, and the honest way to say it is to stop the unit with
        // SIGKILL (ADR 0041).
        if self.shutdown_grace.is_zero() {
            anyhow::bail!(
                "shutdown_grace must be greater than zero: it is how long a drain waits for \
                 running work (ADR 0041)"
            );
        }
        if self.executor.default_uid == 0 {
            anyhow::bail!("executor.default_uid must not be 0: workloads never run as root (§6)");
        }
        if self.executor.pids_limit <= 0 {
            anyhow::bail!(
                "executor.pids_limit must be positive, got {}",
                self.executor.pids_limit
            );
        }
        if self.executor.disk_poll_interval.is_zero() {
            anyhow::bail!("executor.disk_poll_interval must be greater than zero");
        }
        // The reservation-vs-capacity check is *not* here: capacity is settled
        // against the host at startup, so the comparison has no meaning until
        // detection has run. It lives in `effective_capacity`.
        if self.image_cache.ttl.is_zero() {
            anyhow::bail!("image_cache.ttl must be greater than zero (§7)");
        }
        if self.image_cache.max_concurrent_pulls < 1 {
            anyhow::bail!("image_cache.max_concurrent_pulls must be at least 1 (§7)");
        }
        let PressureConfig {
            high_pct,
            critical_pct,
        } = self.pressure;
        if !(0 < high_pct && high_pct < critical_pct && critical_pct <= 100) {
            anyhow::bail!(
                "pressure thresholds must satisfy 0 < high_pct < critical_pct <= 100, \
                 got high_pct = {high_pct}, critical_pct = {critical_pct}"
            );
        }
        self.telemetry.validate()?;
        // The enrollment endpoint's transport posture is a startup decision, not
        // a first-enrollment one (ADR 0037 §4): an `http://` endpoint without
        // the opt-in fails here, with no fallback.
        self.enrollment
            .validate()
            .map_err(|e| anyhow::anyhow!("[enrollment]: {e}"))?;
        if let Some(listen) = &self.listen {
            if listen.advertise_host.trim().is_empty() {
                anyhow::bail!(
                    "listen.advertise_host must be a non-empty dialable hostname (ADR 0034)"
                );
            }
        }
        Ok(())
    }

    /// Emit the effective configuration at startup.
    ///
    /// Safe to log in full with one exception, which is why `[enrollment]` is
    /// summarised by hand below rather than `Debug`-printed: TLS material is
    /// referenced by path (ADR 0020), but an inline `enrollment.token` is a
    /// live credential sitting in the config struct. Only the endpoint, the
    /// declared posture, and *which kind* of token source is configured are
    /// logged — never the secret, from either source (ADR 0037 §4).
    pub fn log_effective(&self) {
        tracing::info!(
            endpoint = %self.enrollment.endpoint,
            insecure = self.enrollment.insecure,
            token_source = self.enrollment.token_kind(),
            "enrollment configured; a missing cluster leaf will be obtained at startup"
        );
        tracing::info!(
            data_dir = %self.data_dir.display(),
            discovery_backend = self.discovery.backend.as_str(),
            discovery = ?self.discovery,
            heartbeat_interval = ?self.heartbeat_interval,
            reconnect_backoff_min = ?self.reconnect_backoff_min,
            reconnect_backoff_max = ?self.reconnect_backoff_max,
            shutdown_grace = ?self.shutdown_grace,
            capacity_overrides = ?self.capacity,
            reservation = ?self.reservation,
            labels = ?self.labels,
            executor = ?self.executor,
            pressure = ?self.pressure,
            image_cache = ?self.image_cache,
            telemetry = ?self.telemetry,
            service_addr = ?self.service_addr(),
            metrics_addr = ?self.metrics_addr,
            "effective agent configuration"
        );
    }
}

/// Shared startup arithmetic for the affinity-enabled Docker executor.
pub(crate) fn validate_cpu_capacity(
    capacity_cpu_millis: u64,
    physical_cores: usize,
) -> std::result::Result<(), String> {
    let physical_millis = u64::try_from(physical_cores)
        .unwrap_or(u64::MAX)
        .saturating_mul(1000);
    if capacity_cpu_millis > physical_millis {
        return Err(format!(
            "capacity.cpu_millis ({capacity_cpu_millis}) exceeds {physical_cores} physical cores ({physical_millis} mCPU)"
        ));
    }
    Ok(())
}

fn default_heartbeat_interval() -> Duration {
    Duration::from_secs(10)
}

fn default_backoff_min() -> Duration {
    Duration::from_millis(500)
}

fn default_backoff_max() -> Duration {
    Duration::from_secs(15)
}

fn default_shutdown_grace() -> Duration {
    Duration::from_secs(5 * 60)
}

fn default_reap_janitor_after() -> Duration {
    Duration::from_secs(24 * 60 * 60)
}

fn default_default_uid() -> u32 {
    65534
}

fn default_pids_limit() -> i64 {
    4096
}

fn default_whole_core_affinity() -> bool {
    true
}

fn default_disk_enforcement() -> DiskEnforcement {
    DiskEnforcement::Auto
}

fn default_disk_poll_interval() -> Duration {
    Duration::from_secs(30)
}

fn default_reservation_cpu_millis() -> u64 {
    1000
}

fn default_reservation_memory() -> ByteSize {
    ByteSize::from_gib(2)
}

fn default_reservation_disk() -> ByteSize {
    ByteSize::from_gib(20)
}

fn default_image_cache_ttl() -> Duration {
    Duration::from_secs(30 * 60)
}

fn default_max_concurrent_pulls() -> usize {
    2
}

fn default_metrics_interval() -> Duration {
    Duration::from_secs(10)
}

fn default_drain_force_after() -> Duration {
    Duration::from_secs(10 * 60)
}

fn default_log_eof_grace() -> Duration {
    Duration::from_secs(30)
}

fn default_segment_max() -> ByteSize {
    ByteSize::from_mib(32)
}

fn default_segment_max_age() -> Duration {
    Duration::from_secs(6 * 60 * 60)
}

fn default_live_retention() -> Duration {
    Duration::from_secs(72 * 60 * 60)
}

fn default_queue_depth() -> usize {
    1024
}

/// The documented default sink (docker-executor.md §8.3, §10): a single
/// filesystem sink consuming both streams under `<data_dir>/telemetry`
/// (`dir = None`).
fn default_sinks() -> Vec<SinkConfig> {
    vec![SinkConfig::Filesystem(FilesystemSinkConfig {
        kinds: vec![SinkKind::Metrics, SinkKind::Logs],
        retention: crate::telemetry::default_retention(),
        dir: None,
    })]
}

fn default_service_addr() -> SocketAddr {
    // Any interface, the agent's dedicated NodeService port. Dialability is the
    // advertise host's job (0.0.0.0 is never dialable), so binding wide here is
    // fine — the coordinator only ever reaches the advertised address.
    SocketAddr::from(([0, 0, 0, 0], 7073))
}

fn default_high_pct() -> u8 {
    85
}

fn default_critical_pct() -> u8 {
    95
}

/// Read and parse the config file, wrapping any I/O or deserialization
/// failure with the file path so the error names both the file and (via
/// `serde`'s own message) the offending key.
pub fn load(path: &Path) -> Result<Config> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("reading agent config {}", path.display()))?;
    let config: Config =
        toml::from_str(&raw).with_context(|| format!("reading agent config {}", path.display()))?;
    config
        .validate()
        .with_context(|| format!("validating agent config {}", path.display()))?;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn write_config(contents: &str) -> (tempfile::NamedTempFile, PathBuf) {
        let mut file = tempfile::NamedTempFile::new().expect("create temp file");
        file.write_all(contents.as_bytes())
            .expect("write temp file");
        let path = file.path().to_path_buf();
        (file, path)
    }

    /// A host reading with every dimension present, so a test exercising
    /// overrides is not at the mercy of the machine running it.
    fn detected(
        cpu_millis: u64,
        memory: ByteSize,
        disk: ByteSize,
    ) -> crate::capacity::DetectedCapacity {
        crate::capacity::DetectedCapacity {
            cpu_millis: Ok(cpu_millis),
            memory: Ok(memory.as_u64()),
            disk: Ok(disk.as_u64()),
        }
    }

    /// A generous host: 64 cores, 256 GiB, 4 TiB — bigger than every override
    /// in the fixtures below, so detection never limits them.
    fn big_host() -> crate::capacity::DetectedCapacity {
        detected(64_000, ByteSize::from_gib(256), ByteSize::from_tib(4))
    }

    const FULL_EXAMPLE: &str = r#"
data_dir = "/var/lib/coppice-agent"
metrics_addr = "127.0.0.1:9464"

heartbeat_interval = "5s"
reconnect_backoff_min = "250ms"
reconnect_backoff_max = "30s"
shutdown_grace = "10m"

[discovery]
backend = "static"

[discovery.static]
addrs = ["coord-1.example.com:7072", "coord-2.example.com:7072"]

[enrollment]
endpoint = "https://coord-1.example.com:7070"
token_path = "/etc/coppice/enroll-token"

[capacity]
cpu_millis   = 32000
memory     = "128GiB"
disk       = "1TiB"

[reservation]
cpu_millis = 2000
memory = "4GiB"
disk = "40GiB"

[labels]
zone = "us-east-1a"
pool = "batch"

[executor]
# Optional — omit to auto-discover the daemon (DOCKER_HOST env, then well-known sockets).
docker_host = "tcp://dockerd.internal:2375"
default_uid = 1000
pids_limit = 2048
reap_janitor_after = "1h"
whole_core_affinity = false
disk_enforcement = "poll"
disk_poll_interval = "5s"

[pressure]
high_pct = 80
critical_pct = 90

[image_cache]
ttl = "45m"
max_concurrent_pulls = 3

[telemetry]
metrics_interval = "5s"
drain_force_after = "15m"
log_eof_grace = "45s"
segment_max = "512MiB"
segment_max_age = "3h"
live_retention = "12h"
queue_depth = 2048

[telemetry.budget]
max_pct = 20
min_pct = 2.5

[telemetry.score]
running_weight = 5
failed_weight = 20
succeeded_weight = 0.5
half_life = "12h"
tail = "4MiB"

[[telemetry.sinks]]
type = "filesystem"
kinds = ["metrics", "logs"]
retention = "90m"
dir = "/var/lib/coppice-agent/telemetry"

[[telemetry.sinks]]
type = "filesystem"
kinds = ["logs"]
retention = "30m"

[listen]
addr = "0.0.0.0:7085"
advertise_host = "node-3.batch.example.com"
"#;

    /// The top-level scalars of a minimal config. Kept apart from the tables
    /// below so [`minimal_with`] can splice a fragment between them: TOML puts
    /// every bare key after a table header *inside* that table, so a test
    /// appending `heartbeat_interval = …` to a whole document would silently be
    /// testing a key of `[discovery]`.
    const MINIMAL_TOP: &str = r#"
data_dir = "/var/lib/coppice-agent"
"#;

    /// The required tables of a minimal config: a `[discovery]` section with
    /// one seed, and the `[enrollment]` table that is the only way an agent
    /// obtains its leaf (issue #127). No `[capacity]` — it is detected
    /// (deployment-story A3), and an absent section is the ordinary shape.
    const MINIMAL_TABLES: &str = r#"
[discovery]
backend = "static"

[discovery.static]
addrs = ["coord-1.example.com:7072"]

[enrollment]
endpoint = "https://coord-1.example.com:7070"
token_path = "/etc/coppice/enroll-token"
"#;

    /// A minimal config with `extra` (bare keys, tables, or both) spliced in
    /// between the scalars and the required tables.
    fn minimal_with(extra: &str) -> String {
        format!("{MINIMAL_TOP}\n{extra}\n{MINIMAL_TABLES}")
    }

    /// The host-packaging template (`deploy/examples/agent.toml`), the file
    /// cloud-init renders onto a real worker. Compiled in for the same reason
    /// the coordinator's is: a key renamed here must fail at review time, not
    /// as a `deny_unknown_fields` startup error on an instance.
    const DEPLOY_EXAMPLE: &str = include_str!("../../../deploy/examples/agent.toml");

    #[test]
    fn deploy_example_parses() {
        let (_guard, path) = write_config(DEPLOY_EXAMPLE);
        let config = load(&path).expect("deploy example should parse");

        assert_eq!(config.data_dir, PathBuf::from("/var/lib/coppice-agent"));
        config.enrollment.validate().expect("enrollment section");
        // `[listen]` is what makes job logs fetchable off-node (ADR 0034), and
        // an advertise host is mandatory once it is present.
        let listen = config
            .listen
            .as_ref()
            .expect("the example hosts NodeService");
        assert_eq!(listen.advertised_service_addr(), "AGENT_PRIVATE_DNS:7073");
        // Sized for a small instance: the default 20 GiB disk reservation
        // would swallow most of the demo's 30 GB root volume.
        assert_eq!(config.reservation.disk, ByteSize::from_gib(8));
    }

    /// `[preemption]` (ADR 0044 §6): absent is an ordinary node, present
    /// turns spot-only on, and an unknown key fail-stops.
    #[test]
    fn preemption_table_parses_and_defaults_off() {
        let (_guard, path) = write_config(&minimal_with(""));
        assert!(
            !load(&path)
                .expect("minimal parses")
                .preemption
                .preemptible_only
        );

        let (_guard, path) = write_config(&minimal_with("[preemption]\npreemptible_only = true\n"));
        assert!(load(&path).expect("parses").preemption.preemptible_only);

        let (_guard, path) = write_config(&minimal_with("[preemption]\nspot = true\n"));
        assert!(load(&path).is_err());
    }

    /// `interruption_source` (ADR 0044 §5): `none` by default, `aws-imds`
    /// with its endpoint override and cadence, anything else fail-stops.
    #[test]
    fn interruption_source_parses() {
        let (_guard, path) = write_config(&minimal_with(""));
        let config = load(&path).expect("minimal parses");
        assert_eq!(
            config.preemption.interruption_source,
            InterruptionSource::None
        );
        assert_eq!(config.preemption.imds_poll_interval, Duration::from_secs(5));

        let (_guard, path) = write_config(&minimal_with(
            "[preemption]\ninterruption_source = \"aws-imds\"\n\
             imds_endpoint = \"http://127.0.0.1:1338\"\nimds_poll_interval = \"1s\"\n",
        ));
        let preemption = load(&path).expect("parses").preemption;
        assert_eq!(preemption.interruption_source, InterruptionSource::AwsImds);
        assert_eq!(
            preemption.imds_endpoint.as_deref(),
            Some("http://127.0.0.1:1338")
        );
        assert_eq!(preemption.imds_poll_interval, Duration::from_secs(1));

        let (_guard, path) = write_config(&minimal_with(
            "[preemption]\ninterruption_source = \"gcp\"\n",
        ));
        assert!(load(&path).is_err());
    }

    #[test]
    fn full_example_parses() {
        let (_guard, path) = write_config(FULL_EXAMPLE);
        let config = load(&path).expect("full example should parse");

        assert_eq!(config.data_dir, PathBuf::from("/var/lib/coppice-agent"));
        assert_eq!(config.discovery.static_addrs().len(), 2);
        assert_eq!(config.heartbeat_interval, Duration::from_secs(5));
        assert_eq!(config.reconnect_backoff_min, Duration::from_millis(250));
        assert_eq!(config.reconnect_backoff_max, Duration::from_secs(30));
        assert_eq!(config.shutdown_grace, Duration::from_secs(600));
        // Every dimension is overridden here, so the settled vector is the
        // file's and the host's reading does not enter into it.
        let effective = config
            .effective_capacity(&big_host())
            .expect("overrides settle every dimension");
        assert_eq!(effective.capacity.cpu_millis, 32000);
        assert_eq!(effective.advertised.cpu_millis, 30000);
        assert_eq!(effective.advertised.memory, ByteSize::from_gib(124));
        assert_eq!(
            config.labels.get("zone").map(String::as_str),
            Some("us-east-1a")
        );
        assert_eq!(
            config.executor.reap_janitor_after,
            Duration::from_secs(3600)
        );
        assert_eq!(
            config.executor.docker_host.as_deref(),
            Some("tcp://dockerd.internal:2375")
        );
        assert_eq!(config.executor.default_uid, 1000);
        assert_eq!(config.executor.pids_limit, 2048);
        assert!(!config.executor.whole_core_affinity);
        assert_eq!(config.executor.disk_enforcement, DiskEnforcement::Poll);
        assert_eq!(config.executor.disk_poll_interval, Duration::from_secs(5));
        assert_eq!(config.pressure.high_pct, 80);
        assert_eq!(config.pressure.critical_pct, 90);
        assert_eq!(config.image_cache.ttl, Duration::from_secs(45 * 60));
        assert_eq!(config.image_cache.max_concurrent_pulls, 3);
        assert_eq!(config.telemetry.metrics_interval, Duration::from_secs(5));
        assert_eq!(
            config.telemetry.drain_force_after,
            Duration::from_secs(15 * 60)
        );
        assert_eq!(config.telemetry.log_eof_grace, Duration::from_secs(45));
        assert_eq!(config.telemetry.segment_max, ByteSize::from_mib(512));
        assert_eq!(
            config.telemetry.budget,
            BudgetConfig {
                max_pct: 20.0,
                min_pct: 2.5
            }
        );
        assert_eq!(
            config.telemetry.score,
            ScoreConfig {
                running_weight: 5.0,
                failed_weight: 20.0,
                succeeded_weight: 0.5,
                half_life: Duration::from_secs(12 * 60 * 60),
                tail: ByteSize::from_mib(4),
            }
        );
        assert_eq!(
            config.telemetry.segment_max_age,
            Duration::from_secs(3 * 60 * 60)
        );
        assert_eq!(
            config.telemetry.live_retention,
            Duration::from_secs(12 * 60 * 60)
        );
        assert_eq!(config.telemetry.queue_depth, 2048);
        assert_eq!(
            config.telemetry.sinks,
            vec![
                SinkConfig::Filesystem(FilesystemSinkConfig {
                    kinds: vec![SinkKind::Metrics, SinkKind::Logs],
                    retention: Duration::from_secs(90 * 60),
                    dir: Some(PathBuf::from("/var/lib/coppice-agent/telemetry")),
                }),
                SinkConfig::Filesystem(FilesystemSinkConfig {
                    kinds: vec![SinkKind::Logs],
                    retention: Duration::from_secs(30 * 60),
                    dir: None,
                }),
            ]
        );
        // The `[listen]` table advertises the derived `service_addr`: the
        // advertise host combined with the bind port (ADR 0034).
        let listen = config.listen.as_ref().expect("listen table present");
        assert_eq!(listen.addr, "0.0.0.0:7085".parse().unwrap());
        assert_eq!(listen.advertise_host, "node-3.batch.example.com");
        assert_eq!(
            config.service_addr().as_deref(),
            Some("node-3.batch.example.com:7085")
        );
        // The optional Prometheus scrape address (issue #46).
        assert_eq!(config.metrics_addr, Some("127.0.0.1:9464".parse().unwrap()));
    }

    #[test]
    fn absent_listen_table_advertises_nothing() {
        let (_guard, path) = write_config(&minimal_with(""));
        let config = load(&path).expect("minimal example should parse");
        assert!(
            config.listen.is_none(),
            "no [listen] table ⇒ no hosted service"
        );
        assert_eq!(config.service_addr(), None, "nothing advertised");
        // No `metrics_addr` ⇒ no metrics server (issue #46).
        assert_eq!(config.metrics_addr, None, "no metrics server");
    }

    #[test]
    fn listen_addr_defaults_when_only_advertise_host_given() {
        let toml = minimal_with("[listen]\nadvertise_host = \"agent.internal\"\n");
        let (_guard, path) = write_config(&toml);
        let config = load(&path).expect("advertise_host alone should parse");
        let listen = config.listen.as_ref().expect("listen table present");
        assert_eq!(listen.addr, default_service_addr());
        // The advertised address composes the host with the default bind port.
        assert_eq!(
            config.service_addr().as_deref(),
            Some("agent.internal:7073")
        );
    }

    #[test]
    fn listen_table_without_advertise_host_is_rejected() {
        // `advertise_host` has no default (0.0.0.0 binds are never dialable), so
        // an operator enabling the listener must supply it — serde fail-stops.
        let toml = minimal_with("[listen]\naddr = \"0.0.0.0:7073\"\n");
        let (_guard, path) = write_config(&toml);
        assert!(
            load(&path).is_err(),
            "a [listen] table without advertise_host must fail"
        );
    }

    #[test]
    fn empty_advertise_host_is_a_config_error() {
        let toml = minimal_with("[listen]\nadvertise_host = \"\"\n");
        let (_guard, path) = write_config(&toml);
        let err = load(&path).expect_err("an empty advertise_host should be rejected");
        assert!(format!("{err:#}").contains("listen.advertise_host"));
    }

    #[test]
    fn unknown_key_in_listen_table_is_rejected() {
        let toml = minimal_with("[listen]\nadvertise_host = \"a\"\naddrr = \"0.0.0.0:7073\"\n");
        let (_guard, path) = write_config(&toml);
        let err = load(&path).expect_err("typo'd listen key should fail");
        assert!(format!("{err:#}").contains("addrr"));
    }

    #[test]
    fn minimal_example_applies_defaults() {
        let (_guard, path) = write_config(&minimal_with(""));
        let config = load(&path).expect("minimal example should parse");

        assert_eq!(config.heartbeat_interval, default_heartbeat_interval());
        assert_eq!(config.reconnect_backoff_min, default_backoff_min());
        assert_eq!(config.reconnect_backoff_max, default_backoff_max());
        // Five minutes of drain (ADR 0041), with no `shutdown_grace` written.
        assert_eq!(config.shutdown_grace, default_shutdown_grace());
        assert_eq!(config.shutdown_grace, Duration::from_secs(5 * 60));
        assert!(config.labels.is_empty());
        assert_eq!(
            config.executor.reap_janitor_after,
            default_reap_janitor_after()
        );
        assert_eq!(
            config.executor.reap_janitor_after,
            Duration::from_secs(24 * 60 * 60)
        );
        assert_eq!(config.executor.docker_host, None);
        assert_eq!(config.executor.default_uid, 65534);
        assert_eq!(config.executor.pids_limit, 4096);
        assert!(config.executor.whole_core_affinity);
        assert_eq!(config.executor.disk_enforcement, DiskEnforcement::Auto);
        assert_eq!(
            config.executor.disk_poll_interval,
            default_disk_poll_interval()
        );
        assert_eq!(config.executor.disk_poll_interval, Duration::from_secs(30));
        assert_eq!(config.reservation.cpu_millis, 1000);
        assert_eq!(config.reservation.memory, ByteSize::from_gib(2));
        assert_eq!(config.reservation.disk, ByteSize::from_gib(20));
        // No `[capacity]` at all: every dimension comes from detection, and
        // only the reservation is subtracted.
        let effective = config
            .effective_capacity(&detected(
                8000,
                ByteSize::from_gib(16),
                ByteSize::from_gib(100),
            ))
            .expect("detection settles every dimension");
        assert_eq!(effective.capacity.cpu_millis, 8000);
        assert_eq!(effective.advertised.cpu_millis, 7000);
        assert_eq!(effective.advertised.memory, ByteSize::from_gib(14));
        assert_eq!(effective.advertised.disk, ByteSize::from_gib(80));
        assert_eq!(config.pressure.high_pct, 85);
        assert_eq!(config.pressure.critical_pct, 95);
        assert_eq!(config.image_cache.ttl, default_image_cache_ttl());
        assert_eq!(config.image_cache.ttl, Duration::from_secs(30 * 60));
        assert_eq!(
            config.image_cache.max_concurrent_pulls,
            default_max_concurrent_pulls()
        );
        assert_eq!(config.image_cache.max_concurrent_pulls, 2);
        // An omitted `[telemetry]` table yields every default, including the
        // single documented filesystem sink over both streams.
        assert_eq!(
            config.telemetry.metrics_interval,
            default_metrics_interval()
        );
        assert_eq!(config.telemetry.metrics_interval, Duration::from_secs(10));
        assert_eq!(
            config.telemetry.drain_force_after,
            default_drain_force_after()
        );
        assert_eq!(
            config.telemetry.drain_force_after,
            Duration::from_secs(10 * 60)
        );
        assert_eq!(config.telemetry.log_eof_grace, Duration::from_secs(30));
        assert_eq!(config.telemetry.segment_max, default_segment_max());
        assert_eq!(config.telemetry.segment_max, ByteSize::from_mib(32));
        assert_eq!(config.telemetry.segment_max_age, default_segment_max_age());
        assert_eq!(
            config.telemetry.segment_max_age,
            Duration::from_secs(6 * 60 * 60)
        );
        assert_eq!(config.telemetry.live_retention, default_live_retention());
        assert_eq!(
            config.telemetry.live_retention,
            Duration::from_secs(72 * 60 * 60)
        );
        assert_eq!(config.telemetry.queue_depth, default_queue_depth());
        assert_eq!(config.telemetry.queue_depth, 1024);
        assert_eq!(config.telemetry.sinks, default_sinks());
        assert_eq!(
            config.telemetry.sinks,
            vec![SinkConfig::Filesystem(FilesystemSinkConfig {
                kinds: vec![SinkKind::Metrics, SinkKind::Logs],
                retention: Duration::from_secs(72 * 60 * 60),
                dir: None,
            })]
        );
    }

    #[test]
    fn unknown_key_fails_naming_the_key() {
        let bad = minimal_with("heatbeat_interval = \"10s\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("typo'd key should fail");
        let message = format!("{err:#}");
        assert!(
            message.contains("heatbeat_interval"),
            "error should name the offending key, got: {message}"
        );
    }

    #[test]
    fn a_zero_shutdown_grace_is_rejected() {
        // A drain that may not wait at all is a mistake, not a posture: the
        // way to say "kill it now" is SIGKILL, not a zero window (ADR 0041).
        let bad = minimal_with("shutdown_grace = \"0s\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero shutdown_grace must fail");
        assert!(format!("{err:#}").contains("shutdown_grace"), "{err:#}");
    }

    #[test]
    fn raw_integer_duration_is_rejected() {
        let bad = minimal_with("heartbeat_interval = 10\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("unlabelled duration should fail");
        assert!(!format!("{err:#}").is_empty());
    }

    #[test]
    fn a_node_id_key_is_an_unknown_field() {
        // Identity is self-minted (A1); `deny_unknown_fields` rejects the key
        // like any other typo.
        let bad = minimal_with("node_id = \"node-5f0e6e6a-9c2a-4b8e-9a2b-1f4b6c8d9e10\"");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a configured node_id must fail (A1)");
        assert!(format!("{err:#}").contains("node_id"), "{err:#}");
    }

    #[test]
    fn an_empty_static_seed_list_is_a_config_error() {
        // Valid for a coordinator (it may be joined), never for an agent: with
        // no seeds there is nothing to dial, ever (issue #48).
        let bad = MINIMAL_TABLES.replace("addrs = [\"coord-1.example.com:7072\"]", "addrs = []");
        let (_guard, path) = write_config(&format!("{MINIMAL_TOP}\n{bad}"));
        let err = load(&path).expect_err("an agent with no seeds must fail at load");
        let message = format!("{err:#}");
        assert!(message.contains("addrs"), "{message}");
    }

    /// The machine plane is derived from `data_dir` alone, so the old `[tls]`
    /// trio is not ignored — it fails the load, naming the section (#127).
    #[test]
    fn an_obsolete_tls_section_is_rejected() {
        let (_guard, path) = write_config(&minimal_with(
            "[tls]\ncert_path = \"a\"\nkey_path = \"b\"\nca_path = \"c\"",
        ));
        let err = load(&path).expect_err("[tls] is no longer a configurable section");
        let message = format!("{err:#}");
        assert!(
            message.contains("tls"),
            "error names the section: {message}"
        );
    }

    /// Enrollment is the only way a leaf reaches a worker, so an agent config
    /// without the table cannot start (#127).
    #[test]
    fn a_missing_enrollment_section_is_rejected() {
        let without = MINIMAL_TABLES
            .split("[enrollment]")
            .next()
            .expect("the fixture has an [enrollment] table");
        let (_guard, path) = write_config(&format!("{MINIMAL_TOP}\n{without}"));
        let err = load(&path).expect_err("[enrollment] is required");
        let message = format!("{err:#}");
        assert!(
            message.contains("enrollment"),
            "error names the section: {message}"
        );
    }

    /// Machine-plane material is named nowhere in the file: it is exactly the
    /// fixed layout under `data_dir` (#127).
    #[test]
    fn tls_paths_are_the_fixed_layout_under_the_data_dir() {
        let (_guard, path) = write_config(&minimal_with(""));
        let config = load(&path).expect("minimal config parses");
        let paths = config.tls_paths();
        assert_eq!(
            paths.cert,
            PathBuf::from("/var/lib/coppice-agent/pki/node.crt")
        );
        assert_eq!(
            paths.key,
            PathBuf::from("/var/lib/coppice-agent/pki/node.key")
        );
        assert_eq!(paths.ca, PathBuf::from("/var/lib/coppice-agent/pki/ca.crt"));
    }

    #[test]
    fn a_missing_discovery_section_is_rejected() {
        let bad = format!(
            "{MINIMAL_TOP}\n[enrollment]\nendpoint = \"https://coord-1.example.com:7070\"\n\
             token_path = \"/etc/coppice/enroll-token\"\n"
        );
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("[discovery] is required");
        assert!(format!("{err:#}").contains("discovery"));
    }

    #[test]
    fn the_dns_backend_is_accepted() {
        // Nothing about the agent's use of discovery is static-only: a name
        // resolved per reconnect is the point (ADR 0037 §2).
        let toml = format!(
            "{MINIMAL_TOP}\n[discovery]\nbackend = \"dns\"\n\n[discovery.dns]\n\
             name = \"coordinators.example.com\"\nport = 7072\n\n\
             [enrollment]\nendpoint = \"https://coord-1.example.com:7070\"\n\
             token_path = \"/etc/coppice/enroll-token\"\n"
        );
        let (_guard, path) = write_config(&toml);
        let config = load(&path).expect("a dns backend is valid for an agent");
        assert_eq!(
            config.discovery.backend,
            coppice_discovery::BackendKind::Dns
        );
        // The empty-seed rule is a static-backend rule only; a dns section that
        // resolves nothing today may resolve something on the next reconnect.
        assert!(config.discovery.static_addrs().is_empty());
    }

    #[test]
    fn an_absent_capacity_section_takes_the_host() {
        let (_guard, path) = write_config(&minimal_with(""));
        let config = load(&path).expect("no [capacity] is the ordinary shape (A3)");
        assert_eq!(config.capacity.cpu_millis, None);
        let effective = config
            .effective_capacity(&detected(
                4000,
                ByteSize::from_gib(8),
                ByteSize::from_gib(50),
            ))
            .expect("detection alone settles capacity");
        assert_eq!(effective.capacity.cpu_millis, 4000);
        assert_eq!(effective.capacity.memory, ByteSize::from_gib(8));
        assert_eq!(effective.capacity.disk, ByteSize::from_gib(50));
    }

    #[test]
    fn a_partial_override_beats_detection_on_that_dimension_only() {
        let toml = minimal_with("[capacity]\nmemory = \"64GiB\"\n");
        let (_guard, path) = write_config(&toml);
        let config = load(&path).expect("a one-key [capacity] is valid");
        let effective = config
            .effective_capacity(&detected(
                4000,
                ByteSize::from_gib(8),
                ByteSize::from_gib(50),
            ))
            .expect("settles");
        assert_eq!(
            effective.capacity.memory,
            ByteSize::from_gib(64),
            "override"
        );
        assert_eq!(effective.capacity.cpu_millis, 4000, "detected");
        assert_eq!(effective.capacity.disk, ByteSize::from_gib(50), "detected");
    }

    #[test]
    fn an_override_for_an_undetectable_dimension_keeps_startup_alive() {
        let toml = minimal_with("[capacity]\ndisk = \"200GiB\"\n");
        let (_guard, path) = write_config(&toml);
        let config = load(&path).expect("parse");
        let mut host = detected(4000, ByteSize::from_gib(8), ByteSize::from_gib(50));
        host.disk = Err(crate::capacity::DetectError {
            dimension: "capacity.disk",
            reason: "statvfs failed".to_string(),
        });
        let effective = config.effective_capacity(&host).expect("the override wins");
        assert_eq!(effective.capacity.disk, ByteSize::from_gib(200));

        // …and without the override, the same host fails startup naming the
        // dimension the operator would set.
        let (_guard, path) = write_config(&minimal_with(""));
        let bare = load(&path).expect("parse");
        let err = bare
            .effective_capacity(&host)
            .expect_err("no reading and no override is fatal");
        assert!(format!("{err:#}").contains("capacity.disk"), "{err:#}");
    }

    #[test]
    fn reservation_must_be_strictly_less_than_the_settled_capacity() {
        // The check moved to `effective_capacity`: config alone no longer knows
        // what the host has.
        let toml = minimal_with("[capacity]\ncpu_millis = 1000\n");
        let (_guard, path) = write_config(&toml);
        let config = load(&path).expect("a config is not rejected on this at load");
        let err = config
            .effective_capacity(&big_host())
            .expect_err("reservation equal to capacity must fail");
        assert!(
            format!("{err:#}").contains("reservation.cpu_millis"),
            "{err:#}"
        );
    }

    #[test]
    fn a_cpu_override_beyond_the_host_is_oversubscription_not_an_error() {
        // The rule `validate_cpu_capacity` states is enforced where it is
        // load-bearing — whole-core affinity, against the daemon's real
        // topology (§6.3). Here it can only mean the operator asked for more
        // CPU than the host reports, which is a deliberate posture, so the
        // settled vector is the one written and the mismatch is a warning.
        let toml = minimal_with("[capacity]\ncpu_millis = 32000\n");
        let (_guard, path) = write_config(&toml);
        let config = load(&path).expect("parse");
        let effective = config
            .effective_capacity(&detected(
                8000,
                ByteSize::from_gib(8),
                ByteSize::from_gib(50),
            ))
            .expect("oversubscription settles");
        assert_eq!(effective.capacity.cpu_millis, 32_000);
    }

    #[test]
    fn unknown_key_in_capacity_table_is_rejected() {
        let bad = minimal_with("[capacity]\ncpu_milis = 8000\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("typo'd capacity key should fail");
        assert!(format!("{err:#}").contains("cpu_milis"));
    }

    #[test]
    fn unknown_key_in_executor_table_is_rejected() {
        let bad = minimal_with("[executor]\nreap_janitor_afterr = \"1h\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("typo'd executor key should fail");
        let message = format!("{err:#}");
        assert!(
            message.contains("reap_janitor_afterr"),
            "error should name the offending key, got: {message}"
        );
    }

    #[test]
    fn labels_iterate_in_canonical_key_order() {
        let (_guard, path) = write_config(FULL_EXAMPLE);
        let config = load(&path).expect("parse");
        let keys: Vec<&String> = config.labels.keys().collect();
        assert_eq!(keys, vec!["pool", "zone"]);
    }

    #[test]
    fn root_default_uid_is_a_config_error() {
        let bad = minimal_with("[executor]\ndefault_uid = 0\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("UID 0 should be rejected");
        let message = format!("{err:#}");
        assert!(
            message.contains("default_uid"),
            "error should name the offending key, got: {message}"
        );
    }

    #[test]
    fn non_positive_pids_limit_is_a_config_error() {
        let bad = minimal_with("[executor]\npids_limit = 0\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("pids_limit 0 should be rejected");
        let message = format!("{err:#}");
        assert!(
            message.contains("pids_limit"),
            "error should name the offending key, got: {message}"
        );
    }

    #[test]
    fn pressure_high_at_least_critical_is_a_config_error() {
        let bad = minimal_with("[pressure]\nhigh_pct = 95\ncritical_pct = 95\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("high_pct == critical_pct should be rejected");
        let message = format!("{err:#}");
        assert!(
            message.contains("high_pct") && message.contains("critical_pct"),
            "error should name the pressure thresholds, got: {message}"
        );
    }

    #[test]
    fn pressure_zero_high_is_a_config_error() {
        let bad = minimal_with("[pressure]\nhigh_pct = 0\ncritical_pct = 95\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("high_pct 0 should be rejected");
        assert!(format!("{err:#}").contains("high_pct"));
    }

    #[test]
    fn pressure_critical_over_100_is_a_config_error() {
        let bad = minimal_with("[pressure]\nhigh_pct = 85\ncritical_pct = 101\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("critical_pct > 100 should be rejected");
        assert!(format!("{err:#}").contains("critical_pct"));
    }

    #[test]
    fn unknown_key_in_pressure_table_is_rejected() {
        let bad = minimal_with("[pressure]\nhigh_pctt = 85\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("typo'd pressure key should fail");
        let message = format!("{err:#}");
        assert!(
            message.contains("high_pctt"),
            "error should name the offending key, got: {message}"
        );
    }

    #[test]
    fn disk_enforcement_parses_all_three_variants() {
        for (raw, expected) in [
            ("auto", DiskEnforcement::Auto),
            ("quota", DiskEnforcement::Quota),
            ("poll", DiskEnforcement::Poll),
        ] {
            let toml = minimal_with(&format!("[executor]\ndisk_enforcement = \"{raw}\"\n"));
            let (_guard, path) = write_config(&toml);
            let config = load(&path).unwrap_or_else(|e| panic!("{raw:?} should parse: {e:#}"));
            assert_eq!(config.executor.disk_enforcement, expected);
        }
    }

    #[test]
    fn unknown_disk_enforcement_variant_is_rejected() {
        let bad = minimal_with("[executor]\ndisk_enforcement = \"native\"\n");
        let (_guard, path) = write_config(&bad);
        assert!(load(&path).is_err(), "an unknown strategy name must fail");
    }

    #[test]
    fn zero_disk_poll_interval_is_a_config_error() {
        let bad = minimal_with("[executor]\ndisk_poll_interval = \"0s\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero poll interval should be rejected");
        let message = format!("{err:#}");
        assert!(
            message.contains("disk_poll_interval"),
            "error should name the offending key, got: {message}"
        );
    }

    #[test]
    fn zero_image_cache_ttl_is_a_config_error() {
        let bad = minimal_with("[image_cache]\nttl = \"0s\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero cache TTL should be rejected");
        let message = format!("{err:#}");
        assert!(
            message.contains("image_cache.ttl"),
            "error should name the offending key, got: {message}"
        );
    }

    #[test]
    fn zero_max_concurrent_pulls_is_a_config_error() {
        let bad = minimal_with("[image_cache]\nmax_concurrent_pulls = 0\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero concurrent-pull limit should be rejected");
        let message = format!("{err:#}");
        assert!(
            message.contains("image_cache.max_concurrent_pulls"),
            "error should name the offending key, got: {message}"
        );
    }

    #[test]
    fn unknown_key_in_image_cache_table_is_rejected() {
        let bad = minimal_with("[image_cache]\nttll = \"30m\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("typo'd image_cache key should fail");
        assert!(format!("{err:#}").contains("ttll"));
    }

    #[test]
    fn unknown_key_in_executor_table_still_rejected_with_new_fields() {
        let bad = minimal_with("[executor]\ndocker_hostt = \"x\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("typo'd executor key should fail");
        assert!(format!("{err:#}").contains("docker_hostt"));
    }

    #[test]
    fn unknown_key_in_telemetry_table_is_rejected() {
        let bad = minimal_with("[telemetry]\nmetrics_intervall = \"10s\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("typo'd telemetry key should fail");
        let message = format!("{err:#}");
        assert!(
            message.contains("metrics_intervall"),
            "error should name the offending key, got: {message}"
        );
    }

    #[test]
    fn raw_integer_telemetry_duration_is_rejected() {
        let bad = minimal_with("[telemetry]\nmetrics_interval = 10\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a bare integer duration should fail");
        assert!(!format!("{err:#}").is_empty());
    }

    #[test]
    fn zero_metrics_interval_is_a_config_error() {
        let bad = minimal_with("[telemetry]\nmetrics_interval = \"0s\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero metrics interval should be rejected");
        assert!(format!("{err:#}").contains("telemetry.metrics_interval"));
    }

    #[test]
    fn zero_drain_force_after_is_a_config_error() {
        let bad = minimal_with("[telemetry]\ndrain_force_after = \"0s\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero drain backstop should be rejected");
        assert!(format!("{err:#}").contains("telemetry.drain_force_after"));
    }

    #[test]
    fn zero_log_eof_grace_is_a_config_error() {
        let bad = minimal_with("[telemetry]\nlog_eof_grace = \"0s\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero EOF grace should be rejected");
        assert!(format!("{err:#}").contains("telemetry.log_eof_grace"));
    }

    #[test]
    fn log_eof_grace_must_sit_below_the_drain_backstop() {
        let bad =
            minimal_with("[telemetry]\nlog_eof_grace = \"10m\"\ndrain_force_after = \"10m\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a grace reaching the backstop should be rejected");
        assert!(format!("{err:#}").contains("telemetry.log_eof_grace"));
    }

    #[test]
    fn zero_segment_max_is_a_config_error() {
        let bad = minimal_with("[telemetry]\nsegment_max = \"0B\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero segment bound should be rejected");
        assert!(format!("{err:#}").contains("telemetry.segment_max"));
    }

    #[test]
    fn zero_segment_max_age_is_a_config_error() {
        let bad = minimal_with("[telemetry]\nsegment_max_age = \"0s\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero segment age should be rejected");
        assert!(format!("{err:#}").contains("telemetry.segment_max_age"));
    }

    #[test]
    fn zero_live_retention_is_a_config_error() {
        let bad = minimal_with("[telemetry]\nlive_retention = \"0s\"\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero live retention should be rejected");
        assert!(format!("{err:#}").contains("telemetry.live_retention"));
    }

    #[test]
    fn zero_queue_depth_is_a_config_error() {
        let bad = minimal_with("[telemetry]\nqueue_depth = 0\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a zero queue depth should be rejected");
        assert!(format!("{err:#}").contains("telemetry.queue_depth"));
    }

    #[test]
    fn empty_sinks_array_is_accepted() {
        // An operator may deliberately disable job telemetry by configuring no
        // sinks: an explicit empty array is valid.
        let toml = minimal_with("[telemetry]\nsinks = []\n");
        let (_guard, path) = write_config(&toml);
        let config = load(&path).expect("an empty sinks array should be accepted");
        assert!(config.telemetry.sinks.is_empty());
    }

    #[test]
    fn invalid_sink_entry_is_rejected_through_config_validate() {
        // An empty `kinds` list is shape-valid but meaning-invalid; the delegation
        // to `SinkConfig::validate` must surface it through `Config::validate`.
        let bad = minimal_with("[[telemetry.sinks]]\ntype = \"filesystem\"\nkinds = []\n");
        let (_guard, path) = write_config(&bad);
        let err = load(&path).expect_err("a sink with empty kinds should be rejected");
        assert!(format!("{err:#}").contains("kinds"));
    }
}
