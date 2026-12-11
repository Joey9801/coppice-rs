# Configuration

Coppice is configured through two mechanisms with a bright line between them,
decided in [ADR 0020](../decisions/0020-node-config-vs-replicated-policy.md):

1. **A node configuration file** — one TOML file per process, read once at
   startup. Holds everything that is legitimately per-node: addresses, paths,
   tuning, telemetry.
2. **Replicated cluster policy** — held in the Raft state machine, changed
   via `coppice-cli policy …` commands, identical on every replica by
   construction. Holds everything that replicas must agree on.

The litmus test for any new knob: *would replicated state, scheduling, or
fencing diverge if two replicas disagreed on it?* → policy. *Could a canary
node want a different value than its peers?* → config file.

## Which mechanism owns what

| Setting | Where |
| --- | --- |
| Listen/advertise addresses, ports | config file |
| Data directory | config file (the raft node id is *not* config: minted at init and read from the disk stamp, [ADR 0025](../decisions/0025-self-minted-coordinator-identity.md)) |
| Client-listener TLS paths (`[client_tls]`); enrollment token path and endpoint | config file (machine-plane TLS material is cluster-owned at a fixed path — not configurable) |
| History sink mode (`[history]`) | config file (declares *how* history is retained; the TTL it retains against is policy — [ADR 0012](../decisions/0012-data-retention.md)) |
| Discovery backend and `cluster_size` | config file (seed-only; consulted before replicated state is reachable — [ADR 0037](../decisions/0037-coordinator-discovery-and-self-converging-membership.md)) |
| Enrollment tokens (hashes), issued-identity revocations | replicated policy (ADR 0037) |
| SSO issuer, client id, audience | config file |
| Log level/format, OTLP endpoint, metrics address | config file |
| Raft election timeout, Raft heartbeat interval, snapshot thresholds | config file (liveness-only; safe to vary per node) |
| Quota-entity tree, soft quotas, cost weights | replicated policy |
| Decay policy (tick, λ — the "half-life"), penalty exponent | replicated policy ([ADR 0019](../decisions/0019-deterministic-quota-arithmetic.md)) |
| Priority-multiplier table | replicated policy |
| Data-retention windows | replicated policy ([ADR 0012](../decisions/0012-data-retention.md)) |
| Preemptibility discount, preemption-notice floor and cap; a quota entity's preemption switch | replicated policy ([ADR 0044](../decisions/0044-job-preemption-and-spot-capacity.md)) |
| Agent-liveness / allocation-lost deadlines (fencing inputs) | replicated policy |
| SSO role/group → authorization mappings (role bindings) | replicated policy ([ADR 0023](../decisions/0023-scoped-role-bindings.md)) |
| OIDC groups-claim name | replicated policy (interpretation of a token decides who is an admin — [ADR 0022](../decisions/0022-oidc-identity-and-authentication.md)) |

If a setting seems to belong to both, it probably splits the way SSO does:
the *connection* parameters are node config, the *meaning* (who is an admin)
is policy.

## The config file

One file per binary, passed explicitly:

```
coppice coordinator --config /etc/coppice/coordinator.toml
coppice agent       --config /etc/coppice/agent.toml
```

Conventions (all from ADR 0020):

- **Unknown keys are startup errors.** A typo fail-stops with the key named.
- **Durations and sizes are strings** — `"1500ms"`, `"24h"`, `"512MiB"`.
  Unlabelled numbers are rejected for both: a size needs a unit suffix, and
  an operator who writes `memory = 34359738368` gets a startup error naming
  the key rather than a value nobody can check by eye. Sizes accept IEC
  (`KiB`/`MiB`/`GiB`/`TiB`/`PiB`/`EiB`, powers of 1024) and SI (`KB`/`MB`/
  `GB`/`TB`/`PB`/`EB`, powers of 1000) suffixes, case-insensitively, with an optional
  fraction — `"1.5GiB"`, rounded up to the next whole byte. Bit units
  (`"10Mbit"`) are refused rather than converted. Sizes are always *reported*
  back in IEC.
- **No inline secrets, ever** — the file holds *paths* to key material, so
  the file itself is safe to commit to config management, diff, and attach
  to support bundles.
- **Precedence:** CLI flags > file > built-in defaults. The daemon's only
  flag is `--config` — startup intent is derived from the data directory
  ([ADR 0037](../decisions/0037-coordinator-discovery-and-self-converging-membership.md)).
  There is no environment-variable layer.
- **No hot reload of the config file.** Changes take effect on restart;
  coordinator restarts are designed to be cheap (rolling restart with
  learner catch-up). The one deliberate exception is key material: the
  cluster-owned machine-plane files at `<data_dir>/pki` and the
  `[client_tls]` paths both reload without restart (mtime watch, or SIGHUP
  to force — ADR 0037), so certificate rotation never recycles processes.
- The effective configuration is logged in full at startup.

**Machine-plane material is not configured.** The leaf served on the raft
and agent-gateway listeners, and each node's client identity toward peers,
is entirely cluster-owned and always lives at the fixed layout
`<data_dir>/pki/{node.crt,node.key,ca.crt}`, written by formation,
enrollment, renewal and re-rooting (issue #127). There is no `[tls]` table
and no externally provisioned mode for it — see the amendments to
[ADR 0020](../decisions/0020-node-config-vs-replicated-policy.md) and
[ADR 0037](../decisions/0037-coordinator-discovery-and-self-converging-membership.md).
This is separate from `[client_tls]` below, the user-facing HTTP
listener's serving certificate, which does support an externally issued
cert, a TLS-terminating load balancer, or explicit `insecure = true`.

### Annotated coordinator example

```toml
# /etc/coppice/coordinator.toml
#
# Node-local configuration only. Cluster-wide behaviour — quotas, decay,
# retention, authorization — is replicated policy: see `coppice-cli policy`.

# Operator-chosen *logical* cluster name (a uuid is a convenient choice),
# identical in every replica's file; probing and joining match on it.
# Deliberately distinct from the history id, which `init` mints at
# formation and stamps into data directories to name one raft history —
# a wiped-and-re-formed cluster keeps this cluster_id but gets a new
# history id, so stale volumes fail-stop (ADRs 0016/0037). Typed string
# form per ADR 0024.
cluster_id = "cluster-6fa1e2c4-9b0d-4c1e-8f6a-2d3b5a7c9e01"
data_dir = "/var/lib/coppice"

[discovery]
# Seed-only: feeds first-dial and admin tooling; authoritative addresses
# live in replicated membership (ADR 0037). Backends: static | dns |
# file | ec2-asg — exactly one backend table, matching `backend`. The
# section and its table are required, `static` included: with no seeds,
# write an explicit `[discovery.static]` with `addrs = []`.
backend = "dns"
cluster_size = 3            # intended voter count (removal + `formed` gates)
removal_grace = "120s"       # evidence-gated voter removal (ADR 0037 §7); shorten
                              # only if your network's flap tolerance is tighter
                              # than the default — too short folds out a merely
                              # slow voter, not a dead one
learner_expiry = "1h"         # stale-learner GC (ADR 0037 §7); shorten for fast
                              # instance churn so abandoned learner seats and
                              # their machine-identity bindings don't linger
[discovery.dns]
name = "coord.batch.example.com"
port = 7071

[listen]
client_addr = "0.0.0.0:7070"    # user/CLI API
raft_addr   = "0.0.0.0:7071"    # coordinator peer traffic
agent_addr  = "0.0.0.0:7072"    # agent heartbeats and reports
# What peers and agents dial. Optional (ADR 0037 §2): when unset it resolves
# via explicit value ▸ the system hostname ▸ the local address of the default
# route, so a fleet can ship one byte-identical config artifact.
advertise_host = "coord-3.batch.example.com"
# Names this node's leaf must also serve, without advertising them: DNS names
# or IP literals, no port. SANs only — membership and discovery still carry
# `advertise_host` alone. For a TCP pass-through load balancer in front of
# the agent listener, which cannot substitute its own certificate, so the
# coordinator behind it terminates TLS for the balancer's name. Renewal
# treats the configured names as a floor, so adding one here and restarting
# re-issues the leaf to cover it.
extra_sans = ["agents.batch.example.com"]
# The local admin socket (ADR 0037 §3): where `coppice coordinator init` and
# `admin issue-operator-cert` are served. Optional; defaults to
# `<data_dir>/admin.sock`, whose directory the daemon tightens to owner-only
# at bind — being able to open the socket IS the authorization for the verbs
# it carries. An explicitly configured directory is verified instead of
# chmodded: it must be owned by the daemon's user with mode 0700 or the bind
# is refused (systemd: RuntimeDirectory=coppice RuntimeDirectoryMode=0700).
admin_socket = "/run/coppice/admin.sock"

[raft]
# Liveness tuning only — never affects safety. The defaults are right for
# ordinary datacenter networks; you almost certainly should not touch this.
election_timeout   = "1500ms"
heartbeat_interval = "300ms"
rpc_timeout        = "1s"       # per-request timeout for peer RPCs
snapshot_log_entries = 50_000
# Post-snapshot log entries kept before purge (ADR 0017); a fresh learner
# beyond this window resyncs via streaming snapshot install (ADR 0016).
snapshot_keep_log_entries = 1_000
# How long the leader must CONTINUOUSLY observe a full, caught-up voter set
# before `GET /readyz?require=healthy` returns 200 (ADR 0037 §9). Any lapse
# restarts the interval, which is what stops a flapping follower from
# satisfying a redundancy gate between two polls. Shorten it for tests and
# dev; the default suits bringup automation.
health_stability_interval = "10s"

[pacing]
# Background-loop pacing: the convergence loop (ADR 0037 §6) and the leaf
# renewal loop (ADR 0037 §4). Liveness only, like [raft]: shorter costs dials,
# longer costs convergence and re-root latency, and neither changes what the
# cluster agrees on. The defaults are right for ordinary deployments; shorten
# them for tests and dev, where a fleet forming in milliseconds is the point.
probe_interval  = "300ms"   # re-probe cadence while actively converging
settled_interval = "3s"     # idle poll once a voter, or once parked on a
                            # full voter set
refusal_backoff  = "30s"    # after a refusal waiting cannot fix (§7)
park_interval_min = "500ms" # first pre-start park retry; doubles each failed
park_interval_max = "15s"   # round up to this ceiling, which is also where a
                            # still-failing parked daemon escalates to warn
promote_poll_interval = "500ms"  # admin-side promote retry while a learner
                                 # is still catching up
# Leaf renewal (ADR 0037 §4). The renewal task's fast paths — a leaf that no
# longer covers this daemon's configured serving names, an on-disk trust anchor
# that is not the bundle the cluster replicates, a staged CA key the cluster has
# since activated — are CONDITIONS, not events: nothing wakes the task when the
# replicated CA changes under it. So the re-evaluate interval is how long after
# a re-root ACTIVATES that a replica notices, and therefore how long an operator
# waits before the dual-trust window can be closed. (Activation, not
# `rotate-ca begin`: a rotation stages first and only activates once every voter
# holds the incoming key, so a `begin` that parks on a missing voter moves no
# leaf at all.) It is also how long a daemon takes to promote its own staged key
# after an activation it did not run — the self-heal for a leader lost between
# the activation commit and its local key swap. Re-evaluating costs one view
# read and one certificate parse.
renewal_reevaluate_interval = "15s"
renewal_retry_min = "30s"   # wait after the first failed renewal; doubles each
renewal_retry_max = "15m"   # failure up to this ceiling. A revoked identity
                            # (§5) retries until its leaf expires and must not
                            # spin; the ceiling must still sit well inside a
                            # leaf lifetime so a fleet that regains a leader
                            # renews with no operator action.

[token_kdf]
# Argon2id cost for hashing enrollment-token secrets (ADR 0037 §5). Hashing
# happens on the node that seeds or mints a token; only the PHC string —
# which records the cost it was hashed at — is replicated, and verification
# reads its parameters from that string, so this is node-local and safe to
# vary per replica. LOWERING THESE WEAKENS EVERY HASH MINTED UNDER THEM: the
# defaults are the argon2 crate's recommended production parameters, and the
# only legitimate reason to shrink them is a test or dev fleet minting
# throwaway tokens.
m_cost_kib = 19456  # memory cost in KiB
t_cost = 2          # iteration count
p_cost = 1          # parallelism lanes

[scheduler]
# Placement-pass tuning (ADR 0044 §4; node-local per ADR 0020 — the scheduler
# only proposes and apply re-validates, so replicas need not agree). Optional;
# every value shown is the default.
max_candidates = 4096                   # jobs considered per pass
max_placements_per_cycle = 512          # placements emitted per pass
w_age = 1.0                             # ADR 0021/0047 default age weight; finite, >= 0
replan_min_improvement = "5m"           # earliness needed to reseat an accrual (ADR 0027)
max_preempting_placements_per_cycle = 2 # preemption-funded placements per pass
preemption_cooldown = "5m"              # no new victims on a node preempted more recently
preemption_min_improvement = "1h"       # earliness a preemption must buy over the natural wait

# Per-class age-weight overrides (ADR 0047), keyed by the class's integer
# `priority` index; values finite, >= 0. Empty by default; an example, not a
# default — a backfill class that never ages:
# [scheduler.age_weights]
# -1 = 0.0

[api]
# Node-local limits on the public client API (ADR 0020). Optional; the value
# shown is the default.
# The most bytes of entries one `POST /api/v1/jobs/query` answer carries
# (ADR 0049). Ids past it come back in the answer's `omitted` list for the
# caller to re-ask; the first requested job is always answered. Positive.
max_query_response_bytes = 67108864   # 64 MiB

# No [tls] table. MACHINE-PLANE material — the leaf served on the raft and
# agent-gateway listeners, and this node's client identity toward peers — is
# entirely cluster-owned and lives at the fixed layout
# `<data_dir>/pki/{node.crt,node.key,ca.crt}`; there is no config key for it
# (issue #127). The trust root is the cluster-owned CA minted at formation
# (ADR 0037); those files are written by formation (the forming node) or
# enrollment (every other machine), and hot-reloaded on change. They may be
# ABSENT on a fresh installation: a daemon with no material still parks and
# accepts `coordinator init`, which mints the first certificates. This
# material is never served on the user-facing listener below.

[client_tls]
# REQUIRED — there is no default posture. A missing table, a half-filled
# one (cert without key), or one claiming both modes is a startup error
# naming both options.
# USER-FACING HTTP API listener (ADR 0037 §4), distinct from the
# cluster-owned machine-plane material above: an externally signed
# serving certificate (browsers won't trust the cluster's private root),
# or sit behind a TLS-terminating LB, or `insecure = true` (conspicuous
# dev-only opt-in; mutually exclusive with the paths; the SERVING-side
# counterpart of the client-side [enrollment].insecure). This listener
# also serves the token-authenticated `POST /api/v1/enroll` bootstrap
# endpoint — enrollment clients verify it with ordinary system-root
# hostname verification, which is why no cluster-CA pin distribution
# exists. Independent of the serving cert, operator-profile *client*
# certificates presented here are verified against the cluster CA at
# `<data_dir>/pki/ca.crt` (ADR 0022 break-glass).
cert_path = "/etc/coppice/client-tls/api.example.com.crt"
key_path  = "/etc/coppice/client-tls/api.example.com.key"

[history]
# REQUIRED — there is no default and the mode is never inferred from a
# missing backend (ADR 0012). "none" is the only mode implemented today:
# explicitly lossy, best-effort retention. Terminal-job data (jobs, attempts,
# allocations, usage summaries, agent-local logs) is retained until the
# replicated `terminal_retention` TTL (`coppice-cli policy`) elapses, at which
# point housekeeping's `EvictTerminalJobs` discards the record — no durable
# copy is written or claimed. Agent-local data (container logs, usage detail)
# is lost outright with the agent on drain/decommission/scale-down, and is a
# valid disk-pressure reclamation target even before the TTL. API reads
# degrade gracefully: absent or partial history is a normal response, not an
# error. Future modes add durable backends (issue #43); until then this is
# the only supported value.
mode = "none"

[enrollment]
# How a certless new installation obtains its leaf (ADR 0037 §§4-5):
# token + CSR to the cluster's public /enroll endpoint, verified via
# system roots. A plain-HTTP endpoint requires `insecure = true` HERE,
# on the enrolling client (dev/test only — it exposes the token);
# otherwise startup fails. This is a separate setting from
# [client_tls].insecure, which is the *serving* side's opt-in — agents
# have no client listener but still need this one to enroll against an
# insecure cluster.
token_path = "/etc/coppice/enroll-token"
endpoint = "https://coord.batch.example.com:7070"

[sso]
# The coordinator's authentication posture is REQUIRED and explicit, exactly
# like [client_tls]'s serving posture above: either this [sso] table is
# present (OIDC-validated requests) or [auth] states `insecure_open = true`
# (every request is anonymous with full admin authority) — never both, never
# neither. A config carrying neither, or carrying both, fails at startup
# naming both options.
#
# This is a RESOURCE-SERVER validator, not an OAuth client: the coordinator
# only ever verifies bearer tokens callers already hold, offline, against
# `issuer`'s published keys — it never authenticates *to* the issuer, so
# there is no client secret to configure or hold. Connection identity only —
# the groups-claim name and all role bindings are replicated policy
# (`coppice-cli policy`), per ADRs 0022/0023.
issuer = "https://sso.example.com/oidc"
client_id = "coppice"
# Expected `aud` claim. OPTIONAL — defaults to `client_id`, which is right
# for most deployments (tokens minted with `aud == client_id`); set this only
# when the issuer mints a different audience for this resource server. When a
# token carries no `aud` at all, its `client_id` claim is checked against this
# value instead — Amazon Cognito user-pool access tokens are shaped that way.
audience = "coppice"

# [auth]
# THE ALTERNATIVE TO [sso] ABOVE — mutually exclusive with it. Uncomment to
# run without authentication:
#
#   [auth]
#   insecure_open = true
#
# EVERY REQUEST IS THEN SERVED AS AN ANONYMOUS ACTOR WITH FULL ADMIN
# AUTHORITY. There is no partial version of this: any caller that can reach
# the client listener can do anything an operator can. This is a
# development/test posture only (issue #45) — `coppice dev` sets it because
# a local single-node cluster has no operator to authenticate, but a
# production deployment should configure [sso] instead. `[auth]` present
# with `insecure_open = false` (or omitted) is also a startup error: the
# section states nothing, so either delete it or turn the opt-in on.

[observability]
log_level  = "info"
log_format = "json"
otlp_endpoint = "https://otel-collector.example.com:4317"
```

The coordinator's Prometheus `/metrics` endpoint has no address of its own:
it is served on the client API listener at `/metrics` (issue #46), alongside
`/api/v1`, so there is no coordinator `metrics_addr` knob. (The agent daemon,
which has no such listener, keeps its own optional `metrics_addr`; when set,
that listener also serves the agent's `/healthz` and `/readyz` probes —
[operations/scale-in.md](scale-in.md).)

The agent's file follows the same conventions with its own schema: the
same `[discovery]` section (minus the coordinator-only knobs, consulted
on every reconnect), the same `[enrollment]` table, image-cache and
workdir paths, and an optional `[capacity]` table of per-dimension
overrides — capacity is detected from the host at startup, and the node
identity is self-minted and persisted at `<data_dir>/node-identity`
rather than configured (deployment-story A1/A3, issue #48).

A top-level `shutdown_grace` key (humantime duration, default `5m`; zero
is rejected at load) sizes the agent's drain on `SIGTERM`/`SIGINT`
([ADR 0041](../decisions/0041-graceful-scale-in-drain-and-node-eviction.md)):
the agent announces `draining = true` on every `Register`/`Heartbeat` so
the coordinator stops placing new work on it, then keeps serving until
its accountable running work is empty or `shutdown_grace` elapses,
whichever comes first. Anything still running at the deadline is
deliberately left running rather than killed — killing it would report
the job's own failure, whereas a node that falls silent is classified
`NodeLost` and retried elsewhere, the correct outcome for work a planned
termination could not accommodate. Because of this, `shutdown_grace`
should be sized to the longest job the deployment expects to let finish,
and the systemd unit's `TimeoutStopSec` in
`deploy/systemd/coppice-agent.service` — along with any ASG
lifecycle-hook heartbeat timeout — must be sized with margin over it,
since systemd SIGKILLs the process outright once `TimeoutStopSec`
elapses.

An optional `[preemption]` table marks a **spot-only** node
([ADR 0044](../decisions/0044-job-preemption-and-spot-capacity.md) §4):

```toml
[preemption]
preemptible_only = true   # default false
```

The flag rides every `Register` onto the replicated node record, and both
the scheduler and apply then place only *effectively preemptible* jobs
there — the job declared `[preemption] preemptible = true` and no quota
entity on its path switched preemption off. Preemptible jobs still run on
ordinary nodes; there is no placement bonus toward spot capacity, only a
tie-break that sends a preemptible job to the spot node when two nodes
score the same. Because registration rewrites the flag, changing it takes
effect when the agent restarts. It is a fact about the machine, not the
cluster, so it is node config rather than policy.

The same table names the host's **interruption source**
([ADR 0044](../decisions/0044-job-preemption-and-spot-capacity.md) §5):

```toml
[preemption]
interruption_source = "aws-imds"   # default "none"
# imds_endpoint = "http://169.254.169.254"   # override; default the SDK's resolution
# imds_poll_interval = "5s"                  # default 5s
```

| Key | Default | Meaning |
| --- | --- | --- |
| `interruption_source` | `"none"` | `"aws-imds"` polls EC2 instance metadata (IMDSv2) `spot/instance-action` |
| `imds_endpoint` | SDK resolution | Instance-metadata endpoint override (IPv6-only hosts, tests) |
| `imds_poll_interval` | `5s` | How often `aws-imds` polls; a failing poll backs off up to 30 s and never stops the agent |

A notice (`terminate`, `stop`, or `hibernate`, all treated alike) starts
the node's drain plan with the provider's reclaim time as its deadline `D`:
the agent announces `draining` and the deadline, admits nothing new, and
notifies every running attempt at once, stopping each at `D − 30 s −
abort_grace` so its exit is reported before the host goes. Each ends
`Preempted { interruption }` with a free retry. This runs whether or not a
coordinator is reachable. The agent logs at startup that the source is
enabled, and warns at a job's start when its declared notice plus
`abort_grace` plus the 30 s cleanup margin cannot fit EC2's two-minute
window — the notice is then cut short, and the shortfall is reported. A
deadline that has already passed when no plan is active is ignored as a
stale record of an earlier reclaim.

## Replicated policy

Policy is inspected and changed through the CLI, which converts
human-friendly forms into the exact replicated representations:

- `coppice coordinator init --policy policy.toml` — supplies *initial*
  policy exactly once, at cluster formation, over the daemon's local
  admin socket (ADR 0037: formation is local-only). The node config file
  never seeds policy, even on first boot.
- `coppice-cli policy …` — reads and updates policy at runtime; every change
  is a committed Raft command, ordered in the log and applied identically on
  every replica.
- Conversions like decay half-life → Q0.64 per-tick factor and quota rate →
  quota stock happen here, in tooling — never inside the state machine
  ([ADR 0019](../decisions/0019-deterministic-quota-arithmetic.md)).

The bootstrap policy document seeds the priority-multiplier table, the
quota entities a job can charge against, the enrollment tokens a fleet
presents, and the **resource prices** — the `[cost_weights]` table, which
states what one CU buys rather than the replicated Q32.32 µCU per
unit-second it converts to:

```toml
[cost_weights]
core_hours_per_cu = 1.0        # 1 CPU core-hour costs 1 CU
memory_gib_hours_per_cu = 2.0  # 2 GiB-hours of memory cost 1 CU
disk_gib_hours_per_cu = 15.0   # 15 GiB-hours of disk cost 1 CU
```

An omitted dimension is free. A fresh cluster's weights are all zero, so
a cluster formed without this table runs every job for free until an
operator prices it; the three values above are exactly what `coppice dev`
seeds, so a dev cluster's cost columns show real arithmetic. Like the
priority table, prices are seeded only while the replicated weights are
still all-zero — a re-run of `init` never overwrites an operator's, and a
table that prices nothing proposes nothing.

Very cheap byte-granular prices run out of representation: one Q32.32
weight tick is a price of roughly 1100 GiB-hours per CU, so a price near
or beyond that cannot be stored as the price it quotes. Rather than
silently charging a different number (or nothing), `init` **rejects** a
price whose stored form is more than 5% off, naming what it would have
charged. Cost is a scalar with no external unit — only the ratios between
prices and quota stocks mean anything — so the fix is to price the other
dimensions up and scale the quota entities, not to price one dimension
below what a weight can hold.

The document may also set the two **retention windows**, as humantime
spans:

```toml
[retention]
node = "24h"      # a drained, empty, silent node record before it is evicted
terminal = "72h"  # a terminal job before it leaves replicated state
```

`node` is how long a node that has stopped accepting placements and holds no
live allocation is kept after the leader stops hearing from it
([ADR 0041](../decisions/0041-graceful-scale-in-drain-and-node-eviction.md));
it is what bounds the replicated state of an autoscaling group that churns
instances, and it is long enough by default that a node drained for
maintenance comes back to its own record — and its drain — rather than to a
fresh one. `terminal` is the post-terminal job window of
[ADR 0012](../decisions/0012-data-retention.md). Both are seeded only while
the replicated field still holds its booted default, exactly like the prices,
so a re-run of `init` never overwrites an operator's later edit; either may be
omitted, and zero is refused.

The document may also set the four **preemption knobs** of
[ADR 0044](../decisions/0044-job-preemption-and-spot-capacity.md):

```toml
[preemption]
preemptible_multiplier = 0.75 # charge discount for an effectively preemptible job, ≤ 1.0
notice_floor = "60s"          # the shortest notice a job may declare, and the default
notice_cap = "5m"             # the longest notice a job may declare
drain_cleanup_margin = "30s"  # a deadline drain's margin for exits to be reported
```

A job declares its own `[preemption]` table (`preemptible`, `notice`,
`notice_signal`); its notice must sit within `notice_floor ..= notice_cap`,
checked at submission against the policy then in force, and a job that
declares none is given the floor. The discount is folded into the charge
multiplier at placement for an attempt that is *effectively* preemptible —
the job opted in and no quota entity on its path switched preemption off —
and is recorded on the attempt, so a later edit reprices nothing already
placed. Each knob is seeded only while the replicated field still holds its
booted default, like the retention windows; a multiplier above 1.0, or a
floor that would end up above the cap, is refused.

`drain_cleanup_margin` sizes a deadline drain (`coppice node drain
--deadline`, see [scale-in](scale-in.md)): its attempts are stopped at
`T_stop = deadline − drain_cleanup_margin − abort_grace` and notified
`notice_cap` before that, and a deadline is refused unless it leaves at least
`notice_cap + abort_grace + drain_cleanup_margin` from now.

A `[[quota_entity]]` may also say `preemptible = false` to create the
entity with preemption switched off for its whole subtree (the production
queue whose jobs look exactly like the pre-production runs beside it);
absent creates it switched on. Like the quota, it only applies when the
entity is created.

The document may also carry the cluster's **day-0 role bindings**
([ADR 0023](../decisions/0023-scoped-role-bindings.md)). A fresh cluster's
binding list is empty — deny by default, so only operator certificates can
act — and a deployment that terminates TLS in front of the coordinators
has no way to present one, which makes formation the only moment the
first bindings can be installed:

```toml
[authorization]
groups_claim = "cognito:groups"   # optional; the claim group names are read from

[[authorization.binding]]
group = "coppice-admins"          # exactly one of group / principal
role = "admin"                    # submitter | operator | admin
# scope = "quota-…"               # optional; absent = the whole entity tree
```

The list is installed as one full replacement, **only while the replicated
list is still empty**: once anything is bound, `coppice policy authz set`
owns it and a re-run of `init` leaves it alone. The same lockout rule as
the API applies at the edge — a document whose bindings retain no unscoped
`admin`, including a table that is present but binds nobody, is refused
before formation starts — and a `scope` must name an entity the document
seeds or one that already exists.
