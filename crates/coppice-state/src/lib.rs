//! # coppice-state
//!
//! The deterministic replicated state machine that sits behind Raft.
//!
//! This crate defines the authoritative control-plane state and the set of
//! commands that mutate it. Application of a command **must be deterministic**:
//! given the same sequence of committed commands, every replica must reach the
//! same state. That rules out wall-clock reads, randomness, network calls,
//! expensive scheduling computation, and iteration over unordered maps during
//! apply. See `docs/architecture/high-availability.md` and the full catalog
//! and apply contract in `docs/architecture/command-catalog.md`.
//!
//! Commands commit *decisions, not computations*. Every timestamp rides in
//! the command, every id is minted by the proposer, and a command that fails
//! validation applies as a deterministic no-op recording a
//! [`RejectionReason`] — it was already committed to the log on every
//! replica, so refusing it must be just as reproducible as applying it.

use std::collections::{BTreeMap, BTreeSet};

use imbl::OrdMap;

use coppice_core::allocation::Allocation;
use coppice_core::attempt::{Attempt, AttemptState, PreemptReason, Preemption};
use coppice_core::entity_ref::{QuotaEntityPath, QuotaEntityRef};
use coppice_core::id::{
    AllocationId, AttemptId, EnrollTokenId, GroupId, JobId, JobIdError, MachineId, NodeId,
    QuotaEntityId,
};
use coppice_core::job::{Job, JobState};
use coppice_core::node::Node;
use coppice_core::quota::{
    ChargeRecord, CostUnits, CostWeights, DecayPolicy, PriorityClass, PriorityMultiplier,
    Settlement, UsageState, DEFAULT_PENALTY_EXPONENT_MILLI, DEFAULT_PREEMPTIBLE_MULTIPLIER,
    DEFAULT_REFUND_FRACTION_MILLI, DEFAULT_UNBOUNDED_CHARGE_INTERVAL_S,
    DEFAULT_UNBOUNDED_RUNTIME_MULTIPLIER,
};
use coppice_core::time::{Duration, Timestamp};

mod apply;
pub mod authz;
pub mod command;
mod drain;
mod preempt;
pub mod view_memos;

pub use authz::{Actor, Binding, Denial, Role, Subject, Verb};
pub use command::Command;
pub use drain::{Admission, NodeAdmission, NodeHorizon};
pub use preempt::{PreemptionLedger, PreemptionRefusal};
pub use view_memos::ViewMemos;

/// The authoritative, replicated control-plane state.
///
/// Only durable semantic state required for correctness lives here. Derived
/// state (indexes, queue projections, UI aggregates) is rebuilt from this.
/// Every map iterates in key order to keep apply deterministic, and every
/// field is `PartialEq` so the determinism harness can assert replica
/// equivalence structurally.
///
/// The maps that scale with job count — `jobs`, `attempts`, `allocations`,
/// and the derived `accrual_queue`, together millions of entries — are
/// `imbl::OrdMap`, whose structural sharing makes cloning the whole state
/// O(1). That is what lets the apply task hand a fresh state to view
/// publication and snapshot capture without deep-copying it (KOI-5). `nodes`
/// and `quota_entities` stay `BTreeMap`: they are bounded (~1k nodes; quota
/// entities scale with accounts, not jobs) and cheap to deep-clone.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StateMachine {
    pub jobs: OrdMap<JobId, JobRecord>,
    pub attempts: OrdMap<AttemptId, AttemptRecord>,
    pub allocations: OrdMap<AllocationId, AllocationRecord>,
    pub nodes: BTreeMap<NodeId, NodeRecord>,
    /// The quota-entity tree (ADR 0005) with each entity's replicated usage
    /// accumulator.
    pub quota_entities: BTreeMap<QuotaEntityId, QuotaEntity>,
    /// Exactly the allocations in state `Accruing`, keyed `(node, seq)` so a
    /// range scan yields one node's accruing allocations in commit order —
    /// the funding order of ADR 0014.
    ///
    /// Never iterate accruals by `AllocationId`: UUID order is meaningless
    /// across histories. Derived from the allocation map, so it is not
    /// snapshotted: the proto snapshot path (`coppice_proto::convert`)
    /// rebuilds it from the Accruing `AllocationRecord`s at load.
    pub accrual_queue: OrdMap<(NodeId, u64), AllocationId>,
    /// Commit-order sequence for allocations.
    ///
    /// Part of replicated state so it is a pure function of the command
    /// history.
    pub next_allocation_seq: u64,
    /// Replicated cluster policy (ADR 0020: never in node config files).
    pub policy: PolicyConfig,
    /// The replicated role-binding list (ADR 0023), replaced wholesale by
    /// `UpdateAuthorization`. Plain data in list order — evaluation
    /// ([`authz::evaluate`]) is a union scan over it, and no derived or
    /// memoized index of it may live on this struct.
    ///
    /// Empty on a fresh cluster: deny by default, so until the first
    /// `UpdateAuthorization` commits, only operator certificates (and the
    /// open posture) can act.
    pub bindings: Vec<Binding>,
    /// Semantic feature gate (ADR 0003), bumped only by `BumpClusterVersion`.
    pub cluster_version: u32,
    /// The cluster CA certificate bundle (ADR 0037 §4), or `None` before the
    /// cluster is formed. Deliberately **not** in [`PolicyConfig`]: that type
    /// is pure scheduler/accounting policy, whereas these are cluster-identity
    /// facts (see the `Cluster PKI / identity` catalog section). The CA
    /// *private key* never lives in replicated state — no field of
    /// [`CaCertificate`] could hold it.
    pub ca: Option<CaCertificate>,
    /// The staged (pending) root of an in-flight re-root, or `None` outside the
    /// staged phase (ADR 0037 §4). Set/replaced/cleared only by
    /// `RecordCaCertificate` — it is a property of the recorded bundle, never
    /// independently mutable.
    pub staged_root: Option<StagedRoot>,
    /// Coordinator machine identity → raft seat bindings (ADR 0037 §7).
    /// Bounded (~cluster size), so a plain `BTreeMap`, not `imbl::OrdMap`.
    pub machine_bindings: BTreeMap<MachineId, MachineBinding>,
    /// Live and revoked enrollment tokens by id (ADR 0037 §5). Bounded.
    pub enroll_tokens: BTreeMap<EnrollTokenId, EnrollToken>,
    /// Identities refused renewal (ADR 0037 §5 eviction). Bounded set.
    pub revoked_identities: BTreeSet<RevokedIdentity>,
    /// Raft node id → the instant that node confirmed durable receipt of the
    /// CA key (ADR 0037 §4). The replicated *fact* of possession; the key
    /// itself is never replicated. Bounded (~cluster size).
    pub key_confirmations: BTreeMap<u64, Timestamp>,
    /// Raft node id → when the leader committed its intent to transfer the CA
    /// key to that node (ADR 0037 §4).
    ///
    /// An entry with no matching [`key_confirmations`](Self::key_confirmations)
    /// entry is an UNRESOLVED intent: the transfer may or may not have reached
    /// that disk before a crash, so custody accounting must treat it as a
    /// possible key holder until a later confirmation resolves it (the §4
    /// conservative stance: a disk that MAY hold the key is accounted as if it
    /// does). Bounded (~cluster size).
    pub key_transfer_intents: BTreeMap<u64, Timestamp>,
    /// Coordinator machine identity → the instant it first enrolled and
    /// received a leaf (ADR 0037 §4). Records enrollment only; binding to a
    /// raft seat is [`machine_bindings`](Self::machine_bindings). Bounded
    /// (~cluster size), so a plain `BTreeMap`.
    pub enrolled_identities: BTreeMap<MachineId, Timestamp>,
    /// Count of applied log entries, accepted or rejected.
    ///
    /// Bumped on every applied command so it is a stable coordinate for
    /// `expected_version` and read-consistency cursors.
    pub version: u64,
}

impl StateMachine {
    /// The raft seat a machine identity is bound to, if any (ADR 0037 §7).
    pub fn machine_binding(&self, machine: &MachineId) -> Option<&MachineBinding> {
        self.machine_bindings.get(machine)
    }

    /// The machine identity bound to a raft node id, if any. A linear scan —
    /// bindings are bounded (~cluster size), so this stays cheap.
    pub fn machine_for_raft_node(&self, raft_node_id: u64) -> Option<&MachineId> {
        self.machine_bindings
            .iter()
            .find(|(_, b)| b.raft_node_id == raft_node_id)
            .map(|(id, _)| id)
    }

    /// Whether an identity has been revoked (ADR 0037 §5).
    pub fn is_identity_revoked(&self, identity: &RevokedIdentity) -> bool {
        self.revoked_identities.contains(identity)
    }

    /// Enrollment tokens that are usable at `now`: not revoked and not expired
    /// (a token with no `expires_at` never expires). Iterates in id order.
    pub fn live_enroll_tokens(
        &self,
        now: Timestamp,
    ) -> impl Iterator<Item = (&EnrollTokenId, &EnrollToken)> {
        self.enroll_tokens
            .iter()
            .filter(move |(_, t)| !t.revoked && t.expires_at.is_none_or(|exp| exp > now))
    }

    /// Whether a node has confirmed durable receipt of the CA key (ADR 0037
    /// §4).
    pub fn has_key_confirmation(&self, raft_node_id: u64) -> bool {
        self.key_confirmations.contains_key(&raft_node_id)
    }

    /// Whether the leader has committed an intent to transfer the CA key to
    /// this node that has not yet been resolved by a confirmation (ADR 0037
    /// §4).
    pub fn has_key_transfer_intent(&self, raft_node_id: u64) -> bool {
        self.key_transfer_intents.contains_key(&raft_node_id)
    }

    /// Whether a coordinator machine identity has enrolled (ADR 0037 §4).
    pub fn is_identity_enrolled(&self, machine: &MachineId) -> bool {
        self.enrolled_identities.contains_key(machine)
    }

    /// Whether a node has confirmed durable receipt of the staged (pending)
    /// root's private key (ADR 0037 §4).
    pub fn has_staged_key_confirmation(&self, raft_node_id: u64) -> bool {
        self.staged_root
            .as_ref()
            .is_some_and(|s| s.holders.contains_key(&raft_node_id))
    }

    /// Whether the leader has committed an intent to transfer the staged
    /// root's key to this node that has not yet been resolved by a
    /// confirmation (ADR 0037 §4).
    pub fn has_staged_key_transfer_intent(&self, raft_node_id: u64) -> bool {
        self.staged_root
            .as_ref()
            .is_some_and(|s| s.intents.contains_key(&raft_node_id))
    }

    /// Voters with no replicated staged-key confirmation, sorted ascending —
    /// the activation gate's refusal list. An empty result means total
    /// coverage. Outside the staged phase (`staged_root` is `None`), every
    /// voter is a gap.
    pub fn staged_key_coverage_gap(&self, voters: &[u64]) -> Vec<u64> {
        let holders = self.staged_root.as_ref().map(|s| &s.holders);
        let mut gap: Vec<u64> = voters
            .iter()
            .copied()
            .filter(|id| !holders.is_some_and(|h| h.contains_key(id)))
            .collect();
        gap.sort_unstable();
        gap.dedup();
        gap
    }

    /// The quota entity itself, then each ancestor up to the root — the
    /// `entity_chain` of a [`JobScope`].
    ///
    /// Bounded by [`QUOTA_TREE_DEPTH_CAP`], and defensively so: apply already
    /// refuses a `ConfigureQuotaEntity` that would exceed the cap (and a
    /// parent must exist before its child, so the chain cannot cycle), but
    /// this walk is on the event path and must terminate whatever the tree
    /// says. An entity absent from the tree contributes itself and stops — a
    /// job whose entity has been reconfigured away still has an identity, and
    /// an empty chain would silently match nothing.
    pub fn entity_chain(&self, entity: QuotaEntityId) -> Vec<QuotaEntityId> {
        let mut chain = Vec::new();
        let mut current = Some(entity);
        while let Some(id) = current {
            if chain.len() as u32 >= QUOTA_TREE_DEPTH_CAP {
                break;
            }
            chain.push(id);
            current = self.quota_entities.get(&id).and_then(|e| e.parent);
        }
        chain
    }

    /// A job's *effective* preemptibility (ADR 0044 §1): its own
    /// `preemptible` and-ed with the switch on its quota entity and every
    /// ancestor of it.
    ///
    /// The one resolver both sides of placement use — the scheduler's
    /// candidate filter and tie-break, and apply's `commit_placements`, which
    /// records the result on the attempt — so they cannot disagree about
    /// which jobs a `preemptible_only` node takes. A pure function of the
    /// snapshot, computed where it is needed and never stored on the state
    /// machine. Walks the same bounded chain as
    /// [`entity_chain`](Self::entity_chain); an entity absent from the tree
    /// contributes nothing, so it cannot switch preemption off.
    pub fn effective_preemptible(&self, job: &Job) -> bool {
        job.preemption.preemptible
            && self
                .entity_chain(job.quota_entity)
                .iter()
                .all(|id| self.quota_entities.get(id).is_none_or(|e| e.preemptible))
    }

    /// An entity's path (ADR 0045): its ancestors' names, root first, joined
    /// by `/`, then its own — `acme/eng/platform`. Derived at read time from
    /// the parent chain, never stored.
    ///
    /// `None` for an entity absent from the tree. Bounded by
    /// [`QUOTA_TREE_DEPTH_CAP`] like [`entity_chain`](Self::entity_chain), and
    /// for the same defensive reason.
    pub fn quota_entity_path(&self, entity: QuotaEntityId) -> Option<String> {
        self.quota_entities.get(&entity)?;
        let mut names: Vec<&str> = Vec::new();
        let mut current = Some(entity);
        while let Some(id) = current {
            if names.len() as u32 >= QUOTA_TREE_DEPTH_CAP {
                break;
            }
            let Some(e) = self.quota_entities.get(&id) else {
                break;
            };
            names.push(&e.name);
            current = e.parent;
        }
        names.reverse();
        Some(names.join("/"))
    }

    /// The entity a path names in this state, if any (ADR 0045): walk down
    /// from the roots one segment at a time, taking the child with that name.
    ///
    /// A scan per segment over the (bounded, ~1k) entity map — no index is
    /// kept on the state machine. Sibling uniqueness, enforced at apply, is
    /// what makes the answer unique.
    pub fn resolve_quota_entity_path(&self, path: &QuotaEntityPath) -> Option<QuotaEntityId> {
        let mut parent: Option<QuotaEntityId> = None;
        for (depth, segment) in path.segments().enumerate() {
            if depth as u32 >= QUOTA_TREE_DEPTH_CAP {
                return None;
            }
            let (id, _) = self
                .quota_entities
                .iter()
                .find(|(_, e)| e.parent == parent && e.name == segment)?;
            parent = Some(*id);
        }
        parent
    }

    /// Resolve a client's [`QuotaEntityRef`] to an id against this state.
    ///
    /// An id resolves to itself **without** an existence check — whether an
    /// unknown id is an error is the caller's call (a filter matches nothing,
    /// a write is refused at apply) — and a path resolves through
    /// [`resolve_quota_entity_path`](Self::resolve_quota_entity_path), `None`
    /// when nothing lives there.
    pub fn resolve_quota_entity_ref(&self, entity: &QuotaEntityRef) -> Option<QuotaEntityId> {
        match entity {
            QuotaEntityRef::Id(id) => Some(*id),
            QuotaEntityRef::Path(path) => self.resolve_quota_entity_path(path),
        }
    }

    /// The scope keys a job carries **right now** — the "after" half of the
    /// ADR 0043 before-OR-after subscription match.
    ///
    /// Resolved by direct lookup, never by scanning: the apply loop calls this
    /// once per distinct job id named by a command's events, immediately after
    /// the command applied, and hands the results to the fanout on the
    /// `EventBatch`. `None` for a job the command removed (eviction), which is
    /// exactly the case the event's own before-keys cover.
    pub fn job_scope(&self, job: JobId) -> Option<JobScope> {
        let record = self.jobs.get(&job)?;
        Some(JobScope {
            entity_chain: self.entity_chain(record.spec.quota_entity),
            submitted_by: record.spec.submitted_by.clone(),
            metadata: record.spec.metadata.clone(),
        })
    }
}

/// The identity-like keys a job-filtered subscription evaluates against
/// (ADR 0043).
///
/// Stamped at apply time and carried on the derived event stream, never looked
/// up in a later view: a subscription's verdict must be a pure function of the
/// committed log, so every replica delivers the same events for the same
/// filter and a cursor resume is portable between them (KOI-3). That is why
/// these are keys and not a job snapshot — they are the only fields the
/// restricted subscription filter can name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobScope {
    /// The job's own quota entity first, then its ancestors up to the root
    /// (see [`StateMachine::entity_chain`]). An `exact` entity match tests
    /// the head; a `subtree` match tests membership.
    pub entity_chain: Vec<QuotaEntityId>,
    /// `Job.submitted_by` (ADR 0023); `None` for an internal or pre-authz
    /// submission, which no `submitted_by` filter matches.
    pub submitted_by: Option<String>,
    /// The job's metadata map (ADR 0042).
    pub metadata: coppice_core::metadata::JobMetadata,
}

impl JobScope {
    /// Borrow these keys for one match.
    pub fn view(&self) -> ScopeView<'_> {
        ScopeView {
            entity_chain: &self.entity_chain,
            submitted_by: self.submitted_by.as_deref(),
            metadata: &self.metadata,
        }
    }
}

/// A borrowed [`JobScope`], so the "before" half of a match can be assembled
/// from pieces that live in different places without cloning either.
///
/// A metadata update changes only the map, so its before-view is the event's
/// `previous` map over the after-scope's entity chain and submitter — the
/// borrow is what keeps that free.
#[derive(Debug, Clone, Copy)]
pub struct ScopeView<'a> {
    pub entity_chain: &'a [QuotaEntityId],
    pub submitted_by: Option<&'a str>,
    pub metadata: &'a coppice_core::metadata::JobMetadata,
}

/// A validated PEM bundle of X.509 **CA certificates** — public material only
/// (ADR 0037 §4).
///
/// The CA private key must never enter replicated state, and this type
/// enforces that *by construction*: the only way in is [`CaCertBundle::parse`],
/// which requires every PEM block to carry the `CERTIFICATE` label **and**
/// DER-parse as a real X.509 certificate with the CA basic constraint — so a
/// private-key PEM, a bundle with a key appended, or key DER relabeled as a
/// certificate are all refused before they can ride a command into the Raft
/// log (validating at apply would be too late; the payload would already be
/// replicated and snapshotted). The inner string is private so no other
/// construction path exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaCertBundle {
    pem: String,
}

/// A candidate CA bundle failed [`CaCertBundle::parse`] validation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidCaBundle {
    #[error("bundle contains no CERTIFICATE PEM block")]
    Empty,
    #[error("bundle contains a non-certificate PEM block: {0:?}")]
    ForbiddenBlock(String),
    #[error("malformed PEM structure: {0}")]
    Malformed(&'static str),
    #[error("CERTIFICATE block {index} does not parse as an X.509 certificate")]
    NotACertificate { index: usize },
    #[error("certificate {index} is not a CA (missing the CA basic constraint)")]
    NotACa { index: usize },
}

impl CaCertBundle {
    /// Validate `pem` as one-or-more CA-certificate PEM blocks (a chain is one
    /// bundle) with nothing else in the payload: no other block types, no
    /// content outside blocks, and every block's body must base64-decode and
    /// DER-parse as an X.509 certificate whose basic constraints say CA — the
    /// bundle is the cluster's trust-anchor set, so a leaf has no business
    /// here, and a private key relabeled `CERTIFICATE` fails the DER parse.
    pub fn parse(pem: impl Into<String>) -> Result<CaCertBundle, InvalidCaBundle> {
        use base64::Engine as _;
        use x509_parser::prelude::{FromDer, X509Certificate};

        let pem = pem.into();
        let mut blocks = 0usize;
        let mut body: Option<String> = None;
        for raw in pem.lines() {
            let line = raw.trim();
            if line.is_empty() {
                continue;
            }
            if let Some(rest) = line.strip_prefix("-----BEGIN ") {
                if body.is_some() {
                    return Err(InvalidCaBundle::Malformed("BEGIN inside an open block"));
                }
                let label = rest
                    .strip_suffix("-----")
                    .ok_or(InvalidCaBundle::Malformed("unterminated BEGIN marker"))?;
                if label != "CERTIFICATE" {
                    return Err(InvalidCaBundle::ForbiddenBlock(label.to_string()));
                }
                body = Some(String::new());
            } else if let Some(rest) = line.strip_prefix("-----END ") {
                let label = rest
                    .strip_suffix("-----")
                    .ok_or(InvalidCaBundle::Malformed("unterminated END marker"))?;
                let base64_body = match body.take() {
                    Some(b) if label == "CERTIFICATE" => b,
                    _ => return Err(InvalidCaBundle::Malformed("END without matching BEGIN")),
                };
                // The label is only a claim; the DER is the fact. Decode and
                // parse the block as a whole X.509 certificate (no trailing
                // bytes), then require the CA basic constraint.
                let der = base64::engine::general_purpose::STANDARD
                    .decode(base64_body)
                    .map_err(|_| InvalidCaBundle::NotACertificate { index: blocks })?;
                let cert = match X509Certificate::from_der(&der) {
                    Ok(([], cert)) => cert,
                    _ => return Err(InvalidCaBundle::NotACertificate { index: blocks }),
                };
                let is_ca = matches!(cert.basic_constraints(), Ok(Some(bc)) if bc.value.ca);
                if !is_ca {
                    return Err(InvalidCaBundle::NotACa { index: blocks });
                }
                blocks += 1;
            } else {
                match body.as_mut() {
                    None => return Err(InvalidCaBundle::Malformed("content outside a PEM block")),
                    Some(b) => b.push_str(line),
                }
            }
        }
        if body.is_some() {
            return Err(InvalidCaBundle::Malformed("unterminated CERTIFICATE block"));
        }
        if blocks == 0 {
            return Err(InvalidCaBundle::Empty);
        }
        Ok(CaCertBundle { pem })
    }

    /// The validated PEM text.
    pub fn pem(&self) -> &str {
        &self.pem
    }

    /// The lowercase-hex serial of every certificate in the bundle, in bundle
    /// order. The bundle was validated at construction, so this cannot fail;
    /// a block that somehow does not re-parse yields no entry.
    pub fn serials(&self) -> Vec<String> {
        use base64::Engine as _;
        use std::fmt::Write as _;
        use x509_parser::prelude::{FromDer, X509Certificate};

        let mut out = Vec::new();
        let mut body: Option<String> = None;
        for raw in self.pem.lines() {
            let line = raw.trim();
            if line.is_empty() {
                continue;
            }
            if line.strip_prefix("-----BEGIN ").is_some() {
                body = Some(String::new());
            } else if line.strip_prefix("-----END ").is_some() {
                let Some(base64_body) = body.take() else {
                    continue;
                };
                let Ok(der) = base64::engine::general_purpose::STANDARD.decode(base64_body) else {
                    continue;
                };
                let Ok(([], cert)) = X509Certificate::from_der(&der) else {
                    continue;
                };
                let mut serial = String::with_capacity(cert.raw_serial().len() * 2);
                for b in cert.raw_serial() {
                    let _ = write!(serial, "{b:02x}");
                }
                out.push(serial);
            } else if let Some(b) = body.as_mut() {
                b.push_str(line);
            }
        }
        out
    }
}

/// The cluster CA certificate bundle — **public** material only (ADR 0037 §4).
///
/// A [`CaCertBundle`] can hold a chain (a future re-root). The CA private key
/// is created on the forming voter's disk and normally resides only on voter
/// disks; it never enters replicated state, and this type is shaped so it
/// *cannot* — the bundle newtype refuses anything but certificate blocks, and
/// there is no other field it could occupy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaCertificate {
    /// Validated public certificate material (never a private key).
    pub bundle: CaCertBundle,
    pub recorded_at: Timestamp,
}

/// The pending root of a staged re-root, and the disks that durably hold its
/// private key (ADR 0037 §4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedRoot {
    /// Lowercase-hex serial of the pending root certificate in the recorded
    /// bundle — the same string `openssl x509 -noout -serial` prints, and the
    /// same one `rotate-ca status` shows.
    pub serial: String,
    /// When the bundle that staged this root was recorded.
    pub staged_at: Timestamp,
    /// raft node id -> when that node confirmed a durable write of the staged
    /// key. These disks are root-equivalent from the instant the staged root
    /// is activated, and the pending root is already a trust anchor while
    /// staged, so they are root-equivalent NOW.
    pub holders: BTreeMap<u64, Timestamp>,
    /// raft node id -> unresolved staged-transfer intents (the key may have
    /// reached that disk). Same conservative accounting as
    /// `key_transfer_intents`.
    pub intents: BTreeMap<u64, Timestamp>,
}

impl Default for StagedRoot {
    fn default() -> Self {
        StagedRoot {
            serial: String::new(),
            staged_at: Timestamp::UNIX_EPOCH,
            holders: BTreeMap::new(),
            intents: BTreeMap::new(),
        }
    }
}

/// One coordinator installation's binding to a raft seat (ADR 0037 §7).
///
/// Invariant: one machine identity is bound to at most one raft node id, ever
/// — a binding is never rewritten to a different node id. A re-admission of
/// the same `(machine, raft_node_id)` pair at the same address is an accepted
/// no-op; at a different address it is refused (ADR 0037 §7 — address changes
/// go through the operator set-address path).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineBinding {
    /// The u64 openraft node id (minted by coppice-consensus; distinct from a
    /// compute [`NodeId`]).
    pub raft_node_id: u64,
    pub address: String,
    /// When the identity was first bound; preserved verbatim across a same-pair
    /// re-admission.
    pub bound_at: Timestamp,
    /// When learner GC marked this binding dead (ADR 0037 §7 stale-learner
    /// GC). `None` while live. A retired identity is never re-admitted — this
    /// is a mark, never a delete, and the binding invariant (one machine
    /// identity ↔ at most one raft node id, ever) extends past retirement:
    /// the seat that was retired stays retired, one seat ever.
    pub retired_at: Option<Timestamp>,
}

/// The role an enrollment token grants (ADR 0037 §5) — never both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnrollRole {
    Coordinator,
    Agent,
}

/// A replicated enrollment-token record (ADR 0037 §5).
///
/// `hash` is the opaque PHC string produced by `coppice-tls::pki::token`; the
/// hashing lives there, not here (this crate takes no argon2 dependency), and
/// the secret is never derivable from the record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrollToken {
    pub hash: String,
    pub role: EnrollRole,
    pub label: String,
    /// `None` means the token never expires.
    pub expires_at: Option<Timestamp>,
    pub minted_at: Timestamp,
    pub revoked: bool,
}

/// An identity refused renewal (ADR 0037 §5 eviction).
///
/// `Ord` so it can key a `BTreeSet`; the derived order is (variant, inner id).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum RevokedIdentity {
    Machine(MachineId),
    Node(NodeId),
}

/// A job's replicated record: the submitted spec plus lifecycle bookkeeping
/// owned by the apply loop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRecord {
    pub spec: Job,
    pub state: JobState,
    /// The Q32.32 priority multiplier resolved by the API at proposal time
    /// (ADR 0019: apply never sees the raw `i32` in arithmetic).
    pub multiplier: PriorityMultiplier,
    pub submitted_at: Timestamp,
    /// When the job reached its terminal state, stamped from the resolving
    /// command's proposer timestamp: abort's `requested_at`, an outcome
    /// or reconcile report's `observed_at`, or a loss declaration's
    /// `declared_at`. `None` while the job is live.
    ///
    /// The retention clock for `EvictTerminalJobs` runs from this, never
    /// from `submitted_at` (ADR 0012): a job may legitimately queue far
    /// longer than the retention interval before it ever runs.
    pub terminal_at: Option<Timestamp>,
    /// Retries consumed.
    ///
    /// `Revoked` outcomes requeue without touching this.
    pub retries_used: u32,
    /// Every attempt this job has had, in creation order. The attempt in
    /// flight, when there is one, is carried by `state`
    /// ([`JobState::Attempting`]) rather than stored separately (ADR 0030);
    /// [`current_attempt`](JobRecord::current_attempt) derives it from there.
    pub attempts: Vec<AttemptId>,
}

impl JobRecord {
    /// The attempt this job is currently pursuing, if any.
    ///
    /// A derived view of `state` — `Some` exactly while
    /// [`JobState::Attempting`] — kept as a method so call sites read as they
    /// did before the field was removed (ADR 0030). It cannot disagree with
    /// the state, which is the point of folding the link into the enum.
    pub fn current_attempt(&self) -> Option<AttemptId> {
        self.state.attempt()
    }
}

/// An attempt's replicated record: the attempt itself plus the charge that
/// placement committed, kept for true-up at terminal resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptRecord {
    pub attempt: Attempt,
    /// The placement group sharing the `Ready` barrier.
    ///
    /// v1: the job's id.
    pub group: GroupId,
    pub charge: ChargeRecord,
    /// Rate and multiplier the charge used, so true-up never repriced by a
    /// later policy edit (ADR 0019).
    pub rate_ucu_per_second: u64,
    pub multiplier: PriorityMultiplier,
    /// Set when the attempt is observed `Running`.
    ///
    /// An attempt that never started has actual cost zero at true-up.
    pub started_at: Option<Timestamp>,
    /// Set when the attempt reaches `Terminal` — the terminating command's
    /// proposer stamp (`RecordAttemptOutcome.observed_at`, the abort's
    /// `requested_at`, the revocation's `proposed_at`, the node loss's
    /// `declared_at`). Absent while the attempt is live, and on a terminal
    /// attempt only if the record predates the field (snapshot compatibility).
    ///
    /// Unlike a client-side guess, this is replicated state: it is the same
    /// instant the true-up and the job resolution used, so an attempt's
    /// `started_at..ended_at` span is exactly what it was charged for. An
    /// attempt aborted before it ever started still carries it — that is what
    /// distinguishes "ended without starting" from "never ended".
    pub ended_at: Option<Timestamp>,
    /// What the charge settled to when the attempt reached `Terminal`: the
    /// actual cost and the true-up that was folded into entity usage. Kept
    /// here because usage retains no per-job figure, so this is the only
    /// place a job's refund is answerable from (ADR 0029's explainability
    /// contract). Absent while the attempt is live.
    pub settlement: Option<Settlement>,
    /// The attempt's effective preemptibility (ADR 0044 §1), resolved at
    /// placement by [`StateMachine::effective_preemptible`] and recorded so a
    /// later edit to the job's entities neither exposes nor protects work
    /// already placed. When `true`, the policy's `preemptible_multiplier` is
    /// already folded into [`multiplier`](Self::multiplier).
    pub effective_preemptible: bool,
    /// The attempt's termination record (ADR 0044 §3), created at most once,
    /// while `Running`, by [`RecordAttemptNotified`](crate::command::RecordAttemptNotified).
    /// Its acknowledged `deadline` only ever moves earlier.
    pub preemption: Option<Preemption>,
    /// The completion cutoff this attempt was admitted under as drain
    /// backfill (ADR 0044 §5): the draining node's horizon at placement.
    /// `None` for an ordinary placement. It bounds the attempt for its whole
    /// life — dispatch derives the launch bound from it, and it keeps the
    /// node's horizon from moving later even once the attempt runs.
    pub drain_cutoff: Option<Timestamp>,
}

/// An allocation's replicated record plus its commit-order sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocationRecord {
    pub allocation: Allocation,
    /// Commit order: assigned from `next_allocation_seq` at creation.
    ///
    /// Funding iterates ascending `seq`, never id order.
    pub seq: u64,
}

/// A node's replicated record: descriptor plus its fencing epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRecord {
    pub node: Node,
    /// Bumped on (re)registration and on loss declaration; invalidates all
    /// coordinator→agent commands issued under earlier epochs (ADR 0009).
    pub epoch: u64,
    /// The agent's own announcement that it is shutting down (ADR 0041).
    ///
    /// Distinct from the operator's drain [`Node::drain`]. Set from the
    /// agent's reports and **cleared by a re-registration whose report does
    /// not carry it**, so an agent restart never leaves a node permanently
    /// drained, while an operator's drain survives it.
    pub draining: bool,
    /// The provider's interruption deadline the agent reported (ADR 0044
    /// §5), by its wall clock, so display-only. Rewritten with
    /// [`draining`](Self::draining) by registration and by
    /// [`SetNodeDraining`](crate::command::SetNodeDraining).
    pub interruption_deadline: Option<Timestamp>,
}

/// One node of the quota-entity tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaEntity {
    pub parent: Option<QuotaEntityId>,
    /// One path segment (ADR 0045's grammar), unique among the entity's
    /// siblings — both enforced at apply. The entity's path is derived from
    /// these at read time ([`StateMachine::quota_entity_path`]).
    pub name: String,
    /// The soft quota as a *stock* in µCU (ADR 0019); config tooling converts
    /// human rates.
    pub quota: CostUnits,
    pub usage: UsageState,
    /// When this entity was first configured, from the creating command's
    /// proposer stamp; preserved verbatim across every later reconfigure.
    pub created_at: Timestamp,
    /// The most recent `ConfigureQuotaEntity`'s proposer stamp. Equal to
    /// `created_at` on a freshly created entity.
    pub updated_at: Timestamp,
    /// Whether jobs under this entity may be preemptible (ADR 0044 §1),
    /// default `true`. `false` switches preemption off for the whole
    /// subtree: no job charging it or any descendant is effectively
    /// preemptible, whatever it declared. Read at placement only, so an edit
    /// never reaches an attempt already placed.
    pub preemptible: bool,
}

/// The default name of the token claim carrying a principal's groups
/// (ADR 0022). Also the value an absent `groups_claim` decodes to, so a
/// policy written without one keeps the documented default.
pub const DEFAULT_GROUPS_CLAIM: &str = "groups";

/// Maximum quota-tree depth.
///
/// Bounds the ancestor walk during charging so no command can turn apply
/// into unbounded work.
pub const QUOTA_TREE_DEPTH_CAP: u32 = 32;

/// Replicated cluster policy (ADR 0020).
///
/// Everything here would diverge scheduling or accounting if replicas
/// disagreed, so none of it may appear in a node config file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyConfig {
    pub cost_weights: CostWeights,
    pub decay: DecayPolicy,
    pub penalty_exponent_milli: u32,
    /// Maps the user-facing [`PriorityClass`] to a Q32.32 cost multiplier.
    ///
    /// The API resolves through this table at proposal time.
    pub priority_multipliers: BTreeMap<PriorityClass, PriorityMultiplier>,
    /// K: at most this many jobs hold accruing allocations at once
    /// (ADR 0014, default 4).
    pub accrual_limit: u32,
    /// Length of the intervals a job with no enforced `max_runtime` is
    /// charged in, seconds (ADR 0046): one interval up front at placement,
    /// then one more each time the attempt's runtime reaches the end of what
    /// it has paid for. Captured on the charge record at placement, so an
    /// edit never re-chunks an in-flight attempt. Validated > 0 at policy
    /// commit; 30 minutes by default.
    pub unbounded_charge_interval_s: u64,
    /// Q32.32 multiplier folded into the effective priority multiplier of
    /// any job placed without an enforced `max_runtime` (ADR 0029).
    /// Validated ≥ 1.0 at policy commit; 1.0 disables the surcharge.
    pub unbounded_runtime_multiplier: PriorityMultiplier,
    /// Parts-per-thousand of the unused charge refunded at true-up, applied
    /// to job-attributable outcomes of attempts that ran with a declared
    /// `max_runtime` (ADR 0029). Captured on the charge record at placement;
    /// validated ≤ 1000 at policy commit; 1000 restores full refunds.
    pub refund_fraction_milli: u32,
    /// Terminal jobs are eligible for `EvictTerminalJobs` this long after
    /// terminal state (ADR 0012).
    ///
    /// Consulted by the proposer, never by apply.
    pub terminal_retention: Duration,
    /// A node record that is draining and holds no live
    /// allocation is eligible for `EvictNodes` this long after the leader
    /// last heard from it (ADR 0041).
    ///
    /// Consulted by the proposer, never by apply — the silence is measured
    /// against the leader-local liveness marks of ADR 0040, which are not
    /// replicated state.
    pub node_retention: Duration,
    /// Default SIGTERM→SIGKILL grace for aborts.
    pub abort_grace: Duration,
    /// Q32.32 discount folded into an effectively preemptible attempt's
    /// charge multiplier at placement (ADR 0044 §1), exactly where the
    /// unbounded-runtime multiplier is folded and multiplying with it when
    /// both apply. Validated ≤ 1.0 at policy commit; default 0.75; 1.0
    /// disables the discount.
    pub preemptible_multiplier: PriorityMultiplier,
    /// The shortest notice a job may declare, and the notice a job that
    /// declares none is given (ADR 0044 §1). Default 60 s.
    pub preemption_notice_floor: Duration,
    /// The longest notice a job may declare (ADR 0044 §1): it bounds how
    /// long a termination can hold capacity. Validated ≥ the floor at policy
    /// commit. Default 5 min.
    pub preemption_notice_cap: Duration,
    /// A deadline drain's cleanup margin (ADR 0044 §5): the time left
    /// between `T_stop + abort_grace` and the drain's deadline for exits to
    /// be reported. See [`PolicyConfig::deadline_drain_times`]. Default 30 s.
    pub drain_cleanup_margin: Duration,
    /// Name of the token claim carrying a principal's groups (ADR 0022/0023),
    /// `"groups"` by default.
    ///
    /// Replicated policy rather than node config: replicas reading different
    /// claim names would disagree about authority. Apply never reads it —
    /// the resolved groups ride the command's [`Actor`] — but the API layer
    /// needs one cluster-wide answer.
    pub groups_claim: String,
}

impl Default for PolicyConfig {
    fn default() -> Self {
        PolicyConfig {
            cost_weights: CostWeights::default(),
            decay: DecayPolicy::DEFAULT,
            penalty_exponent_milli: DEFAULT_PENALTY_EXPONENT_MILLI,
            priority_multipliers: BTreeMap::new(),
            accrual_limit: 4,
            unbounded_charge_interval_s: DEFAULT_UNBOUNDED_CHARGE_INTERVAL_S,
            unbounded_runtime_multiplier: DEFAULT_UNBOUNDED_RUNTIME_MULTIPLIER,
            refund_fraction_milli: DEFAULT_REFUND_FRACTION_MILLI,
            terminal_retention: Duration::from_hours(72),
            node_retention: Duration::from_hours(24),
            abort_grace: Duration::from_secs(30),
            preemptible_multiplier: DEFAULT_PREEMPTIBLE_MULTIPLIER,
            preemption_notice_floor: DEFAULT_PREEMPTION_NOTICE_FLOOR,
            preemption_notice_cap: DEFAULT_PREEMPTION_NOTICE_CAP,
            drain_cleanup_margin: DEFAULT_DRAIN_CLEANUP_MARGIN,
            groups_claim: DEFAULT_GROUPS_CLAIM.to_string(),
        }
    }
}

/// Default [`PolicyConfig::preemption_notice_floor`]: 60 s (ADR 0044 §6).
/// Also the value an absent field decodes to.
pub const DEFAULT_PREEMPTION_NOTICE_FLOOR: Duration = Duration::from_secs(60);

/// Default [`PolicyConfig::preemption_notice_cap`]: 5 min (ADR 0044 §6).
/// Also the value an absent field decodes to.
pub const DEFAULT_PREEMPTION_NOTICE_CAP: Duration = Duration::from_mins(5);

/// Default [`PolicyConfig::drain_cleanup_margin`]: 30 s (ADR 0044 §5).
/// Also the value an absent field decodes to.
pub const DEFAULT_DRAIN_CLEANUP_MARGIN: Duration = Duration::from_secs(30);

/// A deadline drain's two instants (ADR 0044 §5), from its deadline `D`:
///
/// ```text
/// T_stop   = D − drain_cleanup_margin − abort_grace
/// T_notice = T_stop − preemption_notice_cap
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeadlineDrainTimes {
    /// When the coordinator plans every attempt still running to be stopped.
    pub t_stop: Timestamp,
    /// When notices go out, and when backfill admission closes.
    pub t_notice: Timestamp,
}

impl PolicyConfig {
    /// `T_stop` and `T_notice` of a deadline drain with deadline `deadline`,
    /// under this policy (ADR 0044 §5). Apply, the scheduler's admission, the
    /// read model, and dispatch all use this one helper.
    pub fn deadline_drain_times(&self, deadline: Timestamp) -> DeadlineDrainTimes {
        let t_stop = deadline
            .saturating_sub(self.drain_cleanup_margin)
            .saturating_sub(self.abort_grace);
        DeadlineDrainTimes {
            t_stop,
            t_notice: t_stop.saturating_sub(self.preemption_notice_cap),
        }
    }

    /// The least lead a deadline drain may be given from the coordinator's
    /// receipt: `preemption_notice_cap + abort_grace + drain_cleanup_margin`
    /// (ADR 0044 §5, "the deadline never moves later").
    pub fn deadline_drain_min_lead(&self) -> Duration {
        self.preemption_notice_cap
            .saturating_add(self.abort_grace)
            .saturating_add(self.drain_cleanup_margin)
    }
}

/// Why a committed command was refused.
///
/// The rejection is part of the deterministic apply result: every replica
/// computes the identical reason, state changes only by the `version` bump,
/// and the proposer observes it through the leader's apply result. See the
/// taxonomy table in `docs/architecture/command-catalog.md`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RejectionReason {
    #[error("job {0} not found")]
    UnknownJob(JobId),
    #[error("node {0} not found")]
    UnknownNode(NodeId),
    #[error("attempt {0} not found")]
    UnknownAttempt(AttemptId),
    #[error("allocation {0} not found")]
    UnknownAllocation(AllocationId),
    #[error("quota entity {0} not found")]
    UnknownQuotaEntity(QuotaEntityId),
    /// The id is already taken by a different submission: a different spec,
    /// or the same spec from a different principal (ADR 0026 as amended).
    #[error("job {0} already exists with a different spec or submitter")]
    SubmitSpecMismatch(JobId),
    /// The same job id appears more than once within one submission
    /// (ADR 0048). Refuses every occurrence after the first.
    #[error("job {0} appears more than once in this submission")]
    DuplicateJobInSubmission(JobId),
    /// The same job id appears more than once within one `AbortJobs`
    /// (ADR 0049). Refuses every occurrence after the first.
    #[error("job {0} appears more than once in this abort")]
    DuplicateJobInAbort(JobId),
    /// A fresh submission's client-minted id is not a UUIDv7 within the
    /// admission window around its `submitted_at` (ADR 0026 as amended).
    #[error("invalid job id: {0}")]
    InvalidJobId(JobIdError),
    #[error("attempt {0} already exists")]
    DuplicateAttempt(AttemptId),
    #[error("allocation {0} already exists")]
    DuplicateAllocation(AllocationId),
    #[error("invalid job metadata: {0}")]
    InvalidJobMetadata(String),
    #[error("invalid job environment: {0}")]
    InvalidJobEnv(String),
    /// The job's `[preemption]` table broke a policy bound (ADR 0044 §1).
    #[error("invalid job preemption: {0}")]
    InvalidJobPreemption(String),
    #[error("job {0} is terminal")]
    JobTerminal(JobId),
    /// An abort's reason is over
    /// [`MAX_ABORT_REASON_BYTES`](coppice_core::job::MAX_ABORT_REASON_BYTES)
    /// (ADR 0049).
    #[error("invalid abort reason: {0}")]
    InvalidAbortReason(String),
    #[error("job {0} is not queued")]
    JobNotQueued(JobId),
    #[error("job {0} is not terminal")]
    JobNotTerminal(JobId),
    #[error("attempt {0} already passed this transition")]
    StaleAttemptState(AttemptId),
    #[error("attempt {attempt} is not on node {node}")]
    AttemptNotOnNode { attempt: AttemptId, node: NodeId },
    #[error("allocation {0} is not accruing")]
    AllocationNotAccruing(AllocationId),
    /// The node is draining — by the operator's record or the agent's
    /// announcement — and does not admit this placement (ADR 0044 §5).
    #[error("node {0} is draining")]
    NodeDraining(NodeId),
    /// The node is `preemptible_only` and the job is not effectively
    /// preemptible (ADR 0044 §4).
    #[error("node {0} accepts only preemptible work")]
    NodeRequiresPreemptible(NodeId),
    /// A deadline drain whose deadline leaves less than
    /// `preemption_notice_cap + abort_grace + drain_cleanup_margin` from the
    /// command's receipt (ADR 0044 §5).
    #[error(
        "drain deadline for node {node} is too soon: a deadline drain needs at least {min_lead} \
         from now (preemption_notice_cap + abort_grace + drain_cleanup_margin)"
    )]
    DrainDeadlineTooSoon { node: NodeId, min_lead: Duration },
    /// A replacement deadline arrived once the deadline on record had
    /// reached its notice time (ADR 0044 §5): notices may already be out.
    #[error(
        "node {node}'s drain deadline can no longer be replaced: its notice time {notice_at} has \
         passed; undrain and drain again to start over"
    )]
    DrainNoticeStarted { node: NodeId, notice_at: Timestamp },
    /// Eviction of a node that is not draining by either flag (ADR 0041).
    #[error("node {0} is not draining")]
    NodeNotDraining(NodeId),
    /// A preempting placement's victim, or its eviction group, failed apply's
    /// re-validation (ADR 0044 §4) — a proposer bug. `allocation` is the
    /// victim refused, or the group's first victim for a group-wide refusal.
    #[error("allocation {allocation} cannot be preempted: {refusal}")]
    InvalidPreemption {
        allocation: AllocationId,
        refusal: PreemptionRefusal,
    },
    #[error("node {0} still holds a live allocation")]
    NodeNotEmpty(NodeId),
    #[error("attempt {0} is not charged in intervals")]
    AttemptNotIntervalCharged(AttemptId),
    #[error("observed set for node {node} carries epoch {got}, current is {current}")]
    StaleNodeEpoch {
        node: NodeId,
        current: u64,
        got: u64,
    },
    #[error("allocation {0} requests more than the node's total capacity")]
    RequestExceedsNodeCapacity(AllocationId),
    #[error("batch would leave more than {limit} jobs accruing")]
    AccrualLimitExceeded { limit: u32 },
    #[error("batch would leave node {node} accruing for more than one job")]
    PerNodeAccrualExceeded { node: NodeId },
    #[error("placement shape unsupported in v1 (one allocation, singleton group)")]
    UnsupportedPlacementShape,
    /// Creating the entity under its parent would put it deeper than
    /// [`QUOTA_TREE_DEPTH_CAP`] levels.
    #[error(
        "quota entity {0} would sit deeper than the {QUOTA_TREE_DEPTH_CAP}-level tree depth cap"
    )]
    QuotaEntityTooDeep(QuotaEntityId),
    /// The request names an existing entity with a different name or parent:
    /// both are fixed at creation, and only the quota can change (ADR 0045).
    #[error(
        "quota entity {0} already exists with a different name or parent; \
         an entity's name and parent are fixed at creation, only its quota can change"
    )]
    QuotaEntityImmutable(QuotaEntityId),
    /// The name broke the ADR 0045 segment grammar; the text names the input
    /// and the rule.
    #[error("{0}")]
    InvalidQuotaEntityName(String),
    /// The quota was zero. A quota must be at least
    /// [`coppice_core::quota::MIN_QUOTA`]: a zero quota makes any usage an
    /// infinite over-quota ratio (ADR 0047).
    #[error("quota entity {0} must have a quota of at least 1 µCU")]
    ZeroQuota(QuotaEntityId),
    /// Another entity under the same parent (or another root) already holds
    /// the name (ADR 0045).
    #[error("quota entity name {name:?} is already taken under the same parent by {holder}")]
    QuotaEntityNameTaken { name: String, holder: QuotaEntityId },
    #[error("invalid policy: {0}")]
    InvalidPolicy(String),
    #[error("permission denied: {0}")]
    PermissionDenied(String),
    #[error("invalid authorization: {0}")]
    InvalidAuthorization(String),
    #[error(
        "authorization would retain no unscoped admin binding; at least one is required so an \
         accidental lockout stays loud (ADR 0023)"
    )]
    AuthorizationLockout,
    #[error("cluster version {requested} is not above current {current}")]
    ClusterVersionNotMonotonic { current: u32, requested: u32 },
    #[error("machine {machine} / raft node {raft_node_id} binding conflicts with an existing one")]
    MachineIdentityConflict {
        machine: MachineId,
        raft_node_id: u64,
    },
    #[error(
        "machine {machine} / raft node {raft_node_id} is already bound at a different address; \
         address changes go through the operator set-address path (ADR 0037 §7)"
    )]
    MachineAddressConflict {
        machine: MachineId,
        raft_node_id: u64,
    },
    #[error(
        "raft node {raft_node_id} carries no machine-identity binding; rebind repoints an \
         existing binding, it never creates one (ADR 0037 §6)"
    )]
    UnknownMachineBinding { raft_node_id: u64 },
    #[error(
        "machine {0} carries no machine-identity binding; retire marks an existing binding, it \
         never creates one (ADR 0037 §7 learner GC)"
    )]
    UnknownMachineIdentity(MachineId),
    #[error(
        "machine {machine} was retired by learner GC and is never re-admitted (ADR 0037 §7 \
         one-seat-ever)"
    )]
    MachineIdentityRetired { machine: MachineId },
    #[error("enrollment token {0} already exists")]
    DuplicateEnrollToken(EnrollTokenId),
    #[error("enrollment token {0} not found")]
    UnknownEnrollToken(EnrollTokenId),
    #[error("command shape invalid: {0}")]
    InvalidCommand(String),
    #[error("batch rejected; per-item diagnostics attached")]
    InvalidBatch(Vec<Rejection>),
    #[error(
        "no certificate at a non-active position of the recorded bundle carries serial {serial}; \
         a staged root is never the active signing root (ADR 0037 §4)"
    )]
    UnknownStagedRoot { serial: String },
    #[error(
        "staged-root scope mismatch: this cluster stages {expected:?} but the command names \
         {got} (ADR 0037 §4)"
    )]
    StagedRootMismatch {
        expected: Option<String>,
        got: String,
    },
}

/// One item's rejection within an otherwise-processed batch: the failing
/// item's position and why it was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    /// Zero-based position of the offending item within the submitted batch.
    pub item_index: u32,
    /// Why the item at `item_index` was refused.
    pub reason: RejectionReason,
}

/// Change events produced by an accepted command — derived output for the
/// event fanout (ADR 0008) and the coordinator runtime, never read back by
/// apply.
///
/// Every attempt- and allocation-scoped event carries its owning job and node
/// ids as **scope keys**, stamped during apply while the association is
/// authoritative. Scoped subscriptions (ADR 0008) filter on these directly;
/// the fanout never has to look the owner up in mutable state that may have
/// moved on by delivery time (KOI-3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    JobSubmitted {
        job: JobId,
    },
    JobStateChanged {
        job: JobId,
        from: JobState,
        to: JobState,
    },
    AttemptStateChanged {
        attempt: AttemptId,
        job: JobId,
        node: NodeId,
        state: AttemptState,
    },
    AllocationFunded {
        allocation: AllocationId,
        job: JobId,
        node: NodeId,
    },
    /// An abort needs a `StopJob` sent to this node — apply does no I/O; the
    /// runtime acts on this.
    StopRequested {
        node: NodeId,
        allocation: AllocationId,
        job: JobId,
    },
    /// The scheduler chose this running attempt as a victim (ADR 0044 §4):
    /// its termination record was created unacknowledged, and the runtime
    /// sends `PreemptJob` to its node — apply does no I/O.
    PreemptRequested {
        attempt: AttemptId,
        allocation: AllocationId,
        job: JobId,
        node: NodeId,
        reason: PreemptReason,
        /// The victim's declared notice, resolved at submission: what the
        /// agent counts down from delivery.
        notice: Duration,
    },
    /// A running attempt's termination record was created or its
    /// acknowledged deadline moved earlier (ADR 0044 §3).
    AttemptNotified {
        attempt: AttemptId,
        job: JobId,
        node: NodeId,
    },
    NodeEpochBumped {
        node: NodeId,
        epoch: u64,
    },
    JobEvicted {
        job: JobId,
        /// The evicted job's scope keys as of immediately **before** the
        /// removal — the ADR 0043 "before" half of a subscription match, and
        /// the only half there is: the job is gone from state by the time the
        /// fanout sees this, so nothing could look them up afterwards. Moved
        /// out of the removed record, never cloned.
        ///
        /// Events are derived output, never replicated and never persisted,
        /// so carrying them here costs nothing on the log or in a snapshot.
        /// They are also not on the wire: `TimelineEventBody` stays thin.
        scope: JobScope,
    },
    /// A job's metadata map changed (ADR 0042). Emitted only when the stored
    /// map actually differs; an update that computes to the same map is an
    /// accepted no-op with no event.
    JobMetadataUpdated {
        job: JobId,
        /// The map the job carried immediately **before** this update, moved
        /// out as the new one was installed. The rest of the job's scope keys
        /// are unchanged by this command, so the fanout composes the "before"
        /// view from this map and the batch's after-scope (ADR 0043). Derived
        /// output only — never replicated, never on the wire.
        previous: coppice_core::metadata::JobMetadata,
    },
    QuotaEntityConfigured {
        entity: QuotaEntityId,
    },
    PolicyUpdated,
    AuthorizationUpdated,
    ClusterVersionBumped {
        to: u32,
    },
}

impl Event {
    /// The job this event is scoped to, or `None` for a cluster- or
    /// node-scoped one.
    ///
    /// The single place that knows which variants are job-scoped, so the apply
    /// loop's after-key resolution and the fanout's subscription matching
    /// cannot disagree about the set (ADR 0043).
    pub fn job(&self) -> Option<JobId> {
        match self {
            Event::JobSubmitted { job }
            | Event::JobStateChanged { job, .. }
            | Event::AttemptStateChanged { job, .. }
            | Event::AllocationFunded { job, .. }
            | Event::StopRequested { job, .. }
            | Event::PreemptRequested { job, .. }
            | Event::AttemptNotified { job, .. }
            | Event::JobEvicted { job, .. }
            | Event::JobMetadataUpdated { job, .. } => Some(*job),
            Event::NodeEpochBumped { .. }
            | Event::QuotaEntityConfigured { .. }
            | Event::PolicyUpdated
            | Event::AuthorizationUpdated
            | Event::ClusterVersionBumped { .. } => None,
        }
    }
}

/// The successful result of applying one command.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Applied {
    pub events: Vec<Event>,
    /// What a `SubmitJobs` or an `AbortJobs` did with each of its jobs, in
    /// payload order (ADR 0048, ADR 0049). Empty for every other command.
    pub jobs: Vec<JobOutcome>,
}

/// What one job of a `SubmitJobs` or an `AbortJobs` came to (ADR 0048,
/// ADR 0049). Each job is judged on its own: a refused job has zero effects,
/// and the others still apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobOutcome {
    /// A fresh job, inserted and queued; it emitted its events.
    Submitted,
    /// An idempotent repeat of a committed submission (ADR 0026): nothing
    /// changed and nothing was emitted.
    AlreadySubmitted,
    /// `AbortJobs` only: the job has a committed abort request — newly set,
    /// or one an earlier command already set, which stands unchanged.
    AbortAccepted,
    /// Refused, with why. Nothing changed for this job. For an abort,
    /// `UnknownJob` and `JobTerminal` are the expected refusals.
    Refused(RejectionReason),
}
