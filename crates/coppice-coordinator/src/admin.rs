//! The membership admin surface (ADR 0016).
//!
//! Two halves share this module. The **server** ([`AdminService`]) implements
//! the generated `RaftAdminService` over the local [`Consensus`] seam and
//! [`NodeHandle`]; `bootstrap` mounts it on the coordinator's mTLS server next
//! to the Raft transport. The **client** helpers ([`admin_channel`] and the
//! per-verb wrappers) dial that surface over mTLS; the CLI ([`run_cli`]) and
//! the multi-node integration test share them, so the poll-until-caught-up
//! promotion loop lives in exactly one place.
//!
//! Every RPC first authorizes the caller against the ADR 0037 §7 refusal
//! matrix — keyed on the *profile and subject of the mTLS session's client
//! certificate*, never on anything in the request body — and then checks the
//! request's stamped cluster identity (ADR 0016) before touching Raft,
//! mirroring the transport handler in `coppice-consensus`.

// tonic's generated service trait returns `Result<_, Status>`; `Status` is a
// large error type, and the signatures here are dictated by that trait.
#![allow(clippy::result_large_err)]

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};
use tonic::{Code, Request, Response, Status};

use coppice_api::http::HealthVerdict;

use coppice_consensus::{
    ClusterSummary, Consensus, ConsensusError, CoordinatorId, NodeHandle, PromotionPlan,
    ReplacementPlan,
};
use coppice_core::id::{EnrollTokenId, MachineId, NodeId};
use coppice_core::time::{Duration as CoreDuration, Timestamp};
use coppice_net::admin::{Client, RaftAdminService, Server};
use coppice_proto::convert::{enroll_role_from_pb, enroll_role_to_pb};
use coppice_proto::pb::raft::v1 as pb;
use coppice_state::command::{
    BindMachineIdentity, ConfirmKeyPossession, ConfirmStagedKeyPossession, MintEnrollToken,
    RebindMachineAddress, RecordKeyTransferIntent, RecordStagedKeyTransferIntent,
    RevokeEnrollToken, RevokeIdentity,
};
use coppice_state::{Command, RejectionReason, RevokedIdentity};
use coppice_tls::pki;
use coppice_tls::TlsStore;

use crate::cli::{AdminArgs, AdminVerb};
use crate::config;
use crate::enroll::{self, EnrollContext, EnrollError, EnrollRequest};
use crate::tasks::api_server;

/// How long a CA-key recipient waits, in total, for what it checks a
/// transfer against — the sender's machine binding, a known leader, and the
/// cluster's CA certificate — to become visible in its own applied state
/// before refusing the transfer (ADR 0037 §4). One budget covers all three
/// reads: they wait out the same apply lag.
///
/// A candidate is keyed the moment it clears the replication-lag gate, and
/// apply plus view publication trail commit by a small margin — so "I have
/// not applied the binding / the CA yet" is a race with the promotion, not a
/// fact about the cluster. Waiting it out here keeps a one-tick race out of
/// the convergence loop's surfaced refusals (§9), and out of an operator's
/// one-shot `PromoteVoter` / `ReplaceVoter` right after admission.
const TRANSFER_VISIBILITY_WAIT: Duration = Duration::from_secs(5);

/// Poll cadence for [`TRANSFER_VISIBILITY_WAIT`].
const TRANSFER_VISIBILITY_POLL: Duration = Duration::from_millis(25);

/// What a CA-key recipient concluded about a transfer's sender (ADR 0037 §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TransferSender {
    /// The sender's machine is bound to the seat this replica sees as leader.
    Leader,
    /// This replica knew no leader when the wait expired.
    NoLeader,
    /// The sender's machine is bound to `bound` (or to no seat, for `None`),
    /// which is not `leader`.
    NotLeader {
        bound: Option<CoordinatorId>,
        leader: CoordinatorId,
    },
}

/// Decide whether a CA-key transfer came from the leader, waiting until
/// `deadline` for the inputs to become visible.
///
/// `observe` reads this replica's applied view: the seat the sender's machine
/// is bound to, and the leader it currently knows. Only *missing* inputs are
/// waited for — an unapplied binding or a not-yet-known leader is the
/// apply-trails-commit race [`TRANSFER_VISIBILITY_WAIT`] exists for. A binding
/// that is applied and names a seat other than the known leader is a real
/// answer, refused at once.
async fn await_transfer_sender(
    mut observe: impl FnMut() -> (Option<CoordinatorId>, Option<CoordinatorId>),
    deadline: tokio::time::Instant,
) -> TransferSender {
    loop {
        let (bound, leader) = observe();
        let settled = match (bound, leader) {
            (Some(node), Some(leader)) if node == leader => return TransferSender::Leader,
            (Some(_), Some(leader)) => return TransferSender::NotLeader { bound, leader },
            (None, Some(leader)) => TransferSender::NotLeader { bound, leader },
            (_, None) => TransferSender::NoLeader,
        };
        if tokio::time::Instant::now() >= deadline {
            return settled;
        }
        tokio::time::sleep(TRANSFER_VISIBILITY_POLL).await;
    }
}

/// How long [`admin_channel`] may spend establishing a connection before it
/// gives up.
///
/// tonic's default is *no* connect timeout at all, so a dial to a black-holed
/// endpoint — a host that dropped off the network, a firewall that swallows
/// SYNs, an address that moved — parks the caller forever. Several of those
/// callers are request handlers (dial-back verification runs inside the
/// `AddLearner` handler) or single-threaded loops (convergence, §6), where one
/// unbounded dial stalls the whole verb. Ten seconds is well past any healthy
/// LAN or WAN handshake and comfortably inside the deadlines the callers
/// themselves impose.
///
/// Deliberately *only* a connect timeout: no blanket per-request deadline is
/// set on the channel, because some admin RPCs (a promotion that waits for a
/// joint commit, a key transfer) legitimately run long and already carry
/// bounds of their own.
const ADMIN_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long leader-side dial-back verification waits for the claimed endpoint
/// to answer `ProbeCluster` (ADR 0037 §6).
///
/// Matches the 15s handshake bound `coppice_tls::read_serving_leaf` already
/// applies to the sibling fact (`serving_machine`), so both halves of the
/// dial-back cost the same worst case. Bounded for the same reason
/// [`crate::convergence::Convergence::probe`] bounds its own probe: a
/// black-holed address must cost one timeout, not a hung tick — and here the
/// hung caller would be the `AddLearner` *handler*, which holds up the joiner
/// and, during shutdown, the daemon's drain of in-flight requests.
const DIAL_BACK_PROBE_TIMEOUT: Duration = Duration::from_secs(15);

// ---------------------------------------------------------------------------
// Machine-readable status markers
// ---------------------------------------------------------------------------
//
// The convergence loop (ADR 0037 §6) classifies admin refusals by *prefix*,
// because gRPC carries one code and one string and the codes alone cannot
// separate "keep polling" from "stop, an operator must look at this". These are
// the stable prefixes; each is deliberately distinct from the `LearnerNotCaughtUp`
// message's "behind" marker, which `is_learner_behind` keys the promotion poll
// loop on. Changing one of these strings is a wire-visible change.

/// `PromoteVoter` refused because the voter set is already at `cluster_size`
/// (ADR 0037 §7). **Retryable by polling**: the caller stays a caught-up
/// learner and re-offers itself — it is then either the `new_node_id` of a
/// pending `ReplaceVoter` or waiting on an evidence-gated removal.
pub const VOTER_SET_FULL: &str = "voter-set-full";

/// `AddLearner`/`SetNodeAddress` named a node id that is not in membership
/// (ADR 0037 §6). Terminal: no amount of waiting introduces it.
pub const UNKNOWN_NODE: &str = "unknown-node";

/// `AddLearner` named a node already in membership at a *different* address
/// (ADR 0037 §6). Terminal — there is no silent repointing; an instance whose
/// address changed is a new instance.
pub const ADDRESS_CONFLICT: &str = "address-conflict";

/// A machine identity is already bound to a different raft seat, or the seat
/// to a different identity (ADR 0037 §7). Terminal: a duplicated or stolen
/// credential, or a misissuance — an operator problem to see.
pub const MACHINE_IDENTITY_CONFLICT: &str = "machine-identity-conflict";

/// The same `(machine, node id)` pair re-offered at a different address
/// (ADR 0037 §7). Terminal: address changes go through the operator-only
/// `set-address` path, never through re-admission.
pub const MACHINE_ADDRESS_CONFLICT: &str = "machine-address-conflict";

/// The ADR 0037 §7 refusal matrix said no for this caller profile. Terminal.
pub const NOT_AUTHORIZED: &str = "not-authorized";

/// The request's `history_id` names a different raft history than this node's
/// stamp (ADR 0016). Terminal: two histories can never merge — this is a
/// wrong data volume or a wiped-and-re-formed cluster, an operator problem
/// that no amount of retrying changes.
pub const HISTORY_CONFLICT: &str = "history-conflict";

/// Dial-back verification of an advertised endpoint failed (ADR 0037 §6
/// step 3). Retryable in principle — the endpoint may not be serving yet —
/// so the convergence loop re-enters from the top rather than giving up.
pub const ENDPOINT_UNVERIFIED: &str = "endpoint-unverified";

/// `PromoteVoter` would exceed `cluster_size` and no voter qualifies as
/// evidence-dead (ADR 0037 §7 "the hands-off path"). **Retryable by polling**,
/// exactly like [`VOTER_SET_FULL`]: a live predecessor never qualifies, so
/// this is the steady state of a launch-before-terminate rollout until an
/// operator drives `ReplaceVoter` — or of a terminate-before-launch one until
/// `removal_grace` elapses.
pub const NO_REMOVABLE_PEER: &str = "no-removable-peer";

/// A membership change was refused because it would leave the continuing
/// voter set with no confirmed CA-key holder (ADR 0037 §4). Terminal: a lost
/// confirmation or a corrupt key file is a repair condition, not a wait.
pub const NO_KEY_HOLDER: &str = "no-key-holder";

/// The leader could not load its own CA key to transfer it (missing, wrong
/// permissions, or not matching the replicated CA certificate — ADR 0037 §4).
/// Terminal: the promotion cannot proceed until an operator repairs custody
/// on the leader's disk.
pub const KEY_UNAVAILABLE: &str = "key-unavailable";

/// The machine identity behind this request has been retired (ADR 0037 §7
/// one-seat-ever): the learner-GC task marked its binding dead before
/// releasing the seat, and a re-arriving installation with that identity is
/// refused forever. Terminal — a replacement installation starts with fresh
/// state and mints a fresh identity.
pub const IDENTITY_RETIRED: &str = "identity-retired";

/// A membership change was refused because the leader cannot see a live
/// majority of the voter set it would leave behind (ADR 0037 §7's second
/// postcondition). Retryable: contact may recover.
pub const QUORUM_AT_RISK: &str = "quorum-at-risk";

/// `ReplaceVoter` named a `new_node_id` that is already a voter, outside the
/// exact idempotent no-op (`new` a voter AND `old` absent) (ADR 0037 §6/§7).
/// Terminal: the verb promotes a caught-up learner, and accepting a sitting
/// voter would quietly turn the call into a bare removal of `old`.
pub const NEW_ALREADY_VOTER: &str = "new-already-voter";

/// `PromoteVoter` refused because the learner is still catching up
/// (`LearnerNotCaughtUp`). Retryable by polling: the human tail keeps the
/// word "behind", which `is_learner_behind` keys the CLI's promotion poll
/// loop on.
pub const LEARNER_BEHIND: &str = "learner-behind";

/// Whether `message` begins with `marker` as a whole prefix (`marker` then
/// `:`), so classification can never be fooled by a marker string appearing
/// mid-sentence in some other refusal's human tail.
pub fn has_marker(message: &str, marker: &str) -> bool {
    message
        .strip_prefix(marker)
        .is_some_and(|rest| rest.starts_with(':'))
}

// ---------------------------------------------------------------------------
// Test-only crash injection (ADR 0037 §4)
// ---------------------------------------------------------------------------

/// The env var an integration test sets to arm [`promote_voter`]'s one
/// failpoint. Never read except when this exact var is present, so a real
/// daemon's environment is never in a position to trip it.
const TEST_FAILPOINT_ENV: &str = "COPPICE_TEST_FAILPOINT";

/// The failpoint name: abort `PromoteVoter` between `ensure_key_transferred`
/// and `commit_promotion` — the ADR §4 crash window whose custody statement
/// this exists to stage deterministically ("a crash between key receipt and
/// the joint change leaves a caught-up learner holding the key for the
/// promotion it was already gated into").
pub const PROMOTE_AFTER_KEY_TRANSFER: &str = "promote-after-key-transfer";

/// Fire-once latch for [`PROMOTE_AFTER_KEY_TRANSFER`]. Process-global and
/// deliberately so: this is production code reachable only through the gRPC
/// surface, so there is no per-call test parameter to thread a `Failpoint`
/// enum through the way `formation::Failpoint` does — and the integration
/// harness runs every daemon of one test process in a single address space,
/// so this flag (like the env var that arms it) is shared by all of them.
/// Set the env var immediately before the one `PromoteVoter` call under test
/// and keep that test alone in its file, or a second test's promotion in the
/// same process could observe the latch already fired (or, worse, fire the
/// abort itself).
static PROMOTE_AFTER_KEY_TRANSFER_FIRED: AtomicBool = AtomicBool::new(false);

/// Consult and, at most once per process, fire the [`PROMOTE_AFTER_KEY_TRANSFER`]
/// failpoint. A no-op in every real deployment and in any test process that
/// never sets [`TEST_FAILPOINT_ENV`].
fn maybe_fire_promote_after_key_transfer_failpoint() -> Result<(), Status> {
    if !failpoint_fires(
        PROMOTE_AFTER_KEY_TRANSFER,
        &PROMOTE_AFTER_KEY_TRANSFER_FIRED,
    ) {
        return Ok(());
    }
    Err(Status::internal(
        "promotion aborted at the promote-after-key-transfer failpoint (test-only)",
    ))
}

/// Whether the failpoint `name` is armed by [`TEST_FAILPOINT_ENV`] **and** its
/// fire-once latch is still unspent — the shared body of every failpoint in the
/// tree, so `rotate.rs`'s crash windows obey exactly the same contract as this
/// module's two.
///
/// Fire-once is the contract, not an optimization: the tests that arm these
/// re-enter the very code path they aborted (that is the recovery under test),
/// and a latch that fired twice would abort the recovery as well.
pub(crate) fn failpoint_fires(name: &str, latch: &AtomicBool) -> bool {
    if std::env::var(TEST_FAILPOINT_ENV).ok().as_deref() != Some(name) {
        return false;
    }
    latch
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok()
}

/// The failpoint name for the OTHER crash window of the transfer protocol:
/// abort between the candidate's durable transfer acknowledgement and the
/// `ConfirmKeyPossession` proposal — the window in which a leader crash
/// leaves a keyed disk whose possession fact never replicated. The
/// transfer-intent fact (committed before the key leaves this disk) is what
/// keeps that disk visible in custody accounting; this failpoint exists to
/// prove it.
pub const TRANSFER_BEFORE_CONFIRM: &str = "transfer-before-confirm";

/// Fire-once latch for [`TRANSFER_BEFORE_CONFIRM`]; same process-global
/// contract and caveats as [`PROMOTE_AFTER_KEY_TRANSFER_FIRED`].
static TRANSFER_BEFORE_CONFIRM_FIRED: AtomicBool = AtomicBool::new(false);

/// Consult and, at most once per process, fire the
/// [`TRANSFER_BEFORE_CONFIRM`] failpoint. A no-op in every real deployment
/// and in any test process that never sets [`TEST_FAILPOINT_ENV`].
fn maybe_fire_transfer_before_confirm_failpoint() -> Result<(), Status> {
    if !failpoint_fires(TRANSFER_BEFORE_CONFIRM, &TRANSFER_BEFORE_CONFIRM_FIRED) {
        return Ok(());
    }
    Err(Status::internal(
        "key transfer aborted at the transfer-before-confirm failpoint (test-only)",
    ))
}

/// The failpoint a **recipient** arms to simulate a disk that cannot persist a
/// pushed staged CA key: `TransferCaKey` refuses after every check has passed,
/// exactly where the durable write would be.
///
/// It exists because "the voter could not write the key" must be
/// indistinguishable, at the gate, from "the voter was unreachable": both are
/// the absence of a replicated confirmation, and both must park the rotation in
/// the staged phase rather than let it activate.
pub const STAGED_KEY_WRITE_FAILS: &str = "staged-key-write-fails";

/// Fire-once latch for [`STAGED_KEY_WRITE_FAILS`]; same process-global
/// contract and caveats as [`PROMOTE_AFTER_KEY_TRANSFER_FIRED`].
static STAGED_KEY_WRITE_FAILS_FIRED: AtomicBool = AtomicBool::new(false);

// ---------------------------------------------------------------------------
// Server side
// ---------------------------------------------------------------------------

/// Serves the membership admin RPCs over the local consensus seam (ADR 0016),
/// plus `ProbeCluster` (ADR 0037 §3).
///
/// The service is mounted **before** a cluster exists, because a parked or
/// fail-stopped daemon must still answer `ProbeCluster` — that is how a peer
/// learns it is not the cluster, and how the closed pre-formation surface is
/// visible without being joinable. Every membership verb is therefore gated
/// on formation having completed: until then they are refused, which is the
/// ADR's "membership verbs are refused" made concrete in one place.
///
/// Cheaply cloneable: the daemon keeps one handle to attach the consensus
/// seam through and hands another to the mounted tonic server, so the service
/// can be mounted before the thing it serves exists.
pub struct AdminService<C: Consensus> {
    inner: Arc<AdminInner<C>>,
}

impl<C: Consensus> Clone for AdminService<C> {
    fn clone(&self) -> Self {
        AdminService {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct AdminInner<C: Consensus> {
    /// `None` until formation completes; the membership verbs need it.
    seam: RwLock<Option<Seam<C>>>,
    phase: Arc<crate::formation::PhaseState>,
    /// This daemon's data directory: where the CA key lives on a voter's disk
    /// (ADR 0037 §4). The signing verbs below load it per request rather than
    /// holding it, so a re-rooted key is picked up without a restart.
    data_dir: PathBuf,
    /// The daemon's live TLS material, used for two things the admin surface
    /// cannot do without: the **CA bundle** that classifies a caller's leaf
    /// before the cluster is formed (ADR 0037 §7 authorization must work in
    /// the parked phase too, where there is no replicated state to read the
    /// CA from), and the **client identity** the leader dials back with when
    /// verifying an advertised endpoint (§6 step 3).
    ///
    /// Behind a lock and `Option` because the daemon may bind and serve this
    /// surface before it has any material at all — a store minted by
    /// formation is published here when the seam attaches. With no store and
    /// no replicated CA, no caller can be classified and every verb is
    /// refused, which is the fail-closed direction.
    tls: RwLock<Option<Arc<TlsStore>>>,
    /// The argon2id cost minted token secrets are hashed at (`[token_kdf]`,
    /// ADR 0037 §5). Node-local: only the PHC string is replicated.
    token_kdf: pki::TokenKdf,
    /// This daemon's node-liveness map (ADR 0009) — the same handle ingestion
    /// marks and housekeeping seeds, shared here so `FetchNodeLiveness` can
    /// serve it to a replica that does not lead (ADR 0040).
    ///
    /// Not behind a lock or an `Option`, unlike `seam` and `tls`: the map is
    /// created once per daemon and outlives every leadership term, and what it
    /// holds is already term-scoped (`crate::liveness`). A replica that is not
    /// the leader of the term it names gets an empty snapshot from the map
    /// itself, which is why this needs no gating of its own.
    liveness: crate::liveness::NodeLiveness,
}

/// The consensus-backed half of [`AdminService`], present only once formed.
struct Seam<C: Consensus> {
    consensus: Arc<C>,
    handle: NodeHandle,
}

impl<C: Consensus> AdminService<C> {
    /// A service on a daemon with no cluster yet: `ProbeCluster` answers from
    /// `phase`, every membership verb is refused.
    ///
    /// `tls` is the daemon's material if it has any. It may legitimately be
    /// `None` — the ADR 0037 §4 minimal deployment provisions no certificates
    /// and formation mints the first leaf — but the admin surface can only be
    /// *served* over mTLS, so whenever it is reachable a store must be
    /// present, either here or via [`attach`](Self::attach).
    pub(crate) fn unformed(
        phase: Arc<crate::formation::PhaseState>,
        data_dir: PathBuf,
        tls: Option<Arc<TlsStore>>,
        token_kdf: pki::TokenKdf,
        liveness: crate::liveness::NodeLiveness,
    ) -> Self {
        AdminService {
            inner: Arc::new(AdminInner {
                seam: RwLock::new(None),
                phase,
                data_dir,
                tls: RwLock::new(tls),
                token_kdf,
                liveness,
            }),
        }
    }

    /// This daemon's node-liveness handle, so the boot path can hand the very
    /// same map to the task runtime that fills it (`runtime::run`).
    pub(crate) fn liveness(&self) -> crate::liveness::NodeLiveness {
        self.inner.liveness.clone()
    }

    /// Attach the consensus seam once the cluster is formed. Called exactly
    /// once per process, from the formation path or straight after a normal
    /// start.
    ///
    /// `tls` is republished here because formation can mint the material after
    /// [`unformed`](Self::unformed) ran with `None`, and because the dial-back
    /// verification of ADR 0037 §6 needs a client identity that verifies under
    /// the *cluster* CA.
    pub(crate) fn attach(&self, consensus: Arc<C>, handle: NodeHandle, tls: Arc<TlsStore>) {
        *self.inner.tls.write().expect("admin tls lock") = Some(tls);
        *self.inner.seam.write().expect("admin seam lock") = Some(Seam { consensus, handle });
    }

    /// The daemon's live TLS material, or the fail-closed refusal.
    fn tls(&self) -> Result<Arc<TlsStore>, Status> {
        self.inner
            .tls
            .read()
            .expect("admin tls lock")
            .clone()
            .ok_or_else(|| {
                Status::failed_precondition(
                    "this daemon holds no TLS material, so it can neither classify a caller \
                     nor dial back to verify an endpoint (ADR 0037 §7)",
                )
            })
    }

    /// The consensus seam, or the ADR 0037 §3 refusal.
    fn formed(&self) -> Result<(Arc<C>, NodeHandle), Status> {
        match &*self.inner.seam.read().expect("admin seam lock") {
            Some(seam) => Ok((Arc::clone(&seam.consensus), seam.handle.clone())),
            None => Err(Status::failed_precondition(
                "this coordinator has not formed a cluster: membership verbs are not served \
                 until the formation_complete marker exists (ADR 0037 §3)",
            )),
        }
    }

    /// Refuse a request that is malformed or stamped for a different raft
    /// history (ADR 0016), before any Raft state is touched.
    ///
    /// The expected value comes from the running replica's own stamp — for a
    /// formed cluster that is the history `init` minted, which config cannot
    /// derive (ADR 0037 §3) — so the check runs after [`formed`](Self::formed)
    /// has produced a handle.
    fn check_cluster(incoming: &[u8], handle: &NodeHandle) -> Result<(), Status> {
        if incoming.len() != 16 {
            return Err(Status::invalid_argument(format!(
                "history_id must be 16 bytes, got {} (ADR 0016)",
                incoming.len()
            )));
        }
        if incoming != handle.history_id() {
            return Err(history_conflict_status(incoming, &handle.history_id()));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Authorization: the ADR 0037 §7 refusal matrix
// ---------------------------------------------------------------------------

/// Who is calling an admin verb, as attested by the mTLS session's client
/// certificate (ADR 0037 §7). Never a request-body claim.
///
/// This is the *whole* input to the refusal matrix. Because the identity is
/// read off the session, a coordinator machine's "self-scope" grant needs no
/// extra check on the way in: it cannot present an identity it does not hold,
/// so `AddLearner` for its own identity is the only `AddLearner` it can issue.
/// Only `PromoteVoter` needs an explicit self-scope test, because there the
/// subject of the verb is a raft node id, not the identity itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Caller {
    /// An `OU=coppice-operators` leaf (ADR 0022): the break-glass human or
    /// automation credential, and the only profile that may administer other
    /// installations' seats.
    Operator { cn: String },
    /// An `OU=coppice-coordinator` leaf whose CN is the cluster-minted machine
    /// identity of one coordinator installation (ADR 0037 §7).
    Machine(MachineId),
    /// A compute node's leaf (ADR 0011). Holds none of the membership surface.
    Agent(NodeId),
}

impl Caller {
    /// How the caller is named in a refusal, for an operator reading a log or
    /// a status field. Deliberately includes the subject: the interesting
    /// question after a denial is usually *which* machine tried.
    fn describe(&self) -> String {
        match self {
            Caller::Operator { cn } => format!("operator {cn:?}"),
            Caller::Machine(machine) => format!("coordinator machine {machine}"),
            Caller::Agent(node) => format!("agent {node}"),
        }
    }
}

impl<C: Consensus> AdminService<C> {
    /// Classify the client certificate this request arrived under (ADR 0037
    /// §7).
    ///
    /// The chain was already verified by the TLS acceptor, which requires a
    /// client certificate; [`pki::verify_leaf`] re-runs the chain check
    /// against the CA *this cluster believes in* and classifies the subject
    /// into a profile. Re-running it here rather than trusting the handshake
    /// is what makes a re-rooted CA (ADR 0037 §4) take effect on the
    /// authorization plane without a restart.
    ///
    /// The CA comes from replicated state when the cluster is formed — the
    /// authority of record — and from the daemon's own bundle on disk when it
    /// is not, because a parked daemon still answers `ProbeCluster` and must
    /// still refuse an agent that asks.
    fn caller<T>(&self, request: &Request<T>) -> Result<Caller, Status> {
        let peer = request.peer_certs();
        let leaf = peer
            .as_ref()
            .and_then(|certs| certs.first())
            .ok_or_else(|| {
                Status::unauthenticated(
                    "the admin surface requires a client certificate (ADR 0011/0037 §7)",
                )
            })?;

        let ca_pem = self.authorizing_ca()?;
        let verified = pki::verify_leaf(&ca_pem, leaf.as_ref()).map_err(|e| {
            // Deliberately opaque about *why*: a caller whose leaf does not
            // verify learns nothing about this cluster's trust root from the
            // refusal. The detail goes to the log instead.
            tracing::debug!(error = %e, "admin: client certificate did not classify");
            Status::unauthenticated("client certificate does not verify against the cluster CA")
        })?;

        Ok(match verified.profile {
            pki::Profile::Coordinator(machine) => Caller::Machine(machine),
            pki::Profile::Agent(node) => Caller::Agent(node),
            pki::Profile::Operator { cn } => Caller::Operator { cn },
        })
    }

    /// The CA bundle that authorization classifies against: replicated state
    /// first (the cluster's own record of its root), the on-disk bundle as the
    /// pre-formation fallback.
    fn authorizing_ca(&self) -> Result<Vec<u8>, Status> {
        let replicated = self
            .inner
            .seam
            .read()
            .expect("admin seam lock")
            .as_ref()
            .and_then(|seam| {
                seam.consensus
                    .views()
                    .latest()
                    .state()
                    .ca
                    .as_ref()
                    .map(|ca| ca.bundle.pem().as_bytes().to_vec())
            });
        match replicated {
            Some(pem) => Ok(pem),
            None => Ok(self.tls()?.current().ca_pem().to_vec()),
        }
    }

    /// `verb` is refused to this caller (ADR 0037 §7). The message names the
    /// verb and the presented profile, because the two together are the whole
    /// diagnosis.
    fn deny(verb: &str, caller: &Caller) -> Status {
        Status::permission_denied(format!(
            "{NOT_AUTHORIZED}: {verb} is not granted to {} — see the refusal matrix in \
             ADR 0037 §7",
            caller.describe()
        ))
    }

    /// The operator-only verbs: everything that reaches beyond the caller's
    /// own seat (ADR 0037 §7).
    fn require_operator<T>(&self, request: &Request<T>, verb: &str) -> Result<Caller, Status> {
        let caller = self.caller(request)?;
        match caller {
            Caller::Operator { .. } => Ok(caller),
            _ => Err(Self::deny(verb, &caller)),
        }
    }

    /// The verbs a coordinator machine may call at all — subject, for
    /// `AddLearner`/`PromoteVoter`, to the self-scope tests in those handlers.
    /// Agents hold none of the membership surface.
    fn require_operator_or_machine<T>(
        &self,
        request: &Request<T>,
        verb: &str,
    ) -> Result<Caller, Status> {
        let caller = self.caller(request)?;
        match caller {
            Caller::Operator { .. } | Caller::Machine(_) => Ok(caller),
            Caller::Agent(_) => Err(Self::deny(verb, &caller)),
        }
    }

    /// Whether this replica is the leader, from its own metrics.
    ///
    /// Only the leader dial-back-verifies and binds: on a follower those are
    /// wasted work and a false refusal, because the consensus call that
    /// follows returns `NotLeader` and the caller retargets.
    fn is_leader(handle: &NodeHandle) -> bool {
        let summary = handle.cluster_summary();
        summary.leader == Some(summary.local_id)
    }
}

#[tonic::async_trait]
impl<C: Consensus> RaftAdminService for AdminService<C> {
    /// Admit a learner (ADR 0016 step 2, ADR 0037 §6 step 3).
    ///
    /// The order is **verify → bind → admit**, and it is load-bearing. A
    /// machine self-service admission must not create a seat before the
    /// cluster has proved the endpoint really is that installation, and must
    /// not admit before the one-identity↔one-seat binding has committed —
    /// otherwise a duplicated credential could occupy a seat for the window
    /// between the two. All three steps are idempotent, so a retried
    /// `AddLearner` (the convergence loop re-enters from the top on every
    /// restart) re-runs all three and converges — and an *exact* replay
    /// (same seat, same address, same bound identity) short-circuits to
    /// success before any of them, per the §6 contract's "before any other
    /// gate" (authz excepted; see the comment in the body).
    ///
    /// An **operator** admission runs the same three steps. Operator authority
    /// bypasses *self-scope* — an operator may admit any installation, not just
    /// its own — but never the binding invariant: §7's "no seat, including the
    /// first, is ever unbound" holds because admission itself creates the
    /// replicated binding. The one difference is where the identity comes
    /// from: a **machine** admission takes it from the mTLS session (ADR 0037
    /// §7 — never from the body, which carries no identity field at all) and
    /// requires the endpoint to present exactly that identity, while an
    /// operator holds no coordinator identity of its own, so the leader
    /// *extracts* the identity from the verified serving leaf at the
    /// advertised address and binds that.
    async fn add_learner(
        &self,
        request: Request<pb::AddLearnerRequest>,
    ) -> Result<Response<pb::AddLearnerResponse>, Status> {
        let caller = self.require_operator_or_machine(&request, "AddLearner")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        // The §6 idempotency contract, server-side and BEFORE dial-back
        // verification: a retried AddLearner from an already-admitted machine
        // whose endpoint is momentarily unreachable (a restart, a listener
        // not yet re-bound) must be a plain no-op success, not an
        // `endpoint-unverified` refusal — the work it asks for is already
        // done, so there is nothing left to verify. Authz stays *ahead* of
        // the no-op deliberately: idempotency is a property of the verb's
        // effect, not a hole in the refusal matrix, and an agent (or an
        // unclassifiable caller) probing membership must learn nothing — not
        // even "that seat exists" — from the shape of the answer (§7).
        //
        // The no-op requires the request to be an exact replay: the node id
        // already in membership at exactly the requested address, AND the seat
        // already bound. For a machine caller the binding must be to its own
        // session identity; for an operator — who presents no coordinator
        // identity to compare — the seat must carry *some* binding at exactly
        // this address, because membership alone is not the verb's whole
        // effect any more: admission creates the binding (§7), so an admitted
        // but unbound seat is half-done work the replay must fall through and
        // finish. Any mismatch (different address, different identity, no
        // binding) falls through to the full verify → bind → admit path,
        // whose own gates produce the right refusal.
        let seat_addr = handle
            .cluster_summary()
            .members
            .iter()
            .find(|m| m.id == req.node_id)
            .map(|m| m.addr.clone());
        let already_admitted = seat_addr.as_deref() == Some(req.address.as_str());
        if already_admitted {
            let identity_settled = match &caller {
                Caller::Operator { .. } => consensus
                    .views()
                    .latest()
                    .state()
                    .machine_bindings
                    .iter()
                    .any(|(_, b)| b.raft_node_id == req.node_id && b.address == req.address),
                Caller::Machine(machine) => consensus
                    .views()
                    .latest()
                    .state()
                    .machine_bindings
                    .get(machine)
                    .is_some_and(|b| b.raft_node_id == req.node_id),
                // Filtered out by the authz gate above.
                Caller::Agent(_) => false,
            };
            if identity_settled {
                return Ok(Response::new(pb::AddLearnerResponse {}));
            }
        }

        // Leader-side only: on a follower these would be wasted work and a
        // false refusal — the consensus call below returns `NotLeader` and
        // the caller retargets. Also skipped when the seat is already in
        // membership at a *different* address: that request is terminally
        // `address-conflict` (re-admission never repoints, §6) and the
        // consensus call below says so — dialing the new endpoint first
        // could only mask that terminal refusal behind a transient
        // `endpoint-unverified` one.
        let known_at_other_addr = !already_admitted && seat_addr.is_some();
        if Self::is_leader(&handle) && !known_at_other_addr {
            let machine = match &caller {
                // The session identity is the claim; the endpoint must
                // present exactly it.
                Caller::Machine(machine) => {
                    self.verify_endpoint(&req.address, *machine, req.node_id)
                        .await?;
                    *machine
                }
                // The operator names no identity, so the verified serving
                // leaf at the advertised address *is* the identity: dial it,
                // require a coordinator-profile leaf under the cluster CA,
                // require its `ProbeCluster` to report the claimed seat, and
                // bind what it presented. Operator authority bypasses
                // self-scope, never the binding invariant (ADR 0037 §7).
                Caller::Operator { .. } => {
                    self.verify_endpoint_identity(&req.address, req.node_id)
                        .await?
                }
                // Filtered out by the authz gate above.
                Caller::Agent(_) => unreachable!("agents never pass the AddLearner authz gate"),
            };
            self.bind_machine(&consensus, machine, req.node_id, &req.address)
                .await?;
        }

        consensus
            .add_learner(req.node_id, req.address)
            .await
            .map_err(consensus_error_to_status)?;
        Ok(Response::new(pb::AddLearnerResponse {}))
    }

    /// Promote a caught-up learner to voter (ADR 0016 step 3, ADR 0037 §6
    /// step 5).
    ///
    /// A coordinator machine may promote exactly one node id — the one its
    /// machine identity is bound to. It names no removal: the request carries
    /// no such field any more (§7 admits exactly three shrink paths, and a
    /// caller-named pair is the operator-only `ReplaceVoter`). What the
    /// *leader* may fold into this promotion's joint change is the removal of
    /// at most one evidence-dead voter, chosen from its own replication
    /// observation — the hands-off path of §7, which needs no caller at all.
    ///
    /// The order is **plan → key → commit** and it is the ADR §4 ordering
    /// made concrete: the gates decide the promotion is admissible, the
    /// candidate then receives the CA key and confirms durable receipt as a
    /// replicated fact, and only then does the joint change commit. Committing
    /// membership first and keying afterwards was considered and rejected: a
    /// replacement could end as sole voter without the signing key. A crash in
    /// the window leaves a keyed learner, which the next tick's re-entry
    /// converges without transferring anything twice.
    async fn promote_voter(
        &self,
        request: Request<pb::PromoteVoterRequest>,
    ) -> Result<Response<pb::PromoteVoterResponse>, Status> {
        let caller = self.require_operator_or_machine(&request, "PromoteVoter")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        if let Caller::Machine(machine) = &caller {
            let bound = consensus
                .views()
                .latest()
                .state()
                .machine_bindings
                .get(machine)
                .map(|b| b.raft_node_id);
            match bound {
                Some(node_id) if node_id == req.promote_node_id => {}
                Some(node_id) => {
                    return Err(Status::permission_denied(format!(
                        "{NOT_AUTHORIZED}: {} is bound to node {node_id} and may promote only \
                         that seat, not node {} (ADR 0037 §7)",
                        caller.describe(),
                        req.promote_node_id
                    )))
                }
                None => {
                    return Err(Status::permission_denied(format!(
                        "{NOT_AUTHORIZED}: {} holds no machine-identity binding, so it has no \
                         seat to promote — admission binds the seat (ADR 0037 §7)",
                        caller.describe()
                    )))
                }
            }
        }

        let plan = consensus
            .plan_promotion(req.promote_node_id)
            .map_err(consensus_error_to_status)?;
        let evidence_removal = match plan {
            // Already a voter: the §6 idempotency no-op. No key transfer —
            // a voter was keyed before it was ever promoted.
            PromotionPlan::AlreadyVoter => return Ok(Response::new(pb::PromoteVoterResponse {})),
            PromotionPlan::Ready { evidence_removal } => evidence_removal,
        };

        self.ensure_key_transferred(&consensus, &handle, req.promote_node_id)
            .await?;

        // Test-only (ADR 0037 §4): stages the crash window between confirmed
        // key receipt and the joint change. See
        // `maybe_fire_promote_after_key_transfer_failpoint`'s doc comment for
        // why this is a process-global env-var latch rather than a threaded
        // parameter.
        maybe_fire_promote_after_key_transfer_failpoint()?;

        consensus
            .commit_promotion(req.promote_node_id, evidence_removal)
            .await
            .map_err(consensus_error_to_status)?;
        if let Some(departed) = evidence_removal {
            tracing::info!(
                promoted = req.promote_node_id,
                removed = departed,
                "admin: promoted a learner and folded out an evidence-dead voter (ADR 0037 §7)"
            );
        }
        Ok(Response::new(pb::PromoteVoterResponse {}))
    }

    /// Replace one voter with another in a single joint change (ADR 0037 §7).
    ///
    /// Operator-only, and deliberately so: this is the verb a
    /// launch-before-terminate rollout drives, and it removes a voter — which
    /// §7 puts entirely out of a machine credential's reach ("it can never
    /// remove, replace, repoint, or initialize").
    ///
    /// Identifying the pair is the caller's job: replacement is an explicit
    /// operation, never an inference from a shared machine identity (a
    /// replacement installation carries a *new* identity by construction, and
    /// inferring the pair would deadlock precisely the rollout this exists
    /// for). `old_node_id` may be perfectly alive — that is the point.
    ///
    /// Same ordering as promotion: gates → key transfer + confirmed receipt →
    /// the joint change. Because the incoming voter confirmed possession
    /// first, the continuing voter set holds the signing key even when the
    /// departing voter was the last other holder — the single-voter
    /// replacement case, where `old` vanishes the instant the change commits.
    async fn replace_voter(
        &self,
        request: Request<pb::ReplaceVoterRequest>,
    ) -> Result<Response<pb::ReplaceVoterResponse>, Status> {
        self.require_operator(&request, "ReplaceVoter")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        // Plan first, key second, commit third — the same §4 ordering as
        // promotion, and for the same reason: the key transfer grants
        // root-equivalent custody, so every gate (old a sitting voter, new a
        // caught-up learner, the postconditions) must pass BEFORE the key
        // leaves this leader's disk. A lagging `new`, or a mistyped `old`,
        // is refused here with nothing transferred and nothing confirmed —
        // it never appears in the custody accounting.
        match consensus
            .plan_replacement(req.old_node_id, req.new_node_id)
            .map_err(consensus_error_to_status)?
        {
            // The §6 idempotent no-op: already the shape the caller asked
            // for, nothing to key.
            ReplacementPlan::Settled => return Ok(Response::new(pb::ReplaceVoterResponse {})),
            ReplacementPlan::Ready => {}
        }

        self.ensure_key_transferred(&consensus, &handle, req.new_node_id)
            .await?;

        // The seam re-runs the full gate sequence under its membership lock:
        // the plan above predates the transfer, and nothing from it is
        // trusted at commit.
        consensus
            .replace_voter(req.old_node_id, req.new_node_id)
            .await
            .map_err(consensus_error_to_status)?;
        tracing::info!(
            old = req.old_node_id,
            new = req.new_node_id,
            "admin: replaced a voter (ADR 0037 §7)"
        );
        Ok(Response::new(pb::ReplaceVoterResponse {}))
    }

    /// Receive the cluster CA private key from the leader and persist it
    /// (ADR 0037 §4) — the candidate half of the key-transfer protocol.
    ///
    /// This is the *only* path by which the key reaches a disk other than the
    /// forming voter's, and it is why every disk that has ever run this
    /// handler is accounted root-equivalent. The channel is the mutually
    /// authenticated admin listener, and the accepted caller is exactly one
    /// party: the machine identity bound to the raft seat this recipient
    /// currently observes as leader — the one party whose transfer is
    /// followed by the replicated possession fact, so no accepted transfer
    /// can leave a holder the custody accounting cannot see.
    ///
    /// The received key is checked against the CA certificate **this node
    /// already replicates** before anything is written: a push that does not
    /// match the cluster's own root is misdirected or hostile, and must never
    /// overwrite custody. The write is owner-only and durable, and the whole
    /// handler is idempotent — a node that already holds a valid matching key
    /// acknowledges without rewriting, which is what makes a crash between
    /// receipt and the joint change converge on re-entry.
    ///
    /// It also **adopts the replicated CA bundle as this node's own trust
    /// anchors** before acknowledging. A re-root uses this RPC to key the
    /// other voters, and the acknowledgement is what tells the leader it is
    /// safe to start signing under the incoming root — so the acknowledgement
    /// has to mean "I trust it", not merely "I could sign it". See the
    /// "trust before signature" section of [`crate::rotate`].
    ///
    /// Nothing here logs, echoes, or otherwise reproduces the key material.
    async fn transfer_ca_key(
        &self,
        request: Request<pb::TransferCaKeyRequest>,
    ) -> Result<Response<pb::TransferCaKeyResponse>, Status> {
        let caller = self.require_operator_or_machine(&request, "TransferCaKey")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        // The transfer protocol is leader → candidate, and nothing else
        // (ADR 0037 §4): the leader is the one party whose transfer is
        // followed by the replicated possession fact, so a key accepted from
        // anyone else would put custody on this disk *without an entry in
        // the accounting* — a root-equivalent holder `key_holders` cannot
        // see. The caller must therefore be a machine whose bound raft seat
        // is the leader this recipient currently observes; operator
        // certificates are refused outright (an operator with a legitimate
        // need for key placement has the leader drive it via promotion or
        // replacement).
        let Caller::Machine(machine) = &caller else {
            return Err(Status::permission_denied(format!(
                "{NOT_AUTHORIZED}: {} may not push the cluster CA key; the transfer protocol \
                 is leader-to-candidate only (ADR 0037 §4)",
                caller.describe()
            )));
        };
        // Both checks below read this replica's applied view, which may trail
        // the leader's commit by an apply cycle on a candidate keyed straight
        // after admission. They share one bounded wait for that lag (see
        // [`TRANSFER_VISIBILITY_WAIT`]); a sender bound to another seat is
        // refused without waiting.
        let visibility_deadline = tokio::time::Instant::now() + TRANSFER_VISIBILITY_WAIT;
        let sender = await_transfer_sender(
            || {
                let bound = consensus
                    .views()
                    .latest()
                    .state()
                    .machine_bindings
                    .get(machine)
                    .map(|b| b.raft_node_id);
                (bound, handle.cluster_summary().leader)
            },
            visibility_deadline,
        )
        .await;
        match sender {
            TransferSender::Leader => {}
            TransferSender::NoLeader => {
                return Err(Status::failed_precondition(
                    "this replica does not currently know a leader, so it cannot verify the \
                     key transfer came from one — retry (ADR 0037 §4)",
                ));
            }
            TransferSender::NotLeader { bound, leader } => {
                return Err(Status::permission_denied(format!(
                    "{NOT_AUTHORIZED}: {} is bound to {} but the leader this replica observes \
                     is node {leader}; only the leader transfers the CA key (ADR 0037 §4)",
                    caller.describe(),
                    bound.map_or_else(|| "no seat".to_string(), |n| format!("node {n}")),
                )));
            }
        }

        // The CA certificate this node has *applied*. A candidate keyed the
        // instant it passed the lag gate may still be applying the log its
        // raft layer already holds (apply and view publication trail commit),
        // so this waits briefly rather than refusing a transfer that is simply
        // early — the leader only ever sends one for a cluster whose CA is
        // committed, and a candidate caught up enough to be promoted is at
        // most an apply cycle behind it.
        let ca_pem = self
            .replicated_ca(&consensus, visibility_deadline)
            .await
            .ok_or_else(|| {
                Status::failed_precondition(
                    "this cluster has no replicated CA certificate to check a transferred key \
                 against (ADR 0037 §4)",
                )
            })?;

        // Adopt the replicated bundle as this node's own trust anchors before
        // acknowledging anything — including on the idempotent path below, so
        // a re-run of `rotate-ca begin` repairs a node that took the key but
        // not the anchors.
        //
        // This is the recipient half of the re-root ordering (ADR 0037 §4,
        // `rotate.rs` "trust before signature"): the leader keys the other
        // voters *before* it switches its own signing key, and this
        // acknowledgement is what tells it a voter can verify a leaf under the
        // incoming root. Without it the leader would re-sign its serving leaf
        // under a root its followers do not trust, and a follower that cannot
        // verify the leader cannot dial it to renew — the anchors would be
        // reachable only through a connection their absence forbids.
        //
        // Adopting anchors takes no key and no signature: the bundle is
        // replicated state this node has already applied and validated, which
        // is why it is safe to do here, on a request whose *key* half may yet
        // be refused below.
        let tls = self.tls()?;
        crate::rotate::adopt_anchors(&tls, &ca_pem)
            .await
            .map_err(|e| {
                Status::internal(format!(
                    "adopting the cluster's recorded trust anchors: {e:#}"
                ))
            })?;

        // Route the pushed key by **which recorded root it is the private half
        // of** (ADR 0037 §4, `rotate.rs` phase model). A cluster mid-rotation
        // records two roots with different jobs: position 0 is the active
        // signing root, and a staged rotation's pending root is a trust anchor
        // whose key must reach every voter *before* it may become active. One
        // RPC serves both, because the key itself says which one it is — which
        // is why staging needed no new verb, no new authorization rule, and no
        // second custody path on this side.
        //
        // Position 0 first, so a live-key transfer on a cluster that happens to
        // be mid-rotation is never mistaken for a staged one.
        let active_pem = crate::rotate::nth_cert_pem(&ca_pem, 0)
            .map_err(|e| Status::internal(format!("reading the recorded active root: {e:#}")))?;

        // Idempotent: a valid matching key already on disk is the state the
        // caller is asking for. Checked before the match below so a retried
        // transfer costs one stat and one parse, not a rewrite.
        if pki::load_ca_key(&self.inner.data_dir, active_pem.as_bytes()).is_ok()
            && pki::key_matches_ca(active_pem.as_bytes(), &req.ca_key_pem).is_ok()
        {
            return Ok(Response::new(pb::TransferCaKeyResponse {}));
        }

        if pki::key_matches_ca(active_pem.as_bytes(), &req.ca_key_pem).is_ok() {
            pki::write_ca_key(&self.inner.data_dir, &req.ca_key_pem).map_err(|e| {
                Status::internal(format!(
                    "{}: persisting the transferred CA key: {e}",
                    crate::rotate::KEY_PERSIST_FAILED
                ))
            })?;
            tracing::info!(
                node_id = handle.node_id(),
                "admin: accepted custody of the cluster CA key (ADR 0037 §4)"
            );
            return Ok(Response::new(pb::TransferCaKeyResponse {}));
        }

        // Not the active root's key. The one other key this cluster can
        // legitimately be pushing is the **staged** root's, and only while a
        // staging is recorded.
        let staged = consensus.views().latest().state().staged_root.clone();
        if let Some(staged) = staged {
            let pending_pem = crate::rotate::pending_cert_pem_for(&ca_pem, &staged.serial)
                .map_err(|e| {
                    Status::internal(format!("reading the recorded pending root: {e:#}"))
                })?;
            if pki::key_matches_ca(pending_pem.as_bytes(), &req.ca_key_pem).is_ok() {
                if pki::load_staged_ca_key(&self.inner.data_dir, pending_pem.as_bytes()).is_ok() {
                    return Ok(Response::new(pb::TransferCaKeyResponse {}));
                }
                // Test-only (ADR 0037 §4): a voter whose disk refuses the
                // staged write. The leader must read this as "no
                // confirmation", identically to an unreachable peer.
                if failpoint_fires(STAGED_KEY_WRITE_FAILS, &STAGED_KEY_WRITE_FAILS_FIRED) {
                    return Err(Status::internal(format!(
                        "{}: staged CA key write aborted at the staged-key-write-fails \
                         failpoint (test-only)",
                        crate::rotate::KEY_PERSIST_FAILED
                    )));
                }
                pki::stage_ca_material(
                    &self.inner.data_dir,
                    pending_pem.as_bytes(),
                    &req.ca_key_pem,
                )
                .map_err(|e| {
                    Status::internal(format!(
                        "{}: persisting the transferred staged CA key: {e}",
                        crate::rotate::KEY_PERSIST_FAILED
                    ))
                })?;
                tracing::info!(
                    node_id = handle.node_id(),
                    serial = %staged.serial,
                    "admin: accepted custody of the cluster's STAGED CA key; it is not the \
                     signing key until the cluster activates it (ADR 0037 §4)"
                );
                return Ok(Response::new(pb::TransferCaKeyResponse {}));
            }
        }

        tracing::warn!(
            caller = %caller.describe(),
            "admin: refused a CA key transfer that matches neither the active nor the staged \
             recorded root"
        );
        Err(Status::invalid_argument(
            "the transferred key is the private half of neither this cluster's active root nor \
             its staged one (ADR 0037 §4)",
        ))
    }

    /// Remove a node from membership. Operator-only (ADR 0037 §7): removal is
    /// the one membership change no machine credential may ever reach, because
    /// it is the one that can shrink a quorum.
    ///
    /// Removing a *voter* is one of §7's three shrink paths, and the seam
    /// enforces §4's postcondition on it: a removal that would leave the
    /// continuing voters with no confirmed key holder is refused
    /// ([`NO_KEY_HOLDER`]) even for an operator, because no authority can
    /// waive the cluster's ability to sign. Removing a learner touches no
    /// quorum and carries no such condition.
    async fn remove_node(
        &self,
        request: Request<pb::RemoveNodeRequest>,
    ) -> Result<Response<pb::RemoveNodeResponse>, Status> {
        self.require_operator(&request, "RemoveNode")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;
        consensus
            .remove_node(req.node_id)
            .await
            .map_err(consensus_error_to_status)?;
        Ok(Response::new(pb::RemoveNodeResponse {}))
    }

    /// Repoint an existing member's dial address (ADR 0037 §6).
    ///
    /// The operator-credential break-glass for the pet deployment whose
    /// address moved. There is deliberately no self-service form of this: a
    /// wrong `SetNodes` address can split-brain a raft, so no machine
    /// credential may repoint a voter — under the immutable model an instance
    /// whose address changed is simply a new instance.
    ///
    /// The leader commits only after dial-back verification of the **new**
    /// address, and the identity it verifies against is the one already bound
    /// to the target seat in replicated state — *not* the caller's. An
    /// operator asserting "node 3 now lives at `h:7071`" is checked against
    /// what the cluster already knows node 3 is, so a claimed node id without
    /// the matching CA-attested subject is not sufficient proof of endpoint
    /// ownership (ADR 0037 §6).
    ///
    /// A successful repoint updates **two** replicated facts: the raft
    /// membership address, and the machine binding's address (via
    /// `RebindMachineAddress`). The second is not cosmetic — the moved
    /// daemon's convergence loop re-offers `AddLearner(id, new_addr)` on
    /// every restart, and a binding still carrying the old address would
    /// refuse that forever as `machine-address-conflict`.
    async fn set_node_address(
        &self,
        request: Request<pb::SetNodeAddressRequest>,
    ) -> Result<Response<pb::SetNodeAddressResponse>, Status> {
        self.require_operator(&request, "SetNodeAddress")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        // Idempotent, and checked before any dial: re-running the verb after
        // it succeeded must not depend on the endpoint still being reachable.
        // The no-op requires BOTH facts to already hold — the raft membership
        // address *and* the replicated machine binding's address — because a
        // crash between the two commits below leaves membership repointed and
        // the binding stale, and the re-run is exactly what repairs it.
        let summary = handle.cluster_summary();
        let member = summary.members.iter().find(|m| m.id == req.node_id);
        let bound_addr = consensus
            .views()
            .latest()
            .state()
            .machine_bindings
            .iter()
            .find(|(_, b)| b.raft_node_id == req.node_id)
            .map(|(_, b)| b.address.clone());
        match member {
            Some(m) if m.addr == req.address => {
                let binding_settled = bound_addr
                    .as_deref()
                    .is_none_or(|bound| bound == req.address);
                if binding_settled {
                    return Ok(Response::new(pb::SetNodeAddressResponse {}));
                }
            }
            Some(_) => {}
            None => {
                return Err(Status::not_found(format!(
                    "{UNKNOWN_NODE}: node {} is not in membership; set-address repoints an \
                     existing member, it never creates one (ADR 0037 §6)",
                    req.node_id
                )))
            }
        }

        if Self::is_leader(&handle) {
            let machine = consensus
                .views()
                .latest()
                .state()
                .machine_bindings
                .iter()
                .find(|(_, b)| b.raft_node_id == req.node_id)
                .map(|(machine, _)| *machine)
                .ok_or_else(|| {
                    Status::failed_precondition(format!(
                        "node {} carries no machine-identity binding, so there is nothing to \
                         verify the new endpoint against (ADR 0037 §7)",
                        req.node_id
                    ))
                })?;
            self.verify_endpoint(&req.address, machine, req.node_id)
                .await?;
        }

        consensus
            .set_node_address(req.node_id, req.address.clone())
            .await
            .map_err(consensus_error_to_status)?;

        // The replicated binding must follow the membership change, or the
        // moved daemon's own convergence loop is wedged forever: its next
        // AddLearner would rebind the same (machine, seat) pair at the new
        // address, which `BindMachineIdentity` rejects as
        // `machine-address-conflict` by design. This is the ONLY path that
        // proposes `RebindMachineAddress` — it runs under the operator-only
        // authz above, on the leader (a follower's membership change already
        // returned `NotLeader`), after dial-back verification — so the
        // command is unreachable from any self-service caller. If the
        // process dies between the two commits, the idempotent re-run above
        // falls through to here and completes the repair.
        if bound_addr.is_some() {
            let applied = consensus
                .propose(Command::RebindMachineAddress(RebindMachineAddress {
                    raft_node_id: req.node_id,
                    address: req.address.clone(),
                    rebound_at: Timestamp::now(),
                }))
                .await
                .map_err(consensus_error_to_status)?;
            applied.outcome.map_err(|reason| {
                Status::failed_precondition(format!(
                    "membership now dials node {} at {}, but repointing its machine binding \
                     was rejected: {reason}",
                    req.node_id, req.address
                ))
            })?;
            // Read-your-writes: `admin status --json` reads the published
            // view, and an operator checking their own repair must see it.
            await_visible(&*consensus, applied.log_index).await?;
        }
        Ok(Response::new(pb::SetNodeAddressResponse {}))
    }

    /// This coordinator's view of cluster state (ADR 0037 §9).
    ///
    /// Readable by an operator and by any coordinator machine — the
    /// convergence loop polls it while waiting for catch-up (§6 step 4) — and
    /// by no agent.
    ///
    /// `health` is the same leader-only stability-window verdict
    /// `?require=healthy` answers with, read from the same [`PhaseState`] —
    /// one verdict, two surfaces, so they cannot disagree. A follower leaves
    /// it absent rather than caching or guessing (§9: unknown health is not
    /// health).
    async fn cluster_status(
        &self,
        request: Request<pb::ClusterStatusRequest>,
    ) -> Result<Response<pb::ClusterStatusResponse>, Status> {
        self.require_operator_or_machine(&request, "ClusterStatus")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;
        let mut resp = cluster_summary_to_pb(handle.cluster_summary());
        resp.bindings = machine_bindings_to_pb(&consensus);
        resp.key_holders = key_holders_to_pb(&consensus);
        resp.pending_key_transfers = pending_key_transfers_to_pb(&consensus);
        resp.health = match self.inner.phase.health() {
            HealthVerdict::Unknown => None,
            HealthVerdict::Sustained { live_voters } => Some(pb::ClusterHealth {
                healthy: true,
                live_voters: live_voters as u64,
            }),
            HealthVerdict::Degraded { live_voters } => Some(pb::ClusterHealth {
                healthy: false,
                live_voters: live_voters as u64,
            }),
        };
        Ok(Response::new(resp))
    }

    /// Answer a probe (ADR 0037 §3).
    ///
    /// Deliberately **not** gated on formation, and deliberately stamped with
    /// the logical `cluster_id` rather than a history id: the caller is
    /// typically a daemon with no stamp of its own yet. A mismatched
    /// `cluster_id` is answered rather than refused — the prober asked "which
    /// cluster are you?", and the honest answer to a stranger is this node's
    /// own name, which the prober compares itself.
    ///
    /// It *is* gated on the caller's profile (ADR 0037 §7): a coordinator
    /// machine probes as the first step of every convergence cycle and an
    /// operator probes to find a target, but an agent has no business on the
    /// membership plane at all. Because this verb answers before formation,
    /// the classification falls back to the on-disk CA bundle.
    async fn probe_cluster(
        &self,
        request: Request<pb::ProbeClusterRequest>,
    ) -> Result<Response<pb::ProbeClusterResponse>, Status> {
        self.require_operator_or_machine(&request, "ProbeCluster")?;
        let answer = self.inner.phase.probe();
        Ok(Response::new(pb::ProbeClusterResponse {
            cluster_id: answer.cluster_id,
            history_id: answer.history_id,
            initialized: answer.initialized,
            node_id: answer.node_id,
            leader_hint: answer.leader_hint,
            voters: answer
                .voters
                .into_iter()
                .map(|(node_id, address)| pb::ProbeVoter { node_id, address })
                .collect(),
        }))
    }

    /// Mint an enrollment token (ADR 0037 §5).
    ///
    /// The secret is generated here, hashed into replicated policy, and
    /// returned to the caller **exactly once** — nothing stores or logs the
    /// clear value, and there is no verb that can recover it. A lost secret is
    /// re-minted, not retrieved.
    ///
    /// Operator-only (ADR 0037 §7). The coordinator enrollment token is the
    /// credential that mints fresh promotable identities, and §5 classifies it
    /// as root-equivalent — so a machine credential minting one would let a
    /// bounded single-seat compromise manufacture unbounded new seats.
    ///
    /// TODO(ADR 0022/0023): the profile check here is the coarse form. When
    /// role bindings land, the narrow `mint-enroll-token` grant of ADR 0037 §5
    /// becomes one row in ADR 0023's table and refines this RPC (and its
    /// `Revoke*` siblings) below whole-operator authority.
    async fn mint_enroll_token(
        &self,
        request: Request<pb::MintEnrollTokenRequest>,
    ) -> Result<Response<pb::MintEnrollTokenResponse>, Status> {
        self.require_operator(&request, "MintEnrollToken")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let role = enroll_role_from_pb(req.role, "MintEnrollTokenRequest.role")
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        if req.label.trim().is_empty() {
            return Err(Status::invalid_argument(
                "an enrollment token needs a non-empty label: it is what `enroll-token list` \
                 and `[[enroll_token]]` seeding identify it by",
            ));
        }

        let minted_at = Timestamp::now();
        let expires_at = match req.ttl_seconds {
            None => None,
            Some(secs) => {
                let ttl = i64::try_from(secs)
                    .ok()
                    .and_then(CoreDuration::checked_from_secs)
                    .ok_or_else(|| {
                        Status::invalid_argument("ttl_seconds is outside the representable range")
                    })?;
                Some(minted_at.saturating_add(ttl))
            }
        };

        // Generated, hashed, and immediately handed back: the clear secret
        // exists only in this task and the response. Argon2id hashing is
        // deliberate CPU work (tens of milliseconds at the `[token_kdf]`
        // production default), so it runs off the async workers rather than
        // stalling them.
        let kdf = self.inner.token_kdf;
        let (secret, hash) = tokio::task::spawn_blocking(move || {
            let secret = pki::generate_secret();
            let hash = pki::hash_secret_with(&secret, kdf);
            (secret, hash)
        })
        .await
        .map_err(|e| Status::internal(format!("token hashing task: {e}")))?;
        let hash = hash.map_err(|e| Status::internal(format!("hashing the token secret: {e}")))?;
        let token = EnrollTokenId::new();

        let applied = consensus
            .propose(Command::MintEnrollToken(MintEnrollToken {
                token,
                hash,
                role,
                label: req.label.clone(),
                expires_at,
                minted_at,
            }))
            .await
            .map_err(consensus_error_to_status)?;
        applied
            .outcome
            .map_err(|reason| Status::failed_precondition(format!("mint rejected: {reason}")))?;
        // Read-your-writes: a returned secret must be redeemable and listable
        // on this node immediately — enrollment and listing read the
        // *published* view, which trails apply by the refresh cadence, so an
        // operator (or automation) minting and then instantly enrolling would
        // otherwise race it.
        await_visible(&*consensus, applied.log_index).await?;

        // Note the absence of the secret: label and role are the whole record
        // an operator log may carry.
        tracing::info!(%token, label = %req.label, "admin: minted an enrollment token");

        Ok(Response::new(pb::MintEnrollTokenResponse {
            token_id: Some(token.into()),
            secret,
            expires_at_us: expires_at.map(|t| t.as_micros()),
        }))
    }

    /// List the enrollment tokens, **without** their hashes: this is an
    /// operator inventory, not a credential export (ADR 0037 §5).
    ///
    /// Answered from local applied state on any coordinator, exactly as
    /// `ClusterStatus` is — a follower's view may trail the leader's by the
    /// usual applied-index bound, which for an inventory listing is fine.
    /// Operator-only, like the rest of the token surface (ADR 0037 §7).
    async fn list_enroll_tokens(
        &self,
        request: Request<pb::ListEnrollTokensRequest>,
    ) -> Result<Response<pb::ListEnrollTokensResponse>, Status> {
        self.require_operator(&request, "ListEnrollTokens")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let view = consensus.views().latest();
        let tokens = view
            .state()
            .enroll_tokens
            .iter()
            .map(|(id, t)| pb::EnrollTokenSummary {
                token_id: Some((*id).into()),
                role: enroll_role_to_pb(t.role) as i32,
                label: t.label.clone(),
                minted_at_us: t.minted_at.as_micros(),
                expires_at_us: t.expires_at.map(|e| e.as_micros()),
                revoked: t.revoked,
            })
            .collect();
        Ok(Response::new(pb::ListEnrollTokensResponse { tokens }))
    }

    /// Revoke an enrollment token: future enrollments stop, already-issued
    /// leaves are untouched (ADR 0037 §5 — evicting those is `RevokeIdentity`).
    /// Operator-only (ADR 0037 §7).
    async fn revoke_enroll_token(
        &self,
        request: Request<pb::RevokeEnrollTokenRequest>,
    ) -> Result<Response<pb::RevokeEnrollTokenResponse>, Status> {
        self.require_operator(&request, "RevokeEnrollToken")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let token: EnrollTokenId = req
            .token_id
            .ok_or_else(|| Status::invalid_argument("RevokeEnrollTokenRequest.token_id"))?
            .try_into()
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;

        let applied = consensus
            .propose(Command::RevokeEnrollToken(RevokeEnrollToken {
                token,
                revoked_at: Timestamp::now(),
            }))
            .await
            .map_err(consensus_error_to_status)?;
        applied
            .outcome
            .map_err(|reason| Status::failed_precondition(format!("revoke rejected: {reason}")))?;
        // Read-your-writes, as in mint: when this returns, an enrollment
        // attempt against this node can no longer redeem the token.
        await_visible(&*consensus, applied.log_index).await?;
        tracing::info!(%token, "admin: revoked an enrollment token");
        Ok(Response::new(pb::RevokeEnrollTokenResponse {}))
    }

    /// Mark an issued identity revoked. The leader then refuses its renewals,
    /// and its short-lived leaf ages out — v1's revocation mechanism, with no
    /// CRL or OCSP (ADR 0037 §5). Operator-only: this is half of evicting
    /// another installation, which no machine credential may reach
    /// (ADR 0037 §7).
    async fn revoke_identity(
        &self,
        request: Request<pb::RevokeIdentityRequest>,
    ) -> Result<Response<pb::RevokeIdentityResponse>, Status> {
        self.require_operator(&request, "RevokeIdentity")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let identity: RevokedIdentity = req
            .identity
            .ok_or_else(|| Status::invalid_argument("RevokeIdentityRequest.identity"))?
            .try_into()
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;

        let applied = consensus
            .propose(Command::RevokeIdentity(RevokeIdentity {
                identity: identity.clone(),
                revoked_at: Timestamp::now(),
            }))
            .await
            .map_err(consensus_error_to_status)?;
        applied.outcome.map_err(|reason| {
            Status::failed_precondition(format!("identity revocation rejected: {reason}"))
        })?;
        // Read-your-writes, as in mint. Renewal refusal already takes a
        // strong read, so this is for local list/status surfaces.
        await_visible(&*consensus, applied.log_index).await?;
        tracing::info!(identity = ?identity, "admin: revoked an identity");
        Ok(Response::new(pb::RevokeIdentityResponse {}))
    }

    /// The leader-side half of a follower's `/enroll` proxy (ADR 0037 §4).
    ///
    /// Nothing here inspects the token beyond handing it to the enrollment
    /// core: the uniform-failure discipline lives there, and this handler
    /// collapses every authentication outcome onto one `UNAUTHENTICATED` with
    /// a fixed message.
    ///
    /// Reachable by a coordinator machine as well as an operator (ADR 0037
    /// §7): leader-forwarding is coordinator-to-coordinator by construction —
    /// the follower that received the public `/enroll` request proxies it here
    /// under its own machine leaf. The enrollment token in the body, not the
    /// transport credential, is what authorizes the enrollment itself.
    async fn forward_enroll(
        &self,
        request: Request<pb::ForwardEnrollRequest>,
    ) -> Result<Response<pb::ForwardEnrollResponse>, Status> {
        self.require_operator_or_machine(&request, "ForwardEnroll")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let node_id = req
            .node_id
            .map(TryInto::try_into)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;
        let machine_id = req
            .machine_id
            .map(TryInto::try_into)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;

        let ctx = EnrollContext {
            consensus: consensus.as_ref(),
            data_dir: &self.inner.data_dir,
            formed: true,
        };
        let issued = enroll::handle_enroll(
            &ctx,
            EnrollRequest {
                token: &req.token,
                csr_pem: req.csr_pem.as_bytes(),
                node_id,
                machine_id,
                sans: &req.sans,
            },
        )
        .await
        .map_err(enroll_error_to_status)?;

        Ok(Response::new(pb::ForwardEnrollResponse {
            cert_pem: pem_string(issued.cert_pem)?,
            ca_pem: pem_string(issued.ca_pem)?,
        }))
    }

    /// Renew the caller's own coordinator leaf (ADR 0037 §4).
    ///
    /// The subject is read from the **verified** client certificate this
    /// request arrived on, never from the request, so renewal cannot change
    /// identity. A revoked machine is refused with the same opaque status an
    /// unauthenticated caller gets.
    ///
    /// The one verb an operator certificate may *not* call (ADR 0037 §7's
    /// matrix): there is no coordinator identity attached to an operator
    /// session for it to renew, so the profile check here is an equality
    /// rather than a floor.
    async fn renew_coordinator(
        &self,
        request: Request<pb::RenewCoordinatorRequest>,
    ) -> Result<Response<pb::RenewCoordinatorResponse>, Status> {
        let caller = self.caller(&request)?;
        let Caller::Machine(machine) = caller else {
            return Err(Self::deny("RenewCoordinator", &caller));
        };
        let (consensus, handle) = self.formed()?;
        let req = request.into_inner();
        Self::check_cluster(&req.history_id, &handle)?;

        let ctx = EnrollContext {
            consensus: consensus.as_ref(),
            data_dir: &self.inner.data_dir,
            formed: true,
        };
        let issued = enroll::renew_coordinator(&ctx, machine, req.csr_pem.as_bytes(), &req.sans)
            .await
            .map_err(enroll_error_to_status)?;

        Ok(Response::new(pb::RenewCoordinatorResponse {
            cert_pem: pem_string(issued.cert_pem)?,
            ca_pem: pem_string(issued.ca_pem)?,
        }))
    }

    /// The leader-side half of a follower's forwarded submission (ADR 0038).
    ///
    /// It runs [`api_server::submit_jobs_here`] — the *same* function the
    /// direct client path runs, not a parallel implementation of it — so a
    /// forwarded request is validated against this replica's view, stamped by
    /// this replica's clock, and proposed exactly as a direct one would be.
    /// Nothing about it is trusted because a coordinator sent it.
    ///
    /// Reachable by a coordinator machine or an operator (ADR 0037 §7), the
    /// same posture as `ForwardEnroll`: forwarding is coordinator-to-
    /// coordinator by construction, and no client can reach this surface.
    async fn forward_submit_jobs(
        &self,
        request: Request<pb::ForwardSubmitJobsRequest>,
    ) -> Result<Response<pb::ForwardSubmitJobsResponse>, Status> {
        self.require_operator_or_machine(&request, "ForwardSubmitJobs")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        // A request that does not decode is refused as invalid, in the
        // outcome rather than as a gRPC status: a status reaches the client
        // as a retryable `UNAVAILABLE` (an unknown outcome), and resending a
        // request that can never decode would never stop. Every job a
        // well-formed follower forwards decodes (per-job problems are judged
        // below, per job); this is the backstop for a malformed peer.
        let (dto, actor) = match crate::clientwrite::submit_from_pb(req) {
            Ok(decoded) => decoded,
            Err(e) => {
                return Ok(Response::new(pb::ForwardSubmitJobsResponse {
                    outcome: Some(pb::ForwardWriteOutcome {
                        outcome: Some(pb::forward_write_outcome::Outcome::Invalid(
                            pb::forward_write_outcome::Invalid {
                                message: format!("the forwarded submission is malformed: {e}"),
                            },
                        )),
                    }),
                    jobs: Vec::new(),
                }))
            }
        };
        let views = consensus.views();
        let outcome = api_server::submit_jobs_here(consensus.as_ref(), &views, &dto, &actor).await;
        // The per-job outcomes ride beside the request-level one (ADR 0048):
        // a refused job is an outcome of an understood request, never a
        // refusal of the request.
        let (outcome, jobs) = match outcome {
            Ok(response) => (Ok(response.log_index), response.jobs),
            Err(e) => (Err(e), Vec::new()),
        };
        Ok(Response::new(pb::ForwardSubmitJobsResponse {
            outcome: Some(forwarded_outcome(outcome)?),
            jobs: crate::clientwrite::job_outcomes_to_pb(jobs),
        }))
    }

    /// The leader-side half of a forwarded abort (ADR 0038, ADR 0049). As
    /// [`forward_submit_jobs`](Self::forward_submit_jobs): the whole write
    /// path a direct abort runs, with the per-job outcomes beside the
    /// request-level one.
    async fn forward_abort_jobs(
        &self,
        request: Request<pb::ForwardAbortJobsRequest>,
    ) -> Result<Response<pb::ForwardAbortJobsResponse>, Status> {
        self.require_operator_or_machine(&request, "ForwardAbortJobs")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        // As for a submission: a request that does not decode is answered
        // Invalid, never with a status the client would read as retryable.
        let (dto, actor) = match crate::clientwrite::abort_from_pb(req) {
            Ok(decoded) => decoded,
            Err(e) => {
                return Ok(Response::new(pb::ForwardAbortJobsResponse {
                    outcome: Some(pb::ForwardWriteOutcome {
                        outcome: Some(pb::forward_write_outcome::Outcome::Invalid(
                            pb::forward_write_outcome::Invalid {
                                message: format!("the forwarded abort is malformed: {e}"),
                            },
                        )),
                    }),
                    jobs: Vec::new(),
                }))
            }
        };
        let views = consensus.views();
        let outcome = api_server::abort_jobs_here(consensus.as_ref(), &views, &dto, &actor).await;
        let (outcome, jobs) = match outcome {
            Ok(response) => (Ok(response.log_index), response.jobs),
            Err(e) => (Err(e), Vec::new()),
        };
        Ok(Response::new(pb::ForwardAbortJobsResponse {
            outcome: Some(forwarded_outcome(outcome)?),
            jobs: crate::clientwrite::abort_outcomes_to_pb(jobs),
        }))
    }

    /// The leader-side half of a forwarded quota-entity upsert (ADR 0038).
    async fn forward_configure_quota_entity(
        &self,
        request: Request<pb::ForwardConfigureQuotaEntityRequest>,
    ) -> Result<Response<pb::ForwardConfigureQuotaEntityResponse>, Status> {
        self.require_operator_or_machine(&request, "ForwardConfigureQuotaEntity")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let (dto, actor) = crate::clientwrite::configure_from_pb(req)
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;
        let views = consensus.views();
        let outcome =
            api_server::configure_quota_entity_here(consensus.as_ref(), &views, &dto, &actor).await;
        // The path is the leader's to compute (ADR 0045) — it is where the
        // parent was resolved — so it rides back with an applied outcome for
        // the follower to relay.
        let (outcome, path) = match outcome {
            Ok(response) => (Ok(response.log_index), response.path),
            Err(e) => (Err(e), String::new()),
        };
        Ok(Response::new(pb::ForwardConfigureQuotaEntityResponse {
            outcome: Some(forwarded_outcome(outcome)?),
            path,
        }))
    }

    /// The leader-side half of a forwarded authorization replacement
    /// (ADR 0023). As the three above, through the same
    /// [`api_server::update_authorization_here`] the direct path runs — so a
    /// forwarded PUT behaves exactly like a direct one, including the
    /// `groups_claim` rename that rides the single command.
    async fn forward_update_authorization(
        &self,
        request: Request<pb::ForwardUpdateAuthorizationRequest>,
    ) -> Result<Response<pb::ForwardUpdateAuthorizationResponse>, Status> {
        self.require_operator_or_machine(&request, "ForwardUpdateAuthorization")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let (dto, actor) = crate::clientwrite::authorization_from_pb(req)
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;
        let views = consensus.views();
        let outcome =
            api_server::update_authorization_here(consensus.as_ref(), &views, &dto, &actor).await;
        Ok(Response::new(pb::ForwardUpdateAuthorizationResponse {
            outcome: Some(forwarded_outcome(outcome.map(|r| r.log_index))?),
        }))
    }

    /// The leader-side half of a forwarded drain (ADR 0044 §5). As the
    /// four above, through the same [`api_server::set_node_drain_here`] the
    /// direct path runs. The follower stamped the drain's `requested_at`.
    async fn forward_set_node_drain(
        &self,
        request: Request<pb::ForwardSetNodeDrainRequest>,
    ) -> Result<Response<pb::ForwardSetNodeDrainResponse>, Status> {
        self.require_operator_or_machine(&request, "ForwardSetNodeDrain")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let node: coppice_core::id::NodeId = req
            .node
            .ok_or_else(|| Status::invalid_argument("missing ForwardSetNodeDrainRequest.node"))?
            .try_into()
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;
        let drain: Option<coppice_core::node::Drain> = req
            .drain
            .map(TryInto::try_into)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;
        let actor = crate::clientwrite::set_node_drain_actor_from_pb(req.actor)
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;
        let outcome =
            api_server::set_node_drain_here(consensus.as_ref(), node, drain, &actor).await;
        Ok(Response::new(pb::ForwardSetNodeDrainResponse {
            // As the abort's: the DTO response is empty, so the applied index
            // has no client-visible use, but the outcome message is shared.
            outcome: Some(forwarded_outcome(outcome.map(|()| 0))?),
        }))
    }

    /// The leader-side half of a forwarded node removal (ADR 0041).
    async fn forward_evict_nodes(
        &self,
        request: Request<pb::ForwardEvictNodesRequest>,
    ) -> Result<Response<pb::ForwardEvictNodesResponse>, Status> {
        self.require_operator_or_machine(&request, "ForwardEvictNodes")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let mut nodes = Vec::with_capacity(req.nodes.len());
        for node in req.nodes {
            nodes.push(
                coppice_core::id::NodeId::try_from(node)
                    .map_err(|e| Status::invalid_argument(format!("{e}")))?,
            );
        }
        let actor = crate::clientwrite::evict_nodes_actor_from_pb(req.actor)
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;
        let outcome = api_server::evict_nodes_here(consensus.as_ref(), nodes, &actor).await;
        Ok(Response::new(pb::ForwardEvictNodesResponse {
            outcome: Some(forwarded_outcome(outcome.map(|()| 0))?),
        }))
    }

    /// The leader-side half of a forwarded metadata write (ADR 0042), either
    /// verb — `update` already carries which shape (`replace` or `patch`),
    /// so one handler serves both routes. As the writes above, through the
    /// same [`api_server::update_job_metadata_here`] the direct path runs.
    ///
    /// Unlike the abort/drain/eviction outcomes, the log index here is real
    /// client-visible data — the HTTP response is `{ job, log_index }`, not
    /// an empty body — so it is threaded through rather than zeroed.
    async fn forward_update_job_metadata(
        &self,
        request: Request<pb::ForwardUpdateJobMetadataRequest>,
    ) -> Result<Response<pb::ForwardUpdateJobMetadataResponse>, Status> {
        self.require_operator_or_machine(&request, "ForwardUpdateJobMetadata")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let (job, update, actor) = crate::clientwrite::update_job_metadata_from_pb(req)
            .map_err(|e| Status::invalid_argument(format!("{e}")))?;
        let outcome =
            api_server::update_job_metadata_here(consensus.as_ref(), job, update, &actor).await;
        Ok(Response::new(pb::ForwardUpdateJobMetadataResponse {
            outcome: Some(forwarded_outcome(outcome)?),
        }))
    }

    /// The leader-side half of a replica's liveness read (ADR 0040).
    ///
    /// The same gates the forwarded writes pass — coordinator machine or
    /// operator (ADR 0037 §7), a formed cluster, a matching history stamp —
    /// and then one more that is the whole substance of the verb: this replica
    /// must actually be the leader of a term, and it answers with the marks of
    /// *that* term.
    ///
    /// Not the leader is an **outcome**, not a status: one hop is the rule, so
    /// the asking replica serves health `unknown` rather than chasing whoever
    /// leads now. The term gate lives in the map (`crate::liveness`), so a
    /// replica re-elected moments ago answers with an empty set of marks
    /// rather than the previous term's — and empty-but-leading is a real
    /// answer here, distinct from `NotLeader`, which is why the response is a
    /// oneof and not a bare list.
    async fn fetch_node_liveness(
        &self,
        request: Request<pb::FetchNodeLivenessRequest>,
    ) -> Result<Response<pb::FetchNodeLivenessResponse>, Status> {
        use pb::fetch_node_liveness_response::{Marks, NotLeader, Outcome};

        self.require_operator_or_machine(&request, "FetchNodeLiveness")?;
        let req = request.into_inner();
        let (consensus, handle) = self.formed()?;
        Self::check_cluster(&req.history_id, &handle)?;

        let term = match consensus.status().borrow().role {
            coppice_consensus::Role::Leader { term } => Some(term),
            _ => None,
        };
        let outcome = match term {
            // `Instant::now()` is read here, on the leader, and the span is
            // encoded — so nothing about a health verdict depends on the
            // asking replica's clock.
            Some(term) => Outcome::Marks(Marks {
                nodes: self
                    .inner
                    .liveness
                    .snapshot(term, std::time::Instant::now())
                    .iter()
                    .map(|(node, mark)| crate::clientwrite::mark_to_pb(*node, mark))
                    .collect(),
            }),
            None => Outcome::NotLeader(NotLeader {}),
        };
        Ok(Response::new(pb::FetchNodeLivenessResponse {
            outcome: Some(outcome),
        }))
    }
}

/// Report one forwarded write's result to the follower that sent it
/// (ADR 0038).
///
/// Everything the leader *decided* — applied, refused by validation, refused
/// by apply, or "I am not the leader either" — is an outcome in the response
/// body, because the follower has to render four different client answers
/// from them and gRPC status codes do not carry that distinction reliably.
/// Only a write that reached no decision at all is a status: it is the one
/// case where the follower must tell its client the outcome is unknown.
///
/// The not-leader arm is where single-hop forwarding is enforced: a leader
/// that has moved on says so and stops. It never forwards again — a chain of
/// coordinators each convinced the next one leads is exactly the loop this
/// design refuses to have.
fn forwarded_outcome(
    result: Result<u64, api_server::LocalWriteError>,
) -> Result<pb::ForwardWriteOutcome, Status> {
    use api_server::LocalWriteError;
    use coppice_api::ApiError;
    use pb::forward_write_outcome::Outcome;

    let outcome = match result {
        Ok(log_index) => Outcome::Applied(pb::forward_write_outcome::Applied { log_index }),
        Err(LocalWriteError::NotLeader { .. }) => {
            Outcome::NotLeader(pb::forward_write_outcome::NotLeader {})
        }
        Err(LocalWriteError::Api(ApiError::Invalid(message))) => {
            Outcome::Invalid(pb::forward_write_outcome::Invalid { message })
        }
        // Classified as well as rendered (ADR 0023): the follower has to map
        // this onto a status, and a `PermissionDenied` that arrived as an
        // unlabelled 409 would tell the client to retry a request it may
        // never perform.
        Err(LocalWriteError::Api(ApiError::Rejected(reason))) => {
            Outcome::Rejected(pb::forward_write_outcome::Rejected {
                kind: crate::clientwrite::rejection_kind_to_pb(coppice_api::RejectionKind::of(
                    &reason,
                )) as i32,
                reason: reason.to_string(),
            })
        }
        // A relayed rejection cannot arise here — this replica proposed
        // locally — but it is a rejection all the same, and flattening it
        // would be a lie about which arm the client should see. Its
        // classification is carried through unchanged for the same reason.
        Err(LocalWriteError::Api(ApiError::ForwardedRejection { kind, reason })) => {
            Outcome::Rejected(pb::forward_write_outcome::Rejected {
                kind: crate::clientwrite::rejection_kind_to_pb(kind) as i32,
                reason,
            })
        }
        Err(LocalWriteError::Api(ApiError::NotLeader { .. })) => {
            Outcome::NotLeader(pb::forward_write_outcome::NotLeader {})
        }
        // A quota-entity path this leader could not resolve, even at a read
        // barrier (ADR 0045). Nothing was proposed, but the client is owed
        // the answer an unknown id earns from apply, so it crosses as that
        // classified rejection and the follower maps it to the same status.
        Err(LocalWriteError::Api(ApiError::UnresolvedQuotaEntity(reason))) => {
            Outcome::Rejected(pb::forward_write_outcome::Rejected {
                kind: crate::clientwrite::rejection_kind_to_pb(
                    coppice_api::RejectionKind::UnknownQuotaEntity,
                ) as i32,
                reason,
            })
        }
        Err(LocalWriteError::Api(ApiError::Unavailable(message))) => {
            return Err(Status::unavailable(message))
        }
    };
    Ok(pb::ForwardWriteOutcome {
        outcome: Some(outcome),
    })
}

impl<C: Consensus> AdminService<C> {
    /// Dial-back verification of an advertised endpoint (ADR 0037 §6 step 3).
    ///
    /// Two independent facts have to hold before a seat is created, and
    /// neither is something the requester can assert:
    ///
    /// 1. the **serving** certificate at `addr` presents `machine` — so the
    ///    endpoint really belongs to this installation, not merely to someone
    ///    holding its client certificate; and
    /// 2. `ProbeCluster` at `addr` reports `node_id` — so the endpoint really
    ///    is the stamped data directory claiming the seat.
    ///
    /// Together these are what bound a stolen machine certificate: it "cannot
    /// even occupy [its seat] without the matching stamped data directory"
    /// (§7). A claimed node id without the matching CA-attested subject is not
    /// proof of endpoint ownership, and neither is the reverse.
    ///
    /// The dial presents this daemon's own leaf and trusts the cluster CA, so
    /// it exercises the same mutual authentication the raft listener requires.
    async fn verify_endpoint(
        &self,
        addr: &str,
        machine: MachineId,
        node_id: CoordinatorId,
    ) -> Result<(), Status> {
        let served = self.serving_machine(addr).await?;
        if served != machine {
            return Err(endpoint_unverified_status(format_args!(
                "{addr} serves machine identity {served}, not the claimed {machine}"
            )));
        }
        self.probe_endpoint_node(addr, node_id).await
    }

    /// The operator-admission variant of [`verify_endpoint`] (ADR 0037 §7):
    /// the caller names no machine identity, so the verified serving leaf at
    /// `addr` supplies it. Fact 2 (the stamped seat) is checked exactly as in
    /// the machine path; fact 1 becomes *extraction* — the leaf must classify
    /// as a coordinator profile under the cluster CA, and whatever identity it
    /// presents is what the admission then binds.
    async fn verify_endpoint_identity(
        &self,
        addr: &str,
        node_id: CoordinatorId,
    ) -> Result<MachineId, Status> {
        let served = self.serving_machine(addr).await?;
        self.probe_endpoint_node(addr, node_id).await?;
        Ok(served)
    }

    /// Read the serving leaf at `addr` and require it to classify as a
    /// coordinator machine identity (ADR 0037 §4 profile convention). The
    /// mTLS handshake inside [`coppice_tls::read_serving_leaf`] has already
    /// validated the chain against the cluster CA; this reads the subject it
    /// attested — `OU=coppice-coordinator` with a machine-id CN — and refuses
    /// anything else as unverified.
    async fn serving_machine(&self, addr: &str) -> Result<MachineId, Status> {
        let tls = self.tls()?;
        let subject = coppice_tls::read_serving_leaf(&tls, addr)
            .await
            .map_err(|e| {
                endpoint_unverified_status(format_args!(
                    "could not read the serving certificate at {addr}: {e}"
                ))
            })?;
        if subject.org_unit.as_deref() != Some(pki::COORDINATOR_OU) {
            return Err(endpoint_unverified_status(format_args!(
                "{addr} does not serve a coordinator-profile certificate (OU {:?})",
                subject.org_unit
            )));
        }
        subject
            .common_name
            .as_deref()
            .and_then(|cn| cn.parse::<MachineId>().ok())
            .ok_or_else(|| {
                endpoint_unverified_status(format_args!(
                    "{addr} serves a coordinator-profile certificate whose CN {:?} is not a \
                     machine identity",
                    subject.common_name
                ))
            })
    }

    /// Dial-back fact 2: `ProbeCluster` at `addr` must report `node_id`, so
    /// the endpoint really is the stamped data directory claiming the seat.
    async fn probe_endpoint_node(&self, addr: &str, node_id: CoordinatorId) -> Result<(), Status> {
        let tls = self.tls()?;
        let cluster_id = self.inner.phase.probe().cluster_id;
        let round = async {
            let mut client = admin_channel_from_store(addr, &tls).await.map_err(|e| {
                endpoint_unverified_status(format_args!("dialing {addr} to probe it: {e:#}"))
            })?;
            client
                .probe_cluster(pb::ProbeClusterRequest { cluster_id })
                .await
                .map_err(|s| {
                    endpoint_unverified_status(format_args!("probing {addr}: {}", s.message()))
                })
        };
        // Bounded by [`DIAL_BACK_PROBE_TIMEOUT`], exactly as
        // [`crate::convergence::Convergence::probe`] is and for the same
        // reason: "a black-holed address must cost one timeout, not a hung
        // tick". This round runs *inside* the `AddLearner` handler, so an
        // endpoint that completes the TCP connect and then never answers would
        // otherwise park the handler — and with it the joiner's verb and the
        // daemon's shutdown drain — indefinitely. The sibling dial-back fact
        // (`serving_machine`) is already bounded by the TLS layer's
        // handshake timeout; this makes the two symmetric.
        let probe = match tokio::time::timeout(DIAL_BACK_PROBE_TIMEOUT, round).await {
            Ok(result) => result?.into_inner(),
            Err(_elapsed) => {
                return Err(endpoint_unverified_status(format_args!(
                    "{addr} did not answer the dial-back probe within \
                     {DIAL_BACK_PROBE_TIMEOUT:?}"
                )))
            }
        };
        if probe.node_id != Some(node_id) {
            return Err(endpoint_unverified_status(format_args!(
                "{addr} reports raft node {:?}, not the claimed {node_id}",
                probe.node_id
            )));
        }
        Ok(())
    }

    /// The applied CA certificate, waiting until `deadline` (the transfer's
    /// share of [`TRANSFER_VISIBILITY_WAIT`]) for it to appear.
    ///
    /// `None` means this node genuinely has no cluster-owned CA — either the
    /// trust root was provisioned externally (ADR 0022's pre-0037 model) or
    /// this replica is far enough behind that it cannot answer for the
    /// cluster's custody at all.
    async fn replicated_ca(
        &self,
        consensus: &Arc<C>,
        deadline: tokio::time::Instant,
    ) -> Option<Vec<u8>> {
        loop {
            if let Some(pem) = consensus
                .views()
                .latest()
                .state()
                .ca
                .as_ref()
                .map(|ca| ca.bundle.pem().as_bytes().to_vec())
            {
                return Some(pem);
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(TRANSFER_VISIBILITY_POLL).await;
        }
    }

    /// Put the CA key on `candidate`'s disk and record the replicated fact
    /// that it is there — the precondition every voter-raising change waits
    /// on (ADR 0037 §4).
    ///
    /// Three steps, each idempotent, in this order:
    ///
    /// 1. **Skip if already confirmed.** The possession fact is replicated, so
    ///    a re-entered promotion (a retried verb, a restarted convergence
    ///    loop, a leader that changed mid-flight) transfers nothing twice.
    /// 2. **Load the leader's own key.** A missing, group-readable, or
    ///    mismatched key file is not something to work around: the verb is
    ///    refused with [`KEY_UNAVAILABLE`] for operator repair. The leader is
    ///    always a voter and therefore always ought to hold the key.
    /// 3. **Push, then confirm.** Dial the candidate's membership address with
    ///    this daemon's own material — the same client the dial-back
    ///    verification uses — and propose `ConfirmKeyPossession` only after
    ///    the candidate acknowledges a durable write. Confirming before the
    ///    ack would replicate a possession fact no disk backs.
    ///
    /// The key exists in this frame and in that one request. It never enters a
    /// command, the log, a snapshot, or a log line.
    async fn ensure_key_transferred(
        &self,
        consensus: &Arc<C>,
        handle: &NodeHandle,
        candidate: CoordinatorId,
    ) -> Result<(), Status> {
        self.ensure_live_key_transferred(consensus, handle, candidate)
            .await?;
        // And, when a re-root is staged, the pending root's key too. Both, or
        // the promotion does not commit: a voter raised holding only one of
        // the cluster's two live keys is a hole in whichever invariant depends
        // on the other.
        self.ensure_staged_key_transferred(consensus, handle, candidate)
            .await
    }

    /// The live half of [`Self::ensure_key_transferred`] — the CA key of the
    /// bundle's active root, which is the one the candidate must hold to sign
    /// if it becomes leader.
    async fn ensure_live_key_transferred(
        &self,
        consensus: &Arc<C>,
        handle: &NodeHandle,
        candidate: CoordinatorId,
    ) -> Result<(), Status> {
        if consensus
            .views()
            .latest()
            .state()
            .has_key_confirmation(candidate)
        {
            return Ok(());
        }

        // No replicated CA certificate means this cluster does not own its
        // trust root: the material was provisioned externally (ADR 0022's
        // pre-0037 model), there is no cluster-held private key, and there is
        // nothing to transfer. The custody postcondition is skipped on the
        // same condition, in the seam.
        let Some(ca_pem) = consensus
            .views()
            .latest()
            .state()
            .ca
            .as_ref()
            .map(|ca| ca.bundle.pem().as_bytes().to_vec())
        else {
            return Ok(());
        };
        let key_pem = pki::load_ca_key(&self.inner.data_dir, &ca_pem).map_err(|e| {
            Status::failed_precondition(format!(
                "{KEY_UNAVAILABLE}: this leader cannot read its own CA key, so it cannot key \
                 node {candidate} for promotion: {e}. Repair custody on this node's data \
                 directory (ADR 0037 §4)"
            ))
        })?;

        let addr = handle
            .cluster_summary()
            .members
            .iter()
            .find(|m| m.id == candidate)
            .map(|m| m.addr.clone())
            .ok_or_else(|| {
                Status::not_found(format!(
                    "{UNKNOWN_NODE}: node {candidate} is not in membership, so there is no \
                     address to transfer the CA key to (ADR 0037 §6)"
                ))
            })?;

        // The transfer INTENT is committed before the key ever leaves this
        // disk (ADR 0037 §4): from this entry on, whatever crashes — the
        // transfer itself, this leader between the candidate's durable ack
        // and the confirmation below — the candidate stays visible to
        // custody accounting as a possible key holder, resolved only by a
        // completed confirmation. Without it, a crash inside that window
        // minted a root-equivalent disk `key_holders` could not see, and in
        // the abandoned-`ReplaceVoter` case (full live voter set, operator
        // never retries) it stayed invisible forever. First-write-wins in
        // apply, so a re-entered transfer keeps the earliest moment the key
        // could have left a leader.
        if !consensus
            .views()
            .latest()
            .state()
            .has_key_transfer_intent(candidate)
        {
            let applied = consensus
                .propose(Command::RecordKeyTransferIntent(RecordKeyTransferIntent {
                    raft_node_id: candidate,
                    intended_at: Timestamp::now(),
                }))
                .await
                .map_err(consensus_error_to_status)?;
            applied.outcome.map_err(|reason| {
                Status::internal(format!(
                    "recording the key-transfer intent for node {candidate} was rejected: \
                     {reason}"
                ))
            })?;
            // Read-your-writes: the ordering claim is that custody accounting
            // can report the candidate as a possible holder *before* key
            // bytes leave this disk — so the published view must show the
            // intent before the transfer below dials out.
            await_visible(&**consensus, applied.log_index).await?;
        }

        let tls = self.tls()?;
        let mut client = admin_channel_from_store(&addr, &tls).await.map_err(|e| {
            endpoint_unverified_status(format_args!("dialing {addr} to transfer the CA key: {e:#}"))
        })?;
        client
            .transfer_ca_key(pb::TransferCaKeyRequest {
                history_id: handle.history_id().to_vec(),
                ca_key_pem: key_pem,
            })
            .await
            .map_err(|s| {
                endpoint_unverified_status(format_args!(
                    "transferring the CA key to {addr}: {}",
                    s.message()
                ))
            })?;

        // Test-only (ADR 0037 §4): stages the crash window between the
        // candidate's durable acknowledgement and the replicated
        // confirmation — the window the intent above exists for.
        maybe_fire_transfer_before_confirm_failpoint()?;

        let applied = consensus
            .propose(Command::ConfirmKeyPossession(ConfirmKeyPossession {
                raft_node_id: candidate,
                confirmed_at: Timestamp::now(),
            }))
            .await
            .map_err(consensus_error_to_status)?;
        applied.outcome.map_err(|reason| {
            Status::failed_precondition(format!(
                "node {candidate} confirmed durable receipt of the CA key, but recording the \
                 possession fact was rejected: {reason}"
            ))
        })?;
        // Read-your-writes: the custody postcondition the joint change is
        // about to check reads the *published* view, and it must see the
        // confirmation this call just made.
        await_visible(&**consensus, applied.log_index).await?;
        tracing::info!(
            node_id = candidate,
            "admin: node confirmed durable CA-key receipt (ADR 0037 §4)"
        );
        Ok(())
    }

    /// Key a promotion candidate with the **staged** root as well, when a
    /// re-root is staged (ADR 0037 §4, `rotate.rs` phase model).
    ///
    /// This is the membership half of the rotation invariant. Activation is
    /// gated on *every current voter* holding the staged key, so a promotion
    /// that raised a new voter without keying it would silently reopen the gap
    /// the gate exists to close — and worse, could do so between a `begin`
    /// that measured coverage and the activation commit that acts on it. The
    /// same key-before-membership ordering the live key already gets therefore
    /// covers the staged one: the candidate holds both before the joint change
    /// commits, so the coverage invariant survives membership changes rather
    /// than merely coexisting with them.
    ///
    /// Refusing promotions outright while a rotation is staged was the smaller
    /// alternative and was rejected: `replace-voter` is precisely the remedy
    /// the runbook prescribes for a rotation parked on a dead voter, so a
    /// promotion ban would make the documented escape from a stuck rotation
    /// impossible.
    ///
    /// No-op when nothing is staged, and idempotent when the candidate already
    /// confirmed — the same three-step shape as the live transfer above.
    async fn ensure_staged_key_transferred(
        &self,
        consensus: &Arc<C>,
        handle: &NodeHandle,
        candidate: CoordinatorId,
    ) -> Result<(), Status> {
        let (staged, ca_pem) = {
            let view = consensus.views().latest();
            let state = view.state();
            match (&state.staged_root, &state.ca) {
                (Some(staged), Some(ca)) => {
                    if state.has_staged_key_confirmation(candidate) {
                        return Ok(());
                    }
                    (staged.clone(), ca.bundle.pem().as_bytes().to_vec())
                }
                _ => return Ok(()),
            }
        };

        let pending_pem = crate::rotate::pending_cert_pem_for(&ca_pem, &staged.serial)
            .map_err(|e| Status::internal(format!("reading the recorded pending root: {e:#}")))?;
        let staged_key = pki::load_staged_ca_key(&self.inner.data_dir, pending_pem.as_bytes())
            .map_err(|e| {
                Status::failed_precondition(format!(
                    "{KEY_UNAVAILABLE}: a re-root is staged but this leader does not hold the \
                     staged CA key ({e}), so it cannot key node {candidate} for it. Promoting \
                     an unkeyed voter would reopen the coverage gap the activation gate exists \
                     to close. Re-run `rotate-ca begin` on this leader first — it re-stages a \
                     replacement pending root — then retry the promotion (ADR 0037 §4)"
                ))
            })?;

        if !consensus
            .views()
            .latest()
            .state()
            .has_staged_key_transfer_intent(candidate)
        {
            let applied = consensus
                .propose(Command::RecordStagedKeyTransferIntent(
                    RecordStagedKeyTransferIntent {
                        raft_node_id: candidate,
                        root_serial: staged.serial.clone(),
                        intended_at: Timestamp::now(),
                    },
                ))
                .await
                .map_err(consensus_error_to_status)?;
            applied.outcome.map_err(|reason| {
                Status::internal(format!(
                    "recording the staged-key transfer intent for node {candidate} was \
                     rejected: {reason}"
                ))
            })?;
            await_visible(&**consensus, applied.log_index).await?;
        }

        let addr = handle
            .cluster_summary()
            .members
            .iter()
            .find(|m| m.id == candidate)
            .map(|m| m.addr.clone())
            .ok_or_else(|| {
                Status::not_found(format!(
                    "{UNKNOWN_NODE}: node {candidate} is not in membership, so there is no \
                     address to transfer the staged CA key to (ADR 0037 §6)"
                ))
            })?;

        let tls = self.tls()?;
        let mut client = admin_channel_from_store(&addr, &tls).await.map_err(|e| {
            endpoint_unverified_status(format_args!(
                "dialing {addr} to transfer the staged CA key: {e:#}"
            ))
        })?;
        client
            .transfer_ca_key(pb::TransferCaKeyRequest {
                history_id: handle.history_id().to_vec(),
                ca_key_pem: staged_key,
            })
            .await
            .map_err(|s| {
                endpoint_unverified_status(format_args!(
                    "transferring the staged CA key to {addr}: {}",
                    s.message()
                ))
            })?;

        let applied = consensus
            .propose(Command::ConfirmStagedKeyPossession(
                ConfirmStagedKeyPossession {
                    raft_node_id: candidate,
                    root_serial: staged.serial.clone(),
                    confirmed_at: Timestamp::now(),
                },
            ))
            .await
            .map_err(consensus_error_to_status)?;
        applied.outcome.map_err(|reason| {
            Status::failed_precondition(format!(
                "node {candidate} confirmed durable receipt of the staged CA key, but recording \
                 the possession fact was rejected: {reason}"
            ))
        })?;
        await_visible(&**consensus, applied.log_index).await?;
        tracing::info!(
            node_id = candidate,
            serial = %staged.serial,
            "admin: node confirmed durable STAGED CA-key receipt (ADR 0037 §4)"
        );
        Ok(())
    }

    /// Commit the machine-identity ↔ seat binding for an admission
    /// (ADR 0037 §7).
    ///
    /// The replicated state machine holds the one-identity↔one-seat invariant;
    /// this maps its two refusals onto statuses whose text is the whole
    /// diagnosis, because that text is what `/readyz` surfaces as
    /// `last_admission_refusal` and what an operator will read when a second
    /// installation restored from a snapshot of the first starts fighting for
    /// its seat.
    async fn bind_machine(
        &self,
        consensus: &Arc<C>,
        machine: MachineId,
        raft_node_id: CoordinatorId,
        address: &str,
    ) -> Result<(), Status> {
        let applied = consensus
            .propose(Command::BindMachineIdentity(BindMachineIdentity {
                machine,
                raft_node_id,
                address: address.to_string(),
                bound_at: Timestamp::now(),
            }))
            .await
            .map_err(consensus_error_to_status)?;
        match applied.outcome {
            // Includes the exact-replay no-op: a retried AddLearner rebinds
            // the same triple and applies cleanly (ADR 0037 §6 idempotency).
            Ok(_) => {
                // Read-your-writes: `ClusterStatus` joins bindings from the
                // published view, and a caller that just admitted a seat must
                // see its binding there (ADR 0037 §9).
                await_visible(&**consensus, applied.log_index).await?;
                Ok(())
            }
            Err(RejectionReason::MachineIdentityConflict { .. }) => {
                Err(machine_identity_conflict_status(machine, raft_node_id))
            }
            Err(RejectionReason::MachineAddressConflict { .. }) => {
                Err(machine_address_conflict_status(machine, raft_node_id))
            }
            // The learner-GC task retired this identity before releasing its
            // seat (ADR 0037 §7): one seat ever, and a retired identity is
            // never re-admitted — not even by an operator, because the
            // re-arriving installation is by construction a *different*
            // installation that should have minted a fresh identity.
            Err(RejectionReason::MachineIdentityRetired { .. }) => {
                Err(identity_retired_status(machine))
            }
            Err(other) => Err(Status::failed_precondition(format!(
                "machine-identity binding rejected: {other}"
            ))),
        }
    }
}

// ---------------------------------------------------------------------------
// Refusal formatting: one place per marker
// ---------------------------------------------------------------------------
//
// Each membership refusal a handler constructs goes through exactly one of
// these (or through `consensus_error_to_status` below), so the marker prefix
// and its human tail have a single author. The convergence loop's classify
// tests build their fixtures through the same functions — the point is that a
// reworded refusal automatically rewords the tests too, and only a deliberate
// marker change (a wire-visible change) can break classification.

/// Dial-back verification failed (ADR 0037 §6 step 3): the advertised
/// endpoint could not be read, presented the wrong identity, or reported the
/// wrong node. Routinely transient during a fleet boot — the leader may dial
/// back before the joiner's listener binds — so the convergence loop keeps
/// its fast retry cadence while still surfacing the message.
pub(crate) fn endpoint_unverified_status(detail: impl std::fmt::Display) -> Status {
    Status::failed_precondition(format!("{ENDPOINT_UNVERIFIED}: {detail} (ADR 0037 §6)"))
}

/// The ADR 0016 cross-history refusal: the request is stamped for a raft
/// history that is not this node's. Two histories can never merge, so the
/// refusal is terminal — the convergence loop's `classify` routes it to the
/// hard-backoff `Refused` path rather than the 300ms retry.
pub(crate) fn history_conflict_status(incoming: &[u8], stamped: &[u8; 16]) -> Status {
    Status::failed_precondition(format!(
        "{HISTORY_CONFLICT}: request is from history {}, this node is stamped for history {} — \
         cross-history admin contact refused; this is a wrong data volume or a \
         wiped-and-re-formed cluster, not something waiting fixes (ADR 0016)",
        hex(incoming),
        hex(stamped),
    ))
}

/// The one-identity↔one-seat invariant refused this admission (ADR 0037 §7).
pub(crate) fn machine_identity_conflict_status(
    machine: MachineId,
    raft_node_id: CoordinatorId,
) -> Status {
    Status::failed_precondition(format!(
        "{MACHINE_IDENTITY_CONFLICT}: machine {machine} cannot take raft node \
         {raft_node_id} — one machine identity binds to at most one seat, ever, and \
         one seat to at most one identity. This is a duplicated or stolen \
         coordinator credential, or a misissuance: a replacement installation starts \
         with fresh state and mints a fresh identity (ADR 0037 §7)"
    ))
}

/// The same `(machine, seat)` pair re-offered at a different address
/// (ADR 0037 §7): re-admission never repoints.
pub(crate) fn machine_address_conflict_status(
    machine: MachineId,
    raft_node_id: CoordinatorId,
) -> Status {
    Status::failed_precondition(format!(
        "{MACHINE_ADDRESS_CONFLICT}: machine {machine} is already bound to raft node \
         {raft_node_id} at a different address, and re-admission never repoints a \
         seat. An instance whose address changed is a new instance; a genuine move \
         is the operator-only `admin set-address` (ADR 0037 §6/§7)"
    ))
}

/// The identity was retired by the stale-learner GC (ADR 0037 §7): its seat
/// is gone and its record survives precisely to keep refusing it.
pub(crate) fn identity_retired_status(machine: MachineId) -> Status {
    Status::failed_precondition(format!(
        "{IDENTITY_RETIRED}: machine {machine} was retired when its seat was garbage-collected \
         after a prolonged loss of contact, and a retired identity is never re-admitted — one \
         identity, one seat, ever. A returning installation starts with fresh state and mints a \
         fresh identity (ADR 0037 §7)"
    ))
}

/// The replicated machine-identity bindings (ADR 0037 §7) in wire form,
/// ascending by machine id so the listing is stable across calls and replicas.
fn machine_bindings_to_pb<C: Consensus>(consensus: &Arc<C>) -> Vec<pb::MachineBinding> {
    consensus
        .views()
        .latest()
        .state()
        .machine_bindings
        .iter()
        .map(|(machine, binding)| pb::MachineBinding {
            machine_id: machine.to_string(),
            node_id: binding.raft_node_id,
            address: binding.address.clone(),
            bound_at_us: binding.bound_at.as_micros(),
        })
        .collect()
}

/// The confirmed CA-key holders (ADR 0037 §4) in wire form, ascending by node
/// id.
///
/// **Every** entry is reported, not just current voters: the §4 threat model
/// says every disk that has ever received the key is root-equivalent, so a
/// keyed-but-never-promoted candidate (a leader crash in the promotion
/// window abandons one) and a departed voter's seat must both stay visible.
/// Filtering this to the live voter set would hide exactly the cases custody
/// accounting exists to surface.
fn key_holders_to_pb<C: Consensus>(consensus: &Arc<C>) -> Vec<pb::KeyHolder> {
    consensus
        .views()
        .latest()
        .state()
        .key_confirmations
        .iter()
        .map(|(node_id, confirmed_at)| pb::KeyHolder {
            node_id: *node_id,
            confirmed_at_us: confirmed_at.as_micros(),
        })
        .collect()
}

/// Unresolved key-transfer intents (ADR 0037 §4): nodes the leader committed
/// to keying whose confirmation never landed — a crash window's residue, kept
/// visible because such a disk MAY hold the key and is accounted as if it
/// does. Resolved intents are removed by the confirmation's apply, so this is
/// exactly the map's contents.
fn pending_key_transfers_to_pb<C: Consensus>(consensus: &Arc<C>) -> Vec<pb::PendingKeyTransfer> {
    consensus
        .views()
        .latest()
        .state()
        .key_transfer_intents
        .iter()
        .map(|(node_id, intended_at)| pb::PendingKeyTransfer {
            node_id: *node_id,
            intended_at_us: intended_at.as_micros(),
        })
        .collect()
}

/// Map an enrollment-core failure onto its gRPC status.
///
/// Every authentication outcome — unknown, revoked, expired, wrong-role — is
/// already collapsed to [`EnrollError::Unauthorized`] before it gets here, and
/// this deliberately adds nothing to it.
fn enroll_error_to_status(err: EnrollError) -> Status {
    match err {
        EnrollError::Unauthorized => Status::unauthenticated("enrollment refused"),
        EnrollError::BadRequest(msg) => Status::invalid_argument(msg),
        EnrollError::NotFormed => Status::failed_precondition(EnrollError::NotFormed.to_string()),
        EnrollError::NotLeader { leader: Some(id) } => Status::failed_precondition(format!(
            "not the leader; current leader is node {id} — retarget the request"
        )),
        EnrollError::NotLeader { leader: None } => Status::failed_precondition(
            "not the leader; no leader currently known (election in progress) — retry",
        ),
        EnrollError::Internal(msg) => Status::internal(msg),
    }
}

/// Issued PEM bytes as the UTF-8 string the wire carries.
fn pem_string(pem: Vec<u8>) -> Result<String, Status> {
    String::from_utf8(pem).map_err(|_| Status::internal("issued material is not UTF-8"))
}

/// Map a consensus-seam failure onto the gRPC status the admin RPC returns.
///
/// The retryable variants (ADR 0016) become `FAILED_PRECONDITION` /`ABORTED` /
/// `DEADLINE_EXCEEDED` so a caller can branch and retry; terminal ones become
/// `UNAVAILABLE` / `INTERNAL`. The `LearnerNotCaughtUp` message deliberately
/// contains "behind" — the promotion client keys its poll loop on it.
/// Wait for the published views to include `log_index` — read-your-writes for
/// the admin verbs whose effects are read back through `views().latest()`
/// (enrollment, listing). Cheap and safe here: the admin plane is
/// authenticated, low-rate, and already leader-gated.
async fn await_visible<C: Consensus>(consensus: &C, log_index: u64) -> Result<(), Status> {
    consensus
        .views()
        .at_least(log_index)
        .await
        .map(|_| ())
        .map_err(consensus_error_to_status)
}

// `pub(crate)` rather than private: the convergence loop's classify unit tests
// build their fixture statuses through this exact function, so the wire text
// the server sends and the text the classifier is tested against can never
// drift apart.
pub(crate) fn consensus_error_to_status(err: ConsensusError) -> Status {
    match err {
        ConsensusError::NotLeader { leader: Some(id) } => Status::failed_precondition(format!(
            "not the leader; current leader is node {id} — retarget the request"
        )),
        ConsensusError::NotLeader { leader: None } => Status::failed_precondition(
            "not the leader; no leader currently known (election in progress) — retry",
        ),
        ConsensusError::LearnerNotCaughtUp { lag } => Status::failed_precondition(format!(
            "{LEARNER_BEHIND}: learner is {lag} entries behind; retry after catch-up (ADR 0016)"
        )),
        // Terminal caller errors (ADR 0037 §6). Their messages deliberately
        // avoid the word "behind", so `is_learner_behind` cannot mistake one
        // for a catch-up wait and poll a hopeless request forever.
        ConsensusError::UnknownNode { node } => Status::not_found(format!(
            "{UNKNOWN_NODE}: node {node} is not in this cluster's membership (ADR 0037 §6)"
        )),
        ConsensusError::AddressConflict {
            node,
            current,
            requested,
        } => Status::failed_precondition(format!(
            "{ADDRESS_CONFLICT}: node {node} is already in membership at {current}, not \
             {requested} — there is no silent repointing, and an instance whose address changed \
             is a new instance (ADR 0037 §6)"
        )),
        // Not terminal: the learner stays a caught-up learner and re-offers
        // itself, becoming either the `new_node_id` of a pending ReplaceVoter
        // or the beneficiary of an evidence-gated removal (ADR 0037 §7). The
        // marker is distinct from the catch-up one because the *reason* to
        // keep polling is different, and status output says which.
        ConsensusError::VoterSetFull {
            node,
            voters,
            cluster_size,
        } => Status::failed_precondition(format!(
            "{VOTER_SET_FULL}: cannot promote node {node}; the cluster already has {voters} of \
             {cluster_size} voters. Remaining a caught-up learner and re-offering is the \
             expected behaviour (ADR 0037 §7)"
        )),
        // The hands-off path found no corpse to fold out (ADR 0037 §7).
        // Retryable for the same reason `VoterSetFull` is — the learner stays
        // a caught-up learner — and marked distinctly because the *reason* to
        // keep polling differs, and status output says which.
        ConsensusError::NoRemovablePeer {
            node,
            voters,
            cluster_size,
        } => Status::failed_precondition(format!(
            "{NO_REMOVABLE_PEER}: cannot promote node {node}; the cluster already has {voters} of \
             {cluster_size} voters and none of them has been unreachable for longer than the \
             removal grace. A live predecessor never qualifies — a launch-before-terminate \
             replacement is driven with `admin replace-voter` (ADR 0037 §7)"
        )),
        // ADR 0037 §4: no change may leave the continuing voters unable to
        // sign. Terminal — an operator repairs custody, nothing waits it out.
        ConsensusError::NoKeyHolder => Status::failed_precondition(format!(
            "{NO_KEY_HOLDER}: refusing the change; no continuing voter holds a confirmed CA key. \
             Repair custody (a lost confirmation, or a key file that no longer matches the \
             cluster CA) before retrying (ADR 0037 §4)"
        )),
        ConsensusError::QuorumAtRisk { live, continuing } => Status::failed_precondition(format!(
            // Deliberately avoids the word "behind" (as every terminal or
            // seat-unavailable refusal does): `is_learner_behind` keys the
            // promotion poll loop on that substring, and a false positive
            // there polls a hopeless request until the deadline.
            "{QUORUM_AT_RISK}: refusing the change; this leader has recent contact with only \
             {live} of the {continuing} continuing voters, which is not a live majority \
             (ADR 0037 §7)"
        )),
        // Shares the terminal `unknown-node` marker (and its NOT_FOUND code):
        // from the caller's side "that seat is not a voter" and "that seat is
        // not in membership" are the same class of mistake — a wrong node id,
        // which no retry corrects.
        ConsensusError::OldNotVoter { node } => Status::not_found(format!(
            "{UNKNOWN_NODE}: node {node} is not a voter, so it cannot be replaced; \
             `replace-voter` swaps a voter for a caught-up learner (ADR 0037 §7)"
        )),
        // The mirror-image caller error: outside the exact idempotent no-op,
        // a sitting voter is never a valid `new_node_id` — accepting one
        // would quietly turn ReplaceVoter into a bare removal of `old`, a
        // shrink path §7 does not grant the verb. Same terminal class and
        // marker treatment as `OldNotVoter`: a wrong node id.
        ConsensusError::NewAlreadyVoter { node } => Status::failed_precondition(format!(
            "{NEW_ALREADY_VOTER}: node {node} is already a voter, so it cannot be the incoming \
             half of a replacement; `replace-voter` swaps a voter for a caught-up learner \
             (ADR 0037 §7)"
        )),
        ConsensusError::MembershipInProgress => Status::aborted(
            "a membership change is already in progress; only one may be outstanding (ADR 0016)",
        ),
        ConsensusError::Timeout => {
            Status::deadline_exceeded("consensus operation timed out; outcome unknown")
        }
        ConsensusError::Shutdown => Status::unavailable("consensus is shutting down"),
        ConsensusError::Fatal(msg) => Status::internal(format!("consensus fault: {msg}")),
    }
}

/// Convert a [`ClusterSummary`] into the `ClusterStatus` response wire form.
///
/// Canonicalizes per `raft.proto`: voters into a single ascending
/// [`VoterConfig`](pb::VoterConfig), members ascending by `node_id`.
///
/// `bindings` is left empty here and filled by the handler from replicated
/// state ([`machine_bindings_to_pb`]): a [`ClusterSummary`] is raft's view of
/// membership, and the machine-identity bindings are a *replicated fact* the
/// state machine owns (ADR 0037 §7), so joining them belongs one level up.
pub fn cluster_summary_to_pb(summary: ClusterSummary) -> pb::ClusterStatusResponse {
    let mut voters: Vec<u64> = summary
        .members
        .iter()
        .filter(|m| m.voter)
        .map(|m| m.id)
        .collect();
    voters.sort_unstable();

    let mut members: Vec<pb::RaftMember> = summary
        .members
        .iter()
        .map(|m| pb::RaftMember {
            node_id: m.id,
            address: m.addr.clone(),
        })
        .collect();
    members.sort_by_key(|m| m.node_id);

    let replication = summary
        .replication
        .iter()
        .map(|(id, matched)| pb::ReplicationProgress {
            node_id: *id,
            matched_index: *matched,
        })
        .collect();

    pb::ClusterStatusResponse {
        local_node_id: summary.local_id,
        leader_node_id: summary.leader,
        term: summary.term,
        last_applied_index: summary.last_applied,
        known_committed_index: summary.known_committed,
        membership: Some(pb::Membership {
            configs: vec![pb::VoterConfig { voters }],
            members,
        }),
        replication,
        bindings: Vec::new(),
        // Filled by the handler from replicated state, like `bindings`:
        // custody is a replicated fact the state machine owns (ADR 0037 §4),
        // not something a raft membership summary carries.
        key_holders: Vec::new(),
        pending_key_transfers: Vec::new(),
        // Filled by the handler from `PhaseState`, like `bindings`: the
        // redundancy verdict is the daemon's (leader-only) observation, not
        // something a raw membership summary carries.
        health: None,
    }
}

/// Lowercase hex of raw identity bytes, for operator-facing messages.
fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        // Writing to a String is infallible.
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// The admin service wrapped in its server, with the explicit message-size
/// limits applied ([`ADMIN_GRPC_MAX_MESSAGE`], ADR 0048 §4).
///
/// Both mounts (the formed daemon and the pre-formation surface) go through
/// this, so neither falls back to tonic's implicit 4 MiB decode default.
///
/// [`ADMIN_GRPC_MAX_MESSAGE`]: crate::limits::ADMIN_GRPC_MAX_MESSAGE
pub(crate) fn admin_server<S: RaftAdminService>(service: S) -> Server<S> {
    let max = crate::limits::ADMIN_GRPC_MAX_MESSAGE.as_usize_saturating();
    Server::new(service)
        .max_decoding_message_size(max)
        .max_encoding_message_size(max)
}

// ---------------------------------------------------------------------------
// Client side
// ---------------------------------------------------------------------------

/// Dial the admin surface of `target` (`host:port`) over mTLS (ADR 0011).
///
/// The client presents this node's certificate and trusts the cluster CA; the
/// TLS domain is the host half of `target`, which must match the peer
/// certificate's SAN.
pub async fn admin_channel(
    target: &str,
    ca_pem: &[u8],
    cert_pem: &[u8],
    key_pem: &[u8],
) -> Result<Client<Channel>> {
    let host = target
        .rsplit_once(':')
        .map(|(h, _)| h)
        .unwrap_or(target)
        .to_string();

    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(ca_pem))
        .identity(Identity::from_pem(cert_pem, key_pem))
        .domain_name(host);

    let channel = Channel::from_shared(format!("https://{target}"))
        .with_context(|| format!("invalid admin target {target}"))?
        .tls_config(tls)
        .context("configuring admin client TLS")?
        // See [`ADMIN_CONNECT_TIMEOUT`]: bound the dial only, never the
        // requests that follow it.
        .connect_timeout(ADMIN_CONNECT_TIMEOUT)
        .connect()
        .await
        .with_context(|| format!("connecting to admin target {target}"))?;

    // Explicit limits on the stub too (ADR 0048 §4): the ADR 0038 forward
    // carries a submission of up to about 4 MiB, and the replies are not
    // bounded by tonic's implicit 4 MiB default either.
    let max = crate::limits::ADMIN_GRPC_MAX_MESSAGE.as_usize_saturating();
    Ok(Client::new(channel)
        .max_decoding_message_size(max)
        .max_encoding_message_size(max))
}

/// Dial the admin surface of `target` over mTLS using a [`TlsStore`]'s
/// *current* material, so a leaf rotated since the last dial is picked up
/// without a restart (ADR 0037 §4).
///
/// This is the seam every in-daemon caller uses — the convergence loop
/// (§6), dial-back endpoint verification, the formation probe guard — because
/// all of them must present the daemon's own machine certificate rather than
/// PEM re-read from the config's paths. [`admin_channel`] stays for the CLI,
/// which has files and no store.
pub(crate) async fn admin_channel_from_store(
    target: &str,
    tls: &Arc<TlsStore>,
) -> Result<Client<Channel>> {
    let material = tls.current();
    admin_channel(
        target,
        material.ca_pem(),
        material.cert_pem(),
        material.key_pem(),
    )
    .await
}

/// Add a learner (ADR 0016 step 2).
pub async fn add_learner(
    client: &mut Client<Channel>,
    history_id: [u8; 16],
    node_id: CoordinatorId,
    addr: String,
) -> Result<()> {
    client
        .add_learner(pb::AddLearnerRequest {
            history_id: history_id.to_vec(),
            node_id,
            address: addr,
        })
        .await
        .map_err(status_to_anyhow)?;
    Ok(())
}

/// Remove a node from membership (ADR 0016).
pub async fn remove_node(
    client: &mut Client<Channel>,
    history_id: [u8; 16],
    node_id: CoordinatorId,
) -> Result<()> {
    client
        .remove_node(pb::RemoveNodeRequest {
            history_id: history_id.to_vec(),
            node_id,
        })
        .await
        .map_err(status_to_anyhow)?;
    Ok(())
}

/// Repoint an existing member's dial address (ADR 0037 §6).
///
/// Operator-credential break-glass; the leader dial-back-verifies the new
/// address against the machine identity already bound to that seat before it
/// commits anything.
pub async fn set_node_address(
    client: &mut Client<Channel>,
    history_id: [u8; 16],
    node_id: CoordinatorId,
    addr: String,
) -> Result<()> {
    client
        .set_node_address(pb::SetNodeAddressRequest {
            history_id: history_id.to_vec(),
            node_id,
            address: addr,
        })
        .await
        .map_err(status_to_anyhow)?;
    Ok(())
}

/// Fetch a coordinator's cluster-status view (ADR 0016).
pub async fn cluster_status(
    client: &mut Client<Channel>,
    history_id: [u8; 16],
) -> Result<pb::ClusterStatusResponse> {
    let resp = client
        .cluster_status(pb::ClusterStatusRequest {
            history_id: history_id.to_vec(),
        })
        .await
        .map_err(status_to_anyhow)?;
    Ok(resp.into_inner())
}

/// Where a `ClusterStatus` answer warrants one leader re-dial, if anywhere
/// (ADR 0037 §9).
///
/// `admin status` presents itself as the authoritative alternative to a
/// follower's `?require=healthy` → `health_unknown`, so a follower's answer —
/// recognizable because it carries no health verdict — is retargeted at the
/// leader it names, provided that leader's address is resolvable from the
/// follower's own membership view. `None` means render what we have: the
/// answer already is the leader's (it carries health, or names itself), no
/// leader is known, or the named leader has no membership address to dial.
/// Health is never fabricated in any of those cases.
pub fn leader_redial_target(status: &pb::ClusterStatusResponse) -> Option<String> {
    if status.health.is_some() {
        return None;
    }
    let leader = status.leader_node_id?;
    if leader == status.local_node_id {
        return None;
    }
    status
        .membership
        .as_ref()?
        .members
        .iter()
        .find(|m| m.node_id == leader)
        .map(|m| m.address.clone())
}

/// Fetch cluster status through `client`, re-dialing the leader once when the
/// first answer came from a follower ([`leader_redial_target`]).
///
/// Best-effort on the second hop: the leader may have died between the
/// follower's answer and our dial, and the follower's answer is still a true
/// document — membership and bindings are replicated facts — so it is
/// rendered with `health` null rather than failing the verb or faking a
/// verdict (ADR 0037 §9: unknown health is not health).
pub async fn cluster_status_resolving_leader(
    client: &mut Client<Channel>,
    history_id: [u8; 16],
    ca_pem: &[u8],
    cert_pem: &[u8],
    key_pem: &[u8],
) -> Result<pb::ClusterStatusResponse> {
    let first = cluster_status(client, history_id).await?;
    let Some(leader_addr) = leader_redial_target(&first) else {
        return Ok(first);
    };
    let leader_answer = async {
        let mut leader_client = admin_channel(&leader_addr, ca_pem, cert_pem, key_pem).await?;
        cluster_status(&mut leader_client, history_id).await
    }
    .await;
    match leader_answer {
        Ok(status) => Ok(status),
        Err(e) => {
            tracing::debug!(
                leader = %leader_addr,
                error = %format!("{e:#}"),
                "admin status: leader re-dial failed; rendering the follower's answer"
            );
            Ok(first)
        }
    }
}

/// Promote a learner to voter, polling until it catches up or `wait` elapses
/// (ADR 0016 step 3).
///
/// A learner still behind the promotion threshold yields a retryable
/// `FAILED_PRECONDITION`/"behind" response; this retries every `poll` up to the
/// `wait` deadline before giving up, which is what makes `coordinator replace`
/// operable end to end. Any other failure returns immediately.
///
/// `poll` is the caller's `[pacing] promote_poll_interval` (the CLI reads it
/// from the node config it was pointed at); `wait` is the caller's own
/// deadline, which is a flag rather than configuration.
pub async fn promote_voter(
    client: &mut Client<Channel>,
    history_id: [u8; 16],
    promote: CoordinatorId,
    wait: Duration,
    poll: Duration,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let result = client
            .promote_voter(pb::PromoteVoterRequest {
                history_id: history_id.to_vec(),
                promote_node_id: promote,
            })
            .await;

        match result {
            Ok(_) => return Ok(()),
            // Two transients ride the same wait: catch-up (the learner is
            // still replaying log) and `quorum-at-risk` (the leader has not
            // yet heard a heartbeat acknowledgement from the incoming node —
            // liveness is proven only by an ack (ADR 0037 §7), and a freshly
            // admitted learner's first ack can trail the admission by a
            // heartbeat interval). Both resolve on their own within moments;
            // every other refusal is final for this call.
            Err(status)
                if is_learner_behind(&status) || has_marker(status.message(), QUORUM_AT_RISK) =>
            {
                if tokio::time::Instant::now() + poll >= deadline {
                    bail!(
                        "learner {promote} was not promotable within {}: {}",
                        humantime_serde::re::humantime::format_duration(wait),
                        status.message()
                    );
                }
                tokio::time::sleep(poll).await;
            }
            Err(status) => return Err(status_to_anyhow(status)),
        }
    }
}

/// Replace one voter with another in a single joint change (ADR 0037 §7).
///
/// Operator-credential only. The leader keys `new_node_id` and commits the
/// promotion and the removal atomically; `old_node_id` may be alive, which is
/// the whole point of the verb. Idempotent per §6, so a rollout automation may
/// retry it freely.
pub async fn replace_voter(
    client: &mut Client<Channel>,
    history_id: [u8; 16],
    old_node_id: CoordinatorId,
    new_node_id: CoordinatorId,
) -> Result<()> {
    client
        .replace_voter(pb::ReplaceVoterRequest {
            history_id: history_id.to_vec(),
            old_node_id,
            new_node_id,
        })
        .await
        .map_err(status_to_anyhow)?;
    Ok(())
}

/// Whether a promotion failure is the retryable "learner still catching up"
/// case (ADR 0016) — the poll loop's continue condition.
fn is_learner_behind(status: &Status) -> bool {
    status.code() == Code::FailedPrecondition && status.message().contains("behind")
}

/// Flatten a gRPC [`Status`] into an `anyhow` error naming the code and message.
fn status_to_anyhow(status: Status) -> anyhow::Error {
    anyhow!(
        "admin RPC failed ({:?}): {}",
        status.code(),
        status.message()
    )
}

// ---------------------------------------------------------------------------
// CLI dispatch
// ---------------------------------------------------------------------------

/// Run one `admin` invocation: load config for TLS material and the default
/// target, dial the admin surface, and execute the verb.
pub async fn run_cli(args: AdminArgs) -> Result<()> {
    // `issue-operator-cert` rides the local admin socket, not the network
    // (ADR 0037 §3): it is the recovery for having lost the very credential
    // the network path would authenticate with, and the CA key it signs from
    // is on this host's disk. Dispatched before anything dials.
    if let AdminVerb::IssueOperatorCert {
        operator_csr,
        operator_cn,
        out_dir,
    } = &args.verb
    {
        return crate::localadmin::run_issue_operator_cert(
            &args.config,
            operator_csr.as_deref(),
            operator_cn.clone(),
            out_dir.as_deref(),
        )
        .await;
    }

    // `local-status` rides the local admin socket too (ADR 0037 §3/§9): it
    // serves this daemon's readiness document, which is the only status a
    // parked or formation-failed daemon can answer — those phases have no
    // formed cluster behind the network verbs, and possibly no TLS material
    // to dial anything with. `status`, by contrast, is *always* the
    // cluster-wide document over the network, with or without `--target`
    // (ADR 0037 §9's one stable schema), and never touches the socket.
    if let AdminVerb::LocalStatus { json } = &args.verb {
        return crate::localadmin::run_status(&args.config, *json).await;
    }

    // `rotate-ca` rides it too, and for the strongest version of
    // `issue-operator-cert`'s reason (ADR 0037 §4): re-rooting replaces the CA
    // that would authorize the network path, so authorizing it there would
    // make every operator certificate a re-rooting credential. It also has to
    // execute on the host whose disk will hold the new key.
    if let AdminVerb::RotateCa { verb } = &args.verb {
        return crate::localadmin::run_rotate_ca(&args.config, verb).await;
    }

    let resolved = config::load(&args.config)
        .with_context(|| format!("reading config {}", args.config.display()))?;
    let cfg = &resolved.config;

    // Default `--target` to the first candidate from the configured discovery
    // backend (ADR 0037 §2: `[discovery.static] addrs` subsumes the old
    // top-level `peers`; the other backends answer the same question through
    // one consultation). Discovery is advisory and non-blocking, so a backend
    // that finds nothing degrades to the explicit-target error below.
    let target = match &args.target {
        Some(t) => t.clone(),
        None => {
            let discovery = coppice_discovery::build(&cfg.discovery.seed_config())
                .context("building the discovery backend for the default --target")?;
            discovery
                .candidates()
                .await
                .first()
                .cloned()
                .ok_or_else(|| {
                    anyhow!(
                        "no --target given and the config's \"{}\" discovery backend \
                     found no candidates; pass --target <host:port>",
                        cfg.discovery.backend.as_str()
                    )
                })?
        }
    };

    let paths = cfg.tls_paths();
    let ca = read_pem(&paths.ca)?;
    let cert = read_pem(&paths.cert)?;
    let key = read_pem(&paths.key)?;

    let mut client = admin_channel(&target, &ca, &cert, &key).await?;

    // Learn the target's stamped history before any verb: a cluster formed
    // by `coppice coordinator init` carries a history the config cannot
    // derive (ADR 0037 §3 mints it), and every membership RPC cross-checks
    // it. `ProbeCluster` is the verb that exists for exactly this — it
    // matches on the logical `cluster_id` and answers with the history. A
    // legacy cluster answers its config-derived value, so this also covers
    // directories the `--bootstrap`/`--join` flags stamped.
    let probe = client
        .probe_cluster(pb::ProbeClusterRequest {
            cluster_id: cfg.cluster_id.to_string(),
        })
        .await
        .map_err(status_to_anyhow)?
        .into_inner();
    if probe.cluster_id != cfg.cluster_id.to_string() {
        bail!(
            "{target} serves cluster {:?}, this config names {:?} — wrong target or wrong \
             config",
            probe.cluster_id,
            cfg.cluster_id.to_string(),
        );
    }
    if !probe.initialized {
        bail!(
            "{target} has not formed a cluster (it is parked or mid-formation); membership \
             verbs are served only once the formation_complete marker exists (ADR 0037 §3)"
        );
    }
    let history_id: [u8; 16] = probe.history_id.as_slice().try_into().map_err(|_| {
        anyhow!(
            "{target} answered a malformed history id ({} bytes)",
            probe.history_id.len()
        )
    })?;

    match args.verb {
        AdminVerb::AddLearner { node_id, addr } => {
            add_learner(&mut client, history_id, node_id, addr.clone()).await?;
            println!("added node {node_id} as a learner ({addr})");
        }
        AdminVerb::Promote { node_id, wait } => {
            promote_voter(
                &mut client,
                history_id,
                node_id,
                wait,
                cfg.pacing.promote_poll_interval,
            )
            .await?;
            println!("promoted node {node_id} to voter");
        }
        AdminVerb::ReplaceVoter { old, new } => {
            replace_voter(&mut client, history_id, old, new).await?;
            println!("replaced voter {old} with node {new}");
        }
        AdminVerb::Remove { node_id } => {
            remove_node(&mut client, history_id, node_id).await?;
            println!("removed node {node_id} from membership");
        }
        AdminVerb::SetAddress { node_id, addr } => {
            set_node_address(&mut client, history_id, node_id, addr.clone()).await?;
            println!("node {node_id} now advertises {addr}");
        }
        AdminVerb::Status { json } => {
            let status =
                cluster_status_resolving_leader(&mut client, history_id, &ca, &cert, &key).await?;
            if json {
                println!("{}", render_status_json(&status));
            } else {
                print!("{}", render_status(&status));
            }
        }
        // Dispatched above, before any network client was built.
        AdminVerb::IssueOperatorCert { .. }
        | AdminVerb::LocalStatus { .. }
        | AdminVerb::RotateCa { .. } => {
            unreachable!("handled on the local socket")
        }
    }
    Ok(())
}

/// Read a PEM file, naming the path on failure (ADR 0011).
fn read_pem(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).with_context(|| format!("reading TLS material {}", path.display()))
}

/// Pretty-print a `ClusterStatus` response for the `admin status` verb.
fn render_status(s: &pb::ClusterStatusResponse) -> String {
    let mut out = String::new();
    let leader = match s.leader_node_id {
        Some(id) if id == s.local_node_id => format!("{id} (this node)"),
        Some(id) => id.to_string(),
        None => "unknown".to_string(),
    };
    let _ = writeln!(out, "node          {}", s.local_node_id);
    let _ = writeln!(out, "leader        {leader}");
    let _ = writeln!(out, "term          {}", s.term);
    let _ = writeln!(out, "applied       {}", s.last_applied_index);
    let _ = writeln!(out, "committed     {}", s.known_committed_index);

    let voters: std::collections::BTreeSet<u64> = s
        .membership
        .as_ref()
        .and_then(|m| m.configs.first())
        .map(|c| c.voters.iter().copied().collect())
        .unwrap_or_default();

    let _ = writeln!(out, "members:");
    if let Some(membership) = &s.membership {
        for member in &membership.members {
            let role = if voters.contains(&member.node_id) {
                "voter"
            } else {
                "learner"
            };
            let _ = writeln!(
                out,
                "  node {:<6} {:<8} {}",
                member.node_id, role, member.address
            );
        }
    }

    // Custody accounting (ADR 0037 §4): every node that ever confirmed
    // receipt of the CA key, including keyed candidates that never became
    // voters and seats that have since departed — each is root-equivalent
    // for as long as its disk exists, so each is listed.
    if !s.key_holders.is_empty() {
        let members: std::collections::BTreeSet<u64> = s
            .membership
            .as_ref()
            .map(|m| m.members.iter().map(|m| m.node_id).collect())
            .unwrap_or_default();
        let _ = writeln!(out, "key holders (ADR 0037 §4):");
        for holder in &s.key_holders {
            let role = if voters.contains(&holder.node_id) {
                "voter"
            } else if members.contains(&holder.node_id) {
                "learner"
            } else {
                "departed"
            };
            let _ = writeln!(out, "  node {:<6} {}", holder.node_id, role);
        }
    }

    // Unresolved transfer intents (ADR 0037 §4): the key MAY have reached
    // these disks (a crash between the durable receipt and the confirmation
    // lands here), so they are accounted as possible holders until a retried
    // transfer confirms.
    if !s.pending_key_transfers.is_empty() {
        let _ = writeln!(
            out,
            "pending key transfers (unresolved intents, ADR 0037 §4):"
        );
        for pending in &s.pending_key_transfers {
            let _ = writeln!(out, "  node {:<6} possibly keyed", pending.node_id);
        }
    }

    if !s.replication.is_empty() {
        let _ = writeln!(out, "replication (leader view):");
        for r in &s.replication {
            let lag = s.last_applied_index.saturating_sub(r.matched_index);
            let _ = writeln!(
                out,
                "  node {:<6} matched {:<12} lag {}",
                r.node_id, r.matched_index, lag
            );
        }
    }
    out
}

/// Render a `ClusterStatus` response as the documented `admin status --json`
/// object (ADR 0037 §9).
///
/// This is a **scripting contract**, not debug output: field names, nesting,
/// and types are stable, absent values are explicit `null` rather than omitted
/// keys, and the unit test below pins the shape. The human table stays the
/// default because a person reading membership wants a table.
///
/// Two joins happen here rather than on the wire. `role` is derived by testing
/// each member against the voter config, and `machine_id` is joined from
/// `bindings` — an unbound member (there should be none once formation and
/// admission both bind, ADR 0037 §7) reports `null` rather than being dropped,
/// because "a seat with no binding" is exactly what an operator needs to see.
/// `health` carries the responder's redundancy verdict — `null` values when
/// the responder is not the leader, because only the leader can answer (§9).
/// There is deliberately **no** `superseded` field: replacement is an explicit
/// operation, never an inference (ADR 0037 §7).
fn render_status_json(s: &pb::ClusterStatusResponse) -> String {
    let voters: std::collections::BTreeSet<u64> = s
        .membership
        .as_ref()
        .and_then(|m| m.configs.first())
        .map(|c| c.voters.iter().copied().collect())
        .unwrap_or_default();
    let machine_of: std::collections::BTreeMap<u64, &str> = s
        .bindings
        .iter()
        .map(|b| (b.node_id, b.machine_id.as_str()))
        .collect();

    let members: Vec<serde_json::Value> = s
        .membership
        .as_ref()
        .map(|m| {
            m.members
                .iter()
                .map(|member| {
                    serde_json::json!({
                        "node_id": member.node_id,
                        "addr": member.address,
                        "role": if voters.contains(&member.node_id) { "voter" } else { "learner" },
                        "machine_id": machine_of.get(&member.node_id),
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    // Empty on a follower: replication progress is the leader's observation
    // and nobody else's, and a cached follower view would be a lie (§9).
    let replication: Vec<serde_json::Value> = s
        .replication
        .iter()
        .map(|r| {
            serde_json::json!({
                "node_id": r.node_id,
                "matched_index": r.matched_index,
                "lag": s.last_applied_index.saturating_sub(r.matched_index),
            })
        })
        .collect();

    let bindings: Vec<serde_json::Value> = s
        .bindings
        .iter()
        .map(|b| {
            serde_json::json!({
                "machine_id": b.machine_id,
                "node_id": b.node_id,
                "address": b.address,
                "bound_at_us": b.bound_at_us,
            })
        })
        .collect();

    // The health object is always present with both keys, `null` when the
    // responder could not answer (a follower): scripts branch on the value,
    // never on a key's existence, and a `null` verdict is honestly different
    // from a `false` one (ADR 0037 §9 — unknown health is not health).
    let health = serde_json::json!({
        "healthy": s.health.as_ref().map(|h| h.healthy),
        "live_voters": s.health.as_ref().map(|h| h.live_voters),
    });

    // Custody accounting (ADR 0037 §4). `role` joins against membership so a
    // holder that is no longer a member reads "departed" rather than
    // vanishing: the §4 abandoned-candidate and removed-voter cases are
    // exactly what this list exists to make visible.
    let member_ids: std::collections::BTreeSet<u64> = s
        .membership
        .as_ref()
        .map(|m| m.members.iter().map(|m| m.node_id).collect())
        .unwrap_or_default();
    let key_holders: Vec<serde_json::Value> = s
        .key_holders
        .iter()
        .map(|h| {
            serde_json::json!({
                "node_id": h.node_id,
                "confirmed_at_us": h.confirmed_at_us,
                "role": if voters.contains(&h.node_id) {
                    "voter"
                } else if member_ids.contains(&h.node_id) {
                    "learner"
                } else {
                    "departed"
                },
            })
        })
        .collect();

    let value = serde_json::json!({
        "node_id": s.local_node_id,
        "leader": s.leader_node_id,
        "is_leader": s.leader_node_id == Some(s.local_node_id),
        "term": s.term,
        "applied_index": s.last_applied_index,
        "committed_index": s.known_committed_index,
        "members": members,
        "replication": replication,
        "bindings": bindings,
        "key_holders": key_holders,
        "pending_key_transfers": s
            .pending_key_transfers
            .iter()
            .map(|p| {
                serde_json::json!({
                    "node_id": p.node_id,
                    "intended_at_us": p.intended_at_us,
                })
            })
            .collect::<Vec<_>>(),
        "health": health,
    });
    serde_json::to_string_pretty(&value).expect("a json! value always serializes")
}

#[cfg(test)]
mod tests {
    use super::*;
    use coppice_consensus::MemberSummary;

    fn wait_from_now() -> tokio::time::Instant {
        tokio::time::Instant::now() + TRANSFER_VISIBILITY_WAIT
    }

    /// Replays a script of `(bound, leader)` observations, repeating the last.
    fn script(
        steps: Vec<(Option<CoordinatorId>, Option<CoordinatorId>)>,
    ) -> impl FnMut() -> (Option<CoordinatorId>, Option<CoordinatorId>) {
        let mut at = 0;
        move || {
            let step = steps[at.min(steps.len() - 1)];
            at += 1;
            step
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_sender_binding_applied_during_the_wait_is_accepted() {
        // The recipient was keyed straight after admission and has not yet
        // applied the leader's machine binding when the transfer arrives.
        let start = tokio::time::Instant::now();
        let sender = await_transfer_sender(
            script(vec![(None, Some(1)), (None, Some(1)), (Some(1), Some(1))]),
            wait_from_now(),
        )
        .await;
        assert_eq!(sender, TransferSender::Leader);
        assert!(start.elapsed() < TRANSFER_VISIBILITY_WAIT);
    }

    #[tokio::test(start_paused = true)]
    async fn a_leader_learned_during_the_wait_is_accepted() {
        let sender = await_transfer_sender(
            script(vec![(Some(1), None), (Some(1), Some(1))]),
            wait_from_now(),
        )
        .await;
        assert_eq!(sender, TransferSender::Leader);
    }

    #[tokio::test(start_paused = true)]
    async fn a_sender_bound_to_another_seat_is_refused_without_waiting() {
        let start = tokio::time::Instant::now();
        let sender = await_transfer_sender(script(vec![(Some(2), Some(1))]), wait_from_now()).await;
        assert_eq!(
            sender,
            TransferSender::NotLeader {
                bound: Some(2),
                leader: 1
            }
        );
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn missing_inputs_are_refused_once_the_wait_expires() {
        let start = tokio::time::Instant::now();
        let unbound = await_transfer_sender(script(vec![(None, Some(1))]), wait_from_now()).await;
        assert_eq!(
            unbound,
            TransferSender::NotLeader {
                bound: None,
                leader: 1
            }
        );
        assert!(start.elapsed() >= TRANSFER_VISIBILITY_WAIT);

        let start = tokio::time::Instant::now();
        let leaderless =
            await_transfer_sender(script(vec![(Some(1), None)]), wait_from_now()).await;
        assert_eq!(leaderless, TransferSender::NoLeader);
        assert!(start.elapsed() >= TRANSFER_VISIBILITY_WAIT);

        let start = tokio::time::Instant::now();
        let neither = await_transfer_sender(script(vec![(None, None)]), wait_from_now()).await;
        assert_eq!(neither, TransferSender::NoLeader);
        assert!(start.elapsed() >= TRANSFER_VISIBILITY_WAIT);
    }

    #[tokio::test(start_paused = true)]
    async fn a_binding_to_another_seat_applied_during_the_wait_is_refused_at_once() {
        // Waiting is only for a missing binding: once one applies and names a
        // seat other than the leader, that is the answer, not a reason to
        // keep waiting for a better one.
        let start = tokio::time::Instant::now();
        let sender = await_transfer_sender(
            script(vec![
                (None, Some(1)),
                (Some(2), Some(1)),
                (Some(1), Some(1)),
            ]),
            wait_from_now(),
        )
        .await;
        assert_eq!(
            sender,
            TransferSender::NotLeader {
                bound: Some(2),
                leader: 1
            }
        );
        assert!(start.elapsed() < TRANSFER_VISIBILITY_WAIT);
    }

    #[test]
    fn not_leader_maps_to_failed_precondition_naming_leader() {
        let status = consensus_error_to_status(ConsensusError::NotLeader { leader: Some(7) });
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(status.message().contains("node 7"), "{}", status.message());
    }

    #[test]
    fn not_leader_unknown_maps_to_failed_precondition() {
        let status = consensus_error_to_status(ConsensusError::NotLeader { leader: None });
        assert_eq!(status.code(), Code::FailedPrecondition);
    }

    #[test]
    fn a_forwarded_write_reports_every_decision_in_the_body() {
        use api_server::LocalWriteError;
        use coppice_api::ApiError;
        use coppice_core::id::JobId;
        use pb::forward_write_outcome::Outcome;

        let outcome = |result| {
            forwarded_outcome(result)
                .expect("a decision is never a status")
                .outcome
                .expect("an outcome is always set")
        };

        assert!(matches!(
            outcome(Ok(31)),
            Outcome::Applied(a) if a.log_index == 31
        ));
        // Apply refused it: the follower has to render a 409, so the reason
        // travels as the rendered text (there is no proto RejectionReason).
        let job = JobId::new();
        assert!(matches!(
            outcome(Err(LocalWriteError::Api(ApiError::Rejected(
                RejectionReason::JobTerminal(job)
            )))),
            Outcome::Rejected(r) if r.reason.contains(&job.to_string())
        ));
        assert!(matches!(
            outcome(Err(LocalWriteError::Api(ApiError::Invalid(
                "no multiplier configured for priority 3".into()
            )))),
            Outcome::Invalid(i) if i.message.contains("multiplier")
        ));
        // Single hop: this replica is not the leader either, and it says so
        // rather than forwarding again.
        assert!(matches!(
            outcome(Err(LocalWriteError::NotLeader { leader: Some(9) })),
            Outcome::NotLeader(_)
        ));
        // A path this leader could not resolve (ADR 0045): nothing proposed,
        // but it crosses as the classified unknown-entity rejection, so the
        // follower answers exactly as an unknown id at apply would have —
        // naming the path.
        let path: coppice_core::entity_ref::QuotaEntityRef = "acme/eng".parse().unwrap();
        assert!(matches!(
            outcome(Err(LocalWriteError::Api(ApiError::unknown_quota_entity(&path)))),
            Outcome::Rejected(r)
                if r.reason.contains("acme/eng")
                    && r.kind
                        == pb::forward_write_outcome::RejectionKind::UnknownQuotaEntity as i32
        ));
    }

    #[test]
    fn a_forwarded_write_that_reached_no_decision_is_a_status_not_an_outcome() {
        // The one case the follower must turn into "the outcome is unknown":
        // reporting it as an outcome would claim a decision that was never
        // made.
        use api_server::LocalWriteError;
        use coppice_api::ApiError;

        let status = forwarded_outcome(Err(LocalWriteError::Api(ApiError::Unavailable(
            "propose timed out".into(),
        ))))
        .expect_err("no decision, so no outcome");
        assert_eq!(status.code(), Code::Unavailable);
    }

    #[test]
    fn learner_behind_maps_and_is_detected_by_the_poll_predicate() {
        let status = consensus_error_to_status(ConsensusError::LearnerNotCaughtUp { lag: 42 });
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(status.message().contains("42"));
        // The client poll loop must recognize exactly this status.
        assert!(is_learner_behind(&status));
    }

    #[test]
    fn membership_in_progress_maps_to_aborted() {
        let status = consensus_error_to_status(ConsensusError::MembershipInProgress);
        assert_eq!(status.code(), Code::Aborted);
        assert!(!is_learner_behind(&status));
    }

    #[test]
    fn timeout_maps_to_deadline_exceeded() {
        let status = consensus_error_to_status(ConsensusError::Timeout);
        assert_eq!(status.code(), Code::DeadlineExceeded);
    }

    #[test]
    fn shutdown_and_fatal_map_to_unavailable_and_internal() {
        assert_eq!(
            consensus_error_to_status(ConsensusError::Shutdown).code(),
            Code::Unavailable
        );
        assert_eq!(
            consensus_error_to_status(ConsensusError::Fatal("disk gone".into())).code(),
            Code::Internal
        );
    }

    #[test]
    fn summary_to_pb_canonicalizes_voters_and_members() {
        let summary = ClusterSummary {
            local_id: 2,
            leader: Some(1),
            term: 5,
            last_applied: 100,
            known_committed: 100,
            snapshot_last_index: Some(64),
            members: vec![
                MemberSummary {
                    id: 3,
                    addr: "c3:7071".into(),
                    voter: false,
                },
                MemberSummary {
                    id: 1,
                    addr: "c1:7071".into(),
                    voter: true,
                },
                MemberSummary {
                    id: 2,
                    addr: "c2:7071".into(),
                    voter: true,
                },
            ],
            replication: vec![(1, 100), (3, 40)],
            millis_since_quorum_ack: Some(0),
        };

        let pbm = cluster_summary_to_pb(summary);
        assert_eq!(pbm.local_node_id, 2);
        assert_eq!(pbm.leader_node_id, Some(1));
        assert_eq!(pbm.term, 5);

        let membership = pbm.membership.expect("membership present");
        // Voters ascending, learners excluded.
        assert_eq!(membership.configs.len(), 1);
        assert_eq!(membership.configs[0].voters, vec![1, 2]);
        // Members ascending by node_id, learners included.
        let ids: Vec<u64> = membership.members.iter().map(|m| m.node_id).collect();
        assert_eq!(ids, vec![1, 2, 3]);

        assert_eq!(pbm.replication.len(), 2);
    }

    #[test]
    fn a_generic_failed_precondition_is_not_a_behind_signal() {
        let status = Status::failed_precondition("not the leader; current leader is node 3");
        assert!(!is_learner_behind(&status));
    }

    /// The three new consensus refusals carry their stable markers and their
    /// documented codes — the convergence loop branches on exactly this.
    #[test]
    fn membership_refusals_carry_their_machine_readable_markers() {
        let unknown = consensus_error_to_status(ConsensusError::UnknownNode { node: 9 });
        assert_eq!(unknown.code(), Code::NotFound);
        assert!(unknown.message().starts_with(UNKNOWN_NODE));

        let conflict = consensus_error_to_status(ConsensusError::AddressConflict {
            node: 9,
            current: "a:1".into(),
            requested: "b:2".into(),
        });
        assert_eq!(conflict.code(), Code::FailedPrecondition);
        assert!(conflict.message().starts_with(ADDRESS_CONFLICT));

        let full = consensus_error_to_status(ConsensusError::VoterSetFull {
            node: 9,
            voters: 3,
            cluster_size: 3,
        });
        assert_eq!(full.code(), Code::FailedPrecondition);
        assert!(full.message().starts_with(VOTER_SET_FULL));
    }

    /// The ADR 0037 §4/§7 refusals this chunk adds carry their own stable
    /// markers, and each is distinct: the convergence loop keeps polling on
    /// `no-removable-peer` and stops on `no-key-holder`, so a shared marker
    /// would be a behaviour change, not a wording one.
    #[test]
    fn the_custody_and_evidence_refusals_carry_their_markers() {
        let no_peer = consensus_error_to_status(ConsensusError::NoRemovablePeer {
            node: 9,
            voters: 3,
            cluster_size: 3,
        });
        assert_eq!(no_peer.code(), Code::FailedPrecondition);
        assert!(has_marker(no_peer.message(), NO_REMOVABLE_PEER));

        let no_key = consensus_error_to_status(ConsensusError::NoKeyHolder);
        assert_eq!(no_key.code(), Code::FailedPrecondition);
        assert!(has_marker(no_key.message(), NO_KEY_HOLDER));

        let quorum = consensus_error_to_status(ConsensusError::QuorumAtRisk {
            live: 1,
            continuing: 3,
        });
        assert!(has_marker(quorum.message(), QUORUM_AT_RISK));

        // A seat that is not a voter shares the terminal `unknown-node`
        // marker: from the caller's side it is the same wrong-node-id
        // mistake, and no retry corrects either.
        let not_voter = consensus_error_to_status(ConsensusError::OldNotVoter { node: 9 });
        assert_eq!(not_voter.code(), Code::NotFound);
        assert!(has_marker(not_voter.message(), UNKNOWN_NODE));

        let retired = identity_retired_status(MachineId::new());
        assert_eq!(retired.code(), Code::FailedPrecondition);
        assert!(has_marker(retired.message(), IDENTITY_RETIRED));

        // None of them may read as a catch-up wait, or the CLI's promotion
        // poll loop would spin on a hopeless request until its deadline.
        for status in [no_peer, no_key, quorum, not_voter, retired] {
            assert!(
                !is_learner_behind(&status),
                "must not read as a catch-up wait: {}",
                status.message()
            );
        }
    }

    /// None of the terminal-or-voter-full refusals may look like a learner
    /// still catching up: `is_learner_behind` keys on the substring "behind",
    /// and a false positive there polls a hopeless request until the deadline.
    #[test]
    fn no_new_refusal_is_mistaken_for_a_catch_up_wait() {
        for status in [
            consensus_error_to_status(ConsensusError::UnknownNode { node: 1 }),
            consensus_error_to_status(ConsensusError::AddressConflict {
                node: 1,
                current: "a:1".into(),
                requested: "b:2".into(),
            }),
            consensus_error_to_status(ConsensusError::VoterSetFull {
                node: 1,
                voters: 3,
                cluster_size: 3,
            }),
        ] {
            assert!(
                !is_learner_behind(&status),
                "must not read as a catch-up wait: {}",
                status.message()
            );
        }
    }

    fn status_fixture() -> pb::ClusterStatusResponse {
        pb::ClusterStatusResponse {
            local_node_id: 1,
            leader_node_id: Some(1),
            term: 5,
            last_applied_index: 100,
            known_committed_index: 100,
            membership: Some(pb::Membership {
                configs: vec![pb::VoterConfig { voters: vec![1, 2] }],
                members: vec![
                    pb::RaftMember {
                        node_id: 1,
                        address: "c1:7071".into(),
                    },
                    pb::RaftMember {
                        node_id: 2,
                        address: "c2:7071".into(),
                    },
                    pb::RaftMember {
                        node_id: 3,
                        address: "c3:7071".into(),
                    },
                ],
            }),
            replication: vec![pb::ReplicationProgress {
                node_id: 3,
                matched_index: 91,
            }],
            bindings: vec![pb::MachineBinding {
                machine_id: "machine-0f9b2c1e-0000-4000-8000-000000000001".into(),
                node_id: 1,
                address: "c1:7071".into(),
                bound_at_us: 1_700_000_000_000_000,
            }],
            // Two holders, one of them node 4 — a keyed candidate that is not
            // even a member any more (ADR 0037 §4's abandoned-candidate /
            // departed-voter case), which custody accounting must still show.
            key_holders: vec![
                pb::KeyHolder {
                    node_id: 1,
                    confirmed_at_us: 1_700_000_000_000_000,
                },
                pb::KeyHolder {
                    node_id: 4,
                    confirmed_at_us: 1_700_000_001_000_000,
                },
            ],
            pending_key_transfers: vec![pb::PendingKeyTransfer {
                node_id: 9,
                intended_at_us: 1_700_000_002_000_000,
            }],
            health: Some(pb::ClusterHealth {
                healthy: true,
                live_voters: 2,
            }),
        }
    }

    /// `admin status --json` is a scripting contract (ADR 0037 §9): this pins
    /// the whole shape, including the joins (`role`, `machine_id`, `lag`) and
    /// the explicit `null` for an unbound member.
    #[test]
    fn status_json_shape_is_stable() {
        let rendered = render_status_json(&status_fixture());
        let v: serde_json::Value = serde_json::from_str(&rendered).expect("valid JSON");

        assert_eq!(v["node_id"], 1);
        assert_eq!(v["leader"], 1);
        assert_eq!(v["is_leader"], true);
        assert_eq!(v["term"], 5);
        assert_eq!(v["applied_index"], 100);
        assert_eq!(v["committed_index"], 100);

        let members = v["members"].as_array().expect("members is an array");
        assert_eq!(members.len(), 3);
        assert_eq!(members[0]["node_id"], 1);
        assert_eq!(members[0]["addr"], "c1:7071");
        assert_eq!(members[0]["role"], "voter");
        assert_eq!(
            members[0]["machine_id"],
            "machine-0f9b2c1e-0000-4000-8000-000000000001"
        );
        assert_eq!(members[2]["role"], "learner");
        // An unbound seat is reported as null, never omitted: the key is part
        // of the contract and its absence is the interesting signal.
        assert!(members[2]["machine_id"].is_null());
        assert!(members[2].as_object().unwrap().contains_key("machine_id"));

        let replication = v["replication"].as_array().expect("replication array");
        assert_eq!(replication.len(), 1);
        assert_eq!(replication[0]["node_id"], 3);
        assert_eq!(replication[0]["matched_index"], 91);
        assert_eq!(replication[0]["lag"], 9);

        let bindings = v["bindings"].as_array().expect("bindings array");
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0]["node_id"], 1);
        assert_eq!(bindings[0]["address"], "c1:7071");
        assert_eq!(bindings[0]["bound_at_us"], 1_700_000_000_000_000i64);

        // The leader's redundancy verdict (ADR 0037 §9), the same one
        // `?require=healthy` gates on.
        assert_eq!(v["health"]["healthy"], true);
        assert_eq!(v["health"]["live_voters"], 2);

        // Custody accounting (ADR 0037 §4): every confirmed holder, with a
        // membership-joined role — including "departed", which is how the
        // abandoned-candidate case becomes visible at all.
        let holders = v["key_holders"].as_array().expect("key_holders array");
        assert_eq!(holders.len(), 2);
        assert_eq!(holders[0]["node_id"], 1);
        assert_eq!(holders[0]["role"], "voter");
        assert_eq!(holders[0]["confirmed_at_us"], 1_700_000_000_000_000i64);
        assert_eq!(holders[1]["node_id"], 4);
        assert_eq!(holders[1]["role"], "departed");

        // Explicitly rejected by ADR 0037 §7 — replacement is never inferred.
        assert!(v.get("superseded").is_none());
    }

    /// A follower reports no replication, `is_leader: false`, and a `null`
    /// health verdict — never a cached or fabricated one — with the keys
    /// still present so a script need not branch on their existence.
    #[test]
    fn status_json_on_a_follower_has_empty_replication_and_unknown_health() {
        let mut fixture = status_fixture();
        fixture.local_node_id = 2;
        fixture.replication.clear();
        fixture.health = None;
        let v: serde_json::Value =
            serde_json::from_str(&render_status_json(&fixture)).expect("valid JSON");
        assert_eq!(v["is_leader"], false);
        assert_eq!(v["replication"].as_array().expect("array").len(), 0);
        let health = v["health"].as_object().expect("health object");
        assert!(health["healthy"].is_null());
        assert!(health["live_voters"].is_null());
    }

    /// No leader at all: `leader` is `null` and `is_leader` is false, rather
    /// than the key vanishing.
    #[test]
    fn status_json_reports_an_unknown_leader_as_null() {
        let mut fixture = status_fixture();
        fixture.leader_node_id = None;
        let v: serde_json::Value =
            serde_json::from_str(&render_status_json(&fixture)).expect("valid JSON");
        assert!(v["leader"].is_null());
        assert_eq!(v["is_leader"], false);
    }

    /// The retarget decision (ADR 0037 §9): a follower's answer — no health,
    /// a leader named elsewhere — is re-dialed at the leader's membership
    /// address, and nothing else is.
    #[test]
    fn a_followers_answer_names_the_leader_to_redial() {
        let mut fixture = status_fixture();
        fixture.local_node_id = 2;
        fixture.health = None;
        assert_eq!(
            leader_redial_target(&fixture).as_deref(),
            Some("c1:7071"),
            "a healthless follower answer retargets at the leader's membership address"
        );
    }

    #[test]
    fn a_leaders_answer_is_never_redialed() {
        // Names itself and carries health: already authoritative.
        let fixture = status_fixture();
        assert_eq!(leader_redial_target(&fixture), None);

        // Even a leader whose health verdict is (still) absent is not
        // re-dialed — dialing yourself again cannot add information.
        let mut fixture = status_fixture();
        fixture.health = None;
        assert_eq!(leader_redial_target(&fixture), None);

        // And an answer that carries health is authoritative regardless of
        // who it came from — health is leader-only by construction.
        let mut fixture = status_fixture();
        fixture.local_node_id = 2;
        assert_eq!(leader_redial_target(&fixture), None);
    }

    #[test]
    fn an_unknown_or_unresolvable_leader_is_not_redialed() {
        // No leader at all: nothing to dial, render what we have.
        let mut fixture = status_fixture();
        fixture.local_node_id = 2;
        fixture.leader_node_id = None;
        fixture.health = None;
        assert_eq!(leader_redial_target(&fixture), None);

        // A named leader with no address in the follower's membership view:
        // unresolvable, so the follower's answer stands (health null, never
        // fabricated).
        let mut fixture = status_fixture();
        fixture.local_node_id = 2;
        fixture.leader_node_id = Some(99);
        fixture.health = None;
        assert_eq!(leader_redial_target(&fixture), None);
    }

    /// The refusal message names the verb and the presented profile, because
    /// those two together are the whole diagnosis (ADR 0037 §7).
    #[test]
    fn a_denial_names_the_verb_the_profile_and_the_adr() {
        let caller = Caller::Agent(NodeId::new());
        let status =
            AdminService::<coppice_consensus::OpenraftConsensus>::deny("RemoveNode", &caller);
        assert_eq!(status.code(), Code::PermissionDenied);
        let msg = status.message();
        assert!(msg.starts_with(NOT_AUTHORIZED), "{msg}");
        assert!(msg.contains("RemoveNode"), "{msg}");
        assert!(msg.contains("agent"), "{msg}");
        assert!(msg.contains("ADR 0037 §7"), "{msg}");
        // A denial is terminal; it must never read as a catch-up wait.
        assert!(!is_learner_behind(&status));
    }
}
