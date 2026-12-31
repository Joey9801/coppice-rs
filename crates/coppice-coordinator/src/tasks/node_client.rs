//! The replica-local node-fetch client (ADR 0034).
//!
//! Backs `ControlPlane::fetch_logs` and `ControlPlane::fetch_metrics`: dials an
//! agent's advertised `NodeService` endpoint as an ordinary mTLS gRPC client
//! and reads one bounded page of an attempt's logs (`FetchLogs`) or metric
//! samples (`FetchMetrics`). Both directions share the channel cache, per-node
//! semaphore, and whole-fetch deadline below. Every replica makes these calls
//! identically — there is **no leadership gating** — so the traffic
//! load-balances across the cluster instead of concentrating on the leader.
//!
//! Identity mirrors the raft mesh (`coppice_consensus::net::client`): the
//! coordinator's own leaf is the client certificate, the cluster CA is the
//! trust root, and the TLS server-name is pinned to the target's typed node id
//! (`node-<uuid>`) rather than its network host — a stolen advertised address
//! is useless without the node's key, since the dial fails closed on the SAN
//! mismatch. A small per-`(node, addr)` channel cache avoids redialing; a
//! re-registration under a new address drops the stale channel, and any RPC
//! error evicts it. A per-node semaphore caps in-flight fetches so one hot job
//! or one slow agent cannot pile up connections.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Semaphore;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

use coppice_api::{
    LogChunk, LogFetchError, LogFetchOutcome, LogFetchRequest, LogPage, LogStreamSelector,
    MetricSample, MetricsFetchError, MetricsFetchOutcome, MetricsFetchRequest, MetricsPage,
    ReclaimCause,
};
use coppice_core::id::NodeId;
use coppice_net::node_service::Client;
use coppice_proto::pb::agent::v1 as apb;
use coppice_tls::TlsStore;

/// Whole-fetch deadline. Bounds the entire fetch — waiting for a per-node
/// permit, the dial, and the RPC together — so a slow, gone, or *saturated*
/// agent surfaces as `Unreachable` within this bound rather than wedging a
/// request (ADR 0034). Bounding only the RPC would let a request queue for one
/// full deadline batch behind *each* slow call already holding a permit, so a
/// hot or slow node could retain API tasks far past the deadline and break the
/// isolation guarantee.
const RPC_DEADLINE: Duration = Duration::from_secs(5);

/// Maximum concurrent in-flight fetches per node (ADR 0034's per-node cap).
const PER_NODE_INFLIGHT: usize = 2;

const FETCHES: &str = "coordinator_node_log_fetches_total";
const TIMEOUTS: &str = "coordinator_node_log_fetch_timeouts_total";
const UNREACHABLE: &str = "coordinator_node_log_fetch_unreachable_total";
const UNKNOWN_ATTEMPT: &str = "coordinator_node_log_unknown_attempt_total";
const BYTES_FETCHED: &str = "coordinator_node_log_bytes_fetched_total";

const METRIC_FETCHES: &str = "coordinator_node_metric_fetches_total";
const METRIC_TIMEOUTS: &str = "coordinator_node_metric_fetch_timeouts_total";
const METRIC_UNREACHABLE: &str = "coordinator_node_metric_fetch_unreachable_total";
const METRIC_UNKNOWN_ATTEMPT: &str = "coordinator_node_metric_unknown_attempt_total";
const SAMPLES_FETCHED: &str = "coordinator_node_metric_samples_fetched_total";

/// Register the node-fetch counters (wired into `crate::describe_metrics`).
pub(crate) fn describe_metrics() {
    metrics::describe_counter!(
        FETCHES,
        "FetchLogs RPCs attempted against agent node services."
    );
    metrics::describe_counter!(
        TIMEOUTS,
        "FetchLogs RPCs that failed with a deadline/timeout."
    );
    metrics::describe_counter!(
        UNREACHABLE,
        "FetchLogs RPCs that could not reach the node (dial failure or non-timeout error)."
    );
    metrics::describe_counter!(
        UNKNOWN_ATTEMPT,
        "FetchLogs answers reporting the attempt's logs are gone (UnknownAttempt)."
    );
    metrics::describe_counter!(BYTES_FETCHED, "Chunk payload bytes returned by FetchLogs.");
    metrics::describe_counter!(
        METRIC_FETCHES,
        "FetchMetrics RPCs attempted against agent node services."
    );
    metrics::describe_counter!(
        METRIC_TIMEOUTS,
        "FetchMetrics RPCs that failed with a deadline/timeout."
    );
    metrics::describe_counter!(
        METRIC_UNREACHABLE,
        "FetchMetrics RPCs that could not reach the node (dial failure or non-timeout error)."
    );
    metrics::describe_counter!(
        METRIC_UNKNOWN_ATTEMPT,
        "FetchMetrics answers reporting the attempt's metrics are gone (UnknownAttempt)."
    );
    metrics::describe_counter!(SAMPLES_FETCHED, "Metric samples returned by FetchMetrics.");
}

/// No point-in-time sampling behind the node-fetch counters; they are pushed as
/// RPCs resolve.
pub(crate) fn gather_metrics() {}

/// Dials agents' `NodeService` listeners to fetch an attempt's job logs
/// (`FetchLogs`) or metric samples (`FetchMetrics`).
pub struct NodeClient {
    /// The shared hot-reload mTLS store (ADR 0037 §4). The client config —
    /// sans server-name; the SNI/verification name is stamped per dial with
    /// the target node's typed id — is rebuilt from the *current* material at
    /// each (re)dial, so a rotation reaches these fetches without a restart.
    tls: Arc<TlsStore>,
    /// Per-node `(dialed address, TLS generation, channel)`. A re-registration
    /// at a new address drops the stale channel and redials; so does a TLS
    /// rotation (the store's generation advancing), mirroring the raft mesh's
    /// factory (ADR 0037 §4).
    channels: Mutex<HashMap<NodeId, (String, u64, Channel)>>,
    /// Per-node in-flight limiter, shared by log and metric fetches.
    semaphores: Mutex<HashMap<NodeId, Arc<Semaphore>>>,
    /// The whole-fetch deadline (permit wait + dial + RPC). A field, not the
    /// bare const, so a test can shrink it to make the saturation bound fast.
    deadline: Duration,
}

impl NodeClient {
    /// Build over the coordinator's shared hot-reload mTLS store (ADR 0011,
    /// ADR 0037 §4): its own leaf as client identity, the cluster CA as the
    /// trust root, both re-read from the store at each (re)dial.
    pub fn new(tls: Arc<TlsStore>) -> Self {
        NodeClient {
            tls,
            channels: Mutex::new(HashMap::new()),
            semaphores: Mutex::new(HashMap::new()),
            deadline: RPC_DEADLINE,
        }
    }

    /// The mutual-TLS client config built from the material current *right
    /// now* (ADR 0037 §4). Rebuilt per dial so a reconnect after a rotation
    /// presents the fresh leaf.
    fn client_tls(&self) -> ClientTlsConfig {
        let material = self.tls.current();
        ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(material.ca_pem()))
            .identity(Identity::from_pem(material.cert_pem(), material.key_pem()))
    }

    /// Fetch one page of `attempt`'s logs from `node` at `addr`.
    ///
    /// The **whole** fetch — waiting for a per-node permit, the dial, and the
    /// RPC — is bounded by a single [`Self::deadline`]. A request that queues
    /// behind a saturated per-node permit set therefore surfaces as
    /// `Unreachable` at the deadline rather than sitting for one full deadline
    /// batch per slow call ahead of it, which would let a hot or slow node
    /// retain API tasks well past the bound (ADR 0034 isolation guarantee).
    pub async fn fetch_logs(
        &self,
        node: NodeId,
        addr: &str,
        req: LogFetchRequest,
    ) -> Result<LogFetchOutcome, LogFetchError> {
        metrics::counter!(FETCHES).increment(1);

        // `acquired` flips true the instant a permit is in hand, so a deadline
        // expiry can name its cause: still false ⇒ we timed out *queueing* for a
        // permit (the node is saturated); true ⇒ the dial/RPC itself overran.
        let acquired = Arc::new(AtomicBool::new(false));
        match tokio::time::timeout(
            self.deadline,
            self.fetch_guarded(node, addr, req, Arc::clone(&acquired)),
        )
        .await
        {
            Ok(result) => result,
            Err(_elapsed) => {
                metrics::counter!(TIMEOUTS).increment(1);
                let reason = if acquired.load(Ordering::Acquire) {
                    format!(
                        "fetching logs from node {node} at {addr} exceeded the {:?} \
                         deadline (dial/RPC unresponsive)",
                        self.deadline
                    )
                } else {
                    // The permit was never granted: both in-flight slots stayed
                    // held by slow calls for the whole deadline.
                    format!(
                        "node {node} at {addr} saturated: all {PER_NODE_INFLIGHT} in-flight \
                         log-fetch slots stayed busy past the {:?} deadline",
                        self.deadline
                    )
                };
                Err(LogFetchError::Unreachable { reason })
            }
        }
    }

    /// The permit-guarded fetch body, run *inside* the whole-fetch deadline. It
    /// waits for a per-node permit, dials (cached), and makes the one RPC;
    /// `acquired` is flipped the moment the permit is granted so the caller can
    /// distinguish a queue-wait timeout from a dial/RPC timeout.
    async fn fetch_guarded(
        &self,
        node: NodeId,
        addr: &str,
        req: LogFetchRequest,
        acquired: Arc<AtomicBool>,
    ) -> Result<LogFetchOutcome, LogFetchError> {
        // Bound concurrent fetches to one node. `acquire` only errors if the
        // semaphore is closed, which never happens (it lives as long as self).
        let permit = self.semaphore(node);
        let _permit = permit
            .acquire()
            .await
            .expect("per-node log-fetch semaphore is never closed");
        acquired.store(true, Ordering::Release);

        let channel = self.channel_for(node, addr).map_err(|reason| {
            metrics::counter!(UNREACHABLE).increment(1);
            LogFetchError::Unreachable { reason }
        })?;

        let mut client = Client::new(channel);
        let pb_req = request_to_pb(req);
        match client.fetch_logs(tonic::Request::new(pb_req)).await {
            Ok(response) => {
                let outcome = response_from_pb(response.into_inner())?;
                if let LogFetchOutcome::Chunks(page) = &outcome {
                    let bytes: usize = page.chunks.iter().map(|c| c.payload.len()).sum();
                    metrics::counter!(BYTES_FETCHED).increment(bytes as u64);
                } else {
                    metrics::counter!(UNKNOWN_ATTEMPT).increment(1);
                }
                Ok(outcome)
            }
            Err(status) => {
                // Any RPC failure evicts the channel so the next call redials —
                // a re-registered agent, or one that just came back, is not
                // stuck behind a dead connection.
                self.evict(node);
                let timed_out = status.code() == tonic::Code::DeadlineExceeded;
                if timed_out {
                    metrics::counter!(TIMEOUTS).increment(1);
                } else {
                    metrics::counter!(UNREACHABLE).increment(1);
                }
                Err(LogFetchError::Unreachable {
                    reason: format!(
                        "fetching logs from node {node} at {addr} failed ({:?}): {}",
                        status.code(),
                        status.message()
                    ),
                })
            }
        }
    }

    /// Fetch one page of `attempt`'s metric samples from `node` at `addr`, the
    /// metrics twin of [`Self::fetch_logs`]. Shares the channel cache, per-node
    /// semaphore, and whole-fetch deadline: a request that queues behind a
    /// saturated per-node permit set surfaces as `Unreachable` at the deadline
    /// rather than sitting for one full deadline batch per slow call ahead of
    /// it (ADR 0034 isolation guarantee).
    pub async fn fetch_metrics(
        &self,
        node: NodeId,
        addr: &str,
        req: MetricsFetchRequest,
    ) -> Result<MetricsFetchOutcome, MetricsFetchError> {
        metrics::counter!(METRIC_FETCHES).increment(1);

        // `acquired` flips true the instant a permit is in hand, so a deadline
        // expiry can name its cause: still false ⇒ we timed out *queueing* for a
        // permit (the node is saturated); true ⇒ the dial/RPC itself overran.
        let acquired = Arc::new(AtomicBool::new(false));
        match tokio::time::timeout(
            self.deadline,
            self.metrics_guarded(node, addr, req, Arc::clone(&acquired)),
        )
        .await
        {
            Ok(result) => result,
            Err(_elapsed) => {
                metrics::counter!(METRIC_TIMEOUTS).increment(1);
                let reason = if acquired.load(Ordering::Acquire) {
                    format!(
                        "fetching metrics from node {node} at {addr} exceeded the {:?} \
                         deadline (dial/RPC unresponsive)",
                        self.deadline
                    )
                } else {
                    // The permit was never granted: both in-flight slots stayed
                    // held by slow calls for the whole deadline.
                    format!(
                        "node {node} at {addr} saturated: all {PER_NODE_INFLIGHT} in-flight \
                         node-fetch slots stayed busy past the {:?} deadline",
                        self.deadline
                    )
                };
                Err(MetricsFetchError::Unreachable { reason })
            }
        }
    }

    /// The permit-guarded metrics fetch body, run *inside* the whole-fetch
    /// deadline — the metrics twin of [`Self::fetch_guarded`].
    async fn metrics_guarded(
        &self,
        node: NodeId,
        addr: &str,
        req: MetricsFetchRequest,
        acquired: Arc<AtomicBool>,
    ) -> Result<MetricsFetchOutcome, MetricsFetchError> {
        let permit = self.semaphore(node);
        let _permit = permit
            .acquire()
            .await
            .expect("per-node fetch semaphore is never closed");
        acquired.store(true, Ordering::Release);

        let channel = self.channel_for(node, addr).map_err(|reason| {
            metrics::counter!(METRIC_UNREACHABLE).increment(1);
            MetricsFetchError::Unreachable { reason }
        })?;

        let mut client = Client::new(channel);
        let pb_req = metrics_request_to_pb(req);
        match client.fetch_metrics(tonic::Request::new(pb_req)).await {
            Ok(response) => {
                let outcome = metrics_response_from_pb(response.into_inner())?;
                if let MetricsFetchOutcome::Samples(page) = &outcome {
                    metrics::counter!(SAMPLES_FETCHED).increment(page.samples.len() as u64);
                } else {
                    metrics::counter!(METRIC_UNKNOWN_ATTEMPT).increment(1);
                }
                Ok(outcome)
            }
            Err(status) => {
                // Any RPC failure evicts the channel so the next call redials.
                self.evict(node);
                let timed_out = status.code() == tonic::Code::DeadlineExceeded;
                if timed_out {
                    metrics::counter!(METRIC_TIMEOUTS).increment(1);
                } else {
                    metrics::counter!(METRIC_UNREACHABLE).increment(1);
                }
                Err(MetricsFetchError::Unreachable {
                    reason: format!(
                        "fetching metrics from node {node} at {addr} failed ({:?}): {}",
                        status.code(),
                        status.message()
                    ),
                })
            }
        }
    }

    /// The cached channel for `node`, redialing if its address changed, the
    /// TLS material rotated since it was dialed, or it was never dialed. The
    /// dial is lazy (`connect_lazy`), so a bad address surfaces on the RPC as
    /// an `Unreachable` status rather than here.
    fn channel_for(&self, node: NodeId, addr: &str) -> Result<Channel, String> {
        let generation = self.tls.generation();
        let mut map = self
            .channels
            .lock()
            .expect("log-fetch channel map poisoned");
        if let Some((existing, gen, channel)) = map.get(&node) {
            if existing == addr && *gen == generation {
                return Ok(channel.clone());
            }
        }
        let channel = build_channel(&self.client_tls(), addr, &node.to_string(), self.deadline)
            .map_err(|e| format!("cannot dial node {node} at {addr}: {e}"))?;
        map.insert(node, (addr.to_string(), generation, channel.clone()));
        Ok(channel)
    }

    fn evict(&self, node: NodeId) {
        self.channels
            .lock()
            .expect("log-fetch channel map poisoned")
            .remove(&node);
    }

    fn semaphore(&self, node: NodeId) -> Arc<Semaphore> {
        self.semaphores
            .lock()
            .expect("log-fetch semaphore map poisoned")
            .entry(node)
            .or_insert_with(|| Arc::new(Semaphore::new(PER_NODE_INFLIGHT)))
            .clone()
    }

    /// Test hook: shrink the whole-fetch deadline so a saturation/timeout test
    /// can assert its wall-clock bound quickly.
    #[cfg(test)]
    fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    /// Test hook: install a pre-built channel for `(node, addr)`, so a test can
    /// point the client at a plaintext in-process server without the mTLS dial.
    #[cfg(test)]
    fn insert_channel(&self, node: NodeId, addr: &str, channel: Channel) {
        self.channels
            .lock()
            .expect("log-fetch channel map poisoned")
            .insert(node, (addr.to_string(), self.tls.generation(), channel));
    }
}

/// Construct a lazily-connecting mTLS channel to `addr` (`host:port`), pinning
/// the TLS server-name to `server_name` — the target's typed node id, matching
/// the agent leaf's `node-<uuid>` dNSName SAN (ADR 0034). Mirrors
/// `coppice_consensus::net::client::build_channel`, differing only in that the
/// verified name is the node identity, not the dial host.
fn build_channel(
    tls: &ClientTlsConfig,
    addr: &str,
    server_name: &str,
    deadline: Duration,
) -> Result<Channel, tonic::transport::Error> {
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))?
        .tls_config(tls.clone().domain_name(server_name.to_string()))?
        .connect_timeout(deadline)
        .timeout(deadline);
    Ok(endpoint.connect_lazy())
}

/// Convert the transport-neutral seam request into the wire message.
fn request_to_pb(req: LogFetchRequest) -> apb::FetchLogsRequest {
    apb::FetchLogsRequest {
        job: Some(req.job.into()),
        attempt: Some(req.attempt.into()),
        from_us: req.from_us,
        until_us: req.until_us,
        stream: pb_stream(req.stream) as i32,
        resume: req.resume.map(|r| apb::ResumePosition {
            at_us: r.at_us,
            skip: r.skip,
        }),
        ascending: req.ascending,
        max_chunks: req.max_chunks,
        max_bytes: req.max_bytes,
    }
}

/// The wire stream filter for a selector; `None` selects both streams
/// (`LOG_STREAM_UNSPECIFIED`).
fn pb_stream(selector: Option<LogStreamSelector>) -> apb::LogStream {
    match selector {
        None => apb::LogStream::Unspecified,
        Some(LogStreamSelector::Stdout) => apb::LogStream::Stdout,
        Some(LogStreamSelector::Stderr) => apb::LogStream::Stderr,
    }
}

/// Convert the wire response into the seam outcome. A missing `oneof` arm is a
/// malformed answer, surfaced as `Unreachable`.
fn response_from_pb(resp: apb::FetchLogsResponse) -> Result<LogFetchOutcome, LogFetchError> {
    match resp.outcome {
        Some(apb::fetch_logs_response::Outcome::Chunks(chunks)) => {
            Ok(LogFetchOutcome::Chunks(LogPage {
                chunks: chunks
                    .chunks
                    .into_iter()
                    .map(|c| LogChunk {
                        id: c.id,
                        at_us: c.at_us,
                        stream: chunk_stream(c.stream),
                        payload: c.payload,
                        truncated: c.truncated,
                    })
                    .collect(),
                exhausted: chunks.exhausted,
                earliest_at_us: chunks.earliest_at_us,
                latest_at_us: chunks.latest_at_us,
                trimmed: chunks.trimmed,
            }))
        }
        Some(apb::fetch_logs_response::Outcome::UnknownAttempt(unknown)) => {
            Ok(LogFetchOutcome::UnknownAttempt {
                reclaimed: reclaim_cause_from_pb(unknown.reclaimed()),
            })
        }
        None => Err(LogFetchError::Unreachable {
            reason: "agent returned a FetchLogs response with no outcome".to_string(),
        }),
    }
}

/// Why the agent deleted the attempt's telemetry, when it said.
fn reclaim_cause_from_pb(cause: apb::ReclaimCause) -> Option<ReclaimCause> {
    match cause {
        apb::ReclaimCause::Unspecified => None,
        apb::ReclaimCause::Age => Some(ReclaimCause::Age),
        apb::ReclaimCause::DiskSpace => Some(ReclaimCause::DiskSpace),
    }
}

/// A returned chunk's stream; the wire never sets `UNSPECIFIED` on a chunk, so
/// anything but `STDERR` reads as `STDOUT`.
fn chunk_stream(stream: i32) -> LogStreamSelector {
    if stream == apb::LogStream::Stderr as i32 {
        LogStreamSelector::Stderr
    } else {
        LogStreamSelector::Stdout
    }
}

/// Convert the transport-neutral metrics request into the wire message.
fn metrics_request_to_pb(req: MetricsFetchRequest) -> apb::FetchMetricsRequest {
    apb::FetchMetricsRequest {
        job: Some(req.job.into()),
        attempt: Some(req.attempt.into()),
        from_us: req.from_us,
        until_us: req.until_us,
        resume: req.resume.map(|r| apb::ResumePosition {
            at_us: r.at_us,
            skip: r.skip,
        }),
        ascending: req.ascending,
        max_samples: req.max_samples,
    }
}

/// Convert the wire metrics response into the seam outcome. A missing `oneof`
/// arm is a malformed answer, surfaced as `Unreachable`.
fn metrics_response_from_pb(
    resp: apb::FetchMetricsResponse,
) -> Result<MetricsFetchOutcome, MetricsFetchError> {
    match resp.outcome {
        Some(apb::fetch_metrics_response::Outcome::Samples(samples)) => {
            Ok(MetricsFetchOutcome::Samples(MetricsPage {
                samples: samples.samples.into_iter().map(sample_from_pb).collect(),
                exhausted: samples.exhausted,
                earliest_at_us: samples.earliest_at_us,
                latest_at_us: samples.latest_at_us,
                trimmed: samples.trimmed,
            }))
        }
        Some(apb::fetch_metrics_response::Outcome::UnknownAttempt(unknown)) => {
            Ok(MetricsFetchOutcome::UnknownAttempt {
                reclaimed: reclaim_cause_from_pb(unknown.reclaimed()),
            })
        }
        None => Err(MetricsFetchError::Unreachable {
            reason: "agent returned a FetchMetrics response with no outcome".to_string(),
        }),
    }
}

/// Convert one wire metric sample into the seam row (field-for-field).
fn sample_from_pb(s: apb::MetricSample) -> MetricSample {
    MetricSample {
        at_us: s.at_us,
        cpu_usage_total_us: s.cpu_usage_total_us,
        cpu_throttled_total_us: s.cpu_throttled_total_us,
        memory_used_bytes: s.memory_used_bytes,
        memory_peak_bytes: s.memory_peak_bytes,
        disk_writable_bytes: s.disk_writable_bytes,
        disk_image_bytes: s.disk_image_bytes,
        net_rx_bytes_total: s.net_rx_bytes_total,
        net_tx_bytes_total: s.net_tx_bytes_total,
        blkio_read_bytes_total: s.blkio_read_bytes_total,
        blkio_write_bytes_total: s.blkio_write_bytes_total,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::net::SocketAddr;
    use std::time::Instant;

    use coppice_core::id::{AttemptId, JobId};
    use coppice_net::node_service::{NodeService, Server as NodeServiceServer};
    use coppice_tls::TlsPaths;
    use rcgen::{CertificateParams, DnType, KeyPair};
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{Request, Response, Status};

    /// A [`TlsStore`] over throwaway self-signed material — enough for the
    /// channel-cache tests (the cached plaintext channel is what the RPC tests
    /// actually dial; the store only backs the redial path). Not a real chain;
    /// these tests never complete a TLS handshake.
    fn dummy_store() -> Arc<TlsStore> {
        let key = KeyPair::generate().expect("key");
        let mut params = CertificateParams::new(vec!["localhost".to_string()]).expect("params");
        params.distinguished_name.push(DnType::CommonName, "test");
        let cert = params.self_signed(&key).expect("self-signed");
        let cert_pem = cert.pem().into_bytes();
        let key_pem = key.serialize_pem().into_bytes();
        // Self-signed leaf doubles as its own CA trust root for the store.
        TlsStore::from_pem(
            TlsPaths {
                cert: "unused-cert".into(),
                key: "unused-key".into(),
                ca: "unused-ca".into(),
            },
            cert_pem.clone(),
            cert_pem,
            key_pem,
        )
        .expect("build dummy tls store")
    }

    /// A [`NodeClient`] over [`dummy_store`] for the cache/round-trip tests.
    fn test_client() -> NodeClient {
        NodeClient::new(dummy_store())
    }

    // ---- pure conversion round-trips ------------------------------------

    #[test]
    fn request_maps_every_field_to_the_wire() {
        let job = JobId::new();
        let attempt = AttemptId::new();
        let pb = request_to_pb(LogFetchRequest {
            job,
            attempt,
            from_us: Some(10),
            until_us: Some(99),
            stream: Some(LogStreamSelector::Stderr),
            resume: Some(coppice_api::LogResumePosition { at_us: 42, skip: 3 }),
            ascending: true,
            max_chunks: 7,
            max_bytes: 4096,
        });
        assert_eq!(JobId::try_from(pb.job.unwrap()).unwrap(), job);
        assert_eq!(AttemptId::try_from(pb.attempt.unwrap()).unwrap(), attempt);
        assert_eq!(pb.from_us, Some(10));
        assert_eq!(pb.until_us, Some(99));
        assert_eq!(pb.stream, apb::LogStream::Stderr as i32);
        assert_eq!(pb.resume.as_ref().unwrap().at_us, 42);
        assert_eq!(pb.resume.as_ref().unwrap().skip, 3);
        assert!(pb.ascending);
        assert_eq!(pb.max_chunks, 7);
        assert_eq!(pb.max_bytes, 4096);
    }

    #[test]
    fn absent_stream_filter_is_unspecified() {
        assert_eq!(pb_stream(None), apb::LogStream::Unspecified);
    }

    #[test]
    fn chunks_response_decodes_to_a_page() {
        let resp = apb::FetchLogsResponse {
            outcome: Some(apb::fetch_logs_response::Outcome::Chunks(apb::Chunks {
                chunks: vec![
                    apb::LogChunk {
                        id: "segment:1".to_owned(),
                        at_us: 1,
                        stream: apb::LogStream::Stdout as i32,
                        payload: b"hello".to_vec(),
                        truncated: false,
                    },
                    apb::LogChunk {
                        id: String::new(),
                        at_us: 2,
                        stream: apb::LogStream::Stderr as i32,
                        payload: b"world".to_vec(),
                        truncated: false,
                    },
                ],
                exhausted: false,
                earliest_at_us: Some(1),
                latest_at_us: Some(2),
                trimmed: true,
            })),
        };
        let LogFetchOutcome::Chunks(page) = response_from_pb(resp).unwrap() else {
            panic!("expected chunks");
        };
        assert_eq!(page.chunks.len(), 2);
        assert_eq!(page.chunks[0].id, "segment:1");
        assert_eq!(page.chunks[0].stream, LogStreamSelector::Stdout);
        assert_eq!(page.chunks[1].stream, LogStreamSelector::Stderr);
        assert!(!page.exhausted);
        assert_eq!(page.earliest_at_us, Some(1));
    }

    #[test]
    fn unknown_attempt_response_decodes() {
        let resp = apb::FetchLogsResponse {
            outcome: Some(apb::fetch_logs_response::Outcome::UnknownAttempt(
                apb::UnknownAttempt {
                    reclaimed: apb::ReclaimCause::DiskSpace as i32,
                },
            )),
        };
        assert_eq!(
            response_from_pb(resp).unwrap(),
            LogFetchOutcome::UnknownAttempt {
                reclaimed: Some(ReclaimCause::DiskSpace)
            }
        );
    }

    #[test]
    fn empty_outcome_is_unreachable() {
        let resp = apb::FetchLogsResponse { outcome: None };
        assert!(matches!(
            response_from_pb(resp),
            Err(LogFetchError::Unreachable { .. })
        ));
    }

    // ---- channel cache keying ------------------------------------------
    //
    // These use the empty-PEM client whose TLS material cannot build a real
    // channel — which is exactly what makes the address-change assertion
    // sharp: a matching address returns the seeded (plaintext) channel via the
    // cache-hit path, while a changed address forces a *rebuild* that fails on
    // the fake TLS, proving the stale channel was not reused.

    /// A lazily-connecting plaintext channel to a never-dialed address, to seed
    /// the cache with.
    fn dummy_channel() -> Channel {
        Endpoint::from_shared("http://127.0.0.1:1".to_string())
            .unwrap()
            .connect_lazy()
    }

    #[tokio::test]
    async fn same_address_reuses_the_cached_channel() {
        let client = test_client();
        let node = NodeId::new();
        client.insert_channel(node, "10.0.0.1:9100", dummy_channel());
        // Cache hit: same address and TLS generation, so the stored entry is
        // returned as-is.
        assert!(client.channel_for(node, "10.0.0.1:9100").is_ok());
        assert_eq!(
            client.channels.lock().unwrap().get(&node).unwrap().0,
            "10.0.0.1:9100"
        );
    }

    #[tokio::test]
    async fn changed_address_does_not_reuse_the_stale_channel() {
        let client = test_client();
        let node = NodeId::new();
        client.insert_channel(node, "10.0.0.1:9100", dummy_channel());
        // A re-registration at a new address must not reuse the stale channel:
        // `channel_for` redials (lazily, so the dial itself succeeds) and the
        // cache entry is re-keyed at the new address — the proof it did not
        // hand back the channel cached under the old one.
        assert!(client.channel_for(node, "10.0.0.2:9100").is_ok());
        assert_eq!(
            client.channels.lock().unwrap().get(&node).unwrap().0,
            "10.0.0.2:9100"
        );
    }

    #[tokio::test]
    async fn eviction_drops_the_cached_channel() {
        let client = test_client();
        let node = NodeId::new();
        client.insert_channel(node, "10.0.0.1:9100", dummy_channel());
        assert!(client.channels.lock().unwrap().contains_key(&node));
        client.evict(node);
        assert!(!client.channels.lock().unwrap().contains_key(&node));
    }

    // ---- saturation: permit queueing counts against the deadline -----------

    /// When both per-node permits are held by slow in-flight calls, a further
    /// fetch must NOT queue behind them indefinitely: the whole-fetch deadline
    /// (permit wait included) fires and surfaces `Unreachable` naming
    /// saturation. Both permits are held for the whole test — directly, so the
    /// third fetch deterministically times out *queueing* (it never dials).
    #[tokio::test]
    async fn saturated_node_times_out_the_whole_fetch() {
        // A short deadline keeps the wall-clock assertion fast in CI.
        let deadline = Duration::from_millis(300);
        let client = test_client().with_deadline(deadline);
        let node = NodeId::new();

        // Hold BOTH in-flight slots for the whole test (two slow fetches).
        let sem = client.semaphore(node);
        let _p1 = Arc::clone(&sem).acquire_owned().await.unwrap();
        let _p2 = sem.acquire_owned().await.unwrap();

        let addr = "10.0.0.9:9100";
        let start = Instant::now();
        let result = client
            .fetch_logs(
                node,
                addr,
                LogFetchRequest {
                    job: JobId::new(),
                    attempt: AttemptId::new(),
                    from_us: None,
                    until_us: None,
                    stream: None,
                    resume: None,
                    ascending: false,
                    max_chunks: 10,
                    max_bytes: 4096,
                },
            )
            .await;
        let elapsed = start.elapsed();

        match result {
            Err(LogFetchError::Unreachable { reason }) => assert!(
                reason.contains("saturated"),
                "the queue-wait timeout must name saturation, got: {reason}"
            ),
            other => panic!("expected Unreachable, got {other:?}"),
        }
        // It waited out the deadline (did not resolve early) but resolved near
        // it (did not queue indefinitely behind the held permits).
        assert!(
            elapsed >= deadline,
            "must wait out the whole-fetch deadline, waited {elapsed:?}"
        );
        assert!(
            elapsed < deadline * 6,
            "must resolve near the deadline, not queue indefinitely, waited {elapsed:?}"
        );
    }

    // ---- end-to-end dial against a plaintext in-process server ----------
    //
    // A full mTLS server would need node-id-SAN leaves the dev PKI mints but
    // the unit-test harness does not; the ADR permits testing the dial/convert
    // path over plaintext when the TLS plumbing is impractical here. We seed the
    // channel cache with a plaintext channel so `fetch_logs` exercises the real
    // request/response conversion and the semaphore path against a live tonic
    // `NodeService`.

    /// A stub `NodeService` answering both RPCs with whatever it was seeded
    /// with, recording the requests it saw on each.
    struct StubNode {
        logs: apb::FetchLogsResponse,
        metrics: apb::FetchMetricsResponse,
        seen_logs: Arc<Mutex<Vec<apb::FetchLogsRequest>>>,
        seen_metrics: Arc<Mutex<Vec<apb::FetchMetricsRequest>>>,
    }

    #[tonic::async_trait]
    impl NodeService for StubNode {
        async fn fetch_logs(
            &self,
            request: Request<apb::FetchLogsRequest>,
        ) -> Result<Response<apb::FetchLogsResponse>, Status> {
            self.seen_logs.lock().unwrap().push(request.into_inner());
            Ok(Response::new(self.logs.clone()))
        }

        async fn fetch_metrics(
            &self,
            request: Request<apb::FetchMetricsRequest>,
        ) -> Result<Response<apb::FetchMetricsResponse>, Status> {
            self.seen_metrics.lock().unwrap().push(request.into_inner());
            Ok(Response::new(self.metrics.clone()))
        }
    }

    /// A metrics response the log stub answers with when a metrics RPC is never
    /// expected (its `outcome` arm is unused by log tests).
    fn empty_metrics_response() -> apb::FetchMetricsResponse {
        apb::FetchMetricsResponse {
            outcome: Some(apb::fetch_metrics_response::Outcome::UnknownAttempt(
                apb::UnknownAttempt {
                    reclaimed: apb::ReclaimCause::Age as i32,
                },
            )),
        }
    }

    fn empty_logs_response() -> apb::FetchLogsResponse {
        apb::FetchLogsResponse {
            outcome: Some(apb::fetch_logs_response::Outcome::UnknownAttempt(
                apb::UnknownAttempt {
                    reclaimed: apb::ReclaimCause::DiskSpace as i32,
                },
            )),
        }
    }

    /// Serve a stub answering `FetchLogs` with `outcome`; returns the log
    /// request log.
    async fn spawn_stub(
        outcome: apb::FetchLogsResponse,
    ) -> (SocketAddr, Arc<Mutex<Vec<apb::FetchLogsRequest>>>) {
        let seen_logs = Arc::new(Mutex::new(Vec::new()));
        let addr = spawn_service(StubNode {
            logs: outcome,
            metrics: empty_metrics_response(),
            seen_logs: seen_logs.clone(),
            seen_metrics: Arc::new(Mutex::new(Vec::new())),
        })
        .await;
        (addr, seen_logs)
    }

    /// Serve a stub answering `FetchMetrics` with `outcome`; returns the metric
    /// request log.
    async fn spawn_metrics_stub(
        outcome: apb::FetchMetricsResponse,
    ) -> (SocketAddr, Arc<Mutex<Vec<apb::FetchMetricsRequest>>>) {
        let seen_metrics = Arc::new(Mutex::new(Vec::new()));
        let addr = spawn_service(StubNode {
            logs: empty_logs_response(),
            metrics: outcome,
            seen_logs: Arc::new(Mutex::new(Vec::new())),
            seen_metrics: seen_metrics.clone(),
        })
        .await;
        (addr, seen_metrics)
    }

    async fn spawn_service(service: StubNode) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(NodeServiceServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        addr
    }

    fn plaintext_channel(addr: SocketAddr) -> Channel {
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy()
    }

    #[tokio::test]
    async fn fetch_logs_round_trips_chunks_over_the_wire() {
        let outcome = apb::FetchLogsResponse {
            outcome: Some(apb::fetch_logs_response::Outcome::Chunks(apb::Chunks {
                chunks: vec![apb::LogChunk {
                    id: String::new(),
                    at_us: 5,
                    stream: apb::LogStream::Stdout as i32,
                    payload: b"line".to_vec(),
                    truncated: false,
                }],
                exhausted: true,
                earliest_at_us: Some(5),
                latest_at_us: Some(5),
                trimmed: true,
            })),
        };
        let (addr, seen) = spawn_stub(outcome).await;

        let client = test_client();
        let node = NodeId::new();
        let addr_str = addr.to_string();
        client.insert_channel(node, &addr_str, plaintext_channel(addr));

        let job = JobId::new();
        let attempt = AttemptId::new();
        let result = client
            .fetch_logs(
                node,
                &addr_str,
                LogFetchRequest {
                    job,
                    attempt,
                    from_us: None,
                    until_us: None,
                    stream: None,
                    resume: None,
                    ascending: false,
                    max_chunks: 200,
                    max_bytes: 4096,
                },
            )
            .await
            .expect("fetch");

        let LogFetchOutcome::Chunks(page) = result else {
            panic!("expected chunks");
        };
        assert_eq!(page.chunks.len(), 1);
        assert_eq!(page.chunks[0].payload, b"line");
        assert!(page.exhausted);
        // The server saw the converted request with our ids.
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(JobId::try_from(seen[0].job.clone().unwrap()).unwrap(), job);
    }

    #[tokio::test]
    async fn fetch_logs_maps_unknown_attempt() {
        let outcome = apb::FetchLogsResponse {
            outcome: Some(apb::fetch_logs_response::Outcome::UnknownAttempt(
                apb::UnknownAttempt {
                    reclaimed: apb::ReclaimCause::DiskSpace as i32,
                },
            )),
        };
        let (addr, _seen) = spawn_stub(outcome).await;
        let client = test_client();
        let node = NodeId::new();
        let addr_str = addr.to_string();
        client.insert_channel(node, &addr_str, plaintext_channel(addr));

        let result = client
            .fetch_logs(
                node,
                &addr_str,
                LogFetchRequest {
                    job: JobId::new(),
                    attempt: AttemptId::new(),
                    from_us: None,
                    until_us: None,
                    stream: None,
                    resume: None,
                    ascending: false,
                    max_chunks: 10,
                    max_bytes: 4096,
                },
            )
            .await
            .expect("fetch");
        assert_eq!(
            result,
            LogFetchOutcome::UnknownAttempt {
                reclaimed: Some(ReclaimCause::DiskSpace)
            }
        );
    }

    // ---- metrics: pure conversion round-trips ---------------------------

    #[test]
    fn metrics_request_maps_every_field_to_the_wire() {
        let job = JobId::new();
        let attempt = AttemptId::new();
        let pb = metrics_request_to_pb(MetricsFetchRequest {
            job,
            attempt,
            from_us: Some(10),
            until_us: Some(99),
            resume: Some(coppice_api::LogResumePosition { at_us: 42, skip: 3 }),
            ascending: true,
            max_samples: 7,
        });
        assert_eq!(JobId::try_from(pb.job.unwrap()).unwrap(), job);
        assert_eq!(AttemptId::try_from(pb.attempt.unwrap()).unwrap(), attempt);
        assert_eq!(pb.from_us, Some(10));
        assert_eq!(pb.until_us, Some(99));
        assert_eq!(pb.resume.as_ref().unwrap().at_us, 42);
        assert_eq!(pb.resume.as_ref().unwrap().skip, 3);
        assert!(pb.ascending);
        assert_eq!(pb.max_samples, 7);
    }

    /// A wire sample with every counter set distinctly, to assert the
    /// field-for-field decode.
    fn pb_sample(at_us: i64) -> apb::MetricSample {
        apb::MetricSample {
            at_us,
            cpu_usage_total_us: 1,
            cpu_throttled_total_us: 2,
            memory_used_bytes: 3,
            memory_peak_bytes: 4,
            disk_writable_bytes: 5,
            disk_image_bytes: 6,
            net_rx_bytes_total: 7,
            net_tx_bytes_total: 8,
            blkio_read_bytes_total: 9,
            blkio_write_bytes_total: 10,
        }
    }

    #[test]
    fn samples_response_decodes_to_a_page() {
        let resp = apb::FetchMetricsResponse {
            outcome: Some(apb::fetch_metrics_response::Outcome::Samples(
                apb::Samples {
                    samples: vec![pb_sample(1), pb_sample(2)],
                    exhausted: false,
                    earliest_at_us: Some(1),
                    latest_at_us: Some(2),
                    trimmed: true,
                },
            )),
        };
        let MetricsFetchOutcome::Samples(page) = metrics_response_from_pb(resp).unwrap() else {
            panic!("expected samples");
        };
        assert_eq!(page.samples.len(), 2);
        assert_eq!(page.samples[0].at_us, 1);
        // Every counter maps by name.
        assert_eq!(page.samples[0].cpu_usage_total_us, 1);
        assert_eq!(page.samples[0].cpu_throttled_total_us, 2);
        assert_eq!(page.samples[0].memory_used_bytes, 3);
        assert_eq!(page.samples[0].memory_peak_bytes, 4);
        assert_eq!(page.samples[0].disk_writable_bytes, 5);
        assert_eq!(page.samples[0].disk_image_bytes, 6);
        assert_eq!(page.samples[0].net_rx_bytes_total, 7);
        assert_eq!(page.samples[0].net_tx_bytes_total, 8);
        assert_eq!(page.samples[0].blkio_read_bytes_total, 9);
        assert_eq!(page.samples[0].blkio_write_bytes_total, 10);
        assert!(!page.exhausted);
        assert_eq!(page.earliest_at_us, Some(1));
    }

    #[test]
    fn metrics_unknown_attempt_response_decodes() {
        let resp = apb::FetchMetricsResponse {
            outcome: Some(apb::fetch_metrics_response::Outcome::UnknownAttempt(
                apb::UnknownAttempt {
                    reclaimed: apb::ReclaimCause::Age as i32,
                },
            )),
        };
        assert_eq!(
            metrics_response_from_pb(resp).unwrap(),
            MetricsFetchOutcome::UnknownAttempt {
                reclaimed: Some(ReclaimCause::Age)
            }
        );
    }

    #[test]
    fn empty_metrics_outcome_is_unreachable() {
        let resp = apb::FetchMetricsResponse { outcome: None };
        assert!(matches!(
            metrics_response_from_pb(resp),
            Err(MetricsFetchError::Unreachable { .. })
        ));
    }

    // ---- metrics: end-to-end dial against a plaintext in-process server ---

    #[tokio::test]
    async fn fetch_metrics_round_trips_samples_over_the_wire() {
        let outcome = apb::FetchMetricsResponse {
            outcome: Some(apb::fetch_metrics_response::Outcome::Samples(
                apb::Samples {
                    samples: vec![pb_sample(5)],
                    exhausted: true,
                    earliest_at_us: Some(5),
                    latest_at_us: Some(5),
                    trimmed: true,
                },
            )),
        };
        let (addr, seen) = spawn_metrics_stub(outcome).await;

        let client = test_client();
        let node = NodeId::new();
        let addr_str = addr.to_string();
        client.insert_channel(node, &addr_str, plaintext_channel(addr));

        let job = JobId::new();
        let attempt = AttemptId::new();
        let result = client
            .fetch_metrics(
                node,
                &addr_str,
                MetricsFetchRequest {
                    job,
                    attempt,
                    from_us: None,
                    until_us: None,
                    resume: None,
                    ascending: false,
                    max_samples: 200,
                },
            )
            .await
            .expect("fetch");

        let MetricsFetchOutcome::Samples(page) = result else {
            panic!("expected samples");
        };
        assert_eq!(page.samples.len(), 1);
        assert_eq!(page.samples[0].at_us, 5);
        assert!(page.exhausted);
        // The server saw the converted request with our ids.
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(JobId::try_from(seen[0].job.clone().unwrap()).unwrap(), job);
    }

    #[tokio::test]
    async fn fetch_metrics_maps_unknown_attempt() {
        let outcome = apb::FetchMetricsResponse {
            outcome: Some(apb::fetch_metrics_response::Outcome::UnknownAttempt(
                apb::UnknownAttempt {
                    reclaimed: apb::ReclaimCause::Age as i32,
                },
            )),
        };
        let (addr, _seen) = spawn_metrics_stub(outcome).await;
        let client = test_client();
        let node = NodeId::new();
        let addr_str = addr.to_string();
        client.insert_channel(node, &addr_str, plaintext_channel(addr));

        let result = client
            .fetch_metrics(
                node,
                &addr_str,
                MetricsFetchRequest {
                    job: JobId::new(),
                    attempt: AttemptId::new(),
                    from_us: None,
                    until_us: None,
                    resume: None,
                    ascending: false,
                    max_samples: 10,
                },
            )
            .await
            .expect("fetch");
        assert_eq!(
            result,
            MetricsFetchOutcome::UnknownAttempt {
                reclaimed: Some(ReclaimCause::Age)
            }
        );
    }
}
