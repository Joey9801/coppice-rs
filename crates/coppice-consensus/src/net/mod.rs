//! The coordinator↔coordinator Raft transport (ADR 0002/0011/0016/0018).
//!
//! openraft owns replication, elections, and snapshot installs; this module is
//! the network seam it drives them through. The [`client`] side implements
//! openraft's [`RaftNetworkFactory`](openraft::network::RaftNetworkFactory) and
//! [`RaftNetwork`](openraft::network::RaftNetwork) over the generated tonic gRPC
//! stubs (`coppice-net`); the [`server`] side implements the generated
//! service trait over the local [`Raft`](openraft::Raft) handle.
//!
//! Two invariants run through both sides:
//!
//! - **Our own representations, on the wire and on disk (ADR 0018).** Every
//!   Raft value is converted with the same [`storage::raftpb`](crate::storage::raftpb)
//!   converters the durable log uses ([`convert`] reuses them), so openraft's
//!   serde forms never travel and the wire/disk encodings cannot drift.
//! - **Cluster identity on every request (ADR 0016).** The client stamps the
//!   16-byte history id; the server refuses a mismatch before touching Raft
//!   state. The mTLS channel underneath is mutually authenticated (ADR 0011).
//!
//! Only the two endpoints, the wire limits, and the server constructor are
//! exported; the conversions are an implementation detail.

mod client;
mod convert;
mod server;

use coppice_core::bytes::ByteSize;
use coppice_net::transport::{RaftTransportService, Server};

pub use client::{DialOverrideGuard, DialOverrides, GrpcNetworkFactory, PeerContact};
pub use server::RaftTransportHandler;

/// The largest gRPC message, in either direction, the coordinator's Raft
/// transport and membership admin services accept or send (ADR 0048 §4).
///
/// Set explicitly on both the servers and every client stub, so tonic's
/// implicit 4 MiB decode default never applies. A submission entry is at most
/// about 1 MiB (the leader splits submissions, ADR 0048), and one
/// `AppendEntries` carries up to [`APPEND_ENTRIES_BYTE_BUDGET`] of entries plus
/// at most one entry over it, so this leaves wide headroom for any other
/// command that ever grows large. The admin service sets its own, larger
/// limit, because it carries whole forwarded submissions.
pub const RAFT_GRPC_MAX_MESSAGE: ByteSize = ByteSize::from_mib(16);

/// The encoded-entry byte budget for one outgoing `AppendEntries` (ADR 0048 §4).
///
/// openraft bounds a replication batch only by entry count
/// (`max_payload_entries`), and times each `AppendEntries` out after
/// `heartbeat_interval` (300 ms by default). A batch of a few large entries
/// could exceed the follower's decode limit or that timeout, and every retry
/// would resend the same request. The transport client sends the longest
/// prefix of the batch that fits this budget, always at least one entry, and
/// reports the rest back to openraft as not yet replicated.
///
/// Sized to one maximal submission entry (ADR 0048): a request is then at
/// most about 2 MiB even when its first entry is over budget, which crosses a
/// 300 ms timeout at roughly 60 Mbit/s.
pub const APPEND_ENTRIES_BYTE_BUDGET: ByteSize = ByteSize::from_mib(1);

/// The Raft transport service wrapped in its server, with the explicit
/// message-size limits applied ([`RAFT_GRPC_MAX_MESSAGE`]).
///
/// Every mount of the transport goes through this, so the server limit cannot
/// be forgotten at one of them.
pub fn raft_transport_server<S: RaftTransportService>(service: S) -> Server<S> {
    let max = RAFT_GRPC_MAX_MESSAGE.as_usize_saturating();
    Server::new(service)
        .max_decoding_message_size(max)
        .max_encoding_message_size(max)
}

#[cfg(test)]
mod wire_limit_tests {
    //! The explicit message limits, proven over a real in-process tonic
    //! round trip (ADR 0048 §4).

    use std::net::SocketAddr;

    use tonic::transport::server::TcpIncoming;
    use tonic::transport::Endpoint;
    use tonic::{Code, Request, Response, Status, Streaming};

    use coppice_net::transport::{RaftTransportService, Server};
    use coppice_proto::pb::raft::v1 as pb;

    use super::{client::transport_client, raft_transport_server};

    /// tonic's implicit decode limit, which applied before ADR 0048 §4.
    const TONIC_DEFAULT_DECODE_LIMIT: usize = 4 * 1024 * 1024;

    /// Answers every `AppendEntries` with success; nothing else is called.
    struct AcceptAll;

    #[tonic::async_trait]
    impl RaftTransportService for AcceptAll {
        async fn append_entries(
            &self,
            _request: Request<pb::AppendEntriesRequest>,
        ) -> Result<Response<pb::AppendEntriesResponse>, Status> {
            Ok(Response::new(pb::AppendEntriesResponse {
                result: Some(pb::append_entries_response::Result::Success(
                    pb::AppendSuccess {},
                )),
            }))
        }

        async fn vote(
            &self,
            _request: Request<pb::VoteRequest>,
        ) -> Result<Response<pb::VoteResponse>, Status> {
            Err(Status::unimplemented("not under test"))
        }

        async fn install_snapshot(
            &self,
            _request: Request<Streaming<pb::InstallSnapshotRequest>>,
        ) -> Result<Response<pb::InstallSnapshotResponse>, Status> {
            Err(Status::unimplemented("not under test"))
        }
    }

    async fn serve(server: Server<AcceptAll>) -> SocketAddr {
        let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = incoming.local_addr().unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(server)
                .serve_with_incoming(incoming),
        );
        addr
    }

    /// An `AppendEntries` whose encoding is over tonic's old 4 MiB default.
    /// The padding rides in a bytes field: the stub never reads it, and only
    /// the encoded size matters here.
    fn oversized_request() -> pb::AppendEntriesRequest {
        let req = pb::AppendEntriesRequest {
            history_id: vec![0u8; 5 * 1024 * 1024],
            ..Default::default()
        };
        assert!(prost::Message::encoded_len(&req) > TONIC_DEFAULT_DECODE_LIMIT);
        req
    }

    #[tokio::test]
    async fn a_request_over_the_old_default_now_round_trips() {
        let addr = serve(raft_transport_server(AcceptAll)).await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        let resp = transport_client(channel)
            .append_entries(oversized_request())
            .await
            .expect("a >4 MiB AppendEntries must decode under the explicit limit");
        assert!(matches!(
            resp.into_inner().result,
            Some(pb::append_entries_response::Result::Success(_))
        ));
    }

    #[tokio::test]
    async fn the_same_request_fails_against_tonics_default() {
        // The control: a server without the explicit limit refuses the same
        // request, so the test above proves the limit and not the padding.
        let addr = serve(Server::new(AcceptAll)).await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        let status = transport_client(channel)
            .append_entries(oversized_request())
            .await
            .expect_err("tonic's default 4 MiB decode limit refuses it");
        assert_eq!(status.code(), Code::OutOfRange, "{status:?}");
    }
}
