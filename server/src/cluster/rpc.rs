//! Internal HTTP/JSON RPC transport for the `openraft` control plane (#799 Step 2).
//!
//! Uses `hyper` + `hyper-util` + `http-body-util` already in `server/Cargo.toml`,
//! avoiding any gRPC/tonic dependency.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use openraft::error::{
    InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::BasicNode;
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::cluster::raft::{ControlRaft, ControlTypeConfig};
use crate::cluster::replication::{
    FenceEpochRequest, FenceEpochResponse, InstallReplicaSnapshotRequest,
    InstallReplicaSnapshotResponse, ReplicaStatusRequest, ReplicaStatusResponse, ReplicaStore,
    ReplicateRequest, ReplicateResponse,
};
use crate::cluster::router::{
    ClusterResponse, ClusterRouter, ForwardRequest, ReadIndexRequest, ReadIndexResponse,
    RouterError,
};
use crate::cluster::types::{ControlCommand, ControlResponse, NodeId};

const RPC_TIMEOUT: Duration = Duration::from_secs(2);
const RPC_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum size in bytes accepted for any single internal cluster RPC request or response body (#873).
pub const MAX_CLUSTER_RPC_BODY: usize = 64 * 1024 * 1024;

/// HTTP header carrying the shared cluster peer authentication secret (#873).
pub const CLUSTER_TOKEN_HEADER: &str = "x-awanfs-cluster-token";

/// Authoritative route + authz reflection table for all internal cluster RPC endpoints (CA-8).
/// Tuple: `(path, method, requires_peer_auth)`.
pub const CLUSTER_RPC_ROUTES: &[(&str, &str, bool)] = &[
    ("/cluster/health", "GET", false),
    ("/cluster/raft/vote", "POST", true),
    ("/cluster/raft/append", "POST", true),
    ("/cluster/raft/snapshot", "POST", true),
    ("/cluster/raft/write", "POST", true),
    ("/cluster/replication/append", "POST", true),
    ("/cluster/replication/fence", "POST", true),
    ("/cluster/replication/status", "POST", true),
    ("/cluster/replication/snapshot", "POST", true),
    ("/cluster/router/forward", "POST", true),
    ("/cluster/router/read-index", "POST", true),
];

/// Peer authentication policy for internal cluster RPC endpoints (#873).
/// Fails closed by default (`DenyAll`).
#[derive(Clone, Default)]
pub enum ClusterRpcAuth {
    /// Fail-closed default: denies all authenticated cluster RPCs until explicitly configured.
    #[default]
    DenyAll,
    /// Localhost in-process test clusters without a shared token (explicit opt-in only).
    Disabled,
    /// Require matching `x-awanfs-cluster-token` verified in constant time (unstacked).
    SharedSecret(String),
    /// Require canonical single-form bounded-TTL capability token (`v1.<unix_exp>.<lower_hex_hmac>`).
    ScopedCapability(crate::hostcheck::ScopedCapability),
}

impl std::fmt::Debug for ClusterRpcAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DenyAll => f.write_str("DenyAll"),
            Self::Disabled => f.write_str("Disabled"),
            Self::SharedSecret(_) => f.write_str("SharedSecret(\"[REDACTED]\")"),
            Self::ScopedCapability(cap) => f.debug_tuple("ScopedCapability").field(cap).finish(),
        }
    }
}

impl Drop for ClusterRpcAuth {
    fn drop(&mut self) {
        if let Self::SharedSecret(ref mut s) = self {
            crate::sse::zeroize_string(s);
        }
    }
}

impl ClusterRpcAuth {
    pub fn shared_secret(token: impl Into<String>) -> Self {
        Self::SharedSecret(token.into())
    }

    pub fn scoped_capability(secret: impl Into<String>, scope: impl Into<String>, max_ttl_secs: u64) -> Self {
        Self::ScopedCapability(crate::hostcheck::ScopedCapability::new(secret, scope, max_ttl_secs))
    }

    pub fn verify(&self, headers: &hyper::HeaderMap) -> Result<(), (StatusCode, &'static str)> {
        let now_sec = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        self.verify_at(headers, now_sec)
    }

    pub fn verify_at(
        &self,
        headers: &hyper::HeaderMap,
        now_sec: u64,
    ) -> Result<(), (StatusCode, &'static str)> {
        match self {
            Self::DenyAll => Err((StatusCode::FORBIDDEN, "cluster RPC authentication not configured")),
            Self::Disabled => Ok(()),
            Self::SharedSecret(expected) => {
                if expected.is_empty() {
                    return Err((StatusCode::FORBIDDEN, "empty cluster authentication secret is invalid"));
                }
                // Reject stacked Authorization alongside cluster shared-secret token.
                if headers.contains_key(hyper::header::AUTHORIZATION) {
                    return Err((StatusCode::FORBIDDEN, "invalid cluster authentication token"));
                }
                let mut iter = headers.get_all(CLUSTER_TOKEN_HEADER).iter();
                let Some(raw) = iter.next() else {
                    return Err((StatusCode::UNAUTHORIZED, "missing cluster authentication token"));
                };
                // Reject stacked duplicate token headers or comma-separated ambiguous values.
                if iter.next().is_some() {
                    return Err((StatusCode::FORBIDDEN, "invalid cluster authentication token"));
                }
                let Ok(provided) = raw.to_str() else {
                    return Err((StatusCode::FORBIDDEN, "invalid cluster authentication token"));
                };
                if provided.contains(',') {
                    return Err((StatusCode::FORBIDDEN, "invalid cluster authentication token"));
                }
                if crate::sse::ct_eq(provided.as_bytes(), expected.as_bytes()) {
                    Ok(())
                } else {
                    Err((StatusCode::FORBIDDEN, "invalid cluster authentication token"))
                }
            }
            Self::ScopedCapability(cap) => {
                let hdr = hyper::header::HeaderName::from_static(CLUSTER_TOKEN_HEADER);
                cap.verify_headers(headers, &hdr, now_sec)
                    .map_err(|msg| (StatusCode::UNAUTHORIZED, msg))
            }
        }
    }
}

/// Factory creating HTTP/JSON [`HttpNetwork`] clients to peer control-plane nodes.
#[derive(Debug, Default, Clone)]
pub struct HttpNetworkFactory {
    auth: ClusterRpcAuth,
}

impl HttpNetworkFactory {
    pub fn with_auth(auth: ClusterRpcAuth) -> Self {
        Self { auth }
    }
}

impl RaftNetworkFactory<ControlTypeConfig> for HttpNetworkFactory {
    type Network = HttpNetwork;

    async fn new_client(&mut self, _target: NodeId, node: &BasicNode) -> Self::Network {
        HttpNetwork {
            addr: node.addr.clone(),
            auth: self.auth.clone(),
        }
    }
}

/// HTTP/JSON Raft RPC client targeting one peer address (`host:port`).
#[derive(Debug, Clone)]
pub struct HttpNetwork {
    addr: String,
    auth: ClusterRpcAuth,
}

async fn post_json<Req, Resp>(addr: &str, path: &str, payload: &Req) -> Result<Resp, String>
where
    Req: Serialize,
    Resp: DeserializeOwned,
{
    post_json_with_auth(addr, path, payload, &ClusterRpcAuth::Disabled).await
}

async fn post_json_with_auth<Req, Resp>(
    addr: &str,
    path: &str,
    payload: &Req,
    auth: &ClusterRpcAuth,
) -> Result<Resp, String>
where
    Req: Serialize,
    Resp: DeserializeOwned,
{
    let body_bytes = serde_json::to_vec(payload).map_err(|e| format!("encode rpc: {e}"))?;

    let stream = tokio::time::timeout(RPC_TIMEOUT, TcpStream::connect(addr))
        .await
        .map_err(|_| format!("connect timeout to {addr}"))?
        .map_err(|e| format!("connect {addr}: {e}"))?;

    let io = TokioIo::new(stream);
    let (mut sender, conn) = tokio::time::timeout(
        RPC_TIMEOUT,
        hyper::client::conn::http1::handshake(io),
    )
    .await
    .map_err(|_| format!("handshake timeout to {addr}"))?
    .map_err(|e| format!("handshake {addr}: {e}"))?;

    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut req_builder = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("host", addr)
        .header("content-type", "application/json");
    match auth {
        ClusterRpcAuth::SharedSecret(ref tok) if !tok.is_empty() => {
            req_builder = req_builder.header(CLUSTER_TOKEN_HEADER, tok.as_str());
        }
        ClusterRpcAuth::ScopedCapability(ref cap) => {
            let now_sec = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let ttl = cap.max_ttl_secs().min(30);
            let tok = cap
                .mint(now_sec, ttl)
                .map_err(|e| format!("mint cluster capability token: {e}"))?;
            req_builder = req_builder.header(CLUSTER_TOKEN_HEADER, tok);
        }
        _ => {}
    }
    let req = req_builder
        .body(Full::new(Bytes::from(body_bytes)))
        .map_err(|e| format!("build request: {e}"))?;

    let resp = tokio::time::timeout(RPC_TIMEOUT, sender.send_request(req))
        .await
        .map_err(|_| format!("request timeout to {addr}{path}"))?
        .map_err(|e| format!("send request {addr}{path}: {e}"))?;

    let status = resp.status();
    let resp_bytes = tokio::time::timeout(
        RPC_TIMEOUT,
        Limited::new(resp.into_body(), MAX_CLUSTER_RPC_BODY).collect(),
    )
    .await
    .map_err(|_| format!("read body timeout from {addr}{path}"))?
    .map_err(|e| format!("read body {addr}{path}: {e}"))?
    .to_bytes();

    if !status.is_success() {
        let text = String::from_utf8_lossy(&resp_bytes);
        return Err(format!("peer {addr}{path} returned {status}: {text}"));
    }

    serde_json::from_slice(&resp_bytes).map_err(|e| format!("decode rpc response: {e}"))
}

/// Forward a [`ControlCommand`] to a remote control-plane node over HTTP/JSON.
pub async fn send_client_write(addr: &str, cmd: &ControlCommand) -> Result<ControlResponse, String> {
    post_json(addr, "/cluster/raft/write", cmd).await
}

/// Forward a [`ControlCommand`] to a remote control-plane node with explicit peer authentication (H2).
pub async fn send_client_write_with_auth(
    addr: &str,
    cmd: &ControlCommand,
    auth: &ClusterRpcAuth,
) -> Result<ControlResponse, String> {
    post_json_with_auth(addr, "/cluster/raft/write", cmd, auth).await
}

/// Ship a [`ReplicateRequest`] mutation frame to a follower over HTTP/JSON (#799 Step 3).
pub async fn send_replicate_frame(
    addr: &str,
    req: &ReplicateRequest,
) -> Result<ReplicateResponse, String> {
    post_json(addr, "/cluster/replication/append", req).await
}

/// Authenticated variant of [`send_replicate_frame`].
pub async fn send_replicate_frame_with_auth(
    addr: &str,
    req: &ReplicateRequest,
    auth: &ClusterRpcAuth,
) -> Result<ReplicateResponse, String> {
    post_json_with_auth(addr, "/cluster/replication/append", req, auth).await
}

/// Send an explicit epoch fence RPC to a follower over HTTP/JSON (#799 Step 3).
pub async fn send_fence_epoch(
    addr: &str,
    req: &FenceEpochRequest,
) -> Result<FenceEpochResponse, String> {
    post_json(addr, "/cluster/replication/fence", req).await
}

/// Authenticated variant of [`send_fence_epoch`].
pub async fn send_fence_epoch_with_auth(
    addr: &str,
    req: &FenceEpochRequest,
    auth: &ClusterRpcAuth,
) -> Result<FenceEpochResponse, String> {
    post_json_with_auth(addr, "/cluster/replication/fence", req, auth).await
}

/// Query a replica's partition watermark and missing frames over HTTP/JSON (#799 Step 4).
pub async fn send_replica_status(
    addr: &str,
    req: &ReplicaStatusRequest,
) -> Result<ReplicaStatusResponse, String> {
    post_json(addr, "/cluster/replication/status", req).await
}

/// Authenticated variant of [`send_replica_status`].
pub async fn send_replica_status_with_auth(
    addr: &str,
    req: &ReplicaStatusRequest,
    auth: &ClusterRpcAuth,
) -> Result<ReplicaStatusResponse, String> {
    post_json_with_auth(addr, "/cluster/replication/status", req, auth).await
}

/// Install a full partition state snapshot on a follower/incoming replica over HTTP/JSON (#799 Step 5).
pub async fn send_install_replica_snapshot(
    addr: &str,
    req: &InstallReplicaSnapshotRequest,
) -> Result<InstallReplicaSnapshotResponse, String> {
    post_json(addr, "/cluster/replication/snapshot", req).await
}

/// Authenticated variant of [`send_install_replica_snapshot`].
pub async fn send_install_replica_snapshot_with_auth(
    addr: &str,
    req: &InstallReplicaSnapshotRequest,
    auth: &ClusterRpcAuth,
) -> Result<InstallReplicaSnapshotResponse, String> {
    post_json_with_auth(addr, "/cluster/replication/snapshot", req, auth).await
}

/// Forward a client S3 operation to a partition leader over HTTP/JSON (#799 Step 4).
pub async fn send_forward_request(
    addr: &str,
    req: &ForwardRequest,
) -> Result<Result<ClusterResponse, RouterError>, String> {
    post_json(addr, "/cluster/router/forward", req).await
}

/// Authenticated variant of [`send_forward_request`].
pub async fn send_forward_request_with_auth(
    addr: &str,
    req: &ForwardRequest,
    auth: &ClusterRpcAuth,
) -> Result<Result<ClusterResponse, RouterError>, String> {
    post_json_with_auth(addr, "/cluster/router/forward", req, auth).await
}

/// Query a partition leader's read-index (`epoch`, `applied_seq`) for follower reads (#799 Step 4).
pub async fn send_read_index(
    addr: &str,
    req: &ReadIndexRequest,
) -> Result<Result<ReadIndexResponse, RouterError>, String> {
    post_json(addr, "/cluster/router/read-index", req).await
}

/// Authenticated variant of [`send_read_index`].
pub async fn send_read_index_with_auth(
    addr: &str,
    req: &ReadIndexRequest,
    auth: &ClusterRpcAuth,
) -> Result<Result<ReadIndexResponse, RouterError>, String> {
    post_json_with_auth(addr, "/cluster/router/read-index", req, auth).await
}

impl RaftNetwork<ControlTypeConfig> for HttpNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<ControlTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, BasicNode, RaftError<NodeId>>> {
        let res: Result<AppendEntriesResponse<NodeId>, RaftError<NodeId>> =
            post_json_with_auth(&self.addr, "/cluster/raft/append", &rpc, &self.auth)
                .await
                .map_err(|e| RPCError::Unreachable(Unreachable::new(&std::io::Error::other(e))))?;
        res.map_err(|e| RPCError::RemoteError(RemoteError::new(0, e)))
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<ControlTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, BasicNode, RaftError<NodeId, InstallSnapshotError>>,
    > {
        let res: Result<InstallSnapshotResponse<NodeId>, RaftError<NodeId, InstallSnapshotError>> =
            post_json_with_auth(&self.addr, "/cluster/raft/snapshot", &rpc, &self.auth)
                .await
                .map_err(|e| RPCError::Unreachable(Unreachable::new(&std::io::Error::other(e))))?;
        res.map_err(|e| RPCError::RemoteError(RemoteError::new(0, e)))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, BasicNode, RaftError<NodeId>>> {
        let res: Result<VoteResponse<NodeId>, RaftError<NodeId>> =
            post_json_with_auth(&self.addr, "/cluster/raft/vote", &rpc, &self.auth)
                .await
                .map_err(|e| RPCError::Network(NetworkError::new(&std::io::Error::other(e))))?;
        res.map_err(|e| RPCError::RemoteError(RemoteError::new(0, e)))
    }
}

fn json_response<T: Serialize>(status: StatusCode, val: &T) -> Response<Full<Bytes>> {
    let resp = match serde_json::to_vec(val) {
        Ok(bytes) => Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(bytes)))
            .unwrap_or_else(|_| Response::new(Full::new(Bytes::new()))),
        Err(e) => Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(Full::new(Bytes::from(e.to_string())))
            .unwrap_or_else(|_| Response::new(Full::new(Bytes::new()))),
    };
    crate::hostcheck::with_no_store(resp)
}

fn text_response(status: StatusCode, msg: &str) -> Response<Full<Bytes>> {
    let resp = Response::builder()
        .status(status)
        .body(Full::new(Bytes::from(msg.to_string())))
        .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())));
    crate::hostcheck::with_no_store(resp)
}

async fn handle_rpc(
    req: Request<Incoming>,
    raft: ControlRaft,
    replica_store: Arc<ReplicaStore>,
    router: Arc<ClusterRouter>,
    auth: Arc<ClusterRpcAuth>,
    hostcheck: Arc<crate::hostcheck::HostCheck>,
) -> Result<Response<Full<Bytes>>, hyper::Error> {
    if crate::hostcheck::reject_upgrade_headers(req.headers()).is_err() {
        return Ok(text_response(StatusCode::BAD_REQUEST, "HTTP upgrades are not supported"));
    }
    if let Err(refusal) = hostcheck.check_request(req.headers(), req.uri().authority().map(|a| a.as_str())) {
        return Ok(text_response(StatusCode::FORBIDDEN, refusal.label()));
    }
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    // Bidirectional CA-8 route-to-authz lookup: unlisted routes fail closed before handler invocation.
    let Some(&(_, allowed_method, requires_auth)) = CLUSTER_RPC_ROUTES.iter().find(|(p, _, _)| *p == path) else {
        return Ok(text_response(StatusCode::FORBIDDEN, "unlisted cluster rpc route"));
    };
    if method.as_str() != allowed_method {
        return Ok(text_response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"));
    }
    if !requires_auth {
        return Ok(text_response(StatusCode::OK, "ok"));
    }
    if let Err((status, msg)) = auth.verify(req.headers()) {
        return Ok(text_response(status, msg));
    }
    if let Some(cl) = req
        .headers()
        .get(hyper::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok())
    {
        if cl > MAX_CLUSTER_RPC_BODY {
            return Ok(text_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "cluster RPC body exceeds MAX_CLUSTER_RPC_BODY",
            ));
        }
    }

    let body = match Limited::new(req.into_body(), MAX_CLUSTER_RPC_BODY)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return Ok(text_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "cluster RPC body exceeds MAX_CLUSTER_RPC_BODY",
            ));
        }
    };

    match path.as_str() {
        "/cluster/raft/vote" => {
            let rpc: VoteRequest<NodeId> = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let res = raft.vote(rpc).await;
            Ok(json_response(StatusCode::OK, &res))
        }
        "/cluster/raft/append" => {
            let rpc: AppendEntriesRequest<ControlTypeConfig> = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let res = raft.append_entries(rpc).await;
            Ok(json_response(StatusCode::OK, &res))
        }
        "/cluster/raft/snapshot" => {
            let rpc: InstallSnapshotRequest<ControlTypeConfig> = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let res = raft.install_snapshot(rpc).await;
            Ok(json_response(StatusCode::OK, &res))
        }
        "/cluster/raft/write" => {
            let cmd: ControlCommand = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            match raft.client_write(cmd).await {
                Ok(resp) => Ok(json_response(StatusCode::OK, &resp.data)),
                Err(e) => Ok(text_response(StatusCode::CONFLICT, &e.to_string())),
            }
        }
        "/cluster/replication/append" => {
            let rpc: ReplicateRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let resp = match replica_store.apply_frame(rpc.frame, rpc.durability) {
                Ok(ack) => ack,
                Err(err) => ReplicateResponse::Rejected(err),
            };
            Ok(json_response(StatusCode::OK, &resp))
        }
        "/cluster/replication/fence" => {
            let rpc: FenceEpochRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let resp = match replica_store.fence_epoch(rpc.partition, rpc.epoch) {
                Ok(max_seen_epoch) => FenceEpochResponse::Fenced {
                    partition: rpc.partition,
                    max_seen_epoch,
                },
                Err(err) => FenceEpochResponse::Rejected(err),
            };
            Ok(json_response(StatusCode::OK, &resp))
        }
        "/cluster/replication/status" => {
            let rpc: ReplicaStatusRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let resp = replica_store.status_since(rpc.partition, rpc.since_seq);
            Ok(json_response(StatusCode::OK, &resp))
        }
        "/cluster/replication/snapshot" => {
            let rpc: InstallReplicaSnapshotRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let resp = match replica_store.install_snapshot(rpc.partition, rpc.state, rpc.durability)
            {
                Ok(installed) => installed,
                Err(err) => InstallReplicaSnapshotResponse::Rejected(err),
            };
            Ok(json_response(StatusCode::OK, &resp))
        }
        "/cluster/router/forward" => {
            let rpc: ForwardRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let resp = router.handle_forwarded(rpc).await;
            Ok(json_response(StatusCode::OK, &resp))
        }
        "/cluster/router/read-index" => {
            let rpc: ReadIndexRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let resp = router.handle_read_index(rpc).await;
            Ok(json_response(StatusCode::OK, &resp))
        }
        _ => Ok(text_response(StatusCode::NOT_FOUND, "unknown cluster rpc")),
    }
}

/// Serve internal cluster RPCs until `shutdown_rx` becomes `true` (unauthenticated localhost test helper).
pub async fn serve_rpc(
    listener: TcpListener,
    raft: ControlRaft,
    replica_store: Arc<ReplicaStore>,
    router: Arc<ClusterRouter>,
    shutdown_rx: watch::Receiver<bool>,
) {
    serve_rpc_with_auth(
        listener,
        raft,
        replica_store,
        router,
        ClusterRpcAuth::Disabled,
        shutdown_rx,
    )
    .await;
}

/// Serve internal cluster RPCs with shared-secret peer authentication and bounded body caps (#873).
pub async fn serve_rpc_with_auth(
    listener: TcpListener,
    raft: ControlRaft,
    replica_store: Arc<ReplicaStore>,
    router: Arc<ClusterRouter>,
    auth: ClusterRpcAuth,
    shutdown_rx: watch::Receiver<bool>,
) {
    serve_rpc_with_auth_and_hostcheck(
        listener,
        raft,
        replica_store,
        router,
        auth,
        crate::hostcheck::HostCheck::new(),
        shutdown_rx,
    )
    .await;
}

/// Serve internal cluster RPCs with explicit authentication and DNS-rebinding [`HostCheck`]
/// allowlist (allowing DNS-named peers such as `*.awanfs.svc.cluster.local`).
pub async fn serve_rpc_with_auth_and_hostcheck(
    listener: TcpListener,
    raft: ControlRaft,
    replica_store: Arc<ReplicaStore>,
    router: Arc<ClusterRouter>,
    auth: ClusterRpcAuth,
    hostcheck: crate::hostcheck::HostCheck,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let auth = Arc::new(auth);
    let hostcheck = Arc::new(hostcheck);
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => continue,
                };
                let raft_clone = raft.clone();
                let store_clone = replica_store.clone();
                let router_clone = router.clone();
                let auth_clone = Arc::clone(&auth);
                let hc_clone = Arc::clone(&hostcheck);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req| {
                        handle_rpc(
                            req,
                            raft_clone.clone(),
                            store_clone.clone(),
                            router_clone.clone(),
                            Arc::clone(&auth_clone),
                            Arc::clone(&hc_clone),
                        )
                    });
                    let _ = server_http1::Builder::new()
                        .timer(hyper_util::rt::TokioTimer::new())
                        .header_read_timeout(RPC_HEADER_READ_TIMEOUT)
                        .serve_connection(io, svc)
                        .await;
                });
            }
        }
    }
}

/// Serve internal cluster RPCs over TLS/mTLS (`tokio_rustls::TlsAcceptor`) with optional token auth and body caps (#873).
pub async fn serve_rpc_tls(
    listener: TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    raft: ControlRaft,
    replica_store: Arc<ReplicaStore>,
    router: Arc<ClusterRouter>,
    auth: ClusterRpcAuth,
    shutdown_rx: watch::Receiver<bool>,
) {
    serve_rpc_tls_with_hostcheck(
        listener,
        acceptor,
        raft,
        replica_store,
        router,
        auth,
        crate::hostcheck::HostCheck::new(),
        shutdown_rx,
    )
    .await;
}

/// Serve internal cluster RPCs over TLS/mTLS with explicit authentication and [`HostCheck`] allowlist.
#[allow(clippy::too_many_arguments)]
pub async fn serve_rpc_tls_with_hostcheck(
    listener: TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    raft: ControlRaft,
    replica_store: Arc<ReplicaStore>,
    router: Arc<ClusterRouter>,
    auth: ClusterRpcAuth,
    hostcheck: crate::hostcheck::HostCheck,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let auth = Arc::new(auth);
    let hostcheck = Arc::new(hostcheck);
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => continue,
                };
                let acceptor_clone = acceptor.clone();
                let raft_clone = raft.clone();
                let store_clone = replica_store.clone();
                let router_clone = router.clone();
                let auth_clone = Arc::clone(&auth);
                let hc_clone = Arc::clone(&hostcheck);
                tokio::spawn(async move {
                    let Ok(tls_stream) = acceptor_clone.accept(stream).await else {
                        return;
                    };
                    let io = TokioIo::new(tls_stream);
                    let svc = service_fn(move |req| {
                        handle_rpc(
                            req,
                            raft_clone.clone(),
                            store_clone.clone(),
                            router_clone.clone(),
                            Arc::clone(&auth_clone),
                            Arc::clone(&hc_clone),
                        )
                    });
                    let _ = server_http1::Builder::new()
                        .timer(hyper_util::rt::TokioTimer::new())
                        .header_read_timeout(RPC_HEADER_READ_TIMEOUT)
                        .serve_connection(io, svc)
                        .await;
                });
            }
        }
    }
}
