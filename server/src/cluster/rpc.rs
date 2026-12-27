//! Internal HTTP/1.1 binary-streaming & JSON RPC transport for the cluster control and data planes
//! (#799 Step 2, #873, #897).
//!
//! Uses `hyper` + `hyper-util` + `http-body-util` + `tokio-rustls` already in `server/Cargo.toml`,
//! avoiding any gRPC/tonic dependency. Supports streaming `AWNA` `append-needle` (up to 5 GiB in
//! O(1) RAM), CRC-verified `AWNC` `volume-chunk` (`<= 4 MiB`), atomic `install-sealed`, streaming
//! `/cluster/router/forward`, and hot-reloading mTLS SPIFFE peer authentication (`#360`).

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Frame, Incoming};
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
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

use crate::cluster::partition_store::{
    empty_sha256_hex, SealedFileKind, MAX_SEALED_CHUNK_BYTES,
};
use crate::cluster::raft::{ControlRaft, ControlTypeConfig};
use crate::cluster::replication::{
    AppendNeedleHeader, AppendNeedleWireResponse, FenceEpochRequest, FenceEpochResponse,
    InstallSealedCommitRequest, InstallSealedCommitResponse, ReplicaStatusRequest,
    ReplicaStatusResponse, ReplicaStatusWireRequest, ReplicaStore, ReplicateRequest,
    ReplicateResponse, VolumeChunkHeader, VolumeChunkRequest, APPEND_NEEDLE_HEADER_LEN,
    CLUSTER_PROTOCOL_VERSION, VOLUME_CHUNK_HEADER_LEN,
};
use crate::cluster::router::{
    ClusterResponse, ClusterRouter, ForwardMeta, ForwardRequest, ForwardResponseMeta,
    ReadIndexRequest, ReadIndexResponse, RouterError,
};
use crate::cluster::types::{ControlCommand, ControlResponse, NodeId};

const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const STREAM_RPC_TIMEOUT: Duration = Duration::from_secs(60);
const RPC_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_FORWARD_META_LEN: usize = 65_536;

/// Maximum size in bytes accepted for JSON control-plane / metadata cluster RPC bodies (#873).
/// Streaming binary endpoints (`/cluster/replication/append-needle` and `/cluster/router/forward`)
/// stream directly to disk / upstream with bounded chunk buffers instead of buffering up to this cap.
pub const MAX_CLUSTER_RPC_BODY: usize = 64 * 1024 * 1024;

/// HTTP header carrying the shared cluster peer authentication secret (#873).
pub const CLUSTER_TOKEN_HEADER: &str = "x-awanfs-cluster-token";

/// Authoritative route + authz reflection table for all internal cluster RPC endpoints (CA-8, #897).
/// Exact 12 routes: legacy JSON `/cluster/replication/append` and `/cluster/replication/snapshot`
/// are removed (`Owner Decision Option A`).
/// Tuple: `(path, method, requires_peer_auth)`.
pub const CLUSTER_RPC_ROUTES: &[(&str, &str, bool)] = &[
    ("/cluster/health", "GET", false),
    ("/cluster/raft/vote", "POST", true),
    ("/cluster/raft/append", "POST", true),
    ("/cluster/raft/snapshot", "POST", true),
    ("/cluster/raft/write", "POST", true),
    ("/cluster/replication/append-needle", "POST", true),
    ("/cluster/replication/volume-chunk", "POST", true),
    ("/cluster/replication/install-sealed", "POST", true),
    ("/cluster/replication/fence", "POST", true),
    ("/cluster/replication/status", "POST", true),
    ("/cluster/router/forward", "POST", true),
    ("/cluster/router/read-index", "POST", true),
];

/// Streaming body adapter backed by a bounded `mpsc::Receiver<io::Result<Bytes>>`.
pub struct ChannelBody {
    rx: mpsc::Receiver<io::Result<Bytes>>,
}

impl ChannelBody {
    pub fn new(rx: mpsc::Receiver<io::Result<Bytes>>) -> Self {
        Self { rx }
    }

    pub fn boxed(self) -> BoxBody<Bytes, io::Error> {
        BodyExt::boxed(self)
    }
}

impl hyper::body::Body for ChannelBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(Ok(bytes))) => Poll::Ready(Some(Ok(Frame::data(bytes)))),
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

pub type RpcResponseBody = BoxBody<Bytes, io::Error>;

/// Peer authentication policy for internal cluster RPC endpoints (#873, #897).
/// Fails closed by default (`DenyAll`).
#[derive(Clone, Default)]
pub enum ClusterRpcAuth {
    /// Fail-closed default: denies all authenticated cluster RPCs until explicitly configured.
    #[default]
    DenyAll,
    /// Localhost in-process / `--cluster-allow-insecure-loopback` test opt-in only.
    Disabled,
    /// Require matching `x-awanfs-cluster-token` verified in constant time (unstacked).
    SharedSecret(String),
    /// Require canonical single-form bounded-TTL capability token (`v1.<unix_exp>.<lower_hex_hmac>`).
    ScopedCapability(crate::hostcheck::ScopedCapability),
    /// Mutual TLS with SPIFFE URI SAN authorization (`#360`, required by `--profile production`).
    MtlsSpiffe {
        client_tls: Arc<rustls::ClientConfig>,
        server_tls: Arc<rustls::ServerConfig>,
        allowed_spiffe_matcher: crate::tls::SpiffeSanMatcher,
    },
}

impl std::fmt::Debug for ClusterRpcAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DenyAll => f.write_str("DenyAll"),
            Self::Disabled => f.write_str("Disabled"),
            Self::SharedSecret(_) => f.write_str("SharedSecret(\"[REDACTED]\")"),
            Self::ScopedCapability(cap) => f.debug_tuple("ScopedCapability").field(cap).finish(),
            Self::MtlsSpiffe {
                allowed_spiffe_matcher,
                ..
            } => f
                .debug_struct("MtlsSpiffe")
                .field("allowed_spiffe_matcher", allowed_spiffe_matcher)
                .finish(),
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

    pub fn scoped_capability(
        secret: impl Into<String>,
        scope: impl Into<String>,
        max_ttl_secs: u64,
    ) -> Self {
        Self::ScopedCapability(crate::hostcheck::ScopedCapability::new(
            secret,
            scope,
            max_ttl_secs,
        ))
    }

    pub fn mtls_spiffe(
        client_tls: Arc<rustls::ClientConfig>,
        server_tls: Arc<rustls::ServerConfig>,
        allowed_spiffe_matcher: crate::tls::SpiffeSanMatcher,
    ) -> Self {
        Self::MtlsSpiffe {
            client_tls,
            server_tls,
            allowed_spiffe_matcher,
        }
    }

    pub fn server_tls(&self) -> Option<Arc<rustls::ServerConfig>> {
        match self {
            Self::MtlsSpiffe { server_tls, .. } => Some(Arc::clone(server_tls)),
            _ => None,
        }
    }

    pub fn verify(&self, headers: &hyper::HeaderMap) -> Result<(), (StatusCode, &'static str)> {
        self.verify_with_cert(headers, None)
    }

    pub fn verify_with_cert(
        &self,
        headers: &hyper::HeaderMap,
        client_cert: Option<&crate::tls::ClientCert>,
    ) -> Result<(), (StatusCode, &'static str)> {
        let now_sec = crate::clock::Clock::now_ns(&crate::clock::SystemClock) / 1_000_000_000;
        self.verify_at_with_cert(headers, now_sec, client_cert)
    }

    pub fn verify_at(
        &self,
        headers: &hyper::HeaderMap,
        now_sec: u64,
    ) -> Result<(), (StatusCode, &'static str)> {
        self.verify_at_with_cert(headers, now_sec, None)
    }

    pub fn verify_at_with_cert(
        &self,
        headers: &hyper::HeaderMap,
        now_sec: u64,
        client_cert: Option<&crate::tls::ClientCert>,
    ) -> Result<(), (StatusCode, &'static str)> {
        match self {
            Self::DenyAll => Err((StatusCode::FORBIDDEN, "cluster RPC authentication not configured")),
            Self::Disabled => Ok(()),
            Self::SharedSecret(expected) => {
                if expected.is_empty() {
                    return Err((StatusCode::FORBIDDEN, "empty cluster authentication secret is invalid"));
                }
                if headers.contains_key(hyper::header::AUTHORIZATION) {
                    return Err((StatusCode::FORBIDDEN, "invalid cluster authentication token"));
                }
                let mut iter = headers.get_all(CLUSTER_TOKEN_HEADER).iter();
                let Some(raw) = iter.next() else {
                    return Err((StatusCode::UNAUTHORIZED, "missing cluster authentication token"));
                };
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
            Self::MtlsSpiffe {
                allowed_spiffe_matcher,
                ..
            } => {
                let Some(cert) = client_cert else {
                    return Err((
                        StatusCode::FORBIDDEN,
                        "mTLS peer client certificate with authorized SPIFFE URI SAN required",
                    ));
                };
                if allowed_spiffe_matcher.matches_uris(&cert.uris) {
                    Ok(())
                } else {
                    Err((
                        StatusCode::FORBIDDEN,
                        "peer certificate SPIFFE URI SAN is not authorized for this cluster",
                    ))
                }
            }
        }
    }
}

/// Factory creating HTTP/1.1 (+ optional mTLS) [`HttpNetwork`] clients to peer control-plane nodes.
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

/// HTTP/1.1 Raft RPC client targeting one peer address (`host:port`).
#[derive(Debug, Clone)]
pub struct HttpNetwork {
    addr: String,
    auth: ClusterRpcAuth,
}

fn server_name_for_addr(addr: &str) -> Result<rustls_pki_types::ServerName<'static>, String> {
    let host = if let Ok(sa) = addr.parse::<std::net::SocketAddr>() {
        return Ok(rustls_pki_types::ServerName::IpAddress(sa.ip().into()));
    } else if let Some((h, _)) = addr.rsplit_once(':') {
        h.trim_start_matches('[').trim_end_matches(']')
    } else {
        addr
    };
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return Ok(rustls_pki_types::ServerName::IpAddress(ip.into()));
    }
    rustls_pki_types::ServerName::try_from(host.to_string())
        .map_err(|e| format!("invalid TLS peer server name {host:?}: {e}"))
}

async fn connect_sender<B>(
    addr: &str,
    auth: &ClusterRpcAuth,
    timeout: Duration,
) -> Result<hyper::client::conn::http1::SendRequest<B>, String>
where
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let tcp = tokio::time::timeout(timeout, TcpStream::connect(addr))
        .await
        .map_err(|_| format!("connect timeout to {addr}"))?
        .map_err(|e| format!("connect {addr}: {e}"))?;

    match auth {
        ClusterRpcAuth::MtlsSpiffe { client_tls, .. } => {
            let connector = tokio_rustls::TlsConnector::from(Arc::clone(client_tls));
            let sni = server_name_for_addr(addr)?;
            let tls_stream = tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, connector.connect(sni, tcp))
                .await
                .map_err(|_| format!("TLS handshake timeout to {addr}"))?
                .map_err(|e| format!("TLS handshake {addr}: {e}"))?;
            let io = TokioIo::new(tls_stream);
            let (sender, conn) = tokio::time::timeout(timeout, hyper::client::conn::http1::handshake(io))
                .await
                .map_err(|_| format!("http handshake timeout to {addr}"))?
                .map_err(|e| format!("http handshake {addr}: {e}"))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            Ok(sender)
        }
        _ => {
            let io = TokioIo::new(tcp);
            let (sender, conn) = tokio::time::timeout(timeout, hyper::client::conn::http1::handshake(io))
                .await
                .map_err(|_| format!("handshake timeout to {addr}"))?
                .map_err(|e| format!("handshake {addr}: {e}"))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            Ok(sender)
        }
    }
}

fn attach_auth_headers(
    mut req_builder: hyper::http::request::Builder,
    auth: &ClusterRpcAuth,
) -> Result<hyper::http::request::Builder, String> {
    match auth {
        ClusterRpcAuth::SharedSecret(ref tok) if !tok.is_empty() => {
            req_builder = req_builder.header(CLUSTER_TOKEN_HEADER, tok.as_str());
        }
        ClusterRpcAuth::ScopedCapability(ref cap) => {
            let now_sec = crate::clock::Clock::now_ns(&crate::clock::SystemClock) / 1_000_000_000;
            let ttl = cap.max_ttl_secs().min(30);
            let tok = cap
                .mint(now_sec, ttl)
                .map_err(|e| format!("mint cluster capability token: {e}"))?;
            req_builder = req_builder.header(CLUSTER_TOKEN_HEADER, tok);
        }
        _ => {}
    }
    Ok(req_builder)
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
    let mut sender = connect_sender::<Full<Bytes>>(addr, auth, RPC_TIMEOUT).await?;

    let req_builder = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("host", addr)
        .header("content-type", "application/json");
    let req_builder = attach_auth_headers(req_builder, auth)?;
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

/// Ship a binary `AWNA` `POST /cluster/replication/append-needle` frame to a follower (§4.3 item 1).
pub async fn send_append_needle_with_auth(
    addr: &str,
    hdr: &AppendNeedleHeader,
    key_bytes: Bytes,
    attrs_bytes: Bytes,
    payload: Bytes,
    auth: &ClusterRpcAuth,
) -> Result<AppendNeedleWireResponse, String> {
    let hdr_bytes = Bytes::copy_from_slice(&hdr.encode());
    let total_len = APPEND_NEEDLE_HEADER_LEN as u64
        + key_bytes.len() as u64
        + attrs_bytes.len() as u64
        + payload.len() as u64;

    let (tx, rx) = mpsc::channel::<io::Result<Bytes>>(4);
    tokio::spawn(async move {
        if tx.send(Ok(hdr_bytes)).await.is_err() {
            return;
        }
        if !key_bytes.is_empty() && tx.send(Ok(key_bytes)).await.is_err() {
            return;
        }
        if !attrs_bytes.is_empty() && tx.send(Ok(attrs_bytes)).await.is_err() {
            return;
        }
        if !payload.is_empty() {
            const CHUNK: usize = 1024 * 1024;
            let mut off = 0usize;
            while off < payload.len() {
                let end = (off + CHUNK).min(payload.len());
                if tx.send(Ok(payload.slice(off..end))).await.is_err() {
                    return;
                }
                off = end;
            }
        }
    });

    send_append_needle_channel_with_auth(addr, total_len, rx, auth).await
}

/// Stream a binary `AWNA` `POST /cluster/replication/append-needle` body from a bounded channel
/// (used for multi-GiB single-part PUTs and flattened multipart completions with O(1) RAM).
pub async fn send_append_needle_channel_with_auth(
    addr: &str,
    total_len: u64,
    rx: mpsc::Receiver<io::Result<Bytes>>,
    auth: &ClusterRpcAuth,
) -> Result<AppendNeedleWireResponse, String> {
    let mut sender = connect_sender::<RpcResponseBody>(addr, auth, RPC_TIMEOUT).await?;
    let req_builder = Request::builder()
        .method(Method::POST)
        .uri("/cluster/replication/append-needle")
        .header("host", addr)
        .header("content-type", "application/octet-stream")
        .header("content-length", total_len.to_string());
    let req_builder = attach_auth_headers(req_builder, auth)?;
    let req = req_builder
        .body(ChannelBody::new(rx).boxed())
        .map_err(|e| format!("build append-needle request: {e}"))?;

    let resp = tokio::time::timeout(STREAM_RPC_TIMEOUT, sender.send_request(req))
        .await
        .map_err(|_| format!("append-needle timeout to {addr}"))?
        .map_err(|e| format!("send append-needle {addr}: {e}"))?;

    let status = resp.status();
    let resp_bytes = tokio::time::timeout(
        RPC_TIMEOUT,
        Limited::new(resp.into_body(), MAX_CLUSTER_RPC_BODY).collect(),
    )
    .await
    .map_err(|_| format!("read append-needle response timeout from {addr}"))?
    .map_err(|e| format!("read append-needle response {addr}: {e}"))?
    .to_bytes();

    if !status.is_success() {
        let text = String::from_utf8_lossy(&resp_bytes);
        return Err(format!("peer {addr}/cluster/replication/append-needle returned {status}: {text}"));
    }
    serde_json::from_slice(&resp_bytes).map_err(|e| format!("decode append-needle response: {e}"))
}

/// Compatibility helper encoding `ReplicateRequest` directly onto binary `AWNA` `append-needle`.
pub async fn send_replicate_frame(
    addr: &str,
    req: &ReplicateRequest,
) -> Result<ReplicateResponse, String> {
    send_replicate_frame_with_auth(addr, req, &ClusterRpcAuth::Disabled).await
}

/// Authenticated compatibility helper encoding `ReplicateRequest` onto binary `AWNA` `append-needle`.
pub async fn send_replicate_frame_with_auth(
    addr: &str,
    req: &ReplicateRequest,
    auth: &ClusterRpcAuth,
) -> Result<ReplicateResponse, String> {
    let (spec, payload) = req
        .frame
        .op
        .to_needle_spec(req.frame.seq)
        .map_err(|e| e.to_string())?;
    let hdr = AppendNeedleHeader::from_spec(
        req.frame.partition,
        req.frame.epoch,
        req.frame.seq,
        req.durability,
        &spec,
        payload.len() as u64,
    )
    .map_err(|e| e.to_string())?;
    let wire = send_append_needle_with_auth(
        addr,
        &hdr,
        Bytes::from(spec.key.into_bytes()),
        Bytes::from(spec.attrs_raw),
        Bytes::from(payload),
        auth,
    )
    .await?;
    Ok(ReplicateResponse::from_wire(
        req.frame.partition,
        req.frame.epoch,
        req.frame.seq,
        req.durability != crate::volume::Durability::Fast,
        wire,
    ))
}

/// Pull one CRC32C-verified chunk of a sealed volume/index/`rolled_back.bin` (§4.3 item 2).
pub async fn send_volume_chunk_with_auth(
    addr: &str,
    req: &VolumeChunkRequest,
    auth: &ClusterRpcAuth,
) -> Result<(VolumeChunkHeader, Bytes), String> {
    let body_bytes = serde_json::to_vec(req).map_err(|e| format!("encode volume-chunk: {e}"))?;
    let mut sender = connect_sender::<Full<Bytes>>(addr, auth, RPC_TIMEOUT).await?;
    let req_builder = Request::builder()
        .method(Method::POST)
        .uri("/cluster/replication/volume-chunk")
        .header("host", addr)
        .header("content-type", "application/json");
    let req_builder = attach_auth_headers(req_builder, auth)?;
    let http_req = req_builder
        .body(Full::new(Bytes::from(body_bytes)))
        .map_err(|e| format!("build volume-chunk request: {e}"))?;

    let resp = tokio::time::timeout(STREAM_RPC_TIMEOUT, sender.send_request(http_req))
        .await
        .map_err(|_| format!("volume-chunk timeout to {addr}"))?
        .map_err(|e| format!("send volume-chunk {addr}: {e}"))?;

    let status = resp.status();
    let max_resp = VOLUME_CHUNK_HEADER_LEN + MAX_SEALED_CHUNK_BYTES + 64;
    let resp_bytes = tokio::time::timeout(
        STREAM_RPC_TIMEOUT,
        Limited::new(resp.into_body(), max_resp).collect(),
    )
    .await
    .map_err(|_| format!("read volume-chunk timeout from {addr}"))?
    .map_err(|e| format!("read volume-chunk {addr}: {e}"))?
    .to_bytes();

    if !status.is_success() {
        let text = String::from_utf8_lossy(&resp_bytes);
        return Err(format!("peer {addr}/cluster/replication/volume-chunk returned {status}: {text}"));
    }
    let hdr = VolumeChunkHeader::decode(&resp_bytes)?;
    let payload = resp_bytes.slice(VOLUME_CHUNK_HEADER_LEN..);
    if payload.len() != hdr.chunk_len as usize {
        return Err(format!(
            "AWNC payload length {} != declared {}",
            payload.len(),
            hdr.chunk_len
        ));
    }
    let actual_crc = crc32c::crc32c(&payload);
    if actual_crc != hdr.chunk_crc32c {
        return Err(format!(
            "AWNC chunk CRC32C mismatch: computed {actual_crc:#x} != declared {:#x}",
            hdr.chunk_crc32c
        ));
    }
    Ok((hdr, payload))
}

/// Commit (or trigger pull + atomic commit of) sealed volumes on a lagging follower (§4.3 item 3).
pub async fn send_install_sealed_with_auth(
    addr: &str,
    req: &InstallSealedCommitRequest,
    auth: &ClusterRpcAuth,
) -> Result<InstallSealedCommitResponse, String> {
    let body_bytes = serde_json::to_vec(req).map_err(|e| format!("encode install-sealed: {e}"))?;
    let mut sender = connect_sender::<Full<Bytes>>(addr, auth, RPC_TIMEOUT).await?;
    let req_builder = Request::builder()
        .method(Method::POST)
        .uri("/cluster/replication/install-sealed")
        .header("host", addr)
        .header("content-type", "application/json");
    let req_builder = attach_auth_headers(req_builder, auth)?;
    let http_req = req_builder
        .body(Full::new(Bytes::from(body_bytes)))
        .map_err(|e| format!("build install-sealed request: {e}"))?;

    let resp = tokio::time::timeout(STREAM_RPC_TIMEOUT, sender.send_request(http_req))
        .await
        .map_err(|_| format!("install-sealed timeout to {addr}"))?
        .map_err(|e| format!("send install-sealed {addr}: {e}"))?;
    let status = resp.status();
    let resp_bytes = tokio::time::timeout(
        STREAM_RPC_TIMEOUT,
        Limited::new(resp.into_body(), MAX_CLUSTER_RPC_BODY).collect(),
    )
    .await
    .map_err(|_| format!("read install-sealed response timeout from {addr}"))?
    .map_err(|e| format!("read install-sealed response {addr}: {e}"))?
    .to_bytes();
    if !status.is_success() {
        let text = String::from_utf8_lossy(&resp_bytes);
        return Err(format!(
            "peer {addr}/cluster/replication/install-sealed returned {status}: {text}"
        ));
    }
    serde_json::from_slice(&resp_bytes).map_err(|e| format!("decode install-sealed response: {e}"))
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

/// Query a replica's partition watermark and paginated tail headers over HTTP/JSON (#799 Step 4, #897).
pub async fn send_replica_status(
    addr: &str,
    req: &ReplicaStatusRequest,
) -> Result<ReplicaStatusResponse, String> {
    send_replica_status_with_auth(addr, req, &ClusterRpcAuth::Disabled).await
}

/// Authenticated variant of [`send_replica_status`].
pub async fn send_replica_status_with_auth(
    addr: &str,
    req: &ReplicaStatusRequest,
    auth: &ClusterRpcAuth,
) -> Result<ReplicaStatusResponse, String> {
    let wire = ReplicaStatusWireRequest::from(req);
    send_replica_status_v2_with_auth(addr, &wire, auth).await
}

/// Paginated v2 status request (supporting `check_bucket_empty` and `max_entries`).
pub async fn send_replica_status_v2_with_auth(
    addr: &str,
    req: &ReplicaStatusWireRequest,
    auth: &ClusterRpcAuth,
) -> Result<ReplicaStatusResponse, String> {
    post_json_with_auth(addr, "/cluster/replication/status", req, auth).await
}

/// Stream a framed binary `/cluster/router/forward` request (`[4B meta_len][ForwardMeta JSON][body]`)
/// and receive `(ForwardResponseMeta, response_body_bytes)` (§4.3 item 5).
pub async fn send_forward_stream_with_auth(
    addr: &str,
    meta: &ForwardMeta,
    body: Bytes,
    auth: &ClusterRpcAuth,
) -> Result<(ForwardResponseMeta, Bytes), String> {
    let meta_bytes = serde_json::to_vec(meta).map_err(|e| format!("encode ForwardMeta: {e}"))?;
    if meta_bytes.is_empty() || meta_bytes.len() > MAX_FORWARD_META_LEN {
        return Err(format!("ForwardMeta length {} out of bounds", meta_bytes.len()));
    }
    let prefix_len = (meta_bytes.len() as u32).to_le_bytes();
    let total_len = 4u64 + meta_bytes.len() as u64 + body.len() as u64;

    let (tx, rx) = mpsc::channel::<io::Result<Bytes>>(4);
    tokio::spawn(async move {
        let mut head = Vec::with_capacity(4 + meta_bytes.len());
        head.extend_from_slice(&prefix_len);
        head.extend_from_slice(&meta_bytes);
        if tx.send(Ok(Bytes::from(head))).await.is_err() {
            return;
        }
        if !body.is_empty() {
            const CHUNK: usize = 1024 * 1024;
            let mut off = 0usize;
            while off < body.len() {
                let end = (off + CHUNK).min(body.len());
                if tx.send(Ok(body.slice(off..end))).await.is_err() {
                    return;
                }
                off = end;
            }
        }
    });

    let mut sender = connect_sender::<RpcResponseBody>(addr, auth, RPC_TIMEOUT).await?;
    let req_builder = Request::builder()
        .method(Method::POST)
        .uri("/cluster/router/forward")
        .header("host", addr)
        .header("content-type", "application/octet-stream")
        .header("content-length", total_len.to_string());
    let req_builder = attach_auth_headers(req_builder, auth)?;
    let http_req = req_builder
        .body(ChannelBody::new(rx).boxed())
        .map_err(|e| format!("build forward request: {e}"))?;

    let resp = tokio::time::timeout(STREAM_RPC_TIMEOUT, sender.send_request(http_req))
        .await
        .map_err(|_| format!("forward timeout to {addr}"))?
        .map_err(|e| format!("send forward {addr}: {e}"))?;

    let status = resp.status();
    let mut incoming = resp.into_body();
    if !status.is_success() {
        let err_bytes = Limited::new(incoming, 64 * 1024)
            .collect()
            .await
            .map(|c| c.to_bytes())
            .unwrap_or_default();
        return Err(format!(
            "peer {addr}/cluster/router/forward returned {status}: {}",
            String::from_utf8_lossy(&err_bytes)
        ));
    }

    let (resp_meta_bytes, mut leftover) = read_length_prefixed_meta(&mut incoming).await?;
    let resp_meta: ForwardResponseMeta = serde_json::from_slice(&resp_meta_bytes)
        .map_err(|e| format!("decode ForwardResponseMeta: {e}"))?;
    if resp_meta.protocol_version != CLUSTER_PROTOCOL_VERSION {
        return Err(format!(
            "unsupported ForwardResponseMeta protocol_version {}",
            resp_meta.protocol_version
        ));
    }
    let mut out = BytesMut::new();
    if !leftover.is_empty() {
        out.extend_from_slice(&leftover.split());
    }
    while let Some(frame_res) = incoming.frame().await {
        let frame = frame_res.map_err(|e| format!("read forward response frame: {e}"))?;
        if let Ok(data) = frame.into_data() {
            out.extend_from_slice(&data);
        }
    }
    Ok((resp_meta, out.freeze()))
}

/// Forward a high-level `ForwardRequest` over the unified binary streaming `/cluster/router/forward` endpoint.
pub async fn send_forward_request(
    addr: &str,
    req: &ForwardRequest,
) -> Result<Result<ClusterResponse, RouterError>, String> {
    send_forward_request_with_auth(addr, req, &ClusterRpcAuth::Disabled).await
}

/// Authenticated variant of [`send_forward_request`] using binary streaming `/cluster/router/forward`.
pub async fn send_forward_request_with_auth(
    addr: &str,
    req: &ForwardRequest,
    auth: &ClusterRpcAuth,
) -> Result<Result<ClusterResponse, RouterError>, String> {
    let (meta, body) = req.to_stream_frame();
    let (resp_meta, resp_body) = send_forward_stream_with_auth(addr, &meta, body, auth).await?;
    ClusterResponse::from_forward_response(&resp_meta, resp_body)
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

fn full_body(bytes: Bytes) -> RpcResponseBody {
    Full::new(bytes)
        .map_err(|never| match never {})
        .boxed()
}

fn json_response<T: Serialize>(status: StatusCode, val: &T) -> Response<RpcResponseBody> {
    let resp = match serde_json::to_vec(val) {
        Ok(bytes) => Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(full_body(Bytes::from(bytes)))
            .unwrap_or_else(|_| Response::new(full_body(Bytes::new()))),
        Err(e) => Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(full_body(Bytes::from(e.to_string())))
            .unwrap_or_else(|_| Response::new(full_body(Bytes::new()))),
    };
    crate::hostcheck::with_no_store(resp)
}

fn binary_response(status: StatusCode, bytes: Bytes) -> Response<RpcResponseBody> {
    let resp = Response::builder()
        .status(status)
        .header("content-type", "application/octet-stream")
        .header("content-length", bytes.len().to_string())
        .body(full_body(bytes))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
    crate::hostcheck::with_no_store(resp)
}

fn text_response(status: StatusCode, msg: &str) -> Response<RpcResponseBody> {
    let resp = Response::builder()
        .status(status)
        .body(full_body(Bytes::from(msg.to_string())))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())));
    crate::hostcheck::with_no_store(resp)
}

const STREAM_FRAME_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_FORWARD_BODY_BYTES: usize = 64 * 1024 * 1024;

async fn read_exact_from_incoming(
    body: &mut Incoming,
    buf: &mut BytesMut,
    needed: usize,
) -> Result<(), String> {
    while buf.len() < needed {
        let next = tokio::time::timeout(STREAM_FRAME_IDLE_TIMEOUT, body.frame())
            .await
            .map_err(|_| "stream frame read idle timeout".to_string())?;
        match next {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    buf.extend_from_slice(&data);
                }
            }
            Some(Err(e)) => return Err(format!("stream read error: {e}")),
            None => {
                return Err(format!(
                    "unexpected EOF: needed {needed} bytes, got {}",
                    buf.len()
                ));
            }
        }
    }
    Ok(())
}

async fn read_length_prefixed_meta(body: &mut Incoming) -> Result<(Vec<u8>, BytesMut), String> {
    let mut buf = BytesMut::new();
    read_exact_from_incoming(body, &mut buf, 4).await?;
    let meta_len = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
    buf.advance(4);
    if meta_len == 0 || meta_len > MAX_FORWARD_META_LEN {
        return Err(format!(
            "forward metadata length {meta_len} out of bounds (1..={MAX_FORWARD_META_LEN})"
        ));
    }
    read_exact_from_incoming(body, &mut buf, meta_len).await?;
    let meta_bytes = buf.split_to(meta_len).to_vec();
    Ok((meta_bytes, buf))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadIndexWireRequest {
    #[serde(default = "default_protocol_version")]
    protocol_version: u16,
    partition: u32,
    now_ms: u64,
}

fn default_protocol_version() -> u16 {
    CLUSTER_PROTOCOL_VERSION
}

async fn handle_append_needle_stream(
    mut body: Incoming,
    replica_store: Arc<ReplicaStore>,
) -> Response<RpcResponseBody> {
    let mut buf = BytesMut::with_capacity(4096);
    if let Err(e) = read_exact_from_incoming(&mut body, &mut buf, APPEND_NEEDLE_HEADER_LEN).await {
        let code = if e.contains("timeout") {
            StatusCode::REQUEST_TIMEOUT
        } else {
            StatusCode::BAD_REQUEST
        };
        return text_response(code, &e);
    }
    let hdr_raw = buf.split_to(APPEND_NEEDLE_HEADER_LEN);
    let hdr = match AppendNeedleHeader::decode(&hdr_raw) {
        Ok(h) => h,
        Err(e) => return text_response(StatusCode::BAD_REQUEST, &e),
    };
    let meta_need = hdr.key_len as usize + hdr.attrs_len as usize;
    if let Err(e) = read_exact_from_incoming(&mut body, &mut buf, meta_need).await {
        let code = if e.contains("timeout") {
            StatusCode::REQUEST_TIMEOUT
        } else {
            StatusCode::BAD_REQUEST
        };
        return text_response(code, &e);
    }
    let key_bytes = buf.split_to(hdr.key_len as usize);
    let attrs_bytes = buf.split_to(hdr.attrs_len as usize);
    let spec = match hdr.verify_key_and_attrs(&key_bytes, &attrs_bytes) {
        Ok(s) => s,
        Err(e) => return text_response(StatusCode::BAD_REQUEST, &e),
    };

    let rs_begin = Arc::clone(&replica_store);
    let hdr_begin = hdr;
    let spec_begin = spec.clone();
    let writer = match tokio::task::spawn_blocking(move || {
        rs_begin.begin_streamed_follower_needle(&hdr_begin, &spec_begin)
    })
    .await
    {
        Ok(Ok(Ok(w))) => w,
        Ok(Ok(Err(early))) => return json_response(StatusCode::OK, &early),
        Ok(Err(e)) => return text_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
        Err(e) => return text_response(StatusCode::INTERNAL_SERVER_ERROR, &format!("blocking join: {e}")),
    };

    // Offload NeedleWriter::write + finish + fsync onto a single dedicated blocking task
    // fed through a bounded channel (4 x chunk backpressure, zero blocking I/O on Tokio workers, Finding #4).
    let capture_attr_payload = hdr.op_kind == crate::cluster::rlog::ReplRecordKind::AttrUpdate;
    let (chunk_tx, mut chunk_rx) = tokio::sync::mpsc::channel::<Bytes>(8);
    let rs_commit = Arc::clone(&replica_store);
    let hdr_commit = hdr;
    let spec_commit = spec;
    let writer_task = tokio::task::spawn_blocking(move || -> Result<crate::cluster::replication::AppendNeedleWireResponse, (StatusCode, String)> {
        let mut writer = writer;
        let mut attr_payload = if capture_attr_payload {
            Vec::with_capacity((hdr_commit.payload_len as usize).min(65_544))
        } else {
            Vec::new()
        };
        let mut written = 0u64;
        while let Some(chunk) = chunk_rx.blocking_recv() {
            written = written.saturating_add(chunk.len() as u64);
            if written > hdr_commit.payload_len {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "append-needle payload exceeds declared payload_len".to_string(),
                ));
            }
            if capture_attr_payload {
                attr_payload.extend_from_slice(&chunk);
            }
            writer.write(&chunk).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("write needle chunk: {e}"),
                )
            })?;
        }
        if written != hdr_commit.payload_len {
            return Err((
                StatusCode::BAD_REQUEST,
                format!(
                    "append-needle payload truncated: received {written} != declared {}",
                    hdr_commit.payload_len
                ),
            ));
        }
        let attr_ref = capture_attr_payload.then_some(attr_payload.as_slice());
        rs_commit
            .finish_streamed_follower_needle(&hdr_commit, spec_commit, writer, attr_ref)
            .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
    });

    let mut sent = 0u64;
    if !buf.is_empty() {
        let chunk = buf.split().freeze();
        sent = sent.saturating_add(chunk.len() as u64);
        if sent > hdr.payload_len {
            drop(chunk_tx);
            let _ = writer_task.await;
            return text_response(
                StatusCode::BAD_REQUEST,
                "append-needle payload exceeds declared payload_len",
            );
        }
        if chunk_tx.send(chunk).await.is_err() {
            let res = writer_task.await;
            return match res {
                Ok(Err((st, msg))) => text_response(st, &msg),
                _ => text_response(StatusCode::INTERNAL_SERVER_ERROR, "writer task closed early"),
            };
        }
    }

    while sent < hdr.payload_len {
        let next_frame = match tokio::time::timeout(STREAM_FRAME_IDLE_TIMEOUT, body.frame()).await {
            Ok(f) => f,
            Err(_) => {
                drop(chunk_tx);
                let _ = writer_task.await;
                return text_response(
                    StatusCode::REQUEST_TIMEOUT,
                    "append-needle stream idle timeout",
                );
            }
        };
        match next_frame {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    if data.is_empty() {
                        continue;
                    }
                    sent = sent.saturating_add(data.len() as u64);
                    if sent > hdr.payload_len {
                        drop(chunk_tx);
                        let _ = writer_task.await;
                        return text_response(
                            StatusCode::BAD_REQUEST,
                            "append-needle payload exceeds declared payload_len",
                        );
                    }
                    if chunk_tx.send(data).await.is_err() {
                        break;
                    }
                }
            }
            Some(Err(e)) => {
                drop(chunk_tx);
                let _ = writer_task.await;
                return text_response(StatusCode::BAD_REQUEST, &format!("stream read error: {e}"));
            }
            None => break,
        }
    }

    drop(chunk_tx);
    match writer_task.await {
        Ok(Ok(resp)) => json_response(StatusCode::OK, &resp),
        Ok(Err((st, msg))) => text_response(st, &msg),
        Err(e) => text_response(StatusCode::INTERNAL_SERVER_ERROR, &format!("writer join: {e}")),
    }
}

async fn handle_install_sealed(
    req: InstallSealedCommitRequest,
    replica_store: Arc<ReplicaStore>,
    router: Arc<ClusterRouter>,
    auth: Arc<ClusterRpcAuth>,
) -> Response<RpcResponseBody> {
    if req.protocol_version != CLUSTER_PROTOCOL_VERSION {
        return text_response(StatusCode::BAD_REQUEST, "unsupported protocol_version");
    }

    // If chunks were not already locally staged, pull every sealed volume (.dat & .idx) and
    // rolled_back.bin from the partition leader (or healthy peer holding the transfer) over
    // `/cluster/replication/volume-chunk`, verifying CRC32C on every chunk!
    let already_staged = replica_store
        .with_partition_ro(req.partition, |st| st.data_gen())
        .is_some()
        && req.volumes.is_empty();

    if !already_staged && (!req.volumes.is_empty() || req.rolled_back_sha256 != empty_sha256_hex()) {
        let snap = router.state_machine().read_snapshot().await;
        let mut candidate_addrs: Vec<String> = Vec::new();
        if let Some(assign) = snap.partitions.get(&req.partition) {
            if let Some(lid) = assign.leader {
                if lid != router.node_id() {
                    if let Some(info) = snap.nodes.get(&lid) {
                        candidate_addrs.push(info.addr.clone());
                    }
                }
            }
            for &rid in &assign.replicas {
                if rid != router.node_id() {
                    if let Some(info) = snap.nodes.get(&rid) {
                        if !candidate_addrs.contains(&info.addr) {
                            candidate_addrs.push(info.addr.clone());
                        }
                    }
                }
            }
        }
        for (&nid, info) in &snap.nodes {
            if nid != router.node_id() && !candidate_addrs.contains(&info.addr) {
                candidate_addrs.push(info.addr.clone());
            }
        }

        let mut source_addr: Option<String> = None;
        'find_source: for addr in &candidate_addrs {
            if let Some(first_vol) = req.volumes.first() {
                let probe = VolumeChunkRequest {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    partition: req.partition,
                    epoch: req.epoch,
                    transfer_id: req.transfer_id,
                    volume_id: first_vol.volume_id,
                    file_kind: SealedFileKind::Idx,
                    offset: 0,
                    max_len: MAX_SEALED_CHUNK_BYTES as u32,
                };
                if send_volume_chunk_with_auth(addr, &probe, &auth).await.is_ok() {
                    source_addr = Some(addr.clone());
                    break 'find_source;
                }
            } else {
                source_addr = Some(addr.clone());
                break 'find_source;
            }
        }

        let Some(src) = source_addr else {
            return json_response(
                StatusCode::OK,
                &InstallSealedCommitResponse::Rejected {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    code: "TransferNotFound".to_string(),
                    reason: "no reachable peer could serve sealed volume chunks".to_string(),
                },
            );
        };

        for desc in &req.volumes {
            for fk in [SealedFileKind::Dat, SealedFileKind::Idx] {
                let mut offset = 0u64;
                loop {
                    let chunk_req = VolumeChunkRequest {
                        protocol_version: CLUSTER_PROTOCOL_VERSION,
                        partition: req.partition,
                        epoch: req.epoch,
                        transfer_id: req.transfer_id,
                        volume_id: desc.volume_id,
                        file_kind: fk,
                        offset,
                        max_len: MAX_SEALED_CHUNK_BYTES as u32,
                    };
                    let (chdr, data) = match send_volume_chunk_with_auth(&src, &chunk_req, &auth).await {
                        Ok(pair) => pair,
                        Err(e) => {
                            return json_response(
                                StatusCode::OK,
                                &InstallSealedCommitResponse::Rejected {
                                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                                    code: "VolumeCorrupt".to_string(),
                                    reason: format!("pull volume-chunk failed: {e}"),
                                },
                            );
                        }
                    };
                    if let Err(e) = replica_store.stage_sealed_chunk(
                        req.partition,
                        req.transfer_id,
                        desc.volume_id,
                        fk,
                        offset,
                        &data,
                    ) {
                        return json_response(
                            StatusCode::OK,
                            &InstallSealedCommitResponse::Rejected {
                                protocol_version: CLUSTER_PROTOCOL_VERSION,
                                code: "VolumeCorrupt".to_string(),
                                reason: format!("stage sealed chunk failed: {e}"),
                            },
                        );
                    }
                    offset = offset.saturating_add(data.len() as u64);
                    if chdr.eof || data.is_empty() {
                        break;
                    }
                }
            }
        }

        if req.rolled_back_sha256 != empty_sha256_hex() {
            let mut offset = 0u64;
            loop {
                let chunk_req = VolumeChunkRequest {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    partition: req.partition,
                    epoch: req.epoch,
                    transfer_id: req.transfer_id,
                    volume_id: 0,
                    file_kind: SealedFileKind::RolledBack,
                    offset,
                    max_len: MAX_SEALED_CHUNK_BYTES as u32,
                };
                let (chdr, data) = match send_volume_chunk_with_auth(&src, &chunk_req, &auth).await {
                    Ok(pair) => pair,
                    Err(e) => {
                        return json_response(
                            StatusCode::OK,
                            &InstallSealedCommitResponse::Rejected {
                                protocol_version: CLUSTER_PROTOCOL_VERSION,
                                code: "VolumeCorrupt".to_string(),
                                reason: format!("pull rolled_back.bin chunk failed: {e}"),
                            },
                        );
                    }
                };
                if let Err(e) = replica_store.stage_sealed_chunk(
                    req.partition,
                    req.transfer_id,
                    0,
                    SealedFileKind::RolledBack,
                    offset,
                    &data,
                ) {
                    return json_response(
                        StatusCode::OK,
                        &InstallSealedCommitResponse::Rejected {
                            protocol_version: CLUSTER_PROTOCOL_VERSION,
                            code: "VolumeCorrupt".to_string(),
                            reason: format!("stage rolled_back.bin failed: {e}"),
                        },
                    );
                }
                offset = offset.saturating_add(data.len() as u64);
                if chdr.eof || data.is_empty() {
                    break;
                }
            }
        }
    }

    let resp = replica_store.commit_install_sealed(&req);
    json_response(StatusCode::OK, &resp)
}

async fn handle_forward_stream(
    mut body: Incoming,
    router: Arc<ClusterRouter>,
) -> Response<RpcResponseBody> {
    let (meta_bytes, mut leftover) = match read_length_prefixed_meta(&mut body).await {
        Ok(pair) => pair,
        Err(e) => {
            let code = if e.contains("timeout") {
                StatusCode::REQUEST_TIMEOUT
            } else {
                StatusCode::BAD_REQUEST
            };
            return text_response(code, &e);
        }
    };
    let meta: ForwardMeta = match serde_json::from_slice(&meta_bytes) {
        Ok(m) => m,
        Err(e) => return text_response(StatusCode::BAD_REQUEST, &e.to_string()),
    };
    if meta.protocol_version != CLUSTER_PROTOCOL_VERSION {
        return text_response(StatusCode::BAD_REQUEST, "unsupported ForwardMeta protocol_version");
    }
    if meta.content_length.is_some_and(|cl| cl > MAX_FORWARD_BODY_BYTES as u64) {
        return text_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "forwarded body exceeds MAX_FORWARD_BODY_BYTES",
        );
    }

    // Collect streaming body chunks with strict cap and per-frame idle timeout (Finding #4).
    let mut payload = BytesMut::new();
    if !leftover.is_empty() {
        if leftover.len() > MAX_FORWARD_BODY_BYTES {
            return text_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "forwarded body exceeds MAX_FORWARD_BODY_BYTES",
            );
        }
        payload.extend_from_slice(&leftover.split());
    }
    loop {
        let next_frame = match tokio::time::timeout(STREAM_FRAME_IDLE_TIMEOUT, body.frame()).await {
            Ok(f) => f,
            Err(_) => {
                return text_response(StatusCode::REQUEST_TIMEOUT, "forward body idle timeout");
            }
        };
        match next_frame {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    if payload.len().saturating_add(data.len()) > MAX_FORWARD_BODY_BYTES {
                        return text_response(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "forwarded body exceeds MAX_FORWARD_BODY_BYTES",
                        );
                    }
                    payload.extend_from_slice(&data);
                }
            }
            Some(Err(e)) => {
                return text_response(StatusCode::BAD_REQUEST, &format!("forward body error: {e}"));
            }
            None => break,
        }
    }

    let (resp_meta, resp_body) = router.handle_forwarded_stream(meta, payload.freeze()).await;
    let resp_meta_bytes = match serde_json::to_vec(&resp_meta) {
        Ok(b) => b,
        Err(e) => return text_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    };
    let mut out = BytesMut::with_capacity(4 + resp_meta_bytes.len() + resp_body.len());
    out.extend_from_slice(&(resp_meta_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&resp_meta_bytes);
    out.extend_from_slice(&resp_body);
    binary_response(StatusCode::OK, out.freeze())
}

async fn handle_rpc(
    req: Request<Incoming>,
    raft: ControlRaft,
    replica_store: Arc<ReplicaStore>,
    router: Arc<ClusterRouter>,
    auth: Arc<ClusterRpcAuth>,
    hostcheck: Arc<crate::hostcheck::HostCheck>,
    client_cert: Option<crate::tls::ClientCert>,
) -> Result<Response<RpcResponseBody>, hyper::Error> {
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
    if let Err((status, msg)) = auth.verify_with_cert(req.headers(), client_cert.as_ref()) {
        return Ok(text_response(status, msg));
    }

    // Streaming binary endpoints bypass the 64 MiB JSON buffer cap and stream directly!
    if path == "/cluster/replication/append-needle" {
        return Ok(handle_append_needle_stream(req.into_body(), replica_store).await);
    }
    if path == "/cluster/router/forward" {
        return Ok(handle_forward_stream(req.into_body(), router).await);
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
        "/cluster/replication/volume-chunk" => {
            let rpc: VolumeChunkRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            if rpc.protocol_version != CLUSTER_PROTOCOL_VERSION {
                return Ok(text_response(StatusCode::BAD_REQUEST, "unsupported protocol_version"));
            }
            if rpc.max_len == 0 || rpc.max_len as usize > MAX_SEALED_CHUNK_BYTES {
                return Ok(text_response(
                    StatusCode::BAD_REQUEST,
                    "volume-chunk max_len out of bounds (1..=4194304)",
                ));
            }
            match replica_store.read_sealed_chunk(
                rpc.partition,
                rpc.transfer_id,
                rpc.volume_id,
                rpc.file_kind,
                rpc.offset,
                rpc.max_len,
            ) {
                Ok((chunk, total_file_len, eof)) => {
                    let hdr = VolumeChunkHeader {
                        protocol_version: CLUSTER_PROTOCOL_VERSION,
                        file_kind: rpc.file_kind,
                        eof,
                        partition: rpc.partition,
                        volume_id: rpc.volume_id,
                        offset: rpc.offset,
                        total_file_len,
                        chunk_len: chunk.len() as u32,
                        chunk_crc32c: crc32c::crc32c(&chunk),
                    };
                    let mut out = BytesMut::with_capacity(VOLUME_CHUNK_HEADER_LEN + chunk.len());
                    out.extend_from_slice(&hdr.encode());
                    out.extend_from_slice(&chunk);
                    Ok(binary_response(StatusCode::OK, out.freeze()))
                }
                Err(e) => Ok(text_response(StatusCode::NOT_FOUND, &e.to_string())),
            }
        }
        "/cluster/replication/install-sealed" => {
            let rpc: InstallSealedCommitRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            Ok(handle_install_sealed(rpc, replica_store, router, auth).await)
        }
        "/cluster/replication/fence" => {
            let rpc: FenceEpochRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            if rpc.protocol_version != CLUSTER_PROTOCOL_VERSION {
                return Ok(text_response(StatusCode::BAD_REQUEST, "unsupported protocol_version"));
            }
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
            let rpc: ReplicaStatusWireRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            if rpc.protocol_version != CLUSTER_PROTOCOL_VERSION {
                return Ok(text_response(StatusCode::BAD_REQUEST, "unsupported protocol_version"));
            }
            let _seal_guard = if rpc.seal_for_transfer.is_some() {
                Some(router.partition_write_lock(rpc.partition).lock_owned().await)
            } else {
                None
            };
            let rs = Arc::clone(&replica_store);
            let resp = match tokio::task::spawn_blocking(move || rs.status_v2(&rpc)).await {
                Ok(r) => r,
                Err(e) => {
                    return Ok(text_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &format!("status_v2 join: {e}"),
                    ));
                }
            };
            Ok(json_response(StatusCode::OK, &resp))
        }
        "/cluster/router/read-index" => {
            let wire: ReadIndexWireRequest = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return Ok(text_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            if wire.protocol_version != CLUSTER_PROTOCOL_VERSION {
                return Ok(text_response(StatusCode::BAD_REQUEST, "unsupported protocol_version"));
            }
            let resp = router
                .handle_read_index(ReadIndexRequest {
                    partition: wire.partition,
                    now_ms: wire.now_ms,
                })
                .await;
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
                            None,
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

/// Serve internal cluster RPCs over TLS/mTLS (`tokio_rustls::TlsAcceptor`) with optional token/SPIFFE auth (#873, #897).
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

/// Serve internal cluster RPCs over TLS/mTLS with `10s` handshake timeout, verified peer
/// [`ClientCert`] SPIFFE extraction, and [`HostCheck`] allowlist (§4.5).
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
                    let Ok(Ok(tls_stream)) = tokio::time::timeout(
                        TLS_HANDSHAKE_TIMEOUT,
                        acceptor_clone.accept(stream),
                    )
                    .await
                    else {
                        return;
                    };
                    let client_cert = crate::tls::client_cert_of(tls_stream.get_ref().1);
                    let io = TokioIo::new(tls_stream);
                    let svc = service_fn(move |req| {
                        handle_rpc(
                            req,
                            raft_clone.clone(),
                            store_clone.clone(),
                            router_clone.clone(),
                            Arc::clone(&auth_clone),
                            Arc::clone(&hc_clone),
                            client_cert.clone(),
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
