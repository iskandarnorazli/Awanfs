//! Out-of-process external KMS helper RPC client (`--sse-kms-provider helper-rpc`, #899).
//!
//! Keeps vendor C PKCS#11 modules and cloud KMS SDKs strictly out of the `awanfs` binary by
//! talking a length-prefixed JSON v1 protocol (`[len: u32 BE][UTF-8 JSON]`, max 64 KiB) over:
//! - `unix://<abs-path>` (Unix domain socket with `0600` / optional same-group `0660` & peer-UID check)
//! - `pipe://\\.\pipe\<name>` (Windows named pipe with `SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION`)
//! - `mtls://<host>:<port>` (strict TLS 1.3 mutual TLS via [`crate::tls::outbound_mtls_tls13_config`])
//!
//! Pool discipline: checkout-and-discard (never multiplexes on a shared socket, never returns a
//! timed-out, cancelled, or errored connection to the pool).

use std::collections::BTreeMap;
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rustls_pki_types::ServerName;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio_rustls::TlsConnector;

use crate::kms::{BoxFuture, KmsProviderError, SseKmsProvider, WrappedDekEnvelope};
use crate::sse::{
    SseDek, ZeroizeBytes, ZeroizeString, SSE_KMS_MAX_KEY_VERSION_LEN, SSE_KMS_MAX_WRAPPED_DEK_LEN,
    SSE_KMS_MAX_WRAP_IV_LEN, SSE_KMS_MIN_WRAPPED_DEK_LEN, SSE_KMS_PROVIDER_HELPER_RPC,
    SSE_KMS_WRAP_ALG_PROVIDER_OPAQUE,
};
use crate::tls::{outbound_mtls_tls13_config, ReloadingCert, ReloadingServerCa};

/// Helper RPC wire protocol version.
pub const HELPER_RPC_PROTOCOL_VERSION: u32 = 1;
/// Hard maximum frame size (64 KiB) enforced before allocating on both send and receive.
pub const HELPER_RPC_MAX_FRAME_LEN: usize = 65_536;
/// Default max concurrent in-flight RPCs.
pub const HELPER_RPC_DEFAULT_MAX_CONCURRENCY: usize = 64;
/// Default per-RPC wall timeout.
pub const HELPER_RPC_DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

/// Validated helper RPC endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HelperEndpoint {
    #[cfg(unix)]
    Unix { path: PathBuf, allow_group: bool },
    #[cfg(windows)]
    NamedPipe { path: String },
    Mtls {
        host: String,
        port: u16,
        server_name: String,
    },
}

/// Parses and validates `--sse-kms-endpoint` for `--sse-kms-provider helper-rpc`.
/// Plain `tcp://`, `http://`, `https://`, and relative Unix paths are refused fail-closed.
pub fn parse_helper_endpoint(
    raw: &str,
    tls_server_name: Option<&str>,
    unix_allow_group: bool,
) -> Result<HelperEndpoint, String> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("unix://") {
        #[cfg(unix)]
        {
            if rest.is_empty() || !rest.starts_with('/') {
                return Err(format!(
                    "--sse-kms-endpoint unix:// must use an absolute path, got {:?}",
                    raw
                ));
            }
            if rest.contains('\0') {
                return Err("--sse-kms-endpoint unix:// path must not contain NUL bytes".to_string());
            }
            return Ok(HelperEndpoint::Unix {
                path: PathBuf::from(rest),
                allow_group: unix_allow_group,
            });
        }
        #[cfg(not(unix))]
        {
            let _ = (rest, unix_allow_group);
            return Err(
                "--sse-kms-endpoint unix:// is only supported on Unix platforms".to_string(),
            );
        }
    }
    if let Some(rest) = trimmed.strip_prefix("pipe://") {
        #[cfg(windows)]
        {
            if !rest.starts_with(r"\\.\pipe\")
                || rest.len() <= r"\\.\pipe\".len()
                || rest.contains('\0')
            {
                return Err(format!(
                    "--sse-kms-endpoint pipe:// must start with \\\\.\\pipe\\<name> without NUL bytes, got {:?}",
                    raw
                ));
            }
            return Ok(HelperEndpoint::NamedPipe {
                path: rest.to_string(),
            });
        }
        #[cfg(not(windows))]
        {
            let _ = rest;
            return Err(
                "--sse-kms-endpoint pipe:// is only supported on Windows platforms".to_string(),
            );
        }
    }
    if let Some(rest) = trimmed.strip_prefix("mtls://") {
        let (host, port) = parse_host_port(rest)?;
        let server_name = tls_server_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&host)
            .to_string();
        ServerName::try_from(server_name.clone())
            .map_err(|_| format!("invalid TLS server name {:?} for helper-rpc mtls://", server_name))?;
        return Ok(HelperEndpoint::Mtls {
            host,
            port,
            server_name,
        });
    }
    Err(format!(
        "--sse-kms-endpoint for helper-rpc must start with unix://, pipe://, or mtls:// (plaintext tcp:// and http:// are forbidden), got {:?}",
        raw
    ))
}

/// Parses `<host>:<port>` or `[<ipv6>]:<port>` into `(host, port)`.
pub(crate) fn parse_host_port(raw: &str) -> Result<(String, u16), String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("endpoint host:port cannot be empty".to_string());
    }
    if s.contains('/') || s.contains('?') || s.contains('#') || s.contains('@') {
        return Err(format!("endpoint must be host:port without path/userinfo, got {:?}", raw));
    }
    let (host, port_s) = if let Some(rest) = s.strip_prefix('[') {
        let Some((ip, tail)) = rest.split_once("]:") else {
            return Err(format!("invalid bracketed IPv6 host:port {:?}", raw));
        };
        (ip, tail)
    } else {
        let Some((h, p)) = s.rsplit_once(':') else {
            return Err(format!("endpoint must include :port, got {:?}", raw));
        };
        if h.contains(':') {
            return Err(format!(
                "IPv6 endpoint must use [addr]:port syntax, got {:?}",
                raw
            ));
        }
        (h, p)
    };
    if host.is_empty() {
        return Err(format!("endpoint host cannot be empty in {:?}", raw));
    }
    let port: u16 = port_s
        .parse()
        .map_err(|_| format!("invalid port in endpoint {:?}", raw))?;
    if port == 0 {
        return Err(format!("endpoint port must be non-zero in {:?}", raw));
    }
    Ok((host.to_string(), port))
}

/// Configuration for [`HelperRpcKmsProvider`].
#[derive(Clone)]
pub struct HelperRpcConfig {
    pub endpoint: HelperEndpoint,
    pub timeout: Duration,
    pub max_concurrency: usize,
    pub tls_cert: Option<Arc<ReloadingCert>>,
    pub tls_ca: Option<Arc<ReloadingServerCa>>,
}

trait HelperStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> HelperStream for T {}

struct HelperConn {
    stream: Box<dyn HelperStream>,
}

/// Out-of-process external KMS helper RPC client (`provider_kind = 1`, #899).
pub struct HelperRpcKmsProvider {
    endpoint: HelperEndpoint,
    timeout: Duration,
    max_concurrency: usize,
    permits: Arc<Semaphore>,
    pool: Mutex<Vec<(HelperConn, u64)>>,
    tls_connector: Option<TlsConnector>,
    tls_cert: Option<Arc<ReloadingCert>>,
    tls_ca: Option<Arc<ReloadingServerCa>>,
    next_req_id: AtomicU64,
}

impl HelperRpcKmsProvider {
    pub fn new(cfg: HelperRpcConfig) -> Result<Self, String> {
        if cfg.max_concurrency == 0 || cfg.max_concurrency > 1024 {
            return Err(format!(
                "helper-rpc max_concurrency must be 1..=1024, got {}",
                cfg.max_concurrency
            ));
        }
        if cfg.timeout.is_zero() {
            return Err("helper-rpc timeout must be greater than zero".to_string());
        }
        let (tls_connector, tls_cert, tls_ca) = match &cfg.endpoint {
            HelperEndpoint::Mtls { .. } => {
                let cert = cfg.tls_cert.ok_or_else(|| {
                    "helper-rpc mtls:// requires --sse-kms-tls-cert and --sse-kms-tls-key"
                        .to_string()
                })?;
                let ca = cfg
                    .tls_ca
                    .ok_or_else(|| "helper-rpc mtls:// requires --sse-kms-tls-ca".to_string())?;
                let tls_cfg = outbound_mtls_tls13_config(Arc::clone(&cert), Arc::clone(&ca))?;
                (Some(TlsConnector::from(tls_cfg)), Some(cert), Some(ca))
            }
            #[cfg(unix)]
            HelperEndpoint::Unix { .. } => (None, None, None),
            #[cfg(windows)]
            HelperEndpoint::NamedPipe { .. } => (None, None, None),
        };
        Ok(Self {
            endpoint: cfg.endpoint,
            timeout: cfg.timeout,
            max_concurrency: cfg.max_concurrency,
            permits: Arc::new(Semaphore::new(cfg.max_concurrency)),
            pool: Mutex::new(Vec::new()),
            tls_connector,
            tls_cert,
            tls_ca,
            next_req_id: AtomicU64::new(1),
        })
    }

    fn tls_generation(&self) -> u64 {
        let c = self.tls_cert.as_ref().map_or(0, |x| x.generation());
        let ca = self.tls_ca.as_ref().map_or(0, |x| x.generation());
        c.wrapping_add(ca)
    }

    fn checkout_pooled(&self, current_gen: u64) -> Option<HelperConn> {
        let mut pool = self.pool.lock();
        while let Some((conn, gen)) = pool.pop() {
            if gen == current_gen {
                return Some(conn);
            }
            // Stale TLS cert/CA generation: drop immediately so fresh mTLS session is negotiated.
            drop(conn);
        }
        None
    }

    async fn connect(&self) -> Result<(HelperConn, u64), KmsProviderError> {
        let gen = self.tls_generation();
        match &self.endpoint {
            #[cfg(unix)]
            HelperEndpoint::Unix { path, allow_group } => {
                crate::tls::check_unix_socket_mode(path, *allow_group).map_err(|reason| {
                    KmsProviderError::Unavailable { reason }
                })?;
                let stream = tokio::net::UnixStream::connect(path).await.map_err(|e| {
                    KmsProviderError::Unavailable {
                        reason: format!("unix connect {}: {}", path.display(), e),
                    }
                })?;
                #[cfg(any(
                    target_os = "linux",
                    target_os = "macos",
                    target_os = "freebsd",
                    target_os = "openbsd",
                    target_os = "netbsd"
                ))]
                {
                    let cred = stream.peer_cred().map_err(|e| KmsProviderError::Unavailable {
                        reason: format!("unix peer_cred {}: {}", path.display(), e),
                    })?;
                    let (euid, _) = crate::tls::effective_uid_gid();
                    let peer_uid = cred.uid();
                    if peer_uid != euid && peer_uid != 0 {
                        return Err(KmsProviderError::AccessDenied {
                            reason: "KMS helper peer UID does not match server EUID or root",
                        });
                    }
                }
                Ok((
                    HelperConn {
                        stream: Box::new(stream),
                    },
                    gen,
                ))
            }
            #[cfg(windows)]
            HelperEndpoint::NamedPipe { path } => {
                use tokio::net::windows::named_pipe::ClientOptions;
                // SECURITY_SQOS_PRESENT (0x0010_0000) | SECURITY_IDENTIFICATION (0x0001_0000)
                // prevents a compromised helper from impersonating the server process token.
                const SQOS_IDENTIFICATION: u32 = 0x0010_0000 | 0x0001_0000;
                let pipe = ClientOptions::new()
                    .security_qos_flags(SQOS_IDENTIFICATION)
                    .open(path)
                    .map_err(|e| KmsProviderError::Unavailable {
                        reason: format!("named pipe open {}: {}", path, e),
                    })?;
                Ok((
                    HelperConn {
                        stream: Box::new(pipe),
                    },
                    gen,
                ))
            }
            HelperEndpoint::Mtls {
                host,
                port,
                server_name,
            } => {
                let connector =
                    self.tls_connector
                        .as_ref()
                        .ok_or_else(|| KmsProviderError::Unavailable {
                            reason: "mTLS connector not initialized".to_string(),
                        })?;
                let tcp = TcpStream::connect((host.as_str(), *port))
                    .await
                    .map_err(|e| KmsProviderError::Unavailable {
                        reason: format!("tcp connect {}:{}: {}", host, port, e),
                    })?;
                let _ = tcp.set_nodelay(true);
                let sni = ServerName::try_from(server_name.clone()).map_err(|_| {
                    KmsProviderError::InvalidRequest {
                        reason: "invalid TLS server name",
                    }
                })?;
                let tls = connector.connect(sni, tcp).await.map_err(|e| {
                    KmsProviderError::Unavailable {
                        reason: format!("TLS 1.3 mTLS handshake failed: {}", e),
                    }
                })?;
                Ok((
                    HelperConn {
                        stream: Box::new(tls),
                    },
                    gen,
                ))
            }
        }
    }

    fn return_conn(&self, conn: HelperConn, gen: u64) {
        if gen != self.tls_generation() {
            drop(conn);
            return;
        }
        let mut pool = self.pool.lock();
        if pool.len() < self.max_concurrency {
            pool.push((conn, gen));
        }
    }

    async fn exchange_once(
        conn: &mut HelperConn,
        req_frame: &[u8],
        expected_req_id: u64,
    ) -> Result<HelperResponse, (KmsProviderError, bool)> {
        // Track whether any response byte was read; stale-idle retry is only allowed if false.
        if let Err(e) = conn.stream.write_all(req_frame).await {
            let stale = matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
            );
            return Err((
                KmsProviderError::Unavailable {
                    reason: format!("helper write failed: {}", e),
                },
                stale,
            ));
        }
        if let Err(e) = conn.stream.flush().await {
            let stale = matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
            );
            return Err((
                KmsProviderError::Unavailable {
                    reason: format!("helper flush failed: {}", e),
                },
                stale,
            ));
        }

        let mut len_buf = [0u8; 4];
        if let Err(e) = conn.stream.read_exact(&mut len_buf).await {
            let stale = matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
            );
            return Err((
                KmsProviderError::Unavailable {
                    reason: format!("helper response header read failed: {}", e),
                },
                stale,
            ));
        }
        let resp_len = u32::from_be_bytes(len_buf) as usize;
        if resp_len == 0 || resp_len > HELPER_RPC_MAX_FRAME_LEN {
            return Err((
                KmsProviderError::ProtocolError {
                    reason: format!(
                        "helper response frame length {} out of bounds (1..={})",
                        resp_len, HELPER_RPC_MAX_FRAME_LEN
                    ),
                },
                false,
            ));
        }
        let mut raw = ZeroizeBytes(vec![0u8; resp_len]);
        if let Err(e) = conn.stream.read_exact(&mut raw.0).await {
            return Err((
                KmsProviderError::Unavailable {
                    reason: format!("helper response body read failed: {}", e),
                },
                false,
            ));
        }

        let resp: HelperResponse = serde_json::from_slice(&raw.0).map_err(|_| {
            (
                KmsProviderError::ProtocolError {
                    reason: "helper returned malformed or schema-invalid JSON response".to_string(),
                },
                false,
            )
        })?;
        if resp.protocol_version() != HELPER_RPC_PROTOCOL_VERSION {
            return Err((
                KmsProviderError::ProtocolError {
                    reason: format!(
                        "helper protocol_version {} != {}",
                        resp.protocol_version(),
                        HELPER_RPC_PROTOCOL_VERSION
                    ),
                },
                false,
            ));
        }
        if resp.request_id() != expected_req_id {
            return Err((
                KmsProviderError::ProtocolError {
                    reason: format!(
                        "helper request_id mismatch: got {}, expected {}",
                        resp.request_id(),
                        expected_req_id
                    ),
                },
                false,
            ));
        }
        Ok(resp)
    }

    async fn call(&self, op: HelperRequestOp) -> Result<HelperResponse, KmsProviderError> {
        let _permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| KmsProviderError::Overloaded)?;

        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let req = HelperRequest {
            protocol_version: HELPER_RPC_PROTOCOL_VERSION,
            request_id: req_id,
            op,
        };
        // Pre-size single contiguous buffer (4-byte length prefix + JSON payload) so plaintext
        // DEK serialization never reallocates mid-write and Drop zeroizes every byte in place.
        let mut frame = ZeroizeBytes(Vec::with_capacity(4 + 4096));
        frame.0.extend_from_slice(&[0u8; 4]);
        serde_json::to_writer(&mut frame.0, &req).map_err(|_| KmsProviderError::InvalidRequest {
            reason: "failed to serialize helper RPC request",
        })?;
        let payload_len = frame.0.len().saturating_sub(4);
        if payload_len == 0 || payload_len > HELPER_RPC_MAX_FRAME_LEN {
            return Err(KmsProviderError::InvalidRequest {
                reason: "helper RPC request exceeds 64 KiB frame limit",
            });
        }
        frame.0[..4].copy_from_slice(&(payload_len as u32).to_be_bytes());

        let deadline = Instant::now() + self.timeout;
        let run = async {
            let current_gen = self.tls_generation();
            let (mut conn, conn_gen, from_pool) = match self.checkout_pooled(current_gen) {
                Some(c) => (c, current_gen, true),
                None => {
                    let (c, g) = self.connect().await?;
                    (c, g, false)
                }
            };
            match Self::exchange_once(&mut conn, &frame.0, req_id).await {
                Ok(resp) => {
                    self.return_conn(conn, conn_gen);
                    Ok(resp)
                }
                Err((_err, true)) if from_pool => {
                    // Stale idle pooled connection closed before responding: discard and retry
                    // once on a fresh connection within the same overall deadline.
                    drop(conn);
                    let (mut fresh, fresh_gen) = self.connect().await?;
                    match Self::exchange_once(&mut fresh, &frame.0, req_id).await {
                        Ok(resp) => {
                            self.return_conn(fresh, fresh_gen);
                            Ok(resp)
                        }
                        Err((err, _)) => {
                            drop(fresh);
                            Err(err)
                        }
                    }
                }
                Err((err, _)) => {
                    drop(conn);
                    Err(err)
                }
            }
        };

        let remaining = deadline.saturating_duration_since(Instant::now());
        tokio::time::timeout(remaining, run)
            .await
            .map_err(|_| KmsProviderError::Timeout)?
    }
}

fn parse_context_map(context_json: &str) -> Result<BTreeMap<String, String>, KmsProviderError> {
    if context_json.is_empty() {
        return Ok(BTreeMap::new());
    }
    serde_json::from_str::<BTreeMap<String, String>>(context_json).map_err(|_| {
        KmsProviderError::InvalidRequest {
            reason: "invalid SSE-KMS encryption context JSON",
        }
    })
}

fn b64_encode(bytes: &[u8]) -> String {
    crate::bucket_config::base64_encode(bytes)
}

fn b64_decode_strict(s: &str) -> Result<Vec<u8>, KmsProviderError> {
    crate::bucket_config::base64_decode(s).map_err(|_| KmsProviderError::ProtocolError {
        reason: "helper returned invalid base64 field".to_string(),
    })
}

fn map_helper_error(code: HelperErrorCode, message: String, key_id: &str) -> KmsProviderError {
    match code {
        HelperErrorCode::KeyNotFound => KmsProviderError::KeyNotFound,
        HelperErrorCode::KeyRevoked => KmsProviderError::KeyRevoked {
            key_id: key_id.to_string(),
        },
        HelperErrorCode::KeyDisabled => KmsProviderError::KeyDisabled {
            key_id: key_id.to_string(),
        },
        HelperErrorCode::AccessDenied => KmsProviderError::AccessDenied {
            reason: "helper denied KMS key access",
        },
        HelperErrorCode::AuthTagMismatch => KmsProviderError::AuthTagMismatch,
        HelperErrorCode::InvalidRequest => KmsProviderError::InvalidRequest {
            reason: "helper rejected KMS request parameters",
        },
        HelperErrorCode::Unavailable => KmsProviderError::Unavailable { reason: message },
        HelperErrorCode::Timeout => KmsProviderError::Timeout,
        HelperErrorCode::Internal => KmsProviderError::Unavailable { reason: message },
    }
}

#[derive(Serialize)]
struct HelperRequest {
    protocol_version: u32,
    request_id: u64,
    #[serde(flatten)]
    op: HelperRequestOp,
}

#[derive(Serialize)]
#[serde(tag = "op")]
enum HelperRequestOp {
    Health {},
    KeyExists {
        key_id: String,
    },
    WrapDek {
        key_id: String,
        plaintext_dek_b64: String,
        aad_b64: String,
        context: BTreeMap<String, String>,
    },
    UnwrapDek {
        key_id: String,
        key_version: String,
        wrap_iv_b64: String,
        wrapped_dek_b64: String,
        aad_b64: String,
        context: BTreeMap<String, String>,
    },
}

impl Drop for HelperRequestOp {
    fn drop(&mut self) {
        if let HelperRequestOp::WrapDek {
            plaintext_dek_b64, ..
        } = self
        {
            crate::sse::zeroize_string(plaintext_dek_b64);
            plaintext_dek_b64.clear();
        }
    }
}

/// Strictly typed response enum rejecting any unknown fields on any variant (`deny_unknown_fields`).
#[derive(Deserialize)]
#[serde(tag = "op", deny_unknown_fields)]
enum HelperResponse {
    HealthOk {
        protocol_version: u32,
        request_id: u64,
        #[allow(dead_code)]
        backend: String,
    },
    KeyExistsOk {
        protocol_version: u32,
        request_id: u64,
        exists: bool,
    },
    WrapDekOk {
        protocol_version: u32,
        request_id: u64,
        key_version: String,
        wrap_iv_b64: String,
        wrapped_dek_b64: String,
        lease_ttl_secs: u64,
    },
    UnwrapDekOk {
        protocol_version: u32,
        request_id: u64,
        plaintext_dek_b64: String,
        lease_ttl_secs: u64,
    },
    Error {
        protocol_version: u32,
        request_id: u64,
        code: HelperErrorCode,
        message: String,
    },
}

impl HelperResponse {
    fn protocol_version(&self) -> u32 {
        match self {
            Self::HealthOk { protocol_version, .. }
            | Self::KeyExistsOk { protocol_version, .. }
            | Self::WrapDekOk { protocol_version, .. }
            | Self::UnwrapDekOk { protocol_version, .. }
            | Self::Error { protocol_version, .. } => *protocol_version,
        }
    }

    fn request_id(&self) -> u64 {
        match self {
            Self::HealthOk { request_id, .. }
            | Self::KeyExistsOk { request_id, .. }
            | Self::WrapDekOk { request_id, .. }
            | Self::UnwrapDekOk { request_id, .. }
            | Self::Error { request_id, .. } => *request_id,
        }
    }
}

impl Drop for HelperResponse {
    fn drop(&mut self) {
        if let Self::UnwrapDekOk {
            plaintext_dek_b64, ..
        } = self
        {
            crate::sse::zeroize_string(plaintext_dek_b64);
            plaintext_dek_b64.clear();
        }
    }
}

#[derive(Clone, Copy, Deserialize)]
enum HelperErrorCode {
    KeyNotFound,
    KeyRevoked,
    KeyDisabled,
    AccessDenied,
    AuthTagMismatch,
    InvalidRequest,
    Unavailable,
    Timeout,
    Internal,
}

impl SseKmsProvider for HelperRpcKmsProvider {
    fn provider_kind(&self) -> u8 {
        SSE_KMS_PROVIDER_HELPER_RPC
    }

    fn provider_name(&self) -> &'static str {
        "helper-rpc"
    }

    fn key_exists<'a>(&'a self, key_id: &'a str) -> BoxFuture<'a, Result<bool, KmsProviderError>> {
        Box::pin(async move {
            let resp = self
                .call(HelperRequestOp::KeyExists {
                    key_id: key_id.to_string(),
                })
                .await?;
            match &resp {
                HelperResponse::KeyExistsOk { exists, .. } => Ok(*exists),
                HelperResponse::Error { code, message, .. } => {
                    Err(map_helper_error(*code, message.clone(), key_id))
                }
                _ => Err(KmsProviderError::ProtocolError {
                    reason: "unexpected helper response op for KeyExists".to_string(),
                }),
            }
        })
    }

    fn wrap_dek<'a>(
        &'a self,
        key_id: &'a str,
        dek: &'a SseDek,
        aad_digest: &'a [u8; 32],
        context_json: &'a str,
    ) -> BoxFuture<'a, Result<WrappedDekEnvelope, KmsProviderError>> {
        Box::pin(async move {
            let context = parse_context_map(context_json)?;
            let op = HelperRequestOp::WrapDek {
                key_id: key_id.to_string(),
                plaintext_dek_b64: b64_encode(dek.raw_bytes()),
                aad_b64: b64_encode(aad_digest),
                context,
            };
            let resp = self.call(op).await?;
            match &resp {
                HelperResponse::WrapDekOk {
                    key_version,
                    wrap_iv_b64,
                    wrapped_dek_b64,
                    lease_ttl_secs,
                    ..
                } => {
                    if key_version.len() > SSE_KMS_MAX_KEY_VERSION_LEN {
                        return Err(KmsProviderError::ProtocolError {
                            reason: "helper key_version exceeds 256 bytes".to_string(),
                        });
                    }
                    let wrap_iv = b64_decode_strict(wrap_iv_b64)?;
                    if wrap_iv.len() > SSE_KMS_MAX_WRAP_IV_LEN {
                        return Err(KmsProviderError::ProtocolError {
                            reason: "helper wrap_iv exceeds 64 bytes".to_string(),
                        });
                    }
                    let wrapped_dek = b64_decode_strict(wrapped_dek_b64)?;
                    if !(SSE_KMS_MIN_WRAPPED_DEK_LEN..=SSE_KMS_MAX_WRAPPED_DEK_LEN)
                        .contains(&wrapped_dek.len())
                    {
                        return Err(KmsProviderError::ProtocolError {
                            reason: format!(
                                "helper wrapped_dek length {} outside {}..={}",
                                wrapped_dek.len(),
                                SSE_KMS_MIN_WRAPPED_DEK_LEN,
                                SSE_KMS_MAX_WRAPPED_DEK_LEN
                            ),
                        });
                    }
                    Ok(WrappedDekEnvelope {
                        provider_kind: SSE_KMS_PROVIDER_HELPER_RPC,
                        wrap_alg: SSE_KMS_WRAP_ALG_PROVIDER_OPAQUE,
                        key_version: key_version.clone(),
                        wrap_iv,
                        wrapped_dek,
                        lease_ttl_secs: *lease_ttl_secs,
                    })
                }
                HelperResponse::Error { code, message, .. } => {
                    Err(map_helper_error(*code, message.clone(), key_id))
                }
                _ => Err(KmsProviderError::ProtocolError {
                    reason: "unexpected helper response op for WrapDek".to_string(),
                }),
            }
        })
    }

    fn unwrap_dek<'a>(
        &'a self,
        key_id: &'a str,
        key_version: &'a str,
        wrap_alg: u8,
        wrap_iv: &'a [u8],
        wrapped_dek: &'a [u8],
        aad_digest: &'a [u8; 32],
        context_json: &'a str,
    ) -> BoxFuture<'a, Result<(SseDek, u64), KmsProviderError>> {
        Box::pin(async move {
            if wrap_alg != SSE_KMS_WRAP_ALG_PROVIDER_OPAQUE {
                return Err(KmsProviderError::AuthTagMismatch);
            }
            let context = parse_context_map(context_json)?;
            let op = HelperRequestOp::UnwrapDek {
                key_id: key_id.to_string(),
                key_version: key_version.to_string(),
                wrap_iv_b64: b64_encode(wrap_iv),
                wrapped_dek_b64: b64_encode(wrapped_dek),
                aad_b64: b64_encode(aad_digest),
                context,
            };
            let resp = self.call(op).await?;
            match &resp {
                HelperResponse::UnwrapDekOk {
                    plaintext_dek_b64,
                    lease_ttl_secs,
                    ..
                } => {
                    let b64_guard = ZeroizeString(plaintext_dek_b64.clone());
                    let decoded = ZeroizeBytes(b64_decode_strict(&b64_guard.0)?);
                    if decoded.0.len() != 32 {
                        return Err(KmsProviderError::ProtocolError {
                            reason: format!(
                                "helper returned plaintext DEK of {} bytes (expected 32)",
                                decoded.0.len()
                            ),
                        });
                    }
                    let mut raw = [0u8; 32];
                    raw.copy_from_slice(&decoded.0);
                    let dek = SseDek::from_raw(raw);
                    crate::sse::zeroize(&mut raw);
                    Ok((dek, *lease_ttl_secs))
                }
                HelperResponse::Error { code, message, .. } => {
                    Err(map_helper_error(*code, message.clone(), key_id))
                }
                _ => Err(KmsProviderError::ProtocolError {
                    reason: "unexpected helper response op for UnwrapDek".to_string(),
                }),
            }
        })
    }

    fn health_check<'a>(&'a self) -> BoxFuture<'a, Result<(), KmsProviderError>> {
        Box::pin(async move {
            let resp = self.call(HelperRequestOp::Health {}).await?;
            match &resp {
                HelperResponse::HealthOk { .. } => Ok(()),
                HelperResponse::Error { code, message, .. } => {
                    Err(map_helper_error(*code, message.clone(), ""))
                }
                _ => Err(KmsProviderError::ProtocolError {
                    reason: "unexpected helper response op for Health".to_string(),
                }),
            }
        })
    }
}
