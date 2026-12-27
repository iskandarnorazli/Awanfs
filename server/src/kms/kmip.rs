//! Pure-Rust OASIS KMIP 2.1 external KMS/HSM client over TLS 1.3 mTLS (`--sse-kms-provider kmip`, #899).
//!
//! Supported KMIP 2.1 operations (OASIS KMIP 2.1):
//! - `DiscoverVersions` (`0x0000001E`): startup handshake verifying KMIP 2.1 support
//! - `Locate` (`0x00000008`) + `GetAttributes` (`0x0000000B`): resolves active `SymmetricKey` by
//!   `Name` selecting `State == Active` with the latest `ActivationDate`
//! - `Encrypt` (`0x0000001F`) / `Decrypt` (`0x00000020`):
//!   - `aes-gcm` (`wrap_alg = 1`): AES-256-GCM with `RandomIV = true`, `IVLength = 96` (bits),
//!     `TagLength = 16` (bytes), and `AuthenticatedEncryptionAdditionalData = aad_digest[32]`
//!   - `aes-kwp` (`wrap_alg = 2`): RFC 5649 AES-256-KWP wrapping `aad_digest[32] || dek[32]`
//!     (64-byte plaintext -> 72-byte wrapped output), verified in constant time on unwrap.
//!
//! Unwrap always branches on the **stored** `wrap_alg` in `TAG_SSE v3` so operators can switch
//! `--sse-kms-kmip-cipher` across restarts without breaking reads of existing objects.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rustls_pki_types::ServerName;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

use crate::kms::helper_rpc::parse_host_port;
use crate::kms::kmip_ttlv::{
    decode_item, encode_item, parse_frame_header, TtlvItem, BLOCK_CIPHER_MODE_AES_KEY_WRAP_PADDING,
    BLOCK_CIPHER_MODE_GCM, CRYPTO_ALG_AES, NAME_TYPE_UNINTERPRETED_TEXT_STRING,
    OBJECT_TYPE_SYMMETRIC_KEY, OP_DECRYPT, OP_DISCOVER_VERSIONS, OP_ENCRYPT, OP_GET_ATTRIBUTES,
    OP_LOCATE, RESULT_REASON_AUTHENTICATION_NOT_SUCCESSFUL, RESULT_REASON_CRYPTOGRAPHIC_FAILURE,
    RESULT_REASON_FEATURE_NOT_SUPPORTED, RESULT_REASON_GENERAL_FAILURE,
    RESULT_REASON_ILLEGAL_OPERATION, RESULT_REASON_INCOMPATIBLE_CRYPTOGRAPHIC_USAGE_MASK,
    RESULT_REASON_INVALID_FIELD, RESULT_REASON_INVALID_MESSAGE, RESULT_REASON_ITEM_NOT_FOUND,
    RESULT_REASON_MISSING_DATA, RESULT_REASON_NOT_AUTHORISED, RESULT_REASON_OBJECT_ARCHIVED,
    RESULT_REASON_OBJECT_DESTROYED, RESULT_REASON_OBJECT_NOT_FOUND,
    RESULT_REASON_OPERATION_NOT_SUPPORTED, RESULT_REASON_PERMISSION_DENIED,
    RESULT_REASON_WRONG_KEY_LIFECYCLE_STATE, RESULT_STATUS_SUCCESS, STATE_ACTIVE,
    STATE_COMPROMISED, STATE_DEACTIVATED, STATE_DESTROYED, STATE_DESTROYED_COMPROMISED,
    STATE_PRE_ACTIVE, TAG_ACTIVATION_DATE, TAG_ATTRIBUTES, TAG_ATTRIBUTE_REFERENCE,
    TAG_AUTHENTICATED_ENCRYPTION_ADDITIONAL_DATA, TAG_AUTHENTICATED_ENCRYPTION_TAG,
    TAG_BATCH_COUNT, TAG_BATCH_ITEM, TAG_BLOCK_CIPHER_MODE, TAG_CRYPTOGRAPHIC_ALGORITHM,
    TAG_CRYPTOGRAPHIC_PARAMETERS, TAG_DATA, TAG_IV_COUNTER_NONCE, TAG_IV_LENGTH, TAG_NAME,
    TAG_NAME_TYPE, TAG_NAME_VALUE, TAG_OBJECT_TYPE, TAG_OPERATION, TAG_PROTOCOL_VERSION,
    TAG_PROTOCOL_VERSION_MAJOR, TAG_PROTOCOL_VERSION_MINOR, TAG_RANDOM_IV, TAG_REQUEST_HEADER,
    TAG_REQUEST_MESSAGE, TAG_REQUEST_PAYLOAD, TAG_RESPONSE_HEADER, TAG_RESPONSE_MESSAGE,
    TAG_RESPONSE_PAYLOAD, TAG_RESULT_MESSAGE, TAG_RESULT_REASON, TAG_RESULT_STATUS, TAG_STATE,
    TAG_TAG_LENGTH, TAG_UNIQUE_IDENTIFIER,
};
use crate::kms::{BoxFuture, KmsProviderError, SseKmsProvider, WrappedDekEnvelope};
use crate::sse::{
    ct_eq, zeroize, SseDek, ZeroizeBytes, SSE_KMS_KMIP_KWP_WRAPPED_LEN,
    SSE_KMS_MAX_KEY_VERSION_LEN, SSE_KMS_PROVIDER_KMIP_2_1, SSE_KMS_WRAP_ALG_KMIP_AES256_GCM,
    SSE_KMS_WRAP_ALG_KMIP_AES256_KWP_AAD64, SSE_S3_WRAPPED_LEN,
};
use crate::tls::{outbound_mtls_tls13_config, ReloadingCert, ReloadingServerCa};

/// Maximum candidate key versions inspected per `Locate` call.
const MAX_LOCATE_CANDIDATES: usize = 64;

/// KMIP 2.1 DEK wrapping cipher mode (`--sse-kms-kmip-cipher`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KmipCipherMode {
    /// AES-256-GCM with 96-bit HSM-generated IV and 32-byte `aad_digest` AAD (`wrap_alg = 1`).
    #[default]
    AesGcm,
    /// RFC 5649 AES-256-KWP wrapping `aad_digest[32] || dek[32]` into 72 bytes (`wrap_alg = 2`).
    AesKwp,
}

impl KmipCipherMode {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim() {
            "aes-gcm" => Ok(Self::AesGcm),
            "aes-kwp" => Ok(Self::AesKwp),
            other => Err(format!(
                "--sse-kms-kmip-cipher must be aes-gcm or aes-kwp, got {:?}",
                other
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::AesGcm => "aes-gcm",
            Self::AesKwp => "aes-kwp",
        }
    }
}

/// Configuration for [`Kmip21KmsProvider`].
#[derive(Clone)]
pub struct Kmip21Config {
    pub host: String,
    pub port: u16,
    pub server_name: String,
    pub cipher: KmipCipherMode,
    pub timeout: Duration,
    pub max_concurrency: usize,
    pub tls_cert: Arc<ReloadingCert>,
    pub tls_ca: Arc<ReloadingServerCa>,
    /// Default cache lease TTL ceiling passed to `DekLeaseCache` on unwrap (`0` if caching off).
    pub default_lease_ttl_secs: u64,
}

/// Parses `--sse-kms-endpoint` for `--sse-kms-provider kmip` (`<host>:<port>` or `mtls://<host>:<port>`).
pub fn parse_kmip_endpoint(
    raw: &str,
    tls_server_name: Option<&str>,
) -> Result<(String, u16, String), String> {
    let trimmed = raw.trim();
    if trimmed.starts_with("tcp://")
        || trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || trimmed.starts_with("unix://")
        || trimmed.starts_with("pipe://")
    {
        return Err(format!(
            "--sse-kms-endpoint for kmip must be <host>:<port> (TLS 1.3 mTLS only), got {:?}",
            raw
        ));
    }
    let stripped = trimmed.strip_prefix("mtls://").unwrap_or(trimmed);
    let (host, port) = parse_host_port(stripped)?;
    let server_name = tls_server_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&host)
        .to_string();
    ServerName::try_from(server_name.clone())
        .map_err(|_| format!("invalid TLS server name {:?} for kmip", server_name))?;
    Ok((host, port, server_name))
}

struct KmipConn {
    stream: TlsStream<TcpStream>,
}

/// Pure-Rust OASIS KMIP 2.1 external KMS/HSM provider (`provider_kind = 2`, #899).
pub struct Kmip21KmsProvider {
    host: String,
    port: u16,
    server_name: String,
    cipher: KmipCipherMode,
    timeout: Duration,
    max_concurrency: usize,
    default_lease_ttl_secs: u64,
    permits: Arc<Semaphore>,
    pool: Mutex<Vec<(KmipConn, u64)>>,
    tls_connector: TlsConnector,
    tls_cert: Arc<ReloadingCert>,
    tls_ca: Arc<ReloadingServerCa>,
}

impl Kmip21KmsProvider {
    pub fn new(cfg: Kmip21Config) -> Result<Self, String> {
        if cfg.max_concurrency == 0 || cfg.max_concurrency > 1024 {
            return Err(format!(
                "kmip max_concurrency must be 1..=1024, got {}",
                cfg.max_concurrency
            ));
        }
        if cfg.timeout.is_zero() {
            return Err("kmip timeout must be greater than zero".to_string());
        }
        ServerName::try_from(cfg.server_name.clone())
            .map_err(|_| format!("invalid TLS server name {:?} for kmip", cfg.server_name))?;
        let tls_cfg = outbound_mtls_tls13_config(Arc::clone(&cfg.tls_cert), Arc::clone(&cfg.tls_ca))?;
        Ok(Self {
            host: cfg.host,
            port: cfg.port,
            server_name: cfg.server_name,
            cipher: cfg.cipher,
            timeout: cfg.timeout,
            max_concurrency: cfg.max_concurrency,
            default_lease_ttl_secs: cfg.default_lease_ttl_secs,
            permits: Arc::new(Semaphore::new(cfg.max_concurrency)),
            pool: Mutex::new(Vec::new()),
            tls_connector: TlsConnector::from(tls_cfg),
            tls_cert: cfg.tls_cert,
            tls_ca: cfg.tls_ca,
        })
    }

    fn tls_generation(&self) -> u64 {
        self.tls_cert
            .generation()
            .wrapping_add(self.tls_ca.generation())
    }

    fn checkout_pooled(&self, current_gen: u64) -> Option<KmipConn> {
        let mut pool = self.pool.lock();
        while let Some((conn, gen)) = pool.pop() {
            if gen == current_gen {
                return Some(conn);
            }
            drop(conn);
        }
        None
    }

    async fn connect(&self) -> Result<(KmipConn, u64), KmsProviderError> {
        let gen = self.tls_generation();
        let tcp = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(|e| KmsProviderError::Unavailable {
                reason: format!("kmip tcp connect {}:{}: {}", self.host, self.port, e),
            })?;
        let _ = tcp.set_nodelay(true);
        let sni = ServerName::try_from(self.server_name.clone()).map_err(|_| {
            KmsProviderError::InvalidRequest {
                reason: "invalid KMIP TLS server name",
            }
        })?;
        let stream = self.tls_connector.connect(sni, tcp).await.map_err(|e| {
            KmsProviderError::Unavailable {
                reason: format!("kmip TLS 1.3 mTLS handshake failed: {}", e),
            }
        })?;
        Ok((KmipConn { stream }, gen))
    }

    fn return_conn(&self, conn: KmipConn, gen: u64) {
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
        conn: &mut KmipConn,
        req_bytes: &[u8],
    ) -> Result<TtlvItem, (KmsProviderError, bool)> {
        if let Err(e) = conn.stream.write_all(req_bytes).await {
            let stale = matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
            );
            return Err((
                KmsProviderError::Unavailable {
                    reason: format!("kmip write failed: {}", e),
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
                    reason: format!("kmip flush failed: {}", e),
                },
                stale,
            ));
        }

        let mut hdr = [0u8; 8];
        if let Err(e) = conn.stream.read_exact(&mut hdr).await {
            let stale = matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
            );
            return Err((
                KmsProviderError::Unavailable {
                    reason: format!("kmip response header read failed: {}", e),
                },
                stale,
            ));
        }
        let (tag, _ty, total_len) = parse_frame_header(&hdr).map_err(|e| {
            (
                KmsProviderError::ProtocolError {
                    reason: format!("kmip invalid response header: {}", e),
                },
                false,
            )
        })?;
        if tag != TAG_RESPONSE_MESSAGE {
            return Err((
                KmsProviderError::ProtocolError {
                    reason: format!("kmip unexpected root tag 0x{:06x}", tag),
                },
                false,
            ));
        }
        let mut raw = ZeroizeBytes(vec![0u8; total_len]);
        raw.0[..8].copy_from_slice(&hdr);
        if total_len > 8 {
            if let Err(e) = conn.stream.read_exact(&mut raw.0[8..]).await {
                return Err((
                    KmsProviderError::Unavailable {
                        reason: format!("kmip response body read failed: {}", e),
                    },
                    false,
                ));
            }
        }
        let item = decode_item(&raw.0).map_err(|e| {
            (
                KmsProviderError::ProtocolError {
                    reason: format!("kmip TTLV decode failed: {}", e),
                },
                false,
            )
        })?;
        Ok(item)
    }

    async fn send_op(
        &self,
        op: u32,
        payload_fields: Vec<TtlvItem>,
        key_id_for_err: &str,
    ) -> Result<TtlvItem, KmsProviderError> {
        let deadline = Instant::now() + self.timeout;
        self.send_op_deadline(op, payload_fields, key_id_for_err, deadline)
            .await
            .map_err(|e| e.into_provider_error(key_id_for_err))
    }

    async fn send_op_deadline(
        &self,
        op: u32,
        payload_fields: Vec<TtlvItem>,
        _key_id_for_err: &str,
        deadline: Instant,
    ) -> Result<TtlvItem, KmipOpError> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(KmipOpError::Other(KmsProviderError::Timeout));
        }
        let _permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| KmipOpError::Other(KmsProviderError::Overloaded))?;

        let req = build_kmip21_request(op, payload_fields);
        // Pre-size wire buffer to 1024 bytes so OP_ENCRYPT (containing 32-64B plaintext DEK)
        // never reallocates mid-encode and leaves zero plaintext copies on the heap.
        let mut wire = ZeroizeBytes(Vec::with_capacity(1024));
        encode_item(&req, &mut wire.0).map_err(|e| {
            KmipOpError::Other(KmsProviderError::ProtocolError {
                reason: format!("kmip TTLV encode failed: {}", e),
            })
        })?;

        let run = async {
            let current_gen = self.tls_generation();
            let (mut conn, conn_gen, from_pool) = match self.checkout_pooled(current_gen) {
                Some(c) => (c, current_gen, true),
                None => {
                    let (c, g) = self.connect().await?;
                    (c, g, false)
                }
            };
            match Self::exchange_once(&mut conn, &wire.0).await {
                Ok(resp) => {
                    self.return_conn(conn, conn_gen);
                    Ok(resp)
                }
                Err((_err, true)) if from_pool => {
                    drop(conn);
                    let (mut fresh, fresh_gen) = self.connect().await?;
                    match Self::exchange_once(&mut fresh, &wire.0).await {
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
        if remaining.is_zero() {
            return Err(KmipOpError::Other(KmsProviderError::Timeout));
        }
        let resp = tokio::time::timeout(remaining, run)
            .await
            .map_err(|_| KmipOpError::Other(KmsProviderError::Timeout))?
            .map_err(KmipOpError::Other)?;
        parse_single_batch_response(resp, op)
    }

    /// Queries `GetAttributes(TAG_STATE)` on `uid` when `OP_ENCRYPT` or `OP_DECRYPT` returns a
    /// lifecycle or ambiguous failure reason so revoked/destroyed/pre-active keys reliably trigger
    /// `KeyRevoked`/`KeyDisabled` (purging `DekLeaseCache`), while `Active` keys with wrong AAD
    /// or usage-mask return `AuthTagMismatch`/`AccessDenied` without falsely revoking the key.
    async fn disambiguate_crypto_failure(
        &self,
        uid: &str,
        key_id: &str,
        err: KmipOpError,
        deadline: Instant,
    ) -> KmsProviderError {
        let KmipOpError::KmipFailed { reason, msg } = err else {
            return err.into_provider_error(key_id);
        };
        let needs_state_probe = matches!(
            reason,
            RESULT_REASON_WRONG_KEY_LIFECYCLE_STATE
                | RESULT_REASON_OBJECT_DESTROYED
                | RESULT_REASON_OBJECT_ARCHIVED
                | RESULT_REASON_ILLEGAL_OPERATION
                | RESULT_REASON_PERMISSION_DENIED
                | RESULT_REASON_NOT_AUTHORISED
                | RESULT_REASON_CRYPTOGRAPHIC_FAILURE
                | RESULT_REASON_GENERAL_FAILURE
        );
        if needs_state_probe {
            let attr_req = vec![
                TtlvItem::text(TAG_UNIQUE_IDENTIFIER, uid),
                TtlvItem::enumeration(TAG_ATTRIBUTE_REFERENCE, TAG_STATE),
            ];
            match self
                .send_op_deadline(OP_GET_ATTRIBUTES, attr_req, key_id, deadline)
                .await
            {
                Ok(attrs_resp) => {
                    let (state_opt, _) = extract_state_and_activation_date(&attrs_resp);
                    match state_opt {
                        Some(
                            STATE_DEACTIVATED
                            | STATE_COMPROMISED
                            | STATE_DESTROYED
                            | STATE_DESTROYED_COMPROMISED,
                        ) => {
                            return KmsProviderError::KeyRevoked {
                                key_id: key_id.to_string(),
                            };
                        }
                        Some(STATE_PRE_ACTIVE) => {
                            return KmsProviderError::KeyDisabled {
                                key_id: key_id.to_string(),
                            };
                        }
                        Some(STATE_ACTIVE) => {
                            return match reason {
                                RESULT_REASON_CRYPTOGRAPHIC_FAILURE => {
                                    KmsProviderError::AuthTagMismatch
                                }
                                RESULT_REASON_PERMISSION_DENIED
                                | RESULT_REASON_NOT_AUTHORISED
                                | RESULT_REASON_ILLEGAL_OPERATION
                                | RESULT_REASON_INCOMPATIBLE_CRYPTOGRAPHIC_USAGE_MASK => {
                                    KmsProviderError::AccessDenied {
                                        reason: "KMIP server denied cryptographic operation on active key",
                                    }
                                }
                                RESULT_REASON_WRONG_KEY_LIFECYCLE_STATE => {
                                    KmsProviderError::KeyDisabled {
                                        key_id: key_id.to_string(),
                                    }
                                }
                                RESULT_REASON_OBJECT_DESTROYED | RESULT_REASON_OBJECT_ARCHIVED => {
                                    KmsProviderError::KeyRevoked {
                                        key_id: key_id.to_string(),
                                    }
                                }
                                _ => map_kmip_result_reason(reason, &msg, key_id),
                            };
                        }
                        _ => {}
                    }
                }
                Err(KmipOpError::KmipFailed {
                    reason: RESULT_REASON_ITEM_NOT_FOUND | RESULT_REASON_OBJECT_NOT_FOUND,
                    ..
                }) => {
                    return KmsProviderError::KeyNotFound;
                }
                Err(KmipOpError::KmipFailed {
                    reason: RESULT_REASON_OBJECT_DESTROYED | RESULT_REASON_OBJECT_ARCHIVED,
                    ..
                }) => {
                    return KmsProviderError::KeyRevoked {
                        key_id: key_id.to_string(),
                    };
                }
                Err(_) => {}
            }
        }
        map_kmip_result_reason(reason, &msg, key_id)
    }

    /// Resolves the active KMIP `UniqueIdentifier` for logical `key_id` via `Locate` + `GetAttributes`
    /// within a single shared wall-clock `deadline`.
    async fn resolve_active_key_deadline(
        &self,
        key_id: &str,
        deadline: Instant,
    ) -> Result<String, KmsProviderError> {
        let locate_payload = vec![TtlvItem::structure(
            TAG_ATTRIBUTES,
            vec![
                TtlvItem::enumeration(TAG_OBJECT_TYPE, OBJECT_TYPE_SYMMETRIC_KEY),
                TtlvItem::structure(
                    TAG_NAME,
                    vec![
                        TtlvItem::text(TAG_NAME_VALUE, key_id),
                        TtlvItem::enumeration(TAG_NAME_TYPE, NAME_TYPE_UNINTERPRETED_TEXT_STRING),
                    ],
                ),
            ],
        )];
        let located = self
            .send_op_deadline(OP_LOCATE, locate_payload, key_id, deadline)
            .await
            .map_err(|e| e.into_provider_error(key_id))?;
        let candidates: Vec<String> = located
            .find_all(TAG_UNIQUE_IDENTIFIER)
            .filter_map(|item| item.as_text())
            .filter(|uid| !uid.is_empty() && uid.len() <= SSE_KMS_MAX_KEY_VERSION_LEN)
            .map(str::to_string)
            .take(MAX_LOCATE_CANDIDATES)
            .collect();
        if candidates.is_empty() {
            return Err(KmsProviderError::KeyNotFound);
        }

        let mut best_active: Option<(i64, String)> = None;
        let mut saw_pre_active = false;
        let mut saw_revoked = false;
        let mut saw_access_denied = false;

        for uid in candidates {
            let attr_req = vec![
                TtlvItem::text(TAG_UNIQUE_IDENTIFIER, uid.clone()),
                TtlvItem::enumeration(TAG_ATTRIBUTE_REFERENCE, TAG_STATE),
                TtlvItem::enumeration(TAG_ATTRIBUTE_REFERENCE, TAG_ACTIVATION_DATE),
            ];
            let attrs_resp = match self
                .send_op_deadline(OP_GET_ATTRIBUTES, attr_req, key_id, deadline)
                .await
            {
                Ok(resp) => resp,
                Err(KmipOpError::KmipFailed {
                    reason:
                        RESULT_REASON_OBJECT_ARCHIVED
                        | RESULT_REASON_OBJECT_DESTROYED
                        | RESULT_REASON_WRONG_KEY_LIFECYCLE_STATE,
                    ..
                }) => {
                    // Older rotated candidate is archived/destroyed: keep scanning for an Active one.
                    saw_revoked = true;
                    continue;
                }
                Err(KmipOpError::KmipFailed {
                    reason: RESULT_REASON_ITEM_NOT_FOUND | RESULT_REASON_OBJECT_NOT_FOUND,
                    ..
                }) => {
                    continue;
                }
                Err(KmipOpError::KmipFailed {
                    reason: RESULT_REASON_PERMISSION_DENIED | RESULT_REASON_NOT_AUTHORISED,
                    ..
                }) => {
                    saw_access_denied = true;
                    continue;
                }
                Err(e) => return Err(e.into_provider_error(key_id)),
            };
            let (state_opt, act_date) = extract_state_and_activation_date(&attrs_resp);
            match state_opt {
                Some(STATE_ACTIVE) => {
                    let candidate = (act_date.unwrap_or(0), uid);
                    let replace = match &best_active {
                        None => true,
                        Some((best_ts, best_uid)) => {
                            candidate.0 > *best_ts
                                || (candidate.0 == *best_ts && candidate.1 > *best_uid)
                        }
                    };
                    if replace {
                        best_active = Some(candidate);
                    }
                }
                Some(STATE_PRE_ACTIVE) => saw_pre_active = true,
                Some(
                    STATE_DEACTIVATED
                    | STATE_COMPROMISED
                    | STATE_DESTROYED
                    | STATE_DESTROYED_COMPROMISED,
                ) => saw_revoked = true,
                _ => {}
            }
        }

        if let Some((_, active_uid)) = best_active {
            return Ok(active_uid);
        }
        if saw_revoked {
            return Err(KmsProviderError::KeyRevoked {
                key_id: key_id.to_string(),
            });
        }
        if saw_pre_active {
            return Err(KmsProviderError::KeyDisabled {
                key_id: key_id.to_string(),
            });
        }
        if saw_access_denied {
            return Err(KmsProviderError::AccessDenied {
                reason: "KMIP server denied GetAttributes on all candidate keys",
            });
        }
        Err(KmsProviderError::KeyNotFound)
    }
}

enum KmipOpError {
    KmipFailed { reason: u32, msg: String },
    Other(KmsProviderError),
}

impl KmipOpError {
    fn into_provider_error(self, key_id: &str) -> KmsProviderError {
        match self {
            Self::KmipFailed { reason, msg } => map_kmip_result_reason(reason, &msg, key_id),
            Self::Other(e) => e,
        }
    }
}

fn build_kmip21_request(op: u32, payload_fields: Vec<TtlvItem>) -> TtlvItem {
    TtlvItem::structure(
        TAG_REQUEST_MESSAGE,
        vec![
            TtlvItem::structure(
                TAG_REQUEST_HEADER,
                vec![
                    TtlvItem::structure(
                        TAG_PROTOCOL_VERSION,
                        vec![
                            TtlvItem::integer(TAG_PROTOCOL_VERSION_MAJOR, 2),
                            TtlvItem::integer(TAG_PROTOCOL_VERSION_MINOR, 1),
                        ],
                    ),
                    TtlvItem::integer(TAG_BATCH_COUNT, 1),
                ],
            ),
            TtlvItem::structure(
                TAG_BATCH_ITEM,
                vec![
                    TtlvItem::enumeration(TAG_OPERATION, op),
                    TtlvItem::structure(TAG_REQUEST_PAYLOAD, payload_fields),
                ],
            ),
        ],
    )
}

fn parse_single_batch_response(resp: TtlvItem, expected_op: u32) -> Result<TtlvItem, KmipOpError> {
    if resp.tag != TAG_RESPONSE_MESSAGE {
        return Err(KmipOpError::Other(KmsProviderError::ProtocolError {
            reason: format!("expected ResponseMessage, got 0x{:06x}", resp.tag),
        }));
    }
    let header = resp.find(TAG_RESPONSE_HEADER).ok_or_else(|| {
        KmipOpError::Other(KmsProviderError::ProtocolError {
            reason: "KMIP ResponseMessage missing ResponseHeader".to_string(),
        })
    })?;
    let batch_count = header
        .find(TAG_BATCH_COUNT)
        .and_then(TtlvItem::as_i32)
        .ok_or_else(|| {
            KmipOpError::Other(KmsProviderError::ProtocolError {
                reason: "KMIP ResponseHeader missing BatchCount".to_string(),
            })
        })?;
    if batch_count != 1 {
        return Err(KmipOpError::Other(KmsProviderError::ProtocolError {
            reason: format!("expected KMIP BatchCount == 1, got {}", batch_count),
        }));
    }
    let batch_items: Vec<&TtlvItem> = resp.find_all(TAG_BATCH_ITEM).collect();
    if batch_items.len() != 1 {
        return Err(KmipOpError::Other(KmsProviderError::ProtocolError {
            reason: format!(
                "expected exactly 1 KMIP BatchItem, got {}",
                batch_items.len()
            ),
        }));
    }
    let batch = batch_items[0];
    let status = batch
        .find(TAG_RESULT_STATUS)
        .and_then(TtlvItem::as_enum)
        .ok_or_else(|| {
            KmipOpError::Other(KmsProviderError::ProtocolError {
                reason: "KMIP BatchItem missing ResultStatus".to_string(),
            })
        })?;
    let op_opt = batch.find(TAG_OPERATION).and_then(TtlvItem::as_enum);
    if status != RESULT_STATUS_SUCCESS {
        if let Some(op) = op_opt {
            if op != expected_op {
                return Err(KmipOpError::Other(KmsProviderError::ProtocolError {
                    reason: format!(
                        "KMIP error response operation 0x{:08x} != expected 0x{:08x}",
                        op, expected_op
                    ),
                }));
            }
        }
        let reason = batch
            .find(TAG_RESULT_REASON)
            .and_then(TtlvItem::as_enum)
            .unwrap_or(0);
        let msg = batch
            .find(TAG_RESULT_MESSAGE)
            .and_then(TtlvItem::as_text)
            .unwrap_or("KMIP operation failed")
            .to_string();
        return Err(KmipOpError::KmipFailed { reason, msg });
    }
    match op_opt {
        Some(op) if op == expected_op => {}
        Some(op) => {
            return Err(KmipOpError::Other(KmsProviderError::ProtocolError {
                reason: format!(
                    "KMIP response operation 0x{:08x} != expected 0x{:08x}",
                    op, expected_op
                ),
            }));
        }
        None => {
            return Err(KmipOpError::Other(KmsProviderError::ProtocolError {
                reason: "KMIP success BatchItem missing Operation".to_string(),
            }));
        }
    }
    Ok(batch
        .find(TAG_RESPONSE_PAYLOAD)
        .cloned()
        .unwrap_or_else(|| TtlvItem::structure(TAG_RESPONSE_PAYLOAD, vec![])))
}

fn map_kmip_result_reason(reason: u32, msg: &str, key_id: &str) -> KmsProviderError {
    match reason {
        RESULT_REASON_ITEM_NOT_FOUND | RESULT_REASON_OBJECT_NOT_FOUND => {
            KmsProviderError::KeyNotFound
        }
        RESULT_REASON_CRYPTOGRAPHIC_FAILURE => KmsProviderError::AuthTagMismatch,
        RESULT_REASON_PERMISSION_DENIED
        | RESULT_REASON_NOT_AUTHORISED
        | RESULT_REASON_AUTHENTICATION_NOT_SUCCESSFUL
        | RESULT_REASON_INCOMPATIBLE_CRYPTOGRAPHIC_USAGE_MASK => KmsProviderError::AccessDenied {
            reason: "KMIP server denied permission, usage mask, or client authentication",
        },
        RESULT_REASON_OBJECT_DESTROYED
        | RESULT_REASON_OBJECT_ARCHIVED
        | RESULT_REASON_ILLEGAL_OPERATION => KmsProviderError::KeyRevoked {
            key_id: key_id.to_string(),
        },
        RESULT_REASON_WRONG_KEY_LIFECYCLE_STATE => KmsProviderError::KeyDisabled {
            key_id: key_id.to_string(),
        },
        RESULT_REASON_INVALID_MESSAGE
        | RESULT_REASON_INVALID_FIELD
        | RESULT_REASON_MISSING_DATA
        | RESULT_REASON_OPERATION_NOT_SUPPORTED
        | RESULT_REASON_FEATURE_NOT_SUPPORTED => KmsProviderError::ProtocolError {
            reason: format!("KMIP error reason 0x{:08x}: {}", reason, msg),
        },
        // Includes RESULT_REASON_GENERAL_FAILURE and any unrecognized vendor reason.
        _ => KmsProviderError::Unavailable {
            reason: format!("KMIP error reason 0x{:08x}: {}", reason, msg),
        },
    }
}

fn extract_state_and_activation_date(payload: &TtlvItem) -> (Option<u32>, Option<i64>) {
    let mut state = None;
    let mut act_date = None;
    let scan = |items: &[TtlvItem], state: &mut Option<u32>, act: &mut Option<i64>| {
        for item in items {
            match item.tag {
                TAG_STATE => {
                    if let Some(v) = item.as_enum() {
                        *state = Some(v);
                    }
                }
                TAG_ACTIVATION_DATE => {
                    if let Some(v) = item.as_datetime() {
                        *act = Some(v);
                    }
                }
                _ => {}
            }
        }
    };
    if let Some(attrs) = payload.find(TAG_ATTRIBUTES).and_then(TtlvItem::children) {
        scan(attrs, &mut state, &mut act_date);
    }
    if let Some(children) = payload.children() {
        scan(children, &mut state, &mut act_date);
    }
    (state, act_date)
}

impl SseKmsProvider for Kmip21KmsProvider {
    fn provider_kind(&self) -> u8 {
        SSE_KMS_PROVIDER_KMIP_2_1
    }

    fn provider_name(&self) -> &'static str {
        "kmip"
    }

    fn key_exists<'a>(&'a self, key_id: &'a str) -> BoxFuture<'a, Result<bool, KmsProviderError>> {
        Box::pin(async move {
            let deadline = Instant::now() + self.timeout;
            match self.resolve_active_key_deadline(key_id, deadline).await {
                Ok(_) => Ok(true),
                Err(KmsProviderError::KeyNotFound) => Ok(false),
                Err(e) => Err(e),
            }
        })
    }

    fn wrap_dek<'a>(
        &'a self,
        key_id: &'a str,
        dek: &'a SseDek,
        aad_digest: &'a [u8; 32],
        _context_json: &'a str,
    ) -> BoxFuture<'a, Result<WrappedDekEnvelope, KmsProviderError>> {
        Box::pin(async move {
            let deadline = Instant::now() + self.timeout;
            let active_uid = self.resolve_active_key_deadline(key_id, deadline).await?;
            match self.cipher {
                KmipCipherMode::AesGcm => {
                    let payload = vec![
                        TtlvItem::text(TAG_UNIQUE_IDENTIFIER, active_uid.clone()),
                        TtlvItem::structure(
                            TAG_CRYPTOGRAPHIC_PARAMETERS,
                            vec![
                                TtlvItem::enumeration(TAG_BLOCK_CIPHER_MODE, BLOCK_CIPHER_MODE_GCM),
                                TtlvItem::enumeration(TAG_CRYPTOGRAPHIC_ALGORITHM, CRYPTO_ALG_AES),
                                TtlvItem::boolean(TAG_RANDOM_IV, true),
                                // KMIP 2.1 §4.16: IVLength is in bits (96), TagLength is in bytes (16).
                                TtlvItem::integer(TAG_IV_LENGTH, 96),
                                TtlvItem::integer(TAG_TAG_LENGTH, 16),
                            ],
                        ),
                        TtlvItem::bytes(TAG_DATA, dek.raw_bytes().to_vec()),
                        TtlvItem::bytes(
                            TAG_AUTHENTICATED_ENCRYPTION_ADDITIONAL_DATA,
                            aad_digest.to_vec(),
                        ),
                    ];
                    let resp = match self
                        .send_op_deadline(OP_ENCRYPT, payload, key_id, deadline)
                        .await
                    {
                        Ok(r) => r,
                        Err(err) => {
                            return Err(self
                                .disambiguate_crypto_failure(&active_uid, key_id, err, deadline)
                                .await);
                        }
                    };
                    let ct = resp
                        .find(TAG_DATA)
                        .and_then(TtlvItem::as_bytes)
                        .ok_or_else(|| KmsProviderError::ProtocolError {
                            reason: "KMIP Encrypt (GCM) missing Data".to_string(),
                        })?;
                    let tag = resp
                        .find(TAG_AUTHENTICATED_ENCRYPTION_TAG)
                        .and_then(TtlvItem::as_bytes)
                        .ok_or_else(|| KmsProviderError::ProtocolError {
                            reason: "KMIP Encrypt (GCM) missing AuthenticatedEncryptionTag"
                                .to_string(),
                        })?;
                    let iv = resp
                        .find(TAG_IV_COUNTER_NONCE)
                        .and_then(TtlvItem::as_bytes)
                        .ok_or_else(|| KmsProviderError::ProtocolError {
                            reason: "KMIP Encrypt (GCM) missing IVCounterNonce".to_string(),
                        })?;
                    if ct.len() != 32 || tag.len() != 16 || iv.len() != 12 {
                        return Err(KmsProviderError::ProtocolError {
                            reason: format!(
                                "KMIP Encrypt (GCM) returned unexpected lengths ct={}, tag={}, iv={}",
                                ct.len(),
                                tag.len(),
                                iv.len()
                            ),
                        });
                    }
                    let mut wrapped = Vec::with_capacity(SSE_S3_WRAPPED_LEN);
                    wrapped.extend_from_slice(ct);
                    wrapped.extend_from_slice(tag);
                    Ok(WrappedDekEnvelope {
                        provider_kind: SSE_KMS_PROVIDER_KMIP_2_1,
                        wrap_alg: SSE_KMS_WRAP_ALG_KMIP_AES256_GCM,
                        key_version: active_uid,
                        wrap_iv: iv.to_vec(),
                        wrapped_dek: wrapped,
                        lease_ttl_secs: self.default_lease_ttl_secs,
                    })
                }
                KmipCipherMode::AesKwp => {
                    let mut plain64 = ZeroizeBytes(Vec::with_capacity(64));
                    plain64.0.extend_from_slice(aad_digest);
                    plain64.0.extend_from_slice(dek.raw_bytes());
                    let payload = vec![
                        TtlvItem::text(TAG_UNIQUE_IDENTIFIER, active_uid.clone()),
                        TtlvItem::structure(
                            TAG_CRYPTOGRAPHIC_PARAMETERS,
                            vec![
                                TtlvItem::enumeration(
                                    TAG_BLOCK_CIPHER_MODE,
                                    BLOCK_CIPHER_MODE_AES_KEY_WRAP_PADDING,
                                ),
                                TtlvItem::enumeration(TAG_CRYPTOGRAPHIC_ALGORITHM, CRYPTO_ALG_AES),
                            ],
                        ),
                        TtlvItem::bytes(TAG_DATA, std::mem::take(&mut plain64.0)),
                    ];
                    let resp = match self
                        .send_op_deadline(OP_ENCRYPT, payload, key_id, deadline)
                        .await
                    {
                        Ok(r) => r,
                        Err(err) => {
                            return Err(self
                                .disambiguate_crypto_failure(&active_uid, key_id, err, deadline)
                                .await);
                        }
                    };
                    let wrapped = resp
                        .find(TAG_DATA)
                        .and_then(TtlvItem::as_bytes)
                        .ok_or_else(|| KmsProviderError::ProtocolError {
                            reason: "KMIP Encrypt (KWP) missing Data".to_string(),
                        })?;
                    if wrapped.len() != SSE_KMS_KMIP_KWP_WRAPPED_LEN {
                        return Err(KmsProviderError::ProtocolError {
                            reason: format!(
                                "KMIP Encrypt (KWP) returned {} bytes (expected {})",
                                wrapped.len(),
                                SSE_KMS_KMIP_KWP_WRAPPED_LEN
                            ),
                        });
                    }
                    Ok(WrappedDekEnvelope {
                        provider_kind: SSE_KMS_PROVIDER_KMIP_2_1,
                        wrap_alg: SSE_KMS_WRAP_ALG_KMIP_AES256_KWP_AAD64,
                        key_version: active_uid,
                        wrap_iv: Vec::new(),
                        wrapped_dek: wrapped.to_vec(),
                        lease_ttl_secs: self.default_lease_ttl_secs,
                    })
                }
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
        _context_json: &'a str,
    ) -> BoxFuture<'a, Result<(SseDek, u64), KmsProviderError>> {
        Box::pin(async move {
            // KMIP 2.1 objects always persist the HSM UniqueIdentifier in `key_version`.
            // Refuse tampered empty `key_version` fail-closed instead of substituting `key_id`.
            if key_version.is_empty() || key_version.len() > SSE_KMS_MAX_KEY_VERSION_LEN {
                return Err(KmsProviderError::AuthTagMismatch);
            }
            let uid = key_version;
            let deadline = Instant::now() + self.timeout;
            match wrap_alg {
                SSE_KMS_WRAP_ALG_KMIP_AES256_GCM => {
                    if wrap_iv.len() != 12 || wrapped_dek.len() != SSE_S3_WRAPPED_LEN {
                        return Err(KmsProviderError::AuthTagMismatch);
                    }
                    let (ct, tag) = wrapped_dek.split_at(32);
                    let payload = vec![
                        TtlvItem::text(TAG_UNIQUE_IDENTIFIER, uid),
                        TtlvItem::structure(
                            TAG_CRYPTOGRAPHIC_PARAMETERS,
                            vec![
                                TtlvItem::enumeration(TAG_BLOCK_CIPHER_MODE, BLOCK_CIPHER_MODE_GCM),
                                TtlvItem::enumeration(TAG_CRYPTOGRAPHIC_ALGORITHM, CRYPTO_ALG_AES),
                                TtlvItem::integer(TAG_IV_LENGTH, 96),
                                TtlvItem::integer(TAG_TAG_LENGTH, 16),
                            ],
                        ),
                        TtlvItem::bytes(TAG_DATA, ct.to_vec()),
                        TtlvItem::bytes(TAG_IV_COUNTER_NONCE, wrap_iv.to_vec()),
                        TtlvItem::bytes(
                            TAG_AUTHENTICATED_ENCRYPTION_ADDITIONAL_DATA,
                            aad_digest.to_vec(),
                        ),
                        TtlvItem::bytes(TAG_AUTHENTICATED_ENCRYPTION_TAG, tag.to_vec()),
                    ];
                    let resp = match self
                        .send_op_deadline(OP_DECRYPT, payload, key_id, deadline)
                        .await
                    {
                        Ok(r) => r,
                        Err(err) => {
                            return Err(self
                                .disambiguate_crypto_failure(uid, key_id, err, deadline)
                                .await);
                        }
                    };
                    let plain = resp
                        .find(TAG_DATA)
                        .and_then(TtlvItem::as_bytes)
                        .ok_or_else(|| KmsProviderError::ProtocolError {
                            reason: "KMIP Decrypt (GCM) missing Data".to_string(),
                        })?;
                    if plain.len() != 32 {
                        return Err(KmsProviderError::ProtocolError {
                            reason: format!(
                                "KMIP Decrypt (GCM) returned {} bytes (expected 32)",
                                plain.len()
                            ),
                        });
                    }
                    let mut raw = [0u8; 32];
                    raw.copy_from_slice(plain);
                    let dek = SseDek::from_raw(raw);
                    zeroize(&mut raw);
                    Ok((dek, self.default_lease_ttl_secs))
                }
                SSE_KMS_WRAP_ALG_KMIP_AES256_KWP_AAD64 => {
                    if !wrap_iv.is_empty() || wrapped_dek.len() != SSE_KMS_KMIP_KWP_WRAPPED_LEN {
                        return Err(KmsProviderError::AuthTagMismatch);
                    }
                    let payload = vec![
                        TtlvItem::text(TAG_UNIQUE_IDENTIFIER, uid),
                        TtlvItem::structure(
                            TAG_CRYPTOGRAPHIC_PARAMETERS,
                            vec![
                                TtlvItem::enumeration(
                                    TAG_BLOCK_CIPHER_MODE,
                                    BLOCK_CIPHER_MODE_AES_KEY_WRAP_PADDING,
                                ),
                                TtlvItem::enumeration(TAG_CRYPTOGRAPHIC_ALGORITHM, CRYPTO_ALG_AES),
                            ],
                        ),
                        TtlvItem::bytes(TAG_DATA, wrapped_dek.to_vec()),
                    ];
                    let resp = match self
                        .send_op_deadline(OP_DECRYPT, payload, key_id, deadline)
                        .await
                    {
                        Ok(r) => r,
                        Err(err) => {
                            return Err(self
                                .disambiguate_crypto_failure(uid, key_id, err, deadline)
                                .await);
                        }
                    };
                    let plain64 = resp
                        .find(TAG_DATA)
                        .and_then(TtlvItem::as_bytes)
                        .ok_or_else(|| KmsProviderError::ProtocolError {
                            reason: "KMIP Decrypt (KWP) missing Data".to_string(),
                        })?;
                    if plain64.len() != 64 {
                        return Err(KmsProviderError::ProtocolError {
                            reason: format!(
                                "KMIP Decrypt (KWP) returned {} bytes (expected 64)",
                                plain64.len()
                            ),
                        });
                    }
                    // Verify AAD digest prefix in constant time; `resp` zeroizes `plain64` on drop.
                    if !ct_eq(&plain64[..32], aad_digest) {
                        return Err(KmsProviderError::AuthTagMismatch);
                    }
                    let mut raw = [0u8; 32];
                    raw.copy_from_slice(&plain64[32..64]);
                    let dek = SseDek::from_raw(raw);
                    zeroize(&mut raw);
                    Ok((dek, self.default_lease_ttl_secs))
                }
                _ => Err(KmsProviderError::AuthTagMismatch),
            }
        })
    }

    fn health_check<'a>(&'a self) -> BoxFuture<'a, Result<(), KmsProviderError>> {
        Box::pin(async move {
            let payload = vec![TtlvItem::structure(
                TAG_PROTOCOL_VERSION,
                vec![
                    TtlvItem::integer(TAG_PROTOCOL_VERSION_MAJOR, 2),
                    TtlvItem::integer(TAG_PROTOCOL_VERSION_MINOR, 1),
                ],
            )];
            let resp = self
                .send_op(OP_DISCOVER_VERSIONS, payload, "")
                .await?;
            let supports_2_1 = resp.find_all(TAG_PROTOCOL_VERSION).any(|pv| {
                pv.find(TAG_PROTOCOL_VERSION_MAJOR).and_then(TtlvItem::as_i32) == Some(2)
                    && pv.find(TAG_PROTOCOL_VERSION_MINOR).and_then(TtlvItem::as_i32) == Some(1)
            });
            if !supports_2_1 {
                return Err(KmsProviderError::ProtocolError {
                    reason: "KMIP server does not advertise protocol version 2.1".to_string(),
                });
            }
            Ok(())
        })
    }
}
