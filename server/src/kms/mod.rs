#![forbid(unsafe_code)]
//! External and local SSE-KMS key provider abstraction, DEK lease cache, out-of-process helper
//! RPC client, and pure-Rust OASIS KMIP 2.1 client (#899).
//!
//! Security & layering contract:
//! - `#![forbid(unsafe_code)]` across the entire `kms` module tree; all volatile zeroization,
//!   constant-time comparison, and Unix permission/UID checks delegate to `crate::sse` and
//!   `crate::tls`.
//! - Never imports `crate::s3_api`, `crate::ops`, `crate::cluster`, or binary entrypoints.
//! - Plaintext DEKs live only in `crate::sse::SseDek` (zeroized on drop, redacted from `Debug`).

pub mod cache;
pub mod local;

#[cfg(feature = "kms-external")]
pub mod helper_rpc;
#[cfg(feature = "kms-external")]
pub mod kmip;
#[cfg(feature = "kms-external")]
pub mod kmip_ttlv;

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::sse::{
    authorize_read_sse_with_context, derive_kms_v3_wrap_alg, random_bytes, resolve_write_sse_v3,
    sse_flags_byte, sse_kms_wrap_aad_v3_digest, validate_write_sse_config, BucketDefaultSse,
    BucketEncryptionConfig, SseAttr, SseCKey, SseDek, SseFormat, SseHeaderError, SseMasterKey,
    SseObjectContext, WriteSseRequest, AWE2_PREFIX_LEN, SSE_KMS_MAX_CTX_LEN,
    SSE_KMS_MAX_KEY_ID_LEN, SSE_KMS_PROVIDER_LOCAL_FILE, SSE_S3_WRAPPED_LEN,
};

/// Object-safe boxed future used by [`SseKmsProvider`].
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Approximate memory accounting per cached DEK lease entry (in bytes).
pub const KMS_CACHE_ENTRY_BYTES: u64 = 256;

/// Wrapped DEK envelope returned by [`SseKmsProvider::wrap_dek`].
#[derive(Clone, PartialEq, Eq)]
pub struct WrappedDekEnvelope {
    pub provider_kind: u8,
    pub wrap_alg: u8,
    pub key_version: String,
    pub wrap_iv: Vec<u8>,
    pub wrapped_dek: Vec<u8>,
    /// Provider-suggested DEK cache lease ceiling in seconds (`0` = do not cache).
    pub lease_ttl_secs: u64,
}

impl fmt::Debug for WrappedDekEnvelope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WrappedDekEnvelope")
            .field("provider_kind", &self.provider_kind)
            .field("wrap_alg", &self.wrap_alg)
            .field("key_version", &self.key_version)
            .field("wrap_iv_len", &self.wrap_iv.len())
            .field("wrapped_dek_len", &self.wrapped_dek.len())
            .field("lease_ttl_secs", &self.lease_ttl_secs)
            .finish()
    }
}

/// Typed, secret-free error returned by any [`SseKmsProvider`] implementation (#899).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KmsProviderError {
    KeyNotFound,
    KeyRevoked { key_id: String },
    KeyDisabled { key_id: String },
    AccessDenied { reason: &'static str },
    AuthTagMismatch,
    ProviderMismatch { expected: u8, actual: u8 },
    InvalidRequest { reason: &'static str },
    Overloaded,
    Unavailable { reason: String },
    Timeout,
    ProtocolError { reason: String },
}

impl fmt::Display for KmsProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KeyNotFound => write!(f, "KMS key not found"),
            Self::KeyRevoked { key_id } => write!(f, "KMS key {:?} is revoked", key_id),
            Self::KeyDisabled { key_id } => write!(f, "KMS key {:?} is disabled", key_id),
            Self::AccessDenied { reason } => write!(f, "KMS access denied: {}", reason),
            Self::AuthTagMismatch => {
                write!(f, "KMS ciphertext authentication or AAD binding verification failed")
            }
            Self::ProviderMismatch { expected, actual } => write!(
                f,
                "object KMS provider_kind {} does not match active provider_kind {}",
                expected, actual
            ),
            Self::InvalidRequest { reason } => write!(f, "invalid KMS request: {}", reason),
            Self::Overloaded => write!(f, "KMS concurrency limit reached"),
            Self::Unavailable { reason } => write!(f, "KMS unavailable: {}", reason),
            Self::Timeout => write!(f, "KMS request timed out"),
            Self::ProtocolError { reason } => write!(f, "KMS protocol error: {}", reason),
        }
    }
}

impl std::error::Error for KmsProviderError {}

/// Asynchronous SSE-KMS key provider abstraction (#899).
///
/// Implementations MUST:
/// - Never log, format, or return plaintext DEKs in errors or debug strings.
/// - Bind `aad_digest` (`[u8; 32]`) cryptographically on `wrap_dek` and verify it on `unwrap_dek`.
/// - Enforce strict timeouts and bounded concurrency without blocking Tokio worker threads.
pub trait SseKmsProvider: Send + Sync {
    /// Stored `TAG_SSE v3` Mode 3 `provider_kind` discriminant (`0` = local, `1` = helper, `2` = kmip).
    fn provider_kind(&self) -> u8;

    /// Human-readable provider label (`"local-file"`, `"helper-rpc"`, `"kmip"`).
    fn provider_name(&self) -> &'static str;

    /// Checks whether `key_id` exists and is active for new wraps.
    fn key_exists<'a>(&'a self, key_id: &'a str) -> BoxFuture<'a, Result<bool, KmsProviderError>>;

    /// Wraps a 32-byte `dek` under the active version of `key_id`, binding `aad_digest`.
    fn wrap_dek<'a>(
        &'a self,
        key_id: &'a str,
        dek: &'a SseDek,
        aad_digest: &'a [u8; 32],
        context_json: &'a str,
    ) -> BoxFuture<'a, Result<WrappedDekEnvelope, KmsProviderError>>;

    /// Unwraps a previously wrapped DEK under `(key_id, key_version, wrap_alg)` verifying `aad_digest`.
    /// Returns `(dek, provider_lease_ttl_secs)`.
    #[allow(clippy::too_many_arguments)]
    fn unwrap_dek<'a>(
        &'a self,
        key_id: &'a str,
        key_version: &'a str,
        wrap_alg: u8,
        wrap_iv: &'a [u8],
        wrapped_dek: &'a [u8],
        aad_digest: &'a [u8; 32],
        context_json: &'a str,
    ) -> BoxFuture<'a, Result<(SseDek, u64), KmsProviderError>>;

    /// Unwraps a legacy `TAG_SSE v1` (`AWE1`) local-file envelope. External providers fail closed
    /// with [`KmsProviderError::ProviderMismatch`].
    fn unwrap_dek_legacy_v1<'a>(
        &'a self,
        _key_id: &'a str,
        _wrap_nonce: [u8; 12],
        _wrapped_dek: &'a [u8; SSE_S3_WRAPPED_LEN],
        _context_json: &'a str,
    ) -> BoxFuture<'a, Result<SseDek, KmsProviderError>> {
        let actual = self.provider_kind();
        Box::pin(async move {
            Err(KmsProviderError::ProviderMismatch {
                expected: SSE_KMS_PROVIDER_LOCAL_FILE,
                actual,
            })
        })
    }

    /// Fail-closed startup connectivity and protocol readiness check.
    fn health_check<'a>(&'a self) -> BoxFuture<'a, Result<(), KmsProviderError>>;

    /// Immediately clears and zeroizes any cached DEK leases (e.g. on Unix `SIGHUP`).
    fn clear_cache(&self) {}
}

/// Prometheus metrics for SSE-KMS operations, auth/AAD failures, and DEK lease cache (#899).
#[derive(Debug, Default)]
pub struct KmsMetrics {
    pub wrap_ok: AtomicU64,
    pub wrap_err: AtomicU64,
    pub unwrap_ok: AtomicU64,
    pub unwrap_err: AtomicU64,
    pub key_exists_ok: AtomicU64,
    pub key_exists_err: AtomicU64,
    pub auth_failures: AtomicU64,
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub cache_evictions: AtomicU64,
    pub cache_entries: AtomicU64,
}

impl KmsMetrics {
    pub fn record_wrap(&self, ok: bool) {
        if ok {
            self.wrap_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            self.wrap_err.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_unwrap(&self, ok: bool) {
        if ok {
            self.unwrap_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            self.unwrap_err.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_key_exists(&self, ok: bool) {
        if ok {
            self.key_exists_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            self.key_exists_err.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_auth_failure(&self) {
        self.auth_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_cache_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_cache_miss(&self) {
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_cache_eviction(&self) {
        self.cache_evictions.fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_cache_entries(&self, count: u64) {
        self.cache_entries.store(count, Ordering::Relaxed);
    }

    pub fn auth_failures_total(&self) -> u64 {
        self.auth_failures.load(Ordering::Relaxed)
    }

    pub fn render_metrics(&self, out: &mut String) {
        use std::fmt::Write as _;
        let entries = self.cache_entries.load(Ordering::Relaxed);
        let bytes = entries.saturating_mul(KMS_CACHE_ENTRY_BYTES);
        out.push_str(
            "# HELP awanfs_kms_requests_total Total SSE-KMS provider requests by operation and outcome (#899).\n\
             # TYPE awanfs_kms_requests_total counter\n",
        );
        let _ = writeln!(
            out,
            "awanfs_kms_requests_total{{op=\"wrap\",outcome=\"ok\"}} {}",
            self.wrap_ok.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "awanfs_kms_requests_total{{op=\"wrap\",outcome=\"error\"}} {}",
            self.wrap_err.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "awanfs_kms_requests_total{{op=\"unwrap\",outcome=\"ok\"}} {}",
            self.unwrap_ok.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "awanfs_kms_requests_total{{op=\"unwrap\",outcome=\"error\"}} {}",
            self.unwrap_err.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "awanfs_kms_requests_total{{op=\"key_exists\",outcome=\"ok\"}} {}",
            self.key_exists_ok.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "awanfs_kms_requests_total{{op=\"key_exists\",outcome=\"error\"}} {}",
            self.key_exists_err.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP awanfs_kms_auth_failures_total Total SSE-KMS ciphertext authentication, AAD binding, or provider mismatch failures (#899).\n\
             # TYPE awanfs_kms_auth_failures_total counter\n\
             awanfs_kms_auth_failures_total {}",
            self.auth_failures.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP awanfs_kms_cache_hits_total Total SSE-KMS DEK lease cache hits (#899).\n\
             # TYPE awanfs_kms_cache_hits_total counter\n\
             awanfs_kms_cache_hits_total {}",
            self.cache_hits.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP awanfs_kms_cache_misses_total Total SSE-KMS DEK lease cache misses (#899).\n\
             # TYPE awanfs_kms_cache_misses_total counter\n\
             awanfs_kms_cache_misses_total {}",
            self.cache_misses.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP awanfs_kms_cache_evictions_total Total SSE-KMS DEK lease cache evictions and revocations (#899).\n\
             # TYPE awanfs_kms_cache_evictions_total counter\n\
             awanfs_kms_cache_evictions_total {}",
            self.cache_evictions.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP awanfs_kms_cache_entries Current number of cached SSE-KMS DEK leases (#899).\n\
             # TYPE awanfs_kms_cache_entries gauge\n\
             awanfs_kms_cache_entries {}",
            entries
        );
        let _ = writeln!(
            out,
            "# HELP awanfs_kms_cache_bytes Estimated RAM bytes held by cached SSE-KMS DEK leases (#899).\n\
             # TYPE awanfs_kms_cache_bytes gauge\n\
             awanfs_kms_cache_bytes {}",
            bytes
        );
    }
}

/// Context selecting how [`map_kms_error`] translates a [`KmsProviderError`] into an S3 HTTP error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KmsErrorScope {
    /// Object write/read/copy/multipart operation using an external KMS provider (or any write).
    ObjectOp,
    /// `PutBucketEncryption` validation (`KeyNotFound` -> `400 InvalidArgument`).
    BucketEncryption,
    /// Read/unwrap of a `local_file` (`provider_kind == 0`) object (preserves `500 InternalError`
    /// on missing/wrong local key or AAD mismatch for `#121`/`#881` compatibility).
    LocalRead,
}

/// Maps a [`KmsProviderError`] to its exact S3 HTTP status, error code, message, and optional
/// `Retry-After` header (#899).
pub fn map_kms_error(err: &KmsProviderError, scope: KmsErrorScope) -> SseHeaderError {
    match err {
        KmsProviderError::KeyNotFound => match scope {
            KmsErrorScope::BucketEncryption => SseHeaderError::bad(
                "InvalidArgument",
                "The specified KMS key was not found.",
            ),
            KmsErrorScope::LocalRead => SseHeaderError::with_status(
                500,
                "InternalError",
                "Failed to unwrap SSE-KMS object encryption key.",
            ),
            KmsErrorScope::ObjectOp => SseHeaderError::bad(
                "KMS.NotFoundException",
                "The specified KMS key was not found.",
            ),
        },
        KmsProviderError::KeyRevoked { .. } | KmsProviderError::KeyDisabled { .. } => {
            SseHeaderError::with_status(
                403,
                "KMS.DisabledException",
                "The specified KMS key is disabled or revoked.",
            )
        }
        KmsProviderError::AccessDenied { .. } => SseHeaderError::with_status(
            403,
            "AccessDenied",
            "Access denied by the configured KMS provider.",
        ),
        KmsProviderError::AuthTagMismatch => match scope {
            KmsErrorScope::LocalRead => SseHeaderError::with_status(
                500,
                "InternalError",
                "Failed to unwrap SSE-KMS object encryption key.",
            ),
            KmsErrorScope::ObjectOp | KmsErrorScope::BucketEncryption => {
                SseHeaderError::with_status(
                    403,
                    "KMS.InvalidCiphertextException",
                    "KMS ciphertext authentication or AAD binding verification failed.",
                )
            }
        },
        KmsProviderError::ProviderMismatch { .. } => SseHeaderError::with_status(
            403,
            "KMS.InvalidCiphertextException",
            "Object was encrypted with a different KMS provider than currently configured.",
        ),
        KmsProviderError::InvalidRequest { .. } => match scope {
            KmsErrorScope::LocalRead => SseHeaderError::with_status(
                500,
                "InternalError",
                "Failed to unwrap SSE-KMS object encryption key.",
            ),
            KmsErrorScope::ObjectOp | KmsErrorScope::BucketEncryption => SseHeaderError::bad(
                "InvalidArgument",
                "The KMS encryption parameters are invalid.",
            ),
        },
        KmsProviderError::Overloaded => SseHeaderError::with_status_retry_after(
            503,
            "SlowDown",
            "KMS provider concurrency limit exceeded; please retry shortly.",
            1,
        ),
        KmsProviderError::Unavailable { .. }
        | KmsProviderError::Timeout
        | KmsProviderError::ProtocolError { .. } => SseHeaderError::with_status_retry_after(
            503,
            "KMS.ServiceUnavailableException",
            "The external KMS provider is temporarily unavailable.",
            5,
        ),
    }
}

/// Validates a bucket default encryption configuration against the configured master key and
/// async KMS provider (used by `PutBucketEncryption`, #899).
pub async fn check_bucket_default_servable_async(
    cfg: &BucketEncryptionConfig,
    master_key: Option<&SseMasterKey>,
    kms_provider: Option<&Arc<dyn SseKmsProvider>>,
    metrics: &KmsMetrics,
) -> Result<(), SseHeaderError> {
    match &cfg.default_sse {
        BucketDefaultSse::Aes256 => {
            if master_key.is_none() {
                return Err(SseHeaderError::bad(
                    "InvalidArgument",
                    "AES256 bucket encryption needs the server to run with --sse-master-key-file.",
                ));
            }
            Ok(())
        }
        BucketDefaultSse::AwsKms { kms_master_key_id } => {
            let provider = kms_provider.ok_or_else(|| {
                SseHeaderError::bad(
                    "InvalidArgument",
                    "aws:kms bucket encryption needs the server to run with --sse-kms-keys-file or --sse-kms-provider.",
                )
            })?;
            let Some(kid) = kms_master_key_id.as_deref().filter(|s| !s.is_empty()) else {
                return Err(SseHeaderError::bad(
                    "InvalidArgument",
                    "aws:kms bucket encryption needs a KMSMasterKeyID.",
                ));
            };
            match provider.key_exists(kid).await {
                Ok(true) => {
                    metrics.record_key_exists(true);
                    Ok(())
                }
                Ok(false) => {
                    metrics.record_key_exists(false);
                    Err(map_kms_error(
                        &KmsProviderError::KeyNotFound,
                        KmsErrorScope::BucketEncryption,
                    ))
                }
                Err(e) => {
                    metrics.record_key_exists(false);
                    Err(map_kms_error(&e, KmsErrorScope::BucketEncryption))
                }
            }
        }
    }
}

/// Resolves effective `(key_id, context_json)` for a write request that selected `aws:kms`.
fn resolve_kms_write_target<'a>(
    req_key_id: Option<&'a str>,
    req_ctx: &'a str,
    bucket_default: Option<&'a BucketEncryptionConfig>,
) -> Result<(&'a str, &'a str), SseHeaderError> {
    let resolved_kid = req_key_id.or_else(|| {
        bucket_default.and_then(|c| match &c.default_sse {
            BucketDefaultSse::AwsKms { kms_master_key_id } => kms_master_key_id.as_deref(),
            BucketDefaultSse::Aes256 => None,
        })
    });
    let Some(kid) = resolved_kid.filter(|s| !s.is_empty()) else {
        return Err(SseHeaderError::bad(
            "InvalidArgument",
            "x-amz-server-side-encryption-aws-kms-key-id is required for aws:kms.",
        ));
    };
    if kid.len() > SSE_KMS_MAX_KEY_ID_LEN {
        return Err(SseHeaderError::bad(
            "InvalidArgument",
            "x-amz-server-side-encryption-aws-kms-key-id exceeds maximum length.",
        ));
    }
    if req_ctx.len() > SSE_KMS_MAX_CTX_LEN {
        return Err(SseHeaderError::bad(
            "InvalidArgument",
            "x-amz-server-side-encryption-context exceeds maximum length.",
        ));
    }
    Ok((kid, req_ctx))
}

/// Validates SSE configuration before reading a request body, supporting async external KMS
/// `key_exists` checks without holding any server locks (#899).
/// Returns `Ok(true)` if the write will be encrypted, `Ok(false)` if plaintext.
pub async fn validate_write_sse_config_async(
    req: &WriteSseRequest,
    bucket_default: Option<&BucketEncryptionConfig>,
    master_key: Option<&SseMasterKey>,
    kms_provider: Option<&Arc<dyn SseKmsProvider>>,
    metrics: &KmsMetrics,
) -> Result<bool, SseHeaderError> {
    match req {
        WriteSseRequest::SseC(_) | WriteSseRequest::SseS3 => {
            validate_write_sse_config(req, bucket_default, master_key, None)
        }
        WriteSseRequest::SseKms {
            key_id,
            context_json,
        } => {
            let provider = kms_provider.ok_or_else(|| {
                SseHeaderError::with_status(
                    501,
                    "NotImplemented",
                    "Server-side encryption with KMS (aws:kms) requires --sse-kms-keys-file or --sse-kms-provider.",
                )
            })?;
            let (kid, _) =
                resolve_kms_write_target(key_id.as_deref(), context_json, bucket_default)?;
            match provider.key_exists(kid).await {
                Ok(true) => {
                    metrics.record_key_exists(true);
                    Ok(true)
                }
                Ok(false) => {
                    metrics.record_key_exists(false);
                    Err(map_kms_error(
                        &KmsProviderError::KeyNotFound,
                        KmsErrorScope::ObjectOp,
                    ))
                }
                Err(e) => {
                    metrics.record_key_exists(false);
                    Err(map_kms_error(&e, KmsErrorScope::ObjectOp))
                }
            }
        }
        WriteSseRequest::None => match bucket_default.map(|c| &c.default_sse) {
            Some(BucketDefaultSse::AwsKms { .. }) => {
                let provider = kms_provider.ok_or_else(|| {
                    SseHeaderError::with_status(
                        501,
                        "NotImplemented",
                        "Server-side encryption with KMS (aws:kms) requires --sse-kms-keys-file or --sse-kms-provider.",
                    )
                })?;
                let (kid, _) = resolve_kms_write_target(None, "", bucket_default)?;
                match provider.key_exists(kid).await {
                    Ok(true) => {
                        metrics.record_key_exists(true);
                        Ok(true)
                    }
                    Ok(false) => {
                        metrics.record_key_exists(false);
                        Err(map_kms_error(
                            &KmsProviderError::KeyNotFound,
                            KmsErrorScope::ObjectOp,
                        ))
                    }
                    Err(e) => {
                        metrics.record_key_exists(false);
                        Err(map_kms_error(&e, KmsErrorScope::ObjectOp))
                    }
                }
            }
            _ => validate_write_sse_config(req, bucket_default, master_key, None),
        },
    }
}

/// Resolves the effective `TAG_SSE v3` encryption state and DEK for a write operation, calling
/// `kms_provider.wrap_dek(...)` asynchronously when SSE-KMS is selected (#881, #899).
///
/// Callers MUST invoke this outside all per-key / engine / multipart locks.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_write_sse_v3_async(
    req: &WriteSseRequest,
    bucket_default: Option<&BucketEncryptionConfig>,
    master_key: Option<&SseMasterKey>,
    kms_provider: Option<&Arc<dyn SseKmsProvider>>,
    metrics: &KmsMetrics,
    ctx: &SseObjectContext<'_>,
    multipart: bool,
    deferred_version: bool,
    plaintext_size: u64,
) -> Result<Option<(SseAttr, SseDek)>, SseHeaderError> {
    let wants_kms = match req {
        WriteSseRequest::SseKms { .. } => true,
        WriteSseRequest::None => matches!(
            bucket_default.map(|c| &c.default_sse),
            Some(BucketDefaultSse::AwsKms { .. })
        ),
        WriteSseRequest::SseC(_) | WriteSseRequest::SseS3 => false,
    };
    if !wants_kms {
        return resolve_write_sse_v3(
            req,
            bucket_default,
            master_key,
            None,
            ctx,
            multipart,
            deferred_version,
            plaintext_size,
        );
    }
    let provider = kms_provider.ok_or_else(|| {
        SseHeaderError::with_status(
            501,
            "NotImplemented",
            "Server-side encryption with KMS (aws:kms) requires --sse-kms-keys-file or --sse-kms-provider.",
        )
    })?;
    let (kid, ctx_json) = match req {
        WriteSseRequest::SseKms {
            key_id,
            context_json,
        } => resolve_kms_write_target(key_id.as_deref(), context_json, bucket_default)?,
        WriteSseRequest::None => resolve_kms_write_target(None, "", bucket_default)?,
        WriteSseRequest::SseC(_) | WriteSseRequest::SseS3 => unreachable!(),
    };
    let dek_bytes = random_bytes::<32>().map_err(|_| {
        SseHeaderError::with_status(500, "InternalError", "Failed to generate object encryption key.")
    })?;
    let dek = SseDek::from_raw(dek_bytes);
    let nonce_prefix = random_bytes::<AWE2_PREFIX_LEN>().map_err(|_| {
        SseHeaderError::with_status(500, "InternalError", "Failed to generate encryption nonce prefix.")
    })?;
    let flags = sse_flags_byte(multipart, deferred_version);
    let provider_kind = provider.provider_kind();
    let aad_digest = sse_kms_wrap_aad_v3_digest(
        ctx,
        flags,
        &nonce_prefix,
        provider_kind,
        "",
        kid,
        ctx_json,
    )
    .map_err(|_| {
        SseHeaderError::with_status(500, "InternalError", "Failed to compute SSE-KMS AAD digest.")
    })?;

    let env = match provider.wrap_dek(kid, &dek, &aad_digest, ctx_json).await {
        Ok(env) => {
            metrics.record_wrap(true);
            env
        }
        Err(e) => {
            metrics.record_wrap(false);
            if matches!(
                e,
                KmsProviderError::AuthTagMismatch | KmsProviderError::ProviderMismatch { .. }
            ) {
                metrics.record_auth_failure();
            }
            return Err(map_kms_error(&e, KmsErrorScope::ObjectOp));
        }
    };
    if env.provider_kind != provider_kind {
        metrics.record_auth_failure();
        return Err(map_kms_error(
            &KmsProviderError::ProviderMismatch {
                expected: provider_kind,
                actual: env.provider_kind,
            },
            KmsErrorScope::ObjectOp,
        ));
    }
    let attr = SseAttr::new_ssekms_v3_from_envelope(
        multipart,
        deferred_version,
        nonce_prefix,
        plaintext_size,
        env.provider_kind,
        env.wrap_alg,
        env.key_version,
        env.wrap_iv,
        env.wrapped_dek,
        kid.to_string(),
        ctx_json.to_string(),
    )
    .map_err(|_| {
        SseHeaderError::with_status(
            503,
            "KMS.ServiceUnavailableException",
            "External KMS provider returned a malformed wrapped DEK envelope.",
        )
    })?;
    Ok(Some((attr, dek)))
}

/// Async version of [`SseAttr::rebind_for_commit`]: re-binds a provisional `TAG_SSE v3`
/// attribute (e.g. `CompleteMultipartUpload` or deferred-version `PutObject`) to the exact
/// committed `(bucket_id, key, final_version_id)` and `plaintext_size` using `kms_provider`
/// outside any locks (#881, #899).
#[allow(clippy::too_many_arguments)]
pub async fn rebind_sse_for_commit_async(
    attr: &SseAttr,
    dek: &SseDek,
    write_req: &WriteSseRequest,
    master_key: Option<&SseMasterKey>,
    kms_provider: Option<&Arc<dyn SseKmsProvider>>,
    metrics: &KmsMetrics,
    final_ctx: &SseObjectContext<'_>,
    plaintext_size: u64,
) -> Result<SseAttr, SseHeaderError> {
    let SseAttr::SseKms {
        format: SseFormat::V3Awe2,
        multipart,
        deferred_version,
        nonce_prefix,
        provider_kind,
        key_id,
        context_json,
        ..
    } = attr
    else {
        return attr.rebind_for_commit(
            dek,
            write_req,
            master_key,
            None,
            final_ctx,
            plaintext_size,
        );
    };

    let provider = kms_provider.ok_or_else(|| {
        SseHeaderError::with_status(
            500,
            "InternalError",
            "SSE-KMS provider missing during commit rebind.",
        )
    })?;
    if *provider_kind != provider.provider_kind() {
        metrics.record_auth_failure();
        return Err(map_kms_error(
            &KmsProviderError::ProviderMismatch {
                expected: *provider_kind,
                actual: provider.provider_kind(),
            },
            KmsErrorScope::ObjectOp,
        ));
    }
    let flags = sse_flags_byte(*multipart, *deferred_version);
    let aad_digest = sse_kms_wrap_aad_v3_digest(
        final_ctx,
        flags,
        nonce_prefix,
        *provider_kind,
        "",
        key_id,
        context_json,
    )
    .map_err(|_| {
        SseHeaderError::with_status(500, "InternalError", "Failed to compute SSE-KMS commit AAD.")
    })?;
    let env = match provider.wrap_dek(key_id, dek, &aad_digest, context_json).await {
        Ok(env) => {
            metrics.record_wrap(true);
            env
        }
        Err(e) => {
            metrics.record_wrap(false);
            if matches!(
                e,
                KmsProviderError::AuthTagMismatch | KmsProviderError::ProviderMismatch { .. }
            ) {
                metrics.record_auth_failure();
            }
            return Err(map_kms_error(&e, KmsErrorScope::ObjectOp));
        }
    };
    if env.provider_kind != *provider_kind {
        metrics.record_auth_failure();
        return Err(map_kms_error(
            &KmsProviderError::ProviderMismatch {
                expected: *provider_kind,
                actual: env.provider_kind,
            },
            KmsErrorScope::ObjectOp,
        ));
    }
    SseAttr::new_ssekms_v3_from_envelope(
        *multipart,
        *deferred_version,
        *nonce_prefix,
        plaintext_size,
        env.provider_kind,
        env.wrap_alg,
        env.key_version,
        env.wrap_iv,
        env.wrapped_dek,
        key_id.clone(),
        context_json.clone(),
    )
    .map_err(|_| {
        SseHeaderError::with_status(
            503,
            "KMS.ServiceUnavailableException",
            "External KMS provider returned a malformed wrapped DEK envelope.",
        )
    })
}

/// Authorizes an object read (`GetObject`, `HeadObject`, `CopyObject`, `UploadPartCopy`) and
/// unwraps the object DEK asynchronously when needed (#881, #899).
///
/// When `metadata_only` is `true` (`HeadObject`), `TAG_SSE v3` Mode 3 (`SSE-KMS`) validates
/// `provider_kind` and wrap-envelope shape locally and NEVER invokes external `unwrap_dek`.
#[allow(clippy::too_many_arguments)]
pub async fn authorize_read_sse_async(
    stored: Option<&SseAttr>,
    read_ssec: Option<&SseCKey>,
    master_key: Option<&SseMasterKey>,
    kms_provider: Option<&Arc<dyn SseKmsProvider>>,
    metrics: &KmsMetrics,
    ctx: &SseObjectContext<'_>,
    metadata_only: bool,
) -> Result<Option<SseDek>, SseHeaderError> {
    let Some(
        attr @ SseAttr::SseKms {
            format,
            provider_kind,
            key_version,
            wrap_nonce,
            wrapped_dek,
            key_id,
            context_json,
            nonce_prefix,
            ..
        },
    ) = stored
    else {
        return authorize_read_sse_with_context(stored, read_ssec, master_key, None, ctx);
    };

    if read_ssec.is_some() {
        return Err(SseHeaderError::bad(
            "InvalidArgument",
            "The object was not encrypted with SSE-C.",
        ));
    }

    let is_local = *provider_kind == SSE_KMS_PROVIDER_LOCAL_FILE;
    let scope = if is_local {
        KmsErrorScope::LocalRead
    } else {
        KmsErrorScope::ObjectOp
    };

    let Some(provider) = kms_provider else {
        return Err(SseHeaderError::with_status(
            500,
            "InternalError",
            "Object is encrypted with SSE-KMS, but no KMS provider is configured.",
        ));
    };

    if *provider_kind != provider.provider_kind() {
        metrics.record_auth_failure();
        return Err(map_kms_error(
            &KmsProviderError::ProviderMismatch {
                expected: *provider_kind,
                actual: provider.provider_kind(),
            },
            KmsErrorScope::ObjectOp,
        ));
    }

    match format {
        SseFormat::LegacyAwe1 => {
            if metadata_only {
                return Ok(None);
            }
            let wn: [u8; 12] = wrap_nonce.as_slice().try_into().map_err(|_| {
                SseHeaderError::with_status(
                    500,
                    "InternalError",
                    "Corrupt legacy SSE-KMS wrap nonce length.",
                )
            })?;
            let wd: &[u8; SSE_S3_WRAPPED_LEN] =
                wrapped_dek.as_slice().try_into().map_err(|_| {
                    SseHeaderError::with_status(
                        500,
                        "InternalError",
                        "Corrupt legacy SSE-KMS wrapped DEK length.",
                    )
                })?;
            match provider
                .unwrap_dek_legacy_v1(key_id, wn, wd, context_json)
                .await
            {
                Ok(dek) => {
                    metrics.record_unwrap(true);
                    Ok(Some(dek))
                }
                Err(e) => {
                    metrics.record_unwrap(false);
                    if matches!(
                        e,
                        KmsProviderError::AuthTagMismatch | KmsProviderError::ProviderMismatch { .. }
                    ) {
                        metrics.record_auth_failure();
                    }
                    Err(map_kms_error(&e, scope))
                }
            }
        }
        SseFormat::V3Awe2 => {
            let Some(wrap_alg) =
                derive_kms_v3_wrap_alg(*provider_kind, wrap_nonce.len(), wrapped_dek.len())
            else {
                metrics.record_auth_failure();
                return Err(map_kms_error(&KmsProviderError::AuthTagMismatch, scope));
            };
            if metadata_only {
                return Ok(None);
            }
            // Note: `key_version` is passed as "" to match `wrap_dek` (which computes the AAD
            // before the external KMS/HSM assigns `key_version` and equals `local_file`'s `""`).
            let expected_aad = sse_kms_wrap_aad_v3_digest(
                ctx,
                attr.flags_byte(),
                nonce_prefix,
                *provider_kind,
                "",
                key_id,
                context_json,
            )
            .map_err(|_| {
                SseHeaderError::with_status(
                    500,
                    "InternalError",
                    "Failed to compute SSE-KMS AAD binding digest.",
                )
            })?;
            match provider
                .unwrap_dek(
                    key_id,
                    key_version,
                    wrap_alg,
                    wrap_nonce,
                    wrapped_dek,
                    &expected_aad,
                    context_json,
                )
                .await
            {
                Ok((dek, _lease_ttl)) => {
                    metrics.record_unwrap(true);
                    Ok(Some(dek))
                }
                Err(e) => {
                    metrics.record_unwrap(false);
                    if matches!(
                        e,
                        KmsProviderError::AuthTagMismatch | KmsProviderError::ProviderMismatch { .. }
                    ) {
                        metrics.record_auth_failure();
                    }
                    Err(map_kms_error(&e, scope))
                }
            }
        }
    }
}

/// Validates and unwraps a multipart upload's SSE metadata asynchronously outside any
/// `MultipartManager` lock (#899).
pub async fn check_multipart_upload_sse_async(
    upload_sse: Option<&SseAttr>,
    part_ssec: Option<&SseCKey>,
    master_key: Option<&SseMasterKey>,
    kms_provider: Option<&Arc<dyn SseKmsProvider>>,
    metrics: &KmsMetrics,
    ctx: &SseObjectContext<'_>,
) -> Result<Option<(SseAttr, SseDek)>, SseHeaderError> {
    let Some(attr) = upload_sse else {
        if part_ssec.is_some() {
            return Err(SseHeaderError::bad(
                "InvalidArgument",
                "SSE-C headers are not allowed on an unencrypted multipart upload.",
            ));
        }
        return Ok(None);
    };
    let dek = authorize_read_sse_async(
        Some(attr),
        part_ssec,
        master_key,
        kms_provider,
        metrics,
        ctx,
        false,
    )
    .await?
    .ok_or_else(|| {
        SseHeaderError::with_status(
            500,
            "InternalError",
            "Missing DEK for encrypted multipart upload.",
        )
    })?;
    Ok(Some((attr.clone(), dek)))
}
