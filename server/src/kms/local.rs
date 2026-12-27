//! Local TOML key-file SSE-KMS provider (`--sse-kms-keys-file`, `provider_kind = 0`, #121/#899).
//!
//! Wraps [`crate::sse::SseKmsStore`] as an [`SseKmsProvider`] with zero DEK caching so
//! `#860` hot-reload and `SIGHUP` key revocation take effect on the very next request.

use std::sync::Arc;

use crate::kms::{BoxFuture, KmsProviderError, SseKmsProvider, WrappedDekEnvelope};
use crate::sse::{
    random_bytes, SseDek, SseKmsError, SseKmsStore, SSE_KMS_PROVIDER_LOCAL_FILE,
    SSE_KMS_WRAP_ALG_PROVIDER_OPAQUE, SSE_S3_WRAPPED_LEN,
};

/// `SseKmsProvider` adapter backed by the local rotating TOML `[keys]` file (`provider_kind = 0`).
#[derive(Clone, Debug)]
pub struct LocalFileKmsProvider {
    store: Arc<SseKmsStore>,
}

impl LocalFileKmsProvider {
    pub fn new(store: Arc<SseKmsStore>) -> Self {
        Self { store }
    }

    pub fn store(&self) -> &Arc<SseKmsStore> {
        &self.store
    }
}

impl SseKmsProvider for LocalFileKmsProvider {
    fn provider_kind(&self) -> u8 {
        SSE_KMS_PROVIDER_LOCAL_FILE
    }

    fn provider_name(&self) -> &'static str {
        "local-file"
    }

    fn key_exists<'a>(&'a self, key_id: &'a str) -> BoxFuture<'a, Result<bool, KmsProviderError>> {
        let found = self.store.contains_key(key_id);
        Box::pin(async move { Ok(found) })
    }

    fn wrap_dek<'a>(
        &'a self,
        key_id: &'a str,
        dek: &'a SseDek,
        aad_digest: &'a [u8; 32],
        _context_json: &'a str,
    ) -> BoxFuture<'a, Result<WrappedDekEnvelope, KmsProviderError>> {
        let res = (|| {
            let Some(master) = self.store.get(key_id) else {
                return Err(KmsProviderError::KeyNotFound);
            };
            let wrap_nonce = random_bytes::<12>().map_err(|_| KmsProviderError::Unavailable {
                reason: "CSPRNG failure generating wrap nonce".to_string(),
            })?;
            let wrapped = master
                .wrap_dek_with_aad(dek, wrap_nonce, aad_digest)
                .map_err(|_| KmsProviderError::Unavailable {
                    reason: "local AES-256-GCM wrap failed".to_string(),
                })?;
            Ok(WrappedDekEnvelope {
                provider_kind: SSE_KMS_PROVIDER_LOCAL_FILE,
                wrap_alg: SSE_KMS_WRAP_ALG_PROVIDER_OPAQUE,
                key_version: String::new(),
                wrap_iv: wrap_nonce.to_vec(),
                wrapped_dek: wrapped.to_vec(),
                lease_ttl_secs: 0,
            })
        })();
        Box::pin(async move { res })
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
        let res = (|| {
            if !key_version.is_empty() || wrap_alg != SSE_KMS_WRAP_ALG_PROVIDER_OPAQUE {
                return Err(KmsProviderError::AuthTagMismatch);
            }
            let wrap_nonce: [u8; 12] = wrap_iv
                .try_into()
                .map_err(|_| KmsProviderError::AuthTagMismatch)?;
            let wrapped: &[u8; SSE_S3_WRAPPED_LEN] = wrapped_dek
                .try_into()
                .map_err(|_| KmsProviderError::AuthTagMismatch)?;
            let Some(master) = self.store.get(key_id) else {
                return Err(KmsProviderError::KeyNotFound);
            };
            let dek = master
                .unwrap_dek_with_aad(wrap_nonce, wrapped, aad_digest)
                .map_err(|_| KmsProviderError::AuthTagMismatch)?;
            Ok((dek, 0))
        })();
        Box::pin(async move { res })
    }

    fn unwrap_dek_legacy_v1<'a>(
        &'a self,
        key_id: &'a str,
        wrap_nonce: [u8; 12],
        wrapped_dek: &'a [u8; SSE_S3_WRAPPED_LEN],
        context_json: &'a str,
    ) -> BoxFuture<'a, Result<SseDek, KmsProviderError>> {
        let res = self
            .store
            .unwrap_dek(key_id, wrap_nonce, wrapped_dek, context_json)
            .map_err(|e| match e {
                SseKmsError::NotFound => KmsProviderError::KeyNotFound,
                SseKmsError::WrapFailed | SseKmsError::UnwrapFailed => {
                    KmsProviderError::AuthTagMismatch
                }
            });
        Box::pin(async move { res })
    }

    fn health_check<'a>(&'a self) -> BoxFuture<'a, Result<(), KmsProviderError>> {
        Box::pin(async { Ok(()) })
    }
}
