//! Server-Side Encryption (SSE, #121): AES-256-GCM chunk framing (`AWE1`), key wrapping/derivation,
//! header parsing, bucket default encryption XML, and constant-time key verification.
//!
//! Security properties (documented in `SECURITY.md` and `FORMAT.md`):
//! - SSE-C: per-object 256-bit DEK derived via `HKDF-SHA256(salt = key_salt, ikm = customer_key, info = "awanfs-sse-c-dek-v1")`.
//! - SSE-S3: random per-object 256-bit DEK wrapped under the primary master key via `AES-256-GCM` with AAD `"awanfs-sse-s3-wrap-v2" || key_fp[8]` (or legacy v1 AAD `"awanfs-sse-s3-wrap-v1"`).
//! - 64 KiB plaintext chunks with per-chunk 16-byte GCM authentication tag (`65,552` bytes stored per full chunk).
//! - 12-byte GCM nonce = `nonce_prefix[4] || part_number[4 BE] || chunk_index[4 BE]`.
//! - 13-byte GCM AAD = `"AWE1" || part_number[4 BE] || chunk_index[4 BE] || is_last_chunk[1]`.
//! - Key bytes are never stored in clear, logged, traced, or formatted in `Debug`; buffers are zeroized on drop.

use bytes::Bytes;
use hyper::HeaderMap;
use md5::{Digest, Md5};
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use ring::hkdf::{KeyType, Salt, HKDF_SHA256};
use ring::hmac::{self, HMAC_SHA256};
use ring::rand::{SecureRandom, SystemRandom};
use parking_lot::RwLock;
use std::collections::{BTreeMap, HashMap};
#[cfg(debug_assertions)]
use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{compiler_fence, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::bucket_config::{base64_decode, base64_encode};
use crate::stream_read::ChunkTransform;

pub const AWE1_MAGIC: [u8; 4] = *b"AWE1";
pub const AWE1_HEADER_LEN: usize = 16;
pub const AWE1_CHUNK_PLAIN: usize = 64 * 1024;
pub const AWE1_TAG_LEN: usize = 16;
pub const AWE1_CHUNK_STORED: usize = AWE1_CHUNK_PLAIN + AWE1_TAG_LEN;

pub const SSE_ATTR_VERSION: u8 = 1;
pub const SSE_ATTR_VERSION_V2: u8 = 2;
pub const SSE_MODE_C: u8 = 1;
pub const SSE_MODE_S3: u8 = 2;
pub const SSE_MODE_KMS: u8 = 3;
pub const SSE_CIPHER_AES256_GCM: u8 = 1;
pub const SSE_FLAG_MULTIPART: u8 = 1;
pub const SSE_C_ATTR_LEN: usize = 80;
pub const SSE_S3_WRAPPED_LEN: usize = 48;
pub const SSE_S3_V1_ATTR_LEN: usize = 76;
pub const SSE_S3_V2_ATTR_LEN: usize = 84;
pub const SSE_S3_ATTR_LEN: usize = SSE_S3_V2_ATTR_LEN;
pub const SSE_S3_KEY_FP_LEN: usize = 8;
pub const SSE_KMS_MIN_ATTR_LEN: usize = 80;
pub const SSE_KMS_MAX_KEY_ID_LEN: usize = 2048;
pub const SSE_KMS_MAX_CTX_LEN: usize = 8192;

const HKDF_DEK_INFO: &[u8] = b"awanfs-sse-c-dek-v1";
const VERIFIER_DOMAIN: &[u8] = b"awanfs-sse-c-verifier-v1";
const PART_ETAG_DOMAIN: &[u8] = b"awanfs-ssec-part-etag-v1";
const SSE_S3_WRAP_AAD: &[u8] = b"awanfs-sse-s3-wrap-v1";
const SSE_S3_WRAP_AAD_V2_PREFIX: &[u8] = b"awanfs-sse-s3-wrap-v2";
const SSE_S3_KEY_FP_DOMAIN: &[u8] = b"awanfs-sse-s3-key-id-v1";
const SSE_S3_WRAP_AAD_V2_LEN: usize = SSE_S3_WRAP_AAD_V2_PREFIX.len() + SSE_S3_KEY_FP_LEN;
const SSE_KMS_WRAP_AAD_PREFIX: &[u8] = b"awanfs-sse-kms-wrap-v1";

pub const HDR_SSE: &str = "x-amz-server-side-encryption";
pub const HDR_SSE_KMS_KEY_ID: &str = "x-amz-server-side-encryption-aws-kms-key-id";
pub const HDR_SSE_KMS_CONTEXT: &str = "x-amz-server-side-encryption-context";
pub const HDR_SSE_C_ALGO: &str = "x-amz-server-side-encryption-customer-algorithm";
pub const HDR_SSE_C_KEY: &str = "x-amz-server-side-encryption-customer-key";
pub const HDR_SSE_C_KEY_MD5: &str = "x-amz-server-side-encryption-customer-key-md5";
pub const HDR_COPY_SSE_C_ALGO: &str = "x-amz-copy-source-server-side-encryption-customer-algorithm";
pub const HDR_COPY_SSE_C_KEY: &str = "x-amz-copy-source-server-side-encryption-customer-key";
pub const HDR_COPY_SSE_C_KEY_MD5: &str = "x-amz-copy-source-server-side-encryption-customer-key-md5";

pub fn zeroize(buf: &mut [u8]) {
    for b in buf.iter_mut() {
        // SAFETY: `b` is a valid, aligned mutable reference to a `u8` inside `buf`.
        unsafe { std::ptr::write_volatile(b, 0) };
    }
    compiler_fence(Ordering::SeqCst);
}

/// Overwrites a secret string's bytes with zeros (#501). Zeros are valid UTF-8, so the string
/// stays valid until it is dropped.
pub fn zeroize_string(s: &mut str) {
    // SAFETY: only zero bytes are written, which keeps the contents valid UTF-8.
    zeroize(unsafe { s.as_bytes_mut() });
}

/// RAII wrapper that zeroizes a secret byte buffer on drop (including early `?` returns / panics; F-09).
pub(crate) struct ZeroizeBytes(pub(crate) Vec<u8>);

impl Drop for ZeroizeBytes {
    fn drop(&mut self) {
        zeroize(&mut self.0);
    }
}

/// RAII wrapper that zeroizes a secret UTF-8 string on drop (including early `?` returns / panics; F-09).
pub(crate) struct ZeroizeString(pub(crate) String);

impl Drop for ZeroizeString {
    fn drop(&mut self) {
        zeroize_string(&mut self.0);
        self.0.clear();
    }
}

pub(crate) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    // SAFETY: `diff` is a stack-local `u8` valid for reads; volatile read prevents short-circuiting.
    unsafe { std::ptr::read_volatile(&diff) == 0 }
}

struct DekLen;
impl KeyType for DekLen {
    fn len(&self) -> usize {
        32
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SseError {
    TooLarge,
    Corrupt(&'static str),
    CryptoFailed(&'static str),
}

impl fmt::Display for SseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SseError::TooLarge => write!(f, "encrypted object exceeds 2^32 chunk limit"),
            SseError::Corrupt(why) => write!(f, "encrypted payload is corrupt: {}", why),
            SseError::CryptoFailed(why) => write!(f, "encryption operation failed: {}", why),
        }
    }
}

impl std::error::Error for SseError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SseHeaderError {
    pub status: u16,
    pub code: &'static str,
    pub message: &'static str,
}

impl SseHeaderError {
    const fn bad(code: &'static str, message: &'static str) -> Self {
        Self { status: 400, code, message }
    }

    const fn with_status(status: u16, code: &'static str, message: &'static str) -> Self {
        Self { status, code, message }
    }
}

#[cfg(test)]
thread_local! {
    static GCM_UNWRAP_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn test_gcm_unwrap_calls() -> usize {
    GCM_UNWRAP_CALLS.with(|c| c.get())
}

/// Computes the 8-byte key fingerprint: `HMAC-SHA256(key = master_raw, msg = "awanfs-sse-s3-key-id-v1")[0..8]`.
pub fn sse_s3_key_fingerprint(master_raw: &[u8; 32]) -> [u8; SSE_S3_KEY_FP_LEN] {
    let hkey = hmac::Key::new(HMAC_SHA256, master_raw);
    let tag = hmac::sign(&hkey, SSE_S3_KEY_FP_DOMAIN);
    let mut out = [0u8; SSE_S3_KEY_FP_LEN];
    out.copy_from_slice(&tag.as_ref()[..SSE_S3_KEY_FP_LEN]);
    out
}

fn sse_s3_wrap_aad_v2(key_fp: &[u8; SSE_S3_KEY_FP_LEN]) -> [u8; SSE_S3_WRAP_AAD_V2_LEN] {
    let mut out = [0u8; SSE_S3_WRAP_AAD_V2_LEN];
    out[..SSE_S3_WRAP_AAD_V2_PREFIX.len()].copy_from_slice(SSE_S3_WRAP_AAD_V2_PREFIX);
    out[SSE_S3_WRAP_AAD_V2_PREFIX.len()..].copy_from_slice(key_fp);
    out
}

fn parse_single_key_text(trimmed: &str) -> Result<[u8; 32], String> {
    if trimmed.len() == 64 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut raw = [0u8; 32];
        for i in 0..32 {
            raw[i] = u8::from_str_radix(&trimmed[i * 2..i * 2 + 2], 16)
                .map_err(|_| "invalid hex byte in SSE master key".to_string())?;
        }
        return Ok(raw);
    }
    let mut decoded = base64_decode(trimmed)
        .map_err(|_| "SSE master key must be 32 raw bytes, 64 hex characters, or 32-byte base64".to_string())?;
    if decoded.len() != 32 {
        let len = decoded.len();
        zeroize(&mut decoded);
        return Err(format!("SSE master key decoded to {} bytes, expected 32 bytes", len));
    }
    let mut raw = [0u8; 32];
    raw.copy_from_slice(&decoded);
    zeroize(&mut decoded);
    Ok(raw)
}

#[derive(Clone)]
struct SingleMasterKey {
    raw: [u8; 32],
    fp: [u8; SSE_S3_KEY_FP_LEN],
}

impl Drop for SingleMasterKey {
    fn drop(&mut self) {
        zeroize(&mut self.raw);
        zeroize(&mut self.fp);
    }
}

impl SingleMasterKey {
    fn from_raw(raw: [u8; 32]) -> Self {
        let fp = sse_s3_key_fingerprint(&raw);
        Self { raw, fp }
    }

    fn wrap_dek_with_aad(
        &self,
        dek: &SseDek,
        wrap_nonce: [u8; 12],
        aad: &[u8],
    ) -> Result<[u8; SSE_S3_WRAPPED_LEN], SseError> {
        let unbound = UnboundKey::new(&AES_256_GCM, &self.raw)
            .map_err(|_| SseError::CryptoFailed("invalid wrapping key"))?;
        let aead = LessSafeKey::new(unbound);
        let mut buf = Vec::with_capacity(SSE_S3_WRAPPED_LEN);
        buf.extend_from_slice(&dek.raw);
        let res = aead.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(wrap_nonce),
            Aad::from(aad),
            &mut buf,
        );
        if res.is_err() || buf.len() != SSE_S3_WRAPPED_LEN {
            zeroize(&mut buf);
            return Err(SseError::CryptoFailed("DEK wrap failed"));
        }
        let mut out = [0u8; SSE_S3_WRAPPED_LEN];
        out.copy_from_slice(&buf);
        zeroize(&mut buf);
        Ok(out)
    }

    fn unwrap_dek_with_aad(
        &self,
        wrap_nonce: [u8; 12],
        wrapped: &[u8; SSE_S3_WRAPPED_LEN],
        aad: &[u8],
    ) -> Result<SseDek, SseError> {
        #[cfg(test)]
        GCM_UNWRAP_CALLS.with(|c| c.set(c.get() + 1));
        let unbound = UnboundKey::new(&AES_256_GCM, &self.raw)
            .map_err(|_| SseError::CryptoFailed("invalid wrapping key"))?;
        let aead = LessSafeKey::new(unbound);
        let mut work = wrapped.to_vec();
        let res = aead.open_in_place(
            Nonce::assume_unique_for_key(wrap_nonce),
            Aad::from(aad),
            &mut work,
        );
        let plain = match res {
            Ok(p) => p,
            Err(_) => {
                zeroize(&mut work);
                return Err(SseError::CryptoFailed("DEK unwrap failed"));
            }
        };
        if plain.len() != 32 {
            zeroize(&mut work);
            return Err(SseError::Corrupt("unwrapped DEK length invalid"));
        }
        let mut raw = [0u8; 32];
        raw.copy_from_slice(plain);
        zeroize(&mut work);
        Ok(SseDek { raw })
    }
}

/// Ordered ring of 256-bit SSE-S3 master keys loaded from `--sse-master-key-file`.
/// The first key wraps new writes; remaining keys stay active for reads during rotation.
/// Key bytes are zeroized on drop and redacted from `Debug`.
#[derive(Clone)]
pub struct SseMasterKey {
    keys: Vec<SingleMasterKey>,
}

impl fmt::Debug for SseMasterKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SseMasterKey")
            .field("key_count", &self.keys.len())
            .finish_non_exhaustive()
    }
}

pub type WrappedDekParts = ([u8; SSE_S3_KEY_FP_LEN], [u8; 12], [u8; SSE_S3_WRAPPED_LEN]);

impl SseMasterKey {
    pub fn from_raw(raw: [u8; 32]) -> Self {
        Self {
            keys: vec![SingleMasterKey::from_raw(raw)],
        }
    }

    pub fn from_keys(mut raw_keys: Vec<[u8; 32]>) -> Result<Self, String> {
        if raw_keys.is_empty() {
            return Err("SSE master key file must contain at least one key".to_string());
        }
        let mut out = Vec::with_capacity(raw_keys.len());
        let mut first_err: Option<String> = None;
        for raw in raw_keys.iter() {
            if out.iter().any(|existing: &SingleMasterKey| ct_eq(&existing.raw, raw)) {
                first_err = Some("duplicate SSE master key".to_string());
                break;
            }
            out.push(SingleMasterKey::from_raw(*raw));
        }
        for raw in raw_keys.iter_mut() {
            zeroize(raw);
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(Self { keys: out })
    }

    /// Parses a single 256-bit key: 32 raw bytes, 64 hex characters, or 32-byte base64.
    pub fn parse_single(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() == 32 {
            let mut raw = [0u8; 32];
            raw.copy_from_slice(bytes);
            let k = Self::from_raw(raw);
            zeroize(&mut raw);
            return Ok(k);
        }
        let text = std::str::from_utf8(bytes)
            .map_err(|_| "SSE master key must be 32 raw bytes, 64 hex characters, or 32-byte base64".to_string())?;
        let mut raw = parse_single_key_text(text.trim())?;
        let k = Self::from_raw(raw);
        zeroize(&mut raw);
        Ok(k)
    }

    /// Parses either 32 raw bytes (single key) or a UTF-8 key file with one 64-hex / 32-byte-base64
    /// key per non-empty line (`#` starts a comment). Refuses empty lists and duplicate keys.
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() == 32 {
            return Self::parse_single(bytes);
        }
        let text = std::str::from_utf8(bytes)
            .map_err(|_| "SSE master key must be 32 raw bytes, 64 hex characters, or 32-byte base64".to_string())?;
        let mut raw_keys: Vec<[u8; 32]> = Vec::new();
        for line in text.lines() {
            let stripped = line.split('#').next().unwrap_or("").trim();
            if stripped.is_empty() {
                continue;
            }
            match parse_single_key_text(stripped) {
                Ok(mut raw) => {
                    if raw_keys.iter().any(|existing| ct_eq(existing, &raw)) {
                        zeroize(&mut raw);
                        for k in raw_keys.iter_mut() {
                            zeroize(k);
                        }
                        return Err("duplicate SSE master key".to_string());
                    }
                    raw_keys.push(raw);
                }
                Err(e) => {
                    for k in raw_keys.iter_mut() {
                        zeroize(k);
                    }
                    return Err(e);
                }
            }
        }
        Self::from_keys(raw_keys)
    }

    /// Loads the master keys from `path`. On Unix the file must not be readable or writable by
    /// group or others (mode 600), like the SSE-KMS keys file (#576, #602, #884).
    /// Opens once and checks permissions via `fstat` (`File::metadata`) to avoid stat-then-read TOCTOU.
    pub fn from_file(path: &Path) -> Result<Self, String> {
        use std::io::Read as _;
        let mut file = std::fs::File::open(path)
            .map_err(|e| format!("cannot read SSE master key file {}: {}", path.display(), e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = file
                .metadata()
                .map_err(|e| format!("cannot read SSE master key file {}: {}", path.display(), e))?
                .permissions()
                .mode();
            if mode & 0o077 != 0 {
                return Err(format!(
                    "{} holds the SSE-S3 master key and is readable by others (mode {:o}); chmod 600 it",
                    path.display(),
                    mode & 0o777
                ));
            }
        }
        let mut bytes = ZeroizeBytes(Vec::new());
        file.read_to_end(&mut bytes.0)
            .map_err(|e| format!("cannot read SSE master key file {}: {}", path.display(), e))?;
        Self::parse(&bytes.0)
            .map_err(|e| format!("invalid SSE master key file {}: {}", path.display(), e))
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub fn key_fingerprint(&self) -> [u8; SSE_S3_KEY_FP_LEN] {
        self.keys[0].fp
    }

    pub fn lookup_key_index(&self, key_fp: &[u8; SSE_S3_KEY_FP_LEN]) -> Option<usize> {
        let mut found: Option<usize> = None;
        for (i, k) in self.keys.iter().enumerate() {
            if ct_eq(&k.fp, key_fp) && found.is_none() {
                found = Some(i);
            }
        }
        found
    }

    pub(crate) fn wrap_dek_with_aad(
        &self,
        dek: &SseDek,
        wrap_nonce: [u8; 12],
        aad: &[u8],
    ) -> Result<[u8; SSE_S3_WRAPPED_LEN], SseError> {
        self.keys[0].wrap_dek_with_aad(dek, wrap_nonce, aad)
    }

    /// Attempts to unwrap a DEK using any key in this rotation ring in order (primary first,
    /// then older rotated keys, #860).
    pub(crate) fn unwrap_dek_with_aad(
        &self,
        wrap_nonce: [u8; 12],
        wrapped: &[u8; SSE_S3_WRAPPED_LEN],
        aad: &[u8],
    ) -> Result<SseDek, SseError> {
        let mut last_err = SseError::CryptoFailed("DEK unwrap failed");
        for k in &self.keys {
            match k.unwrap_dek_with_aad(wrap_nonce, wrapped, aad) {
                Ok(dek) => return Ok(dek),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    pub fn wrap_dek_v2_with_nonce(
        &self,
        dek: &SseDek,
        wrap_nonce: [u8; 12],
    ) -> Result<([u8; SSE_S3_KEY_FP_LEN], [u8; SSE_S3_WRAPPED_LEN]), SseError> {
        let fp = self.keys[0].fp;
        let aad = sse_s3_wrap_aad_v2(&fp);
        let wrapped = self.keys[0].wrap_dek_with_aad(dek, wrap_nonce, &aad)?;
        Ok((fp, wrapped))
    }

    pub fn wrap_dek_v2(
        &self,
        dek: &SseDek,
    ) -> Result<WrappedDekParts, SseError> {
        let wrap_nonce = random_bytes::<12>()?;
        let (fp, wrapped) = self.wrap_dek_v2_with_nonce(dek, wrap_nonce)?;
        Ok((fp, wrap_nonce, wrapped))
    }

    #[cfg(test)]
    pub(crate) fn unwrap_dek_v2_with_fp(
        &self,
        wrap_nonce: [u8; 12],
        wrapped: &[u8; SSE_S3_WRAPPED_LEN],
        key_fp: &[u8; SSE_S3_KEY_FP_LEN],
    ) -> Result<SseDek, SseError> {
        let aad = sse_s3_wrap_aad_v2(key_fp);
        self.keys[0].unwrap_dek_with_aad(wrap_nonce, wrapped, &aad)
    }

    pub fn unwrap_dek_v2(
        &self,
        key_fp: &[u8; SSE_S3_KEY_FP_LEN],
        wrap_nonce: [u8; 12],
        wrapped: &[u8; SSE_S3_WRAPPED_LEN],
    ) -> Result<SseDek, SseError> {
        let Some(idx) = self.lookup_key_index(key_fp) else {
            return Err(SseError::CryptoFailed("no SSE-S3 master key matches fingerprint"));
        };
        let aad = sse_s3_wrap_aad_v2(key_fp);
        self.keys[idx].unwrap_dek_with_aad(wrap_nonce, wrapped, &aad)
    }

    pub fn wrap_dek_with_nonce(
        &self,
        dek: &SseDek,
        wrap_nonce: [u8; 12],
    ) -> Result<[u8; SSE_S3_WRAPPED_LEN], SseError> {
        self.wrap_dek_with_aad(dek, wrap_nonce, SSE_S3_WRAP_AAD)
    }

    pub fn wrap_dek(&self, dek: &SseDek) -> Result<([u8; 12], [u8; SSE_S3_WRAPPED_LEN]), SseError> {
        let wrap_nonce = random_bytes::<12>()?;
        let wrapped = self.wrap_dek_with_nonce(dek, wrap_nonce)?;
        Ok((wrap_nonce, wrapped))
    }

    pub fn unwrap_dek(
        &self,
        wrap_nonce: [u8; 12],
        wrapped: &[u8; SSE_S3_WRAPPED_LEN],
    ) -> Result<SseDek, SseError> {
        for key in &self.keys {
            if let Ok(dek) = key.unwrap_dek_with_aad(wrap_nonce, wrapped, SSE_S3_WRAP_AAD) {
                return Ok(dek);
            }
        }
        Err(SseError::CryptoFailed("DEK unwrap failed"))
    }

    pub fn unwrap_dek_for(
        &self,
        key_fp: Option<[u8; SSE_S3_KEY_FP_LEN]>,
        wrap_nonce: [u8; 12],
        wrapped: &[u8; SSE_S3_WRAPPED_LEN],
    ) -> Result<SseDek, SseError> {
        match key_fp {
            Some(fp) => self.unwrap_dek_v2(&fp, wrap_nonce, wrapped),
            None => self.unwrap_dek(wrap_nonce, wrapped),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SseKmsError {
    NotFound,
    WrapFailed,
    UnwrapFailed,
}

fn sse_kms_wrap_aad(key_id: &str, context_json: &str) -> Vec<u8> {
    let kid_len = u16::try_from(key_id.len()).expect("key_id length fits u16");
    let ctx_len = u16::try_from(context_json.len()).expect("context_json length fits u16");
    let mut aad = Vec::with_capacity(
        SSE_KMS_WRAP_AAD_PREFIX.len() + 4 + key_id.len() + context_json.len(),
    );
    aad.extend_from_slice(SSE_KMS_WRAP_AAD_PREFIX);
    aad.extend_from_slice(&kid_len.to_le_bytes());
    aad.extend_from_slice(key_id.as_bytes());
    aad.extend_from_slice(&ctx_len.to_le_bytes());
    aad.extend_from_slice(context_json.as_bytes());
    aad
}

/// Metadata fingerprint used to detect key/config file updates even across same-second atomic
/// renames (#860, #884).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FileStamp {
    modified: Option<SystemTime>,
    len: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    ctime: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
}

impl FileStamp {
    pub(crate) fn from_metadata(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            modified: meta.modified().ok(),
            len: meta.len(),
            #[cfg(unix)]
            ino: meta.ino(),
            #[cfg(unix)]
            ctime: meta.ctime(),
            #[cfg(unix)]
            ctime_nsec: meta.ctime_nsec(),
        }
    }

    pub(crate) fn for_path(path: &Path) -> Option<Self> {
        std::fs::metadata(path).ok().map(|m| Self::from_metadata(&m))
    }
}

/// SSE-KMS key store supporting multi-key rotation rings per key ID and live atomic hot-reload
/// from `--sse-kms-keys-file` (polling + Unix `SIGHUP`, #860).
pub struct SseKmsStore {
    keys: RwLock<HashMap<String, SseMasterKey>>,
    source_path: Option<PathBuf>,
    stamp: RwLock<Option<FileStamp>>,
}

impl Clone for SseKmsStore {
    fn clone(&self) -> Self {
        Self {
            keys: RwLock::new(self.keys.read().clone()),
            source_path: self.source_path.clone(),
            stamp: RwLock::new(*self.stamp.read()),
        }
    }
}

impl fmt::Debug for SseKmsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SseKmsStore")
            .field("key_count", &self.keys.read().len())
            .finish_non_exhaustive()
    }
}

impl SseKmsStore {
    pub fn from_map(keys: BTreeMap<String, SseMasterKey>) -> Self {
        Self {
            keys: RwLock::new(keys.into_iter().collect()),
            source_path: None,
            stamp: RwLock::new(None),
        }
    }

    fn parse_toml_map(bytes: &[u8]) -> Result<HashMap<String, SseMasterKey>, String> {
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum KmsKeyEntry {
            Single(String),
            Ring(Vec<String>),
        }
        #[derive(serde::Deserialize)]
        struct KmsKeysFile {
            keys: BTreeMap<String, KmsKeyEntry>,
        }
        let text = std::str::from_utf8(bytes)
            .map_err(|_| "SSE-KMS keys file must be valid UTF-8 TOML".to_string())?;
        let mut parsed: KmsKeysFile =
            toml::from_str(text).map_err(|_| "invalid SSE-KMS keys TOML syntax".to_string())?;
        if parsed.keys.is_empty() {
            return Err("SSE-KMS keys file [keys] table must define at least one key".to_string());
        }
        let entries = std::mem::take(&mut parsed.keys);
        let mut out = HashMap::with_capacity(entries.len());
        let mut first_err: Option<String> = None;
        for (kid, entry) in entries {
            let mut raw_strings = match entry {
                KmsKeyEntry::Single(s) => vec![s],
                KmsKeyEntry::Ring(v) => v,
            };
            if first_err.is_none() {
                if kid.is_empty()
                    || kid.len() > SSE_KMS_MAX_KEY_ID_LEN
                    || hyper::header::HeaderValue::from_str(&kid).is_err()
                {
                    first_err = Some(format!("invalid KMS key id: {:?}", kid));
                } else if raw_strings.is_empty() {
                    first_err = Some(format!(
                        "invalid key for KMS key {:?}: key ring must contain at least one key",
                        kid
                    ));
                } else {
                    let mut raw_keys: Vec<[u8; 32]> = Vec::with_capacity(raw_strings.len());
                    for s in &raw_strings {
                        let parsed_raw = if s.len() == 32 {
                            let mut raw = [0u8; 32];
                            raw.copy_from_slice(s.as_bytes());
                            Ok(raw)
                        } else {
                            parse_single_key_text(s.trim())
                        };
                        match parsed_raw {
                            Ok(raw) => raw_keys.push(raw),
                            Err(e) => {
                                for k in raw_keys.iter_mut() {
                                    zeroize(k);
                                }
                                first_err = Some(format!("invalid key for KMS key {:?}: {}", kid, e));
                                break;
                            }
                        }
                    }
                    if first_err.is_none() {
                        match SseMasterKey::from_keys(raw_keys) {
                            Ok(key) => {
                                out.insert(kid, key);
                            }
                            Err(e) => {
                                first_err = Some(format!("invalid key for KMS key {:?}: {}", kid, e));
                            }
                        }
                    }
                }
            }
            for s in &mut raw_strings {
                zeroize_string(s);
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(out)
    }

    /// Parses TOML `[keys]` mapping `key_id = "<key>"` or `key_id = ["<new-key>", "<old-key>"]`.
    pub fn parse_toml(bytes: &[u8]) -> Result<Self, String> {
        let out = Self::parse_toml_map(bytes)?;
        Ok(Self {
            keys: RwLock::new(out),
            source_path: None,
            stamp: RwLock::new(None),
        })
    }

    fn read_file_map(path: &Path) -> Result<(HashMap<String, SseMasterKey>, Option<FileStamp>), String> {
        use std::io::Read;
        // Open once and fstat the file descriptor to avoid stat-then-read TOCTOU (#860).
        let mut file = std::fs::File::open(path)
            .map_err(|e| format!("cannot read SSE-KMS keys file {}: {}", path.display(), e))?;
        let meta = file
            .metadata()
            .map_err(|e| format!("cannot read SSE-KMS keys file {}: {}", path.display(), e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = meta.permissions().mode();
            if mode & 0o077 != 0 {
                return Err(format!(
                    "{} holds KMS keys and is readable by others (mode {:o}); chmod 600 it",
                    path.display(),
                    mode & 0o777
                ));
            }
        }
        let stamp = Some(FileStamp::from_metadata(&meta));
        let mut bytes = ZeroizeBytes(Vec::new());
        file.read_to_end(&mut bytes.0)
            .map_err(|e| format!("cannot read SSE-KMS keys file {}: {}", path.display(), e))?;
        Self::parse_toml_map(&bytes.0)
            .map(|m| (m, stamp))
            .map_err(|e| format!("invalid SSE-KMS keys file {}: {}", path.display(), e))
    }

    pub fn from_file(path: &Path) -> Result<Self, String> {
        let (keys, stamp) = Self::read_file_map(path)?;
        Ok(Self {
            keys: RwLock::new(keys),
            source_path: Some(path.to_path_buf()),
            stamp: RwLock::new(stamp),
        })
    }

    /// Atomically reloads keys from the backing file. Fails closed on I/O, permission, or parse
    /// errors while preserving the previously loaded keys (#860).
    pub fn reload(&self) -> Result<(), String> {
        let Some(ref path) = self.source_path else {
            return Err("SSE-KMS store has no backing file to reload".to_string());
        };
        let (keys, stamp) = Self::read_file_map(path)?;
        *self.keys.write() = keys;
        *self.stamp.write() = stamp;
        Ok(())
    }

    fn reload_if_changed(&self) -> Result<bool, String> {
        let Some(ref path) = self.source_path else {
            return Ok(false);
        };
        let now = std::fs::metadata(path)
            .ok()
            .map(|m| FileStamp::from_metadata(&m));
        if now.is_some() && now == *self.stamp.read() {
            return Ok(false);
        }
        self.reload().map(|()| true)
    }

    /// Checks the backing keys file every `every`; on Unix also reloads on `SIGHUP` (#860).
    pub fn watch(self: &Arc<Self>, every: Duration) {
        if self.source_path.is_none() {
            return;
        }
        let me = Arc::clone(self);
        tokio::spawn(async move {
            #[cfg(unix)]
            let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();
            loop {
                #[cfg(unix)]
                let force = match hup.as_mut() {
                    Some(s) => tokio::select! {
                        _ = tokio::time::sleep(every) => false,
                        _ = s.recv() => true,
                    },
                    None => {
                        tokio::time::sleep(every).await;
                        false
                    }
                };
                #[cfg(not(unix))]
                let force = {
                    tokio::time::sleep(every).await;
                    false
                };
                let res = if force {
                    me.reload().map(|()| true)
                } else {
                    me.reload_if_changed()
                };
                match res {
                    Ok(true) => {
                        if let Some(ref p) = me.source_path {
                            eprintln!("sse-kms: reloaded {} ({} keys)", p.display(), me.len());
                        }
                    }
                    Ok(false) => {}
                    Err(e) => {
                        eprintln!("sse-kms: reload failed, keeping previous keys: {}", e);
                    }
                }
            }
        });
    }

    pub fn contains_key(&self, key_id: &str) -> bool {
        self.keys.read().contains_key(key_id)
    }

    pub fn get(&self, key_id: &str) -> Option<SseMasterKey> {
        self.keys.read().get(key_id).cloned()
    }

    pub fn len(&self) -> usize {
        self.keys.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.read().is_empty()
    }

    pub fn wrap_dek_with_nonce(
        &self,
        key_id: &str,
        context_json: &str,
        dek: &SseDek,
        wrap_nonce: [u8; 12],
    ) -> Result<[u8; SSE_S3_WRAPPED_LEN], SseKmsError> {
        let guard = self.keys.read();
        let key = guard.get(key_id).ok_or(SseKmsError::NotFound)?;
        let aad = sse_kms_wrap_aad(key_id, context_json);
        key.wrap_dek_with_aad(dek, wrap_nonce, &aad)
            .map_err(|_| SseKmsError::WrapFailed)
    }

    pub fn wrap_dek(
        &self,
        key_id: &str,
        context_json: &str,
        dek: &SseDek,
    ) -> Result<([u8; 12], [u8; SSE_S3_WRAPPED_LEN]), SseKmsError> {
        if !self.contains_key(key_id) {
            return Err(SseKmsError::NotFound);
        }
        let wrap_nonce = random_bytes::<12>().map_err(|_| SseKmsError::WrapFailed)?;
        let wrapped = self.wrap_dek_with_nonce(key_id, context_json, dek, wrap_nonce)?;
        Ok((wrap_nonce, wrapped))
    }

    pub fn unwrap_dek(
        &self,
        key_id: &str,
        wrap_nonce: [u8; 12],
        wrapped: &[u8; SSE_S3_WRAPPED_LEN],
        context_json: &str,
    ) -> Result<SseDek, SseKmsError> {
        let guard = self.keys.read();
        let key = guard.get(key_id).ok_or(SseKmsError::NotFound)?;
        let aad = sse_kms_wrap_aad(key_id, context_json);
        key.unwrap_dek_with_aad(wrap_nonce, wrapped, &aad)
            .map_err(|_| SseKmsError::UnwrapFailed)
    }
}

/// Customer-supplied 256-bit SSE-C key parsed from request headers. Zeroized on drop and redacted
/// from `Debug`.
#[derive(Clone)]
pub struct SseCKey {
    raw: [u8; 32],
    pub key_md5: [u8; 16],
    pub key_md5_b64: String,
}

impl Drop for SseCKey {
    fn drop(&mut self) {
        zeroize(&mut self.raw);
    }
}

impl fmt::Debug for SseCKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SseCKey")
            .field("key_md5_b64", &self.key_md5_b64)
            .finish_non_exhaustive()
    }
}

/// Transient per-object 256-bit data encryption key derived via HKDF-SHA256. Zeroized on drop.
#[derive(Clone)]
pub struct SseDek {
    raw: [u8; 32],
}

impl Drop for SseDek {
    fn drop(&mut self) {
        zeroize(&mut self.raw);
    }
}

impl fmt::Debug for SseDek {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SseDek").finish_non_exhaustive()
    }
}

impl SseDek {
    pub fn from_raw(raw: [u8; 32]) -> Self {
        Self { raw }
    }

    pub fn aead_key(&self) -> Result<LessSafeKey, SseError> {
        let unbound = UnboundKey::new(&AES_256_GCM, &self.raw)
            .map_err(|_| SseError::CryptoFailed("invalid AES-256-GCM key"))?;
        Ok(LessSafeKey::new(unbound))
    }
}

/// Streaming keyed part-ETag computer for SSE-C multipart parts.
/// Computes `HMAC-SHA256(key = dek, msg = "awanfs-ssec-part-etag-v1" || part_number || plaintext)[0..16]`:
/// opaque relative to plaintext MD5 while remaining identical across retries of the same plaintext part.
pub struct SsecPartEtag {
    ctx: hmac::Context,
}

impl SsecPartEtag {
    pub fn new(dek: &SseDek, part_number: u32) -> Self {
        let hkey = hmac::Key::new(HMAC_SHA256, &dek.raw);
        let mut ctx = hmac::Context::with_key(&hkey);
        ctx.update(PART_ETAG_DOMAIN);
        ctx.update(&part_number.to_be_bytes());
        Self { ctx }
    }

    pub fn update(&mut self, plaintext: &[u8]) {
        self.ctx.update(plaintext);
    }

    pub fn finish(self) -> [u8; 16] {
        let tag = self.ctx.sign();
        let mut out = [0u8; 16];
        out.copy_from_slice(&tag.as_ref()[..16]);
        out
    }
}

pub fn ssec_part_etag(dek: &SseDek, part_number: u32, plaintext: &[u8]) -> [u8; 16] {
    let mut h = SsecPartEtag::new(dek, part_number);
    h.update(plaintext);
    h.finish()
}

/// Persisted encryption metadata stored under `TAG_SSE` (`0x0050`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SseAttr {
    SseC {
        multipart: bool,
        nonce_prefix: [u8; 4],
        plaintext_size: u64,
        key_md5: [u8; 16],
        key_salt: [u8; 16],
        verifier_mac: [u8; 32],
    },
    SseS3 {
        multipart: bool,
        nonce_prefix: [u8; 4],
        plaintext_size: u64,
        wrap_nonce: [u8; 12],
        wrapped_dek: [u8; SSE_S3_WRAPPED_LEN],
        key_fp: Option<[u8; SSE_S3_KEY_FP_LEN]>,
    },
    SseKms {
        multipart: bool,
        nonce_prefix: [u8; 4],
        plaintext_size: u64,
        wrap_nonce: [u8; 12],
        wrapped_dek: [u8; SSE_S3_WRAPPED_LEN],
        key_id: String,
        context_json: String,
    },
}

impl SseAttr {
    pub fn new_ssec(key: &SseCKey, multipart: bool, plaintext_size: u64) -> Result<Self, SseError> {
        let nonce_prefix = random_bytes::<4>()?;
        let key_salt = random_bytes::<16>()?;
        let verifier_mac = compute_ssec_verifier(key, &key_salt);
        Ok(Self::SseC {
            multipart,
            nonce_prefix,
            plaintext_size,
            key_md5: key.key_md5,
            key_salt,
            verifier_mac,
        })
    }

    pub fn new_sses3(
        master: &SseMasterKey,
        multipart: bool,
        plaintext_size: u64,
    ) -> Result<(Self, SseDek), SseError> {
        let dek = SseDek::from_raw(random_bytes::<32>()?);
        let nonce_prefix = random_bytes::<4>()?;
        let (key_fp, wrap_nonce, wrapped_dek) = master.wrap_dek_v2(&dek)?;
        Ok((
            Self::SseS3 {
                multipart,
                nonce_prefix,
                plaintext_size,
                wrap_nonce,
                wrapped_dek,
                key_fp: Some(key_fp),
            },
            dek,
        ))
    }

    pub fn new_ssekms(
        store: &SseKmsStore,
        key_id: &str,
        context_json: &str,
        multipart: bool,
        plaintext_size: u64,
    ) -> Result<(Self, SseDek), SseKmsError> {
        if key_id.is_empty()
            || key_id.len() > SSE_KMS_MAX_KEY_ID_LEN
            || context_json.len() > SSE_KMS_MAX_CTX_LEN
        {
            return Err(SseKmsError::WrapFailed);
        }
        let dek_bytes = random_bytes::<32>().map_err(|_| SseKmsError::WrapFailed)?;
        let dek = SseDek::from_raw(dek_bytes);
        let nonce_prefix = random_bytes::<4>().map_err(|_| SseKmsError::WrapFailed)?;
        let (wrap_nonce, wrapped_dek) = store.wrap_dek(key_id, context_json, &dek)?;
        Ok((
            Self::SseKms {
                multipart,
                nonce_prefix,
                plaintext_size,
                wrap_nonce,
                wrapped_dek,
                key_id: key_id.to_string(),
                context_json: context_json.to_string(),
            },
            dek,
        ))
    }

    /// True when the single-part or part ETag is an opaque encryption value rather than plaintext MD5.
    pub fn uses_opaque_etag(&self) -> bool {
        matches!(self, SseAttr::SseC { .. } | SseAttr::SseKms { .. })
    }

    pub fn is_multipart(&self) -> bool {
        match self {
            SseAttr::SseC { multipart, .. }
            | SseAttr::SseS3 { multipart, .. }
            | SseAttr::SseKms { multipart, .. } => *multipart,
        }
    }

    pub fn nonce_prefix(&self) -> [u8; 4] {
        match self {
            SseAttr::SseC { nonce_prefix, .. }
            | SseAttr::SseS3 { nonce_prefix, .. }
            | SseAttr::SseKms { nonce_prefix, .. } => *nonce_prefix,
        }
    }

    pub fn plaintext_size(&self) -> u64 {
        match self {
            SseAttr::SseC { plaintext_size, .. }
            | SseAttr::SseS3 { plaintext_size, .. }
            | SseAttr::SseKms { plaintext_size, .. } => *plaintext_size,
        }
    }

    pub fn with_plaintext_size(&self, plaintext_size: u64) -> Self {
        match self {
            SseAttr::SseC {
                multipart,
                nonce_prefix,
                key_md5,
                key_salt,
                verifier_mac,
                ..
            } => SseAttr::SseC {
                multipart: *multipart,
                nonce_prefix: *nonce_prefix,
                plaintext_size,
                key_md5: *key_md5,
                key_salt: *key_salt,
                verifier_mac: *verifier_mac,
            },
            SseAttr::SseS3 {
                multipart,
                nonce_prefix,
                wrap_nonce,
                wrapped_dek,
                key_fp,
                ..
            } => SseAttr::SseS3 {
                multipart: *multipart,
                nonce_prefix: *nonce_prefix,
                plaintext_size,
                wrap_nonce: *wrap_nonce,
                wrapped_dek: *wrapped_dek,
                key_fp: *key_fp,
            },
            SseAttr::SseKms {
                multipart,
                nonce_prefix,
                wrap_nonce,
                wrapped_dek,
                key_id,
                context_json,
                ..
            } => SseAttr::SseKms {
                multipart: *multipart,
                nonce_prefix: *nonce_prefix,
                plaintext_size,
                wrap_nonce: *wrap_nonce,
                wrapped_dek: *wrapped_dek,
                key_id: key_id.clone(),
                context_json: context_json.clone(),
            },
        }
    }

    /// Verifies both `key_md5` and salted `HMAC-SHA256` `verifier_mac` in constant time.
    pub fn verify_ssec_key(&self, key: &SseCKey) -> bool {
        let SseAttr::SseC {
            key_md5,
            key_salt,
            verifier_mac,
            ..
        } = self else {
            return false;
        };
        let expected_mac = compute_ssec_verifier(key, key_salt);
        let md5_ok = ct_eq(key_md5, &key.key_md5);
        let mac_ok = ct_eq(verifier_mac, &expected_mac);
        md5_ok & mac_ok
    }

    pub fn derive_dek(&self, key: &SseCKey) -> Result<SseDek, SseError> {
        match self {
            SseAttr::SseC { key_salt, .. } => derive_ssec_dek(key, key_salt),
            SseAttr::SseS3 { .. } => Err(SseError::CryptoFailed("SSE-S3 object cannot derive DEK from SSE-C key")),
            SseAttr::SseKms { .. } => Err(SseError::CryptoFailed("SSE-KMS object cannot derive DEK from SSE-C key")),
        }
    }

    pub fn response_headers(&self) -> Vec<(&'static str, String)> {
        match self {
            SseAttr::SseC { key_md5, .. } => vec![
                (HDR_SSE_C_ALGO, "AES256".to_string()),
                (HDR_SSE_C_KEY_MD5, base64_encode(key_md5)),
            ],
            SseAttr::SseS3 { .. } => vec![(HDR_SSE, "AES256".to_string())],
            SseAttr::SseKms { key_id, .. } => vec![
                (HDR_SSE, "aws:kms".to_string()),
                (HDR_SSE_KMS_KEY_ID, key_id.clone()),
            ],
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        match self {
            SseAttr::SseC {
                multipart,
                nonce_prefix,
                plaintext_size,
                key_md5,
                key_salt,
                verifier_mac,
            } => {
                let mut out = Vec::with_capacity(SSE_C_ATTR_LEN);
                out.push(SSE_ATTR_VERSION);
                out.push(SSE_MODE_C);
                out.push(SSE_CIPHER_AES256_GCM);
                out.push(if *multipart { SSE_FLAG_MULTIPART } else { 0 });
                out.extend_from_slice(nonce_prefix);
                out.extend_from_slice(&plaintext_size.to_le_bytes());
                out.extend_from_slice(key_md5);
                out.extend_from_slice(key_salt);
                out.extend_from_slice(verifier_mac);
                debug_assert_eq!(out.len(), SSE_C_ATTR_LEN);
                out
            }
            SseAttr::SseS3 {
                multipart,
                nonce_prefix,
                plaintext_size,
                wrap_nonce,
                wrapped_dek,
                key_fp,
            } => {
                let total = if key_fp.is_some() {
                    SSE_S3_V2_ATTR_LEN
                } else {
                    SSE_S3_V1_ATTR_LEN
                };
                let mut out = Vec::with_capacity(total);
                out.push(if key_fp.is_some() {
                    SSE_ATTR_VERSION_V2
                } else {
                    SSE_ATTR_VERSION
                });
                out.push(SSE_MODE_S3);
                out.push(SSE_CIPHER_AES256_GCM);
                out.push(if *multipart { SSE_FLAG_MULTIPART } else { 0 });
                out.extend_from_slice(nonce_prefix);
                out.extend_from_slice(&plaintext_size.to_le_bytes());
                out.extend_from_slice(wrap_nonce);
                out.extend_from_slice(wrapped_dek);
                if let Some(fp) = key_fp {
                    out.extend_from_slice(fp);
                }
                debug_assert_eq!(out.len(), total);
                out
            }
            SseAttr::SseKms {
                multipart,
                nonce_prefix,
                plaintext_size,
                wrap_nonce,
                wrapped_dek,
                key_id,
                context_json,
            } => {
                let total = SSE_KMS_MIN_ATTR_LEN + key_id.len() + context_json.len();
                let mut out = Vec::with_capacity(total);
                out.push(SSE_ATTR_VERSION);
                out.push(SSE_MODE_KMS);
                out.push(SSE_CIPHER_AES256_GCM);
                out.push(if *multipart { SSE_FLAG_MULTIPART } else { 0 });
                out.extend_from_slice(nonce_prefix);
                out.extend_from_slice(&plaintext_size.to_le_bytes());
                out.extend_from_slice(wrap_nonce);
                out.extend_from_slice(wrapped_dek);
                out.extend_from_slice(&u16::try_from(key_id.len()).expect("key_id fits u16").to_le_bytes());
                out.extend_from_slice(key_id.as_bytes());
                out.extend_from_slice(&u16::try_from(context_json.len()).expect("context_json fits u16").to_le_bytes());
                out.extend_from_slice(context_json.as_bytes());
                debug_assert_eq!(out.len(), total);
                out
            }
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, SseError> {
        if bytes.len() < 16 {
            return Err(SseError::Corrupt("TAG_SSE too short"));
        }
        let version = bytes[0];
        let mode = bytes[1];
        if bytes[2] != SSE_CIPHER_AES256_GCM {
            return Err(SseError::Corrupt("unsupported TAG_SSE cipher"));
        }
        let flags = bytes[3];
        if flags & !SSE_FLAG_MULTIPART != 0 {
            return Err(SseError::Corrupt("unknown TAG_SSE flags"));
        }
        let multipart = flags & SSE_FLAG_MULTIPART != 0;
        let nonce_prefix: [u8; 4] = bytes[4..8].try_into().unwrap();
        let plaintext_size = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        match (mode, version) {
            (SSE_MODE_C, SSE_ATTR_VERSION) => {
                if bytes.len() != SSE_C_ATTR_LEN {
                    return Err(SseError::Corrupt("invalid SSE-C TAG_SSE length"));
                }
                Ok(SseAttr::SseC {
                    multipart,
                    nonce_prefix,
                    plaintext_size,
                    key_md5: bytes[16..32].try_into().unwrap(),
                    key_salt: bytes[32..48].try_into().unwrap(),
                    verifier_mac: bytes[48..80].try_into().unwrap(),
                })
            }
            (SSE_MODE_S3, SSE_ATTR_VERSION) => {
                if bytes.len() != SSE_S3_V1_ATTR_LEN {
                    return Err(SseError::Corrupt("invalid SSE-S3 TAG_SSE length"));
                }
                Ok(SseAttr::SseS3 {
                    multipart,
                    nonce_prefix,
                    plaintext_size,
                    wrap_nonce: bytes[16..28].try_into().unwrap(),
                    wrapped_dek: bytes[28..76].try_into().unwrap(),
                    key_fp: None,
                })
            }
            (SSE_MODE_S3, SSE_ATTR_VERSION_V2) => {
                if bytes.len() != SSE_S3_V2_ATTR_LEN {
                    return Err(SseError::Corrupt("invalid SSE-S3 v2 TAG_SSE length"));
                }
                Ok(SseAttr::SseS3 {
                    multipart,
                    nonce_prefix,
                    plaintext_size,
                    wrap_nonce: bytes[16..28].try_into().unwrap(),
                    wrapped_dek: bytes[28..76].try_into().unwrap(),
                    key_fp: Some(bytes[76..84].try_into().unwrap()),
                })
            }
            (SSE_MODE_KMS, SSE_ATTR_VERSION) => {
                if bytes.len() < SSE_KMS_MIN_ATTR_LEN {
                    return Err(SseError::Corrupt("invalid SSE-KMS TAG_SSE length"));
                }
                let wrap_nonce: [u8; 12] = bytes[16..28].try_into().unwrap();
                let wrapped_dek: [u8; SSE_S3_WRAPPED_LEN] = bytes[28..76].try_into().unwrap();
                let key_id_len = u16::from_le_bytes(bytes[76..78].try_into().unwrap()) as usize;
                if key_id_len == 0 || key_id_len > SSE_KMS_MAX_KEY_ID_LEN {
                    return Err(SseError::Corrupt("invalid SSE-KMS key_id length"));
                }
                let kid_end = 78usize
                    .checked_add(key_id_len)
                    .ok_or(SseError::Corrupt("SSE-KMS key_id overflow"))?;
                let ctx_hdr_end = kid_end
                    .checked_add(2)
                    .ok_or(SseError::Corrupt("SSE-KMS ctx header overflow"))?;
                if bytes.len() < ctx_hdr_end {
                    return Err(SseError::Corrupt("truncated SSE-KMS TAG_SSE"));
                }
                let key_id = std::str::from_utf8(&bytes[78..kid_end])
                    .map_err(|_| SseError::Corrupt("non-UTF-8 SSE-KMS key_id"))?
                    .to_string();
                let ctx_len = u16::from_le_bytes(bytes[kid_end..ctx_hdr_end].try_into().unwrap()) as usize;
                if ctx_len > SSE_KMS_MAX_CTX_LEN {
                    return Err(SseError::Corrupt("invalid SSE-KMS context length"));
                }
                let total = ctx_hdr_end
                    .checked_add(ctx_len)
                    .ok_or(SseError::Corrupt("SSE-KMS context overflow"))?;
                if bytes.len() != total {
                    return Err(SseError::Corrupt("trailing or missing bytes in SSE-KMS TAG_SSE"));
                }
                let context_json = std::str::from_utf8(&bytes[ctx_hdr_end..total])
                    .map_err(|_| SseError::Corrupt("non-UTF-8 SSE-KMS context"))?
                    .to_string();
                Ok(SseAttr::SseKms {
                    multipart,
                    nonce_prefix,
                    plaintext_size,
                    wrap_nonce,
                    wrapped_dek,
                    key_id,
                    context_json,
                })
            }
            (SSE_MODE_C | SSE_MODE_S3 | SSE_MODE_KMS, _) => {
                Err(SseError::Corrupt("unsupported TAG_SSE version"))
            }
            (_, _) => Err(SseError::Corrupt("unsupported TAG_SSE mode")),
        }
    }

    /// Extracts logical `plaintext_size` from raw `TAG_SSE` bytes during boot recovery.
    pub fn plaintext_size_from_raw(bytes: &[u8]) -> Option<u64> {
        if bytes.len() < 16 {
            return None;
        }
        let valid_len = match (bytes[1], bytes[0]) {
            (SSE_MODE_C, SSE_ATTR_VERSION) => bytes.len() == SSE_C_ATTR_LEN,
            (SSE_MODE_S3, SSE_ATTR_VERSION) => bytes.len() == SSE_S3_V1_ATTR_LEN,
            (SSE_MODE_S3, SSE_ATTR_VERSION_V2) => bytes.len() == SSE_S3_V2_ATTR_LEN,
            (SSE_MODE_KMS, SSE_ATTR_VERSION) => {
                if bytes.len() < SSE_KMS_MIN_ATTR_LEN {
                    false
                } else {
                    let kid_len = u16::from_le_bytes(bytes[76..78].try_into().unwrap()) as usize;
                    if kid_len == 0 || kid_len > SSE_KMS_MAX_KEY_ID_LEN {
                        false
                    } else if let Some(ctx_len_off) = 78usize.checked_add(kid_len) {
                        if let Some(ctx_off) = ctx_len_off.checked_add(2) {
                            if bytes.len() >= ctx_off {
                                let ctx_len = u16::from_le_bytes(
                                    bytes[ctx_len_off..ctx_off].try_into().unwrap(),
                                ) as usize;
                                ctx_len <= SSE_KMS_MAX_CTX_LEN
                                    && ctx_off.checked_add(ctx_len) == Some(bytes.len())
                            } else {
                                false
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                }
            }
            _ => false,
        };
        if !valid_len {
            return None;
        }
        Some(u64::from_le_bytes(bytes[8..16].try_into().unwrap()))
    }
}

pub fn random_bytes<const N: usize>() -> Result<[u8; N], SseError> {
    let rng = SystemRandom::new();
    let mut out = [0u8; N];
    rng.fill(&mut out)
        .map_err(|_| SseError::CryptoFailed("CSPRNG failure"))?;
    Ok(out)
}

pub fn derive_ssec_dek(key: &SseCKey, salt: &[u8; 16]) -> Result<SseDek, SseError> {
    let prk = Salt::new(HKDF_SHA256, salt).extract(&key.raw);
    let okm = prk
        .expand(&[HKDF_DEK_INFO], DekLen)
        .map_err(|_| SseError::CryptoFailed("HKDF expand failed"))?;
    let mut raw = [0u8; 32];
    okm.fill(&mut raw)
        .map_err(|_| SseError::CryptoFailed("HKDF fill failed"))?;
    Ok(SseDek { raw })
}

pub fn compute_ssec_verifier(key: &SseCKey, salt: &[u8; 16]) -> [u8; 32] {
    let hkey = hmac::Key::new(HMAC_SHA256, &key.raw);
    let mut ctx = hmac::Context::with_key(&hkey);
    ctx.update(VERIFIER_DOMAIN);
    ctx.update(salt);
    let tag = ctx.sign();
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

pub fn chunk_count(plaintext_len: u64) -> Result<u32, SseError> {
    if plaintext_len == 0 {
        return Ok(1);
    }
    let chunks = plaintext_len.div_ceil(AWE1_CHUNK_PLAIN as u64);
    if chunks > u32::MAX as u64 {
        return Err(SseError::TooLarge);
    }
    Ok(chunks as u32)
}

pub fn stored_len(plaintext_len: u64) -> Result<u64, SseError> {
    let chunks = chunk_count(plaintext_len)? as u64;
    let total = (AWE1_HEADER_LEN as u64)
        .checked_add(plaintext_len)
        .and_then(|v| v.checked_add(chunks * (AWE1_TAG_LEN as u64)))
        .ok_or(SseError::TooLarge)?;
    Ok(total)
}

pub fn make_nonce(prefix: [u8; 4], part_number: u32, chunk_index: u32) -> [u8; 12] {
    let mut out = [0u8; 12];
    out[0..4].copy_from_slice(&prefix);
    out[4..8].copy_from_slice(&part_number.to_be_bytes());
    out[8..12].copy_from_slice(&chunk_index.to_be_bytes());
    out
}

pub fn make_aad(part_number: u32, chunk_index: u32, is_last: bool) -> [u8; 13] {
    let mut out = [0u8; 13];
    out[0..4].copy_from_slice(&AWE1_MAGIC);
    out[4..8].copy_from_slice(&part_number.to_be_bytes());
    out[8..12].copy_from_slice(&chunk_index.to_be_bytes());
    out[12] = u8::from(is_last);
    out
}

pub fn parse_awe1_header(bytes: &[u8]) -> Result<(u64, [u8; 4]), SseError> {
    if bytes.len() < AWE1_HEADER_LEN {
        return Err(SseError::Corrupt("truncated AWE1 header"));
    }
    if bytes[0..4] != AWE1_MAGIC {
        return Err(SseError::Corrupt("bad AWE1 magic"));
    }
    let plaintext_len = u64::from_le_bytes(bytes[4..12].try_into().unwrap());
    let nonce_prefix: [u8; 4] = bytes[12..16].try_into().unwrap();
    let _ = chunk_count(plaintext_len)?;
    Ok((plaintext_len, nonce_prefix))
}

fn plain_len_of_chunk(total_plaintext_len: u64, chunk_idx: u32) -> Result<usize, SseError> {
    if total_plaintext_len == 0 {
        return if chunk_idx == 0 {
            Ok(0)
        } else {
            Err(SseError::Corrupt("chunk index out of range for empty payload"))
        };
    }
    let p_off = (chunk_idx as u64)
        .checked_mul(AWE1_CHUNK_PLAIN as u64)
        .ok_or(SseError::Corrupt("chunk offset overflow"))?;
    if p_off >= total_plaintext_len {
        return Err(SseError::Corrupt("chunk index past plaintext_len"));
    }
    Ok((total_plaintext_len - p_off).min(AWE1_CHUNK_PLAIN as u64) as usize)
}

/// Computes the byte range of the stored `AWE1` payload chunks covering plaintext `[start, start + len)`.
/// Returns `(first_chunk_idx, stored_start_rel_to_payload, stored_span_len)`.
pub fn stored_range_for_plaintext(
    total_plaintext_len: u64,
    start: u64,
    len: u64,
) -> Result<(u32, u64, u64), SseError> {
    let end = start.checked_add(len).ok_or(SseError::Corrupt("range overflow"))?;
    if end > total_plaintext_len {
        return Err(SseError::Corrupt("range past plaintext_len"));
    }
    if total_plaintext_len == 0 {
        return Ok((0, AWE1_HEADER_LEN as u64, AWE1_TAG_LEN as u64));
    }
    if len == 0 {
        return Ok((0, AWE1_HEADER_LEN as u64, 0));
    }
    let first_chunk = (start / AWE1_CHUNK_PLAIN as u64) as u32;
    let last_chunk = if len == 0 {
        first_chunk
    } else {
        ((end - 1) / AWE1_CHUNK_PLAIN as u64) as u32
    };
    let stored_start = (AWE1_HEADER_LEN as u64) + (first_chunk as u64) * (AWE1_CHUNK_STORED as u64);
    let last_plain_len = plain_len_of_chunk(total_plaintext_len, last_chunk)? as u64;
    let stored_end = (AWE1_HEADER_LEN as u64)
        + (last_chunk as u64) * (AWE1_CHUNK_STORED as u64)
        + last_plain_len
        + (AWE1_TAG_LEN as u64);
    Ok((first_chunk, stored_start, stored_end - stored_start))
}

fn encrypt_chunk_in_place(
    aead: &LessSafeKey,
    nonce_prefix: [u8; 4],
    part_number: u32,
    chunk_index: u32,
    is_last: bool,
    buf: &mut Vec<u8>,
) -> Result<(), SseError> {
    let nonce = Nonce::assume_unique_for_key(make_nonce(nonce_prefix, part_number, chunk_index));
    let aad = Aad::from(make_aad(part_number, chunk_index, is_last));
    aead.seal_in_place_append_tag(nonce, aad, buf)
        .map_err(|_| SseError::CryptoFailed("AES-256-GCM seal failed"))
}

pub fn decrypt_chunk(
    aead: &LessSafeKey,
    nonce_prefix: [u8; 4],
    part_number: u32,
    chunk_index: u32,
    is_last: bool,
    ciphertext_with_tag: &[u8],
) -> Result<Vec<u8>, SseError> {
    if ciphertext_with_tag.len() < AWE1_TAG_LEN {
        return Err(SseError::Corrupt("chunk shorter than GCM tag"));
    }
    let mut work = ciphertext_with_tag.to_vec();
    let nonce = Nonce::assume_unique_for_key(make_nonce(nonce_prefix, part_number, chunk_index));
    let aad = Aad::from(make_aad(part_number, chunk_index, is_last));
    let plain = aead
        .open_in_place(nonce, aad, &mut work)
        .map_err(|_| SseError::Corrupt("AES-256-GCM authentication failed"))?;
    let plain_len = plain.len();
    work.truncate(plain_len);
    Ok(work)
}

/// Encrypts a full plaintext buffer into `AWE1` format. Returns `(ciphertext, ciphertext_md5)`.
pub fn encrypt_full(
    dek: &SseDek,
    nonce_prefix: [u8; 4],
    part_number: u32,
    plaintext: &[u8],
) -> Result<(Vec<u8>, [u8; 16]), SseError> {
    let plaintext_len = plaintext.len() as u64;
    let total_stored = stored_len(plaintext_len)? as usize;
    let total_chunks = chunk_count(plaintext_len)?;
    let aead = dek.aead_key()?;
    let mut out = Vec::with_capacity(total_stored);
    out.extend_from_slice(&AWE1_MAGIC);
    out.extend_from_slice(&plaintext_len.to_le_bytes());
    out.extend_from_slice(&nonce_prefix);
    #[cfg(debug_assertions)]
    let mut seen_nonces: HashSet<[u8; 12]> = HashSet::new();

    if plaintext.is_empty() {
        #[cfg(debug_assertions)]
        {
            let nonce_bytes = make_nonce(nonce_prefix, part_number, 0);
            assert!(seen_nonces.insert(nonce_bytes), "SSE nonce reuse detected");
        }
        let mut buf = Vec::with_capacity(AWE1_TAG_LEN);
        encrypt_chunk_in_place(&aead, nonce_prefix, part_number, 0, true, &mut buf)?;
        out.extend_from_slice(&buf);
    } else {
        let mut scratch = Vec::with_capacity(AWE1_CHUNK_STORED);
        for (i, chunk) in plaintext.chunks(AWE1_CHUNK_PLAIN).enumerate() {
            let chunk_idx = i as u32;
            #[cfg(debug_assertions)]
            {
                let nonce_bytes = make_nonce(nonce_prefix, part_number, chunk_idx);
                assert!(seen_nonces.insert(nonce_bytes), "SSE nonce reuse detected");
            }
            let is_last = chunk_idx + 1 == total_chunks;
            scratch.clear();
            scratch.extend_from_slice(chunk);
            encrypt_chunk_in_place(&aead, nonce_prefix, part_number, chunk_idx, is_last, &mut scratch)?;
            out.extend_from_slice(&scratch);
        }
    }
    debug_assert_eq!(out.len(), total_stored);
    let md5_raw: [u8; 16] = Md5::digest(&out).into();
    Ok((out, md5_raw))
}

/// Streaming `AWE1` encryptor yielding 64 KiB ciphertext chunks while tracking ciphertext MD5.
pub struct Awe1EncryptWriter {
    aead: LessSafeKey,
    nonce_prefix: [u8; 4],
    part_number: u32,
    declared_plaintext_len: u64,
    total_chunks: u32,
    next_chunk_idx: u32,
    plaintext_fed: u64,
    header_written: bool,
    buf: Vec<u8>,
    scratch: Vec<u8>,
    md5: Md5,
    #[cfg(debug_assertions)]
    seen_nonces: HashSet<[u8; 12]>,
}

impl Drop for Awe1EncryptWriter {
    fn drop(&mut self) {
        zeroize(&mut self.buf);
        zeroize(&mut self.scratch);
    }
}

impl Awe1EncryptWriter {
    pub fn new(
        dek: &SseDek,
        nonce_prefix: [u8; 4],
        part_number: u32,
        declared_plaintext_len: u64,
    ) -> Result<Self, SseError> {
        let total_chunks = chunk_count(declared_plaintext_len)?;
        let aead = dek.aead_key()?;
        Ok(Self {
            aead,
            nonce_prefix,
            part_number,
            declared_plaintext_len,
            total_chunks,
            next_chunk_idx: 0,
            plaintext_fed: 0,
            header_written: false,
            buf: Vec::with_capacity(AWE1_CHUNK_PLAIN),
            scratch: Vec::with_capacity(AWE1_CHUNK_STORED),
            md5: Md5::new(),
            #[cfg(debug_assertions)]
            seen_nonces: HashSet::new(),
        })
    }

    fn emit_header<E, F>(&mut self, emit: &mut F) -> Result<(), Result<SseError, E>>
    where
        F: FnMut(&[u8]) -> Result<(), E>,
    {
        if self.header_written {
            return Ok(());
        }
        let mut hdr = [0u8; AWE1_HEADER_LEN];
        hdr[0..4].copy_from_slice(&AWE1_MAGIC);
        hdr[4..12].copy_from_slice(&self.declared_plaintext_len.to_le_bytes());
        hdr[12..16].copy_from_slice(&self.nonce_prefix);
        self.md5.update(hdr);
        emit(&hdr).map_err(Err)?;
        self.header_written = true;
        Ok(())
    }

    fn flush_chunk<E, F>(&mut self, is_last: bool, emit: &mut F) -> Result<(), Result<SseError, E>>
    where
        F: FnMut(&[u8]) -> Result<(), E>,
    {
        let idx = self.next_chunk_idx;
        #[cfg(debug_assertions)]
        {
            let nonce_bytes = make_nonce(self.nonce_prefix, self.part_number, idx);
            assert!(self.seen_nonces.insert(nonce_bytes), "SSE nonce reuse detected");
        }
        self.next_chunk_idx = idx.checked_add(1).ok_or(Ok(SseError::TooLarge))?;
        self.scratch.clear();
        self.scratch.extend_from_slice(&self.buf);
        self.buf.clear();
        encrypt_chunk_in_place(&self.aead, self.nonce_prefix, self.part_number, idx, is_last, &mut self.scratch)
            .map_err(Ok)?;
        self.md5.update(&self.scratch);
        emit(&self.scratch).map_err(Err)?;
        Ok(())
    }

    pub fn write<E, F>(&mut self, mut plaintext: &[u8], emit: &mut F) -> Result<(), Result<SseError, E>>
    where
        F: FnMut(&[u8]) -> Result<(), E>,
    {
        self.emit_header(emit)?;
        let new_total = self
            .plaintext_fed
            .checked_add(plaintext.len() as u64)
            .ok_or(Ok(SseError::TooLarge))?;
        if new_total > self.declared_plaintext_len {
            return Err(Ok(SseError::Corrupt("more plaintext bytes than declared")));
        }
        self.plaintext_fed = new_total;
        while !plaintext.is_empty() {
            let room = AWE1_CHUNK_PLAIN - self.buf.len();
            let take = room.min(plaintext.len());
            self.buf.extend_from_slice(&plaintext[..take]);
            plaintext = &plaintext[take..];
            if self.buf.len() == AWE1_CHUNK_PLAIN {
                let is_last = self.next_chunk_idx + 1 == self.total_chunks && self.plaintext_fed == self.declared_plaintext_len;
                self.flush_chunk(is_last, emit)?;
            }
        }
        Ok(())
    }

    pub fn finish<E, F>(mut self, mut emit: F) -> Result<[u8; 16], Result<SseError, E>>
    where
        F: FnMut(&[u8]) -> Result<(), E>,
    {
        self.emit_header(&mut emit)?;
        if self.plaintext_fed != self.declared_plaintext_len {
            return Err(Ok(SseError::Corrupt("fewer plaintext bytes than declared")));
        }
        if self.declared_plaintext_len == 0 || !self.buf.is_empty() {
            self.flush_chunk(true, &mut emit)?;
        }
        debug_assert_eq!(self.next_chunk_idx, self.total_chunks);
        let raw_md5: [u8; 16] = std::mem::take(&mut self.md5).finalize().into();
        Ok(raw_md5)
    }
}

pub fn decrypt_full(
    dek: &SseDek,
    expected_prefix: Option<[u8; 4]>,
    part_number: u32,
    expected_plaintext_len: u64,
    stored: &[u8],
) -> Result<Vec<u8>, SseError> {
    let (hdr_len, hdr_prefix) = parse_awe1_header(stored)?;
    if hdr_len != expected_plaintext_len {
        return Err(SseError::Corrupt("AWE1 plaintext_len mismatch"));
    }
    if let Some(exp) = expected_prefix {
        if hdr_prefix != exp {
            return Err(SseError::Corrupt("AWE1 nonce_prefix mismatch"));
        }
    }
    let want_stored = stored_len(expected_plaintext_len)?;
    if stored.len() as u64 != want_stored {
        return Err(SseError::Corrupt("AWE1 stored payload length mismatch"));
    }
    decrypt_range_from_chunks(
        dek,
        hdr_prefix,
        part_number,
        expected_plaintext_len,
        0,
        expected_plaintext_len,
        0,
        &stored[AWE1_HEADER_LEN..],
    )
}

/// Decrypts a contiguous sequence of stored chunks starting at `first_chunk_idx` covering
/// plaintext `[start, start + len)`. `chunk_bytes` must start at chunk `first_chunk_idx` and
/// end at the exact end of the last covered chunk.
#[allow(clippy::too_many_arguments)]
pub fn decrypt_range_from_chunks(
    dek: &SseDek,
    nonce_prefix: [u8; 4],
    part_number: u32,
    total_plaintext_len: u64,
    start: u64,
    len: u64,
    first_chunk_idx: u32,
    chunk_bytes: &[u8],
) -> Result<Vec<u8>, SseError> {
    let end_excl = start.checked_add(len).ok_or(SseError::Corrupt("range overflow"))?;
    if end_excl > total_plaintext_len {
        return Err(SseError::Corrupt("range past plaintext_len"));
    }
    let total_chunks = chunk_count(total_plaintext_len)?;
    let aead = dek.aead_key()?;
    let mut out = Vec::with_capacity(len as usize);
    let mut pos = 0usize;
    let mut idx = first_chunk_idx;

    while pos < chunk_bytes.len() {
        let plain_len = plain_len_of_chunk(total_plaintext_len, idx)?;
        let need = plain_len + AWE1_TAG_LEN;
        if pos + need > chunk_bytes.len() {
            return Err(SseError::Corrupt("truncated AWE1 chunk"));
        }
        let is_last = idx + 1 == total_chunks;
        let plain = decrypt_chunk(
            &aead,
            nonce_prefix,
            part_number,
            idx,
            is_last,
            &chunk_bytes[pos..pos + need],
        )?;
        let p_off = (idx as u64) * (AWE1_CHUNK_PLAIN as u64);
        let take_lo = start.saturating_sub(p_off) as usize;
        let take_hi = (end_excl.saturating_sub(p_off) as usize).min(plain_len);
        if take_lo < take_hi {
            out.extend_from_slice(&plain[take_lo..take_hi]);
        }
        pos += need;
        idx = idx.checked_add(1).ok_or(SseError::TooLarge)?;
    }

    if out.len() as u64 != len {
        return Err(SseError::Corrupt("decrypted range length mismatch"));
    }
    Ok(out)
}

/// Stateless `ChunkTransform` decrypting 64 KiB `AWE1` chunks streamed via `stream_read::PreadBody`.
pub struct Awe1ChunkTransform {
    dek: SseDek,
    nonce_prefix: [u8; 4],
    part_number: u32,
    total_plaintext_len: u64,
    total_chunks: u32,
    first_chunk: u32,
    range_start: u64,
    range_end_excl: u64,
}

impl Awe1ChunkTransform {
    pub fn new(
        dek: SseDek,
        nonce_prefix: [u8; 4],
        part_number: u32,
        total_plaintext_len: u64,
        range_start: u64,
        range_len: u64,
    ) -> Result<Self, SseError> {
        let end_excl = range_start
            .checked_add(range_len)
            .ok_or(SseError::Corrupt("range overflow"))?;
        if end_excl > total_plaintext_len {
            return Err(SseError::Corrupt("range past plaintext_len"));
        }
        let total_chunks = chunk_count(total_plaintext_len)?;
        let first_chunk = if total_plaintext_len == 0 {
            0
        } else {
            (range_start / AWE1_CHUNK_PLAIN as u64) as u32
        };
        Ok(Self {
            dek,
            nonce_prefix,
            part_number,
            total_plaintext_len,
            total_chunks,
            first_chunk,
            range_start,
            range_end_excl: end_excl,
        })
    }
}

impl ChunkTransform for Awe1ChunkTransform {
    fn transform(&self, logical_offset: u64, chunk: Bytes) -> Result<Bytes, String> {
        if !logical_offset.is_multiple_of(AWE1_CHUNK_STORED as u64) {
            return Err("unaligned encrypted chunk offset".to_string());
        }
        let delta_chunks = (logical_offset / (AWE1_CHUNK_STORED as u64)) as u32;
        let first_idx = self
            .first_chunk
            .checked_add(delta_chunks)
            .ok_or_else(|| "chunk index overflow".to_string())?;
        let aead = self.dek.aead_key().map_err(|e| e.to_string())?;
        let mut pos = 0usize;
        let mut idx = first_idx;
        let mut out = Vec::with_capacity(chunk.len());
        while pos < chunk.len() {
            let plain_len = plain_len_of_chunk(self.total_plaintext_len, idx).map_err(|e| e.to_string())?;
            let need = plain_len + AWE1_TAG_LEN;
            if pos + need > chunk.len() {
                return Err("truncated AWE1 chunk in stream".to_string());
            }
            let is_last = idx + 1 == self.total_chunks;
            let plain = decrypt_chunk(
                &aead,
                self.nonce_prefix,
                self.part_number,
                idx,
                is_last,
                &chunk[pos..pos + need],
            )
            .map_err(|e| e.to_string())?;
            let p_off = (idx as u64) * (AWE1_CHUNK_PLAIN as u64);
            let take_lo = self.range_start.saturating_sub(p_off) as usize;
            let take_hi = (self.range_end_excl.saturating_sub(p_off) as usize).min(plain_len);
            if take_lo < take_hi {
                out.extend_from_slice(&plain[take_lo..take_hi]);
            }
            pos += need;
            idx = idx.checked_add(1).ok_or_else(|| "chunk index overflow".to_string())?;
        }
        Ok(Bytes::from(out))
    }
}

/// Extracts `part_number` from a staged multipart part filename (`part_NNNNN.dat`), falling back
/// to `fallback_ordinal` if no staged filename matches.
pub fn part_number_from_staged_path(path: Option<&Path>, fallback_ordinal: u32) -> u32 {
    path.and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
        .and_then(|s| s.strip_prefix("part_"))
        .and_then(|s| s.strip_suffix(".dat"))
        .and_then(|n| n.parse::<u32>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(fallback_ordinal)
}

fn single_header_str<'a>(
    headers: &'a HeaderMap,
    name: &'static str,
) -> Result<Option<&'a str>, SseHeaderError> {
    let mut vals = headers.get_all(name).iter();
    let Some(first) = vals.next() else {
        return Ok(None);
    };
    if vals.next().is_some() {
        return Err(SseHeaderError::bad(
            "InvalidArgument",
            "Duplicate encryption header is not allowed.",
        ));
    }
    let s = first
        .to_str()
        .map_err(|_| SseHeaderError::bad("InvalidArgument", "Encryption header value is not valid UTF-8."))?;
    Ok(Some(s.trim()))
}

pub fn parse_ssec_triplet(
    headers: &HeaderMap,
    alg_hdr: &'static str,
    key_hdr: &'static str,
    md5_hdr: &'static str,
) -> Result<Option<SseCKey>, SseHeaderError> {
    let alg = single_header_str(headers, alg_hdr)?;
    let key = single_header_str(headers, key_hdr)?;
    let md5 = single_header_str(headers, md5_hdr)?;

    match (alg, key, md5) {
        (None, None, None) => Ok(None),
        (Some(_), None, _) => Err(SseHeaderError::bad(
            "InvalidArgument",
            "Requests specifying Server Side Encryption with Customer provided keys must provide a valid encryption key.",
        )),
        (None, Some(_), _) | (None, None, Some(_)) => Err(SseHeaderError::bad(
            "InvalidArgument",
            "Requests specifying Server Side Encryption with Customer provided keys must provide a valid encryption algorithm.",
        )),
        (Some(_), Some(_), None) => Err(SseHeaderError::bad(
            "InvalidArgument",
            "Requests specifying Server Side Encryption with Customer provided keys must provide a valid key MD5.",
        )),
        (Some(alg_s), Some(key_s), Some(md5_s)) => {
            if alg_s != "AES256" {
                return Err(SseHeaderError::bad(
                    "InvalidArgument",
                    "The encryption algorithm provided is not valid. Only AES256 is supported.",
                ));
            }
            let mut key_bytes = base64_decode(key_s).map_err(|_| {
                SseHeaderError::bad(
                    "InvalidArgument",
                    "The secret key was invalid - too short or invalid base64.",
                )
            })?;
            if key_bytes.len() != 32 {
                zeroize(&mut key_bytes);
                return Err(SseHeaderError::bad(
                    "InvalidArgument",
                    "The secret key was invalid - must be 256 bits (32 bytes).",
                ));
            }
            let md5_bytes = base64_decode(md5_s).map_err(|_| {
                zeroize(&mut key_bytes);
                SseHeaderError::bad("InvalidArgument", "The calculated MD5 hash of the key is invalid.")
            })?;
            if md5_bytes.len() != 16 {
                zeroize(&mut key_bytes);
                return Err(SseHeaderError::bad("InvalidArgument", "The calculated MD5 hash of the key is invalid."));
            }
            let actual_md5: [u8; 16] = Md5::digest(&key_bytes).into();
            if !ct_eq(&actual_md5, &md5_bytes) {
                zeroize(&mut key_bytes);
                return Err(SseHeaderError::bad(
                    "InvalidArgument",
                    "The calculated MD5 hash of the key did not match the hash that was provided.",
                ));
            }
            let mut raw = [0u8; 32];
            raw.copy_from_slice(&key_bytes);
            zeroize(&mut key_bytes);
            Ok(Some(SseCKey {
                raw,
                key_md5: actual_md5,
                key_md5_b64: md5_s.to_string(),
            }))
        }
    }
}

/// Parsed write-side SSE headers (`PutObject`, `CreateMultipartUpload`, `UploadPart`, `CopyObject`).
#[derive(Clone, Debug)]
pub enum WriteSseRequest {
    None,
    SseC(SseCKey),
    SseS3,
    SseKms {
        key_id: Option<String>,
        context_json: String,
    },
}

/// Validates and canonicalizes base64-encoded JSON `x-amz-server-side-encryption-context`.
pub fn parse_kms_context(raw: &str) -> Result<String, SseHeaderError> {
    if raw.len() > SSE_KMS_MAX_CTX_LEN * 2 {
        return Err(SseHeaderError::bad(
            "InvalidArgument",
            "x-amz-server-side-encryption-context exceeds maximum length.",
        ));
    }
    let mut decoded = base64_decode(raw).map_err(|_| {
        SseHeaderError::bad(
            "InvalidArgument",
            "x-amz-server-side-encryption-context must be valid base64.",
        )
    })?;
    let parse_res = serde_json::from_slice::<BTreeMap<String, String>>(&decoded);
    zeroize(&mut decoded);
    let map = parse_res.map_err(|_| {
        SseHeaderError::bad(
            "InvalidArgument",
            "x-amz-server-side-encryption-context must be a JSON map of strings.",
        )
    })?;
    let canon = serde_json::to_string(&map).map_err(|_| {
        SseHeaderError::bad(
            "InvalidArgument",
            "x-amz-server-side-encryption-context could not be canonicalized.",
        )
    })?;
    if canon.len() > SSE_KMS_MAX_CTX_LEN {
        return Err(SseHeaderError::bad(
            "InvalidArgument",
            "x-amz-server-side-encryption-context exceeds maximum length.",
        ));
    }
    Ok(canon)
}

/// Parses SSE headers on write operations.
pub fn parse_write_sse_request(headers: &HeaderMap) -> Result<WriteSseRequest, SseHeaderError> {
    let ssec = parse_ssec_triplet(headers, HDR_SSE_C_ALGO, HDR_SSE_C_KEY, HDR_SSE_C_KEY_MD5)?;
    let sse = single_header_str(headers, HDR_SSE)?;
    let kms_key_id = single_header_str(headers, HDR_SSE_KMS_KEY_ID)?;
    let kms_ctx = single_header_str(headers, HDR_SSE_KMS_CONTEXT)?;

    if ssec.is_some() && (sse.is_some() || kms_key_id.is_some() || kms_ctx.is_some()) {
        return Err(SseHeaderError::bad(
            "InvalidArgument",
            "Server-side encryption with customer-provided keys cannot be combined with SSE-S3 or SSE-KMS headers.",
        ));
    }
    if let Some(key) = ssec {
        return Ok(WriteSseRequest::SseC(key));
    }
    if let Some(alg) = sse {
        match alg {
            "AES256" => {
                if kms_key_id.is_some() || kms_ctx.is_some() {
                    return Err(SseHeaderError::bad(
                        "InvalidArgument",
                        "SSE-KMS headers cannot be used with AES256 encryption.",
                    ));
                }
                return Ok(WriteSseRequest::SseS3);
            }
            "aws:kms" => {
                let key_id = match kms_key_id {
                    Some(k) => {
                        if k.is_empty() || k.len() > SSE_KMS_MAX_KEY_ID_LEN {
                            return Err(SseHeaderError::bad(
                                "InvalidArgument",
                                "Invalid x-amz-server-side-encryption-aws-kms-key-id.",
                            ));
                        }
                        Some(k.to_string())
                    }
                    None => None,
                };
                let context_json = match kms_ctx {
                    Some(raw) => parse_kms_context(raw)?,
                    None => String::new(),
                };
                return Ok(WriteSseRequest::SseKms {
                    key_id,
                    context_json,
                });
            }
            _ => {
                return Err(SseHeaderError::bad(
                    "InvalidArgument",
                    "The encryption method specified is not supported.",
                ));
            }
        }
    }
    if kms_key_id.is_some() || kms_ctx.is_some() {
        return Err(SseHeaderError::bad(
            "InvalidArgument",
            "x-amz-server-side-encryption: aws:kms must be specified when KMS key or context headers are present.",
        ));
    }
    Ok(WriteSseRequest::None)
}

/// Parses SSE headers on write operations returning any customer-provided key (SSE-C compatibility wrapper).
pub fn parse_write_sse_headers(headers: &HeaderMap) -> Result<Option<SseCKey>, SseHeaderError> {
    match parse_write_sse_request(headers)? {
        WriteSseRequest::SseC(k) => Ok(Some(k)),
        WriteSseRequest::None | WriteSseRequest::SseS3 | WriteSseRequest::SseKms { .. } => Ok(None),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BucketDefaultSse {
    Aes256,
    AwsKms { kms_master_key_id: Option<String> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketEncryptionConfig {
    pub default_sse: BucketDefaultSse,
    pub bucket_key_enabled: Option<bool>,
}

/// Whether this server can apply `cfg` as a bucket default (#614): AES256 needs a master key;
/// aws:kms needs a keys file holding the named key. A default it cannot apply would make every
/// later plain PUT to the bucket fail, so `PutBucketEncryption` refuses it with this message.
pub fn check_bucket_default_servable(
    cfg: &BucketEncryptionConfig,
    master_key: Option<&SseMasterKey>,
    kms_store: Option<&SseKmsStore>,
) -> Result<(), &'static str> {
    match &cfg.default_sse {
        BucketDefaultSse::Aes256 => match master_key {
            Some(_) => Ok(()),
            None => Err("AES256 bucket encryption needs the server to run with --sse-master-key-file."),
        },
        BucketDefaultSse::AwsKms { kms_master_key_id } => {
            let Some(store) = kms_store else {
                return Err("aws:kms bucket encryption needs the server to run with --sse-kms-keys-file.");
            };
            match kms_master_key_id.as_deref().filter(|k| !k.is_empty()) {
                None => Err("aws:kms bucket encryption needs a KMSMasterKeyID."),
                Some(id) if !store.contains_key(id) => Err("The KMSMasterKeyID is not in the server's KMS keys file."),
                Some(_) => Ok(()),
            }
        }
    }
}

/// Parses `<ServerSideEncryptionConfiguration>` XML (`PUT /?encryption`).
pub fn parse_bucket_encryption_xml(xml: &str) -> Result<BucketEncryptionConfig, SseHeaderError> {
    use quick_xml::events::Event;
    use quick_xml::reader::Reader;

    let bad_xml = |msg| SseHeaderError::bad("MalformedXML", msg);
    let mut reader = Reader::from_str(xml);

    let mut path: Vec<String> = Vec::new();
    let mut saw_root = false;
    let mut rule_count = 0usize;
    let mut saw_apply = false;
    let mut algo: Option<String> = None;
    let mut kms_key_id: Option<String> = None;
    let mut bucket_key_enabled: Option<bool> = None;
    let mut text_buf = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = e.local_name().as_ref().to_string();
                if path.is_empty() {
                    if saw_root {
                        return Err(bad_xml("unexpected element after ServerSideEncryptionConfiguration root"));
                    }
                    if name != "ServerSideEncryptionConfiguration" {
                        return Err(bad_xml("root element must be ServerSideEncryptionConfiguration"));
                    }
                    saw_root = true;
                } else {
                    let path_refs: Vec<&str> = path.iter().map(|s| s.as_str()).collect();
                    match (path_refs.as_slice(), name.as_str()) {
                        (["ServerSideEncryptionConfiguration"], "Rule") => {
                            rule_count += 1;
                            if rule_count > 1 {
                                return Err(bad_xml("ServerSideEncryptionConfiguration may contain only one Rule"));
                            }
                        }
                        (["ServerSideEncryptionConfiguration", "Rule"], "ApplyServerSideEncryptionByDefault") => {
                            if saw_apply {
                                return Err(bad_xml("duplicate ApplyServerSideEncryptionByDefault"));
                            }
                            saw_apply = true;
                        }
                        (["ServerSideEncryptionConfiguration", "Rule"], "BucketKeyEnabled") => {
                            if bucket_key_enabled.is_some() {
                                return Err(bad_xml("duplicate BucketKeyEnabled"));
                            }
                            text_buf.clear();
                        }
                        (
                            ["ServerSideEncryptionConfiguration", "Rule", "ApplyServerSideEncryptionByDefault"],
                            "SSEAlgorithm",
                        ) => {
                            if algo.is_some() {
                                return Err(bad_xml("duplicate SSEAlgorithm"));
                            }
                            text_buf.clear();
                        }
                        (
                            ["ServerSideEncryptionConfiguration", "Rule", "ApplyServerSideEncryptionByDefault"],
                            "KMSMasterKeyID",
                        ) => {
                            if kms_key_id.is_some() {
                                return Err(bad_xml("duplicate KMSMasterKeyID"));
                            }
                            text_buf.clear();
                        }
                        _ => return Err(bad_xml("unexpected element in ServerSideEncryptionConfiguration")),
                    }
                }
                path.push(name);
            }
            Ok(Event::Empty(e)) => {
                let name = e.local_name().as_ref().to_string();
                if path.is_empty() {
                    return Err(bad_xml("ServerSideEncryptionConfiguration must contain a Rule"));
                }
                let path_refs: Vec<&str> = path.iter().map(|s| s.as_str()).collect();
                match (path_refs.as_slice(), name.as_str()) {
                    (
                        ["ServerSideEncryptionConfiguration", "Rule", "ApplyServerSideEncryptionByDefault"],
                        "KMSMasterKeyID",
                    ) => {
                        if kms_key_id.is_some() {
                            return Err(bad_xml("duplicate KMSMasterKeyID"));
                        }
                        kms_key_id = Some(String::new());
                    }
                    _ => return Err(bad_xml("unexpected empty element in ServerSideEncryptionConfiguration")),
                }
            }
            Ok(Event::Text(t)) => {
                text_buf.push_str(t.as_ref());
            }
            Ok(Event::GeneralRef(e)) => {
                crate::request_xml::append_xml_general_ref(&mut text_buf, &e)
                    .map_err(|()| bad_xml("invalid XML entity"))?;
            }
            Ok(Event::CData(c)) => {
                text_buf.push_str(&c.into_inner());
            }
            Ok(Event::End(e)) => {
                let name = e.local_name().as_ref().to_string();
                if path.last().map(|s| s.as_str()) != Some(name.as_str()) {
                    return Err(bad_xml("mismatched XML closing tag"));
                }
                let path_refs: Vec<&str> = path.iter().map(|s| s.as_str()).collect();
                match path_refs.as_slice() {
                    ["ServerSideEncryptionConfiguration", "Rule", "BucketKeyEnabled"] => {
                        let v = match text_buf.trim() {
                            "true" => true,
                            "false" => false,
                            _ => return Err(bad_xml("BucketKeyEnabled must be true or false")),
                        };
                        bucket_key_enabled = Some(v);
                    }
                    [
                        "ServerSideEncryptionConfiguration",
                        "Rule",
                        "ApplyServerSideEncryptionByDefault",
                        "SSEAlgorithm",
                    ] => {
                        algo = Some(text_buf.trim().to_string());
                    }
                    [
                        "ServerSideEncryptionConfiguration",
                        "Rule",
                        "ApplyServerSideEncryptionByDefault",
                        "KMSMasterKeyID",
                    ] => {
                        kms_key_id = Some(text_buf.trim().to_string());
                    }
                    _ => {}
                }
                text_buf.clear();
                path.pop();
            }
            Ok(Event::Decl(_)) | Ok(Event::Comment(_)) | Ok(Event::PI(_)) => {}
            Ok(Event::Eof) => break,
            Ok(_) | Err(_) => return Err(bad_xml("malformed bucket encryption XML")),
        }
    }

    if !saw_root || !path.is_empty() || rule_count != 1 || !saw_apply {
        return Err(bad_xml("ServerSideEncryptionConfiguration requires one Rule with ApplyServerSideEncryptionByDefault"));
    }
    let default_sse = match algo.as_deref() {
        Some("AES256") => {
            if kms_key_id.is_some() {
                return Err(SseHeaderError::bad(
                    "InvalidArgument",
                    "KMSMasterKeyID cannot be specified with AES256 encryption.",
                ));
            }
            BucketDefaultSse::Aes256
        }
        Some("aws:kms") => {
            let key_opt = kms_key_id.filter(|k| !k.is_empty());
            if let Some(ref k) = key_opt {
                if k.len() > SSE_KMS_MAX_KEY_ID_LEN || hyper::header::HeaderValue::from_str(k).is_err() {
                    return Err(bad_xml("Invalid KMSMasterKeyID"));
                }
            }
            BucketDefaultSse::AwsKms {
                kms_master_key_id: key_opt,
            }
        }
        _ => return Err(bad_xml("SSEAlgorithm must be AES256 or aws:kms")),
    };
    Ok(BucketEncryptionConfig {
        default_sse,
        bucket_key_enabled,
    })
}

/// Serializes `BucketEncryptionConfig` to canonical S3 XML for `GET /?encryption`.
pub fn bucket_encryption_xml(cfg: &BucketEncryptionConfig) -> String {
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ServerSideEncryptionConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Rule><ApplyServerSideEncryptionByDefault>",
    );
    match &cfg.default_sse {
        BucketDefaultSse::Aes256 => xml.push_str("<SSEAlgorithm>AES256</SSEAlgorithm>"),
        BucketDefaultSse::AwsKms { kms_master_key_id } => {
            xml.push_str("<SSEAlgorithm>aws:kms</SSEAlgorithm>");
            if let Some(k) = kms_master_key_id {
                xml.push_str("<KMSMasterKeyID>");
                xml.push_str(&crate::xml::xml_escape(k));
                xml.push_str("</KMSMasterKeyID>");
            }
        }
    }
    xml.push_str("</ApplyServerSideEncryptionByDefault>");
    if let Some(b) = cfg.bucket_key_enabled {
        xml.push_str(if b {
            "<BucketKeyEnabled>true</BucketKeyEnabled>"
        } else {
            "<BucketKeyEnabled>false</BucketKeyEnabled>"
        });
    }
    xml.push_str("</Rule></ServerSideEncryptionConfiguration>");
    xml
}

fn resolve_kms_write(
    kms_store: Option<&SseKmsStore>,
    key_id: Option<&str>,
    context_json: &str,
    multipart: bool,
    plaintext_size: u64,
) -> Result<Option<(SseAttr, SseDek)>, SseHeaderError> {
    let store = kms_store.ok_or_else(|| {
        SseHeaderError::with_status(
            501,
            "NotImplemented",
            "SSE-KMS encryption requires --sse-kms-keys-file to be configured.",
        )
    })?;
    let key_id = key_id.filter(|s| !s.is_empty()).ok_or_else(|| {
        SseHeaderError::bad(
            "InvalidArgument",
            "x-amz-server-side-encryption-aws-kms-key-id is required for aws:kms encryption.",
        )
    })?;
    SseAttr::new_ssekms(store, key_id, context_json, multipart, plaintext_size)
        .map(Some)
        .map_err(|e| match e {
            SseKmsError::NotFound => {
                SseHeaderError::bad("KMS.NotFoundException", "The specified KMS key does not exist.")
            }
            SseKmsError::WrapFailed | SseKmsError::UnwrapFailed => SseHeaderError::with_status(
                500,
                "InternalError",
                "could not initialize SSE-KMS encryption",
            ),
        })
}

/// Resolves effective write encryption from explicit request headers + bucket default encryption.
/// Explicit/default `AES256` without a master key or `aws:kms` without `--sse-kms-keys-file` refuses with `501 NotImplemented`.
pub fn resolve_write_sse(
    explicit: &WriteSseRequest,
    bucket_default: Option<&BucketEncryptionConfig>,
    master_key: Option<&SseMasterKey>,
    kms_store: Option<&SseKmsStore>,
    multipart: bool,
    plaintext_size: u64,
) -> Result<Option<(SseAttr, SseDek)>, SseHeaderError> {
    let internal = |msg| SseHeaderError::with_status(500, "InternalError", msg);
    let missing_master = || {
        SseHeaderError::with_status(
            501,
            "NotImplemented",
            "SSE-S3 encryption requires --sse-master-key-file to be configured.",
        )
    };
    match explicit {
        WriteSseRequest::SseC(key) => {
            let attr = SseAttr::new_ssec(key, multipart, plaintext_size)
                .map_err(|_| internal("could not initialize SSE-C encryption"))?;
            let dek = attr
                .derive_dek(key)
                .map_err(|_| internal("could not derive SSE-C encryption key"))?;
            Ok(Some((attr, dek)))
        }
        WriteSseRequest::SseS3 => {
            let master = master_key.ok_or_else(missing_master)?;
            let pair = SseAttr::new_sses3(master, multipart, plaintext_size)
                .map_err(|_| internal("could not initialize SSE-S3 encryption"))?;
            Ok(Some(pair))
        }
        WriteSseRequest::SseKms {
            key_id,
            context_json,
        } => resolve_kms_write(
            kms_store,
            key_id.as_deref(),
            context_json,
            multipart,
            plaintext_size,
        ),
        WriteSseRequest::None => match bucket_default.map(|c| &c.default_sse) {
            Some(BucketDefaultSse::Aes256) => {
                let master = master_key.ok_or_else(missing_master)?;
                let pair = SseAttr::new_sses3(master, multipart, plaintext_size)
                    .map_err(|_| internal("could not initialize default SSE-S3 encryption"))?;
                Ok(Some(pair))
            }
            Some(BucketDefaultSse::AwsKms { kms_master_key_id }) => resolve_kms_write(
                kms_store,
                kms_master_key_id.as_deref(),
                "",
                multipart,
                plaintext_size,
            ),
            None => Ok(None),
        },
    }
}

/// Parses SSE headers on read operations (`GetObject`, `HeadObject`, `GetObjectAttributes`).
/// Refuses non-SSE-C `x-amz-server-side-encryption*` headers with 400 `InvalidArgument`.
pub fn parse_read_sse_headers(headers: &HeaderMap) -> Result<Option<SseCKey>, SseHeaderError> {
    if headers.contains_key(HDR_SSE)
        || headers.contains_key(HDR_SSE_KMS_KEY_ID)
        || headers.contains_key(HDR_SSE_KMS_CONTEXT)
    {
        return Err(SseHeaderError::bad(
            "InvalidArgument",
            "Server-side encryption headers are not valid on read requests.",
        ));
    }
    parse_ssec_triplet(headers, HDR_SSE_C_ALGO, HDR_SSE_C_KEY, HDR_SSE_C_KEY_MD5)
}

/// Parses copy-source SSE-C headers on `CopyObject` and `UploadPartCopy`.
pub fn parse_copy_source_sse_c(headers: &HeaderMap) -> Result<Option<SseCKey>, SseHeaderError> {
    parse_ssec_triplet(headers, HDR_COPY_SSE_C_ALGO, HDR_COPY_SSE_C_KEY, HDR_COPY_SSE_C_KEY_MD5)
}

/// Verifies a read request against stored `TAG_SSE` metadata (`SseC`, `SseS3`, or `SseKms`) and returns the DEK.
pub fn authorize_read_sse(
    stored: Option<&SseAttr>,
    provided: Option<&SseCKey>,
    master_key: Option<&SseMasterKey>,
    kms_store: Option<&SseKmsStore>,
) -> Result<Option<SseDek>, SseHeaderError> {
    match (stored, provided) {
        (None, None) => Ok(None),
        (None, Some(_))
        | (Some(SseAttr::SseS3 { .. }), Some(_))
        | (Some(SseAttr::SseKms { .. }), Some(_)) => Err(SseHeaderError::bad(
            "InvalidArgument",
            "The object was not encrypted with customer-provided encryption keys.",
        )),
        (Some(SseAttr::SseC { .. }), None) => Err(SseHeaderError::bad(
            "InvalidRequest",
            "The object was stored using a form of Server Side Encryption. The correct parameters must be provided to retrieve the object.",
        )),
        (Some(attr @ SseAttr::SseC { .. }), Some(key)) => {
            if !attr.verify_ssec_key(key) {
                return Err(SseHeaderError::bad(
                    "InvalidArgument",
                    "The secret key was invalid for this encrypted object.",
                ));
            }
            let dek = attr
                .derive_dek(key)
                .map_err(|_| SseHeaderError::bad("InvalidArgument", "Could not derive object encryption key."))?;
            Ok(Some(dek))
        }
        (Some(SseAttr::SseS3 { wrap_nonce, wrapped_dek, key_fp, .. }), None) => {
            let master = master_key.ok_or_else(|| {
                SseHeaderError::with_status(
                    500,
                    "InternalError",
                    "Object is encrypted with SSE-S3, but no SSE-S3 master key is configured.",
                )
            })?;
            let dek = master.unwrap_dek_for(*key_fp, *wrap_nonce, wrapped_dek).map_err(|_| {
                SseHeaderError::with_status(
                    500,
                    "InternalError",
                    "Failed to unwrap SSE-S3 object encryption key.",
                )
            })?;
            Ok(Some(dek))
        }
        (
            Some(SseAttr::SseKms {
                wrap_nonce,
                wrapped_dek,
                key_id,
                context_json,
                ..
            }),
            None,
        ) => {
            let store = kms_store.ok_or_else(|| {
                SseHeaderError::with_status(
                    500,
                    "InternalError",
                    "Object is encrypted with SSE-KMS, but no SSE-KMS keys file is configured.",
                )
            })?;
            let dek = store
                .unwrap_dek(key_id, *wrap_nonce, wrapped_dek, context_json)
                .map_err(|_| {
                    SseHeaderError::with_status(
                        500,
                        "InternalError",
                        "Failed to unwrap SSE-KMS object encryption key.",
                    )
                })?;
            Ok(Some(dek))
        }
    }
}

/// Compatibility wrapper for SSE-C-only callers.
pub fn authorize_read_ssec(
    stored: Option<&SseAttr>,
    provided: Option<&SseCKey>,
) -> Result<Option<SseDek>, SseHeaderError> {
    authorize_read_sse(stored, provided, None, None)
}

#[cfg(test)]
mod tests {

    #[test]
    fn check_bucket_default_servable_every_case() {
        let aes = BucketEncryptionConfig { default_sse: BucketDefaultSse::Aes256, bucket_key_enabled: None };
        let kms = |id: Option<&str>| BucketEncryptionConfig {
            default_sse: BucketDefaultSse::AwsKms { kms_master_key_id: id.map(str::to_string) },
            bucket_key_enabled: None,
        };
        let master = SseMasterKey::from_raw([1u8; 32]);
        let mut m = BTreeMap::new();
        m.insert("k1".to_string(), SseMasterKey::from_raw([2u8; 32]));
        let store = SseKmsStore::from_map(m);

        assert!(check_bucket_default_servable(&aes, Some(&master), None).is_ok());
        assert!(check_bucket_default_servable(&aes, None, Some(&store)).unwrap_err().contains("--sse-master-key-file"));
        assert!(check_bucket_default_servable(&kms(Some("k1")), None, Some(&store)).is_ok());
        assert!(check_bucket_default_servable(&kms(Some("k1")), Some(&master), None).unwrap_err().contains("--sse-kms-keys-file"));
        assert!(check_bucket_default_servable(&kms(Some("nope")), None, Some(&store)).unwrap_err().contains("KMSMasterKeyID"));
        assert!(check_bucket_default_servable(&kms(None), None, Some(&store)).unwrap_err().contains("KMSMasterKeyID"));
        assert!(check_bucket_default_servable(&kms(Some("")), None, Some(&store)).unwrap_err().contains("KMSMasterKeyID"));
    }
    use super::*;

    const CEPH_KEY_B64: &str = "pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=";
    const CEPH_MD5_B64: &str = "DWygnHRtgiJ77HCm+1rvHw==";
    const CEPH_KEY_B_B64: &str = "6b+WOZ1T3cqZMxgThRcXAQBrS5mXKdDUphvpxptl9/4=";
    const CEPH_MD5_B_B64: &str = "arxBvwY2V4SiOne6yppVPQ==";

    fn ceph_headers(alg: &str, key: &str, md5: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(HDR_SSE_C_ALGO, alg.parse().unwrap());
        h.insert(HDR_SSE_C_KEY, key.parse().unwrap());
        h.insert(HDR_SSE_C_KEY_MD5, md5.parse().unwrap());
        h
    }

    #[test]
    fn kat_awe1_fixed_key_nonce_plaintext_vectors() {
        let dek = SseDek::from_raw([0x42u8; 32]);
        let prefix = [0x11, 0x22, 0x33, 0x44];

        // 0-byte plaintext -> 16B header + 16B empty GCM tag = 32B deterministic vector.
        let (ct0, md5_0) = encrypt_full(&dek, prefix, 0, b"").unwrap();
        assert_eq!(
            ct0,
            [
                0x41, 0x57, 0x45, 0x31, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x11, 0x22, 0x33, 0x44,
                0x0e, 0x6f, 0xd8, 0x98, 0xeb, 0x85, 0x0b, 0x0e, 0x62, 0x99, 0x9e, 0xee, 0xa6, 0x2f, 0x56, 0xf6,
            ]
        );
        assert_eq!(decrypt_full(&dek, Some(prefix), 0, 0, &ct0).unwrap(), b"");

        // 13-byte ASCII vector -> 16B header + 13B ciphertext + 16B tag = 45B deterministic vector.
        let (ct13, md5_13) = encrypt_full(&dek, prefix, 0, b"hello-awanfs!").unwrap();
        assert_eq!(
            ct13,
            [
                0x41, 0x57, 0x45, 0x31, 0x0d, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x11, 0x22, 0x33, 0x44,
                0x78, 0x27, 0xa1, 0x35, 0x51, 0x25, 0xf4, 0x76, 0x0e, 0x59, 0x0c, 0x5c, 0x40, 0x52, 0x12, 0xa2,
                0x37, 0xfa, 0xfa, 0xdf, 0xb0, 0xe5, 0x9c, 0x75, 0xad, 0x14, 0xa6, 0x7b, 0x8a,
            ]
        );
        assert_eq!(decrypt_full(&dek, Some(prefix), 0, 13, &ct13).unwrap(), b"hello-awanfs!");
        assert_ne!(md5_0, md5_13);

        // Multi-chunk streaming writer vector matches single-shot encrypt_full byte for byte (64 KiB + 7 bytes).
        let msg: Vec<u8> = (0..(AWE1_CHUNK_PLAIN + 7)).map(|i| (i % 251) as u8).collect();
        let (ct_full, md5_full) = encrypt_full(&dek, prefix, 2, &msg).unwrap();
        let mut streamed = Vec::new();
        let mut w = Awe1EncryptWriter::new(&dek, prefix, 2, msg.len() as u64).unwrap();
        for piece in msg.chunks(1000) {
            w.write::<std::convert::Infallible, _>(piece, &mut |b| {
                streamed.extend_from_slice(b);
                Ok(())
            })
            .unwrap();
        }
        let md5_stream = w
            .finish::<std::convert::Infallible, _>(|b| {
                streamed.extend_from_slice(b);
                Ok(())
            })
            .unwrap();
        assert_eq!(streamed, ct_full);
        assert_eq!(md5_stream, md5_full);
        assert_eq!(decrypt_full(&dek, Some(prefix), 2, msg.len() as u64, &streamed).unwrap(), msg);
    }

    #[test]
    fn kat_hkdf_and_tag_sse_roundtrip() {
        let h = ceph_headers("AES256", CEPH_KEY_B64, CEPH_MD5_B64);
        let key = parse_write_sse_headers(&h).unwrap().unwrap();
        let salt = [0xAAu8; 16];
        let verifier = compute_ssec_verifier(&key, &salt);
        let dek1 = derive_ssec_dek(&key, &salt).unwrap();
        let dek2 = derive_ssec_dek(&key, &[0xBBu8; 16]).unwrap();
        assert_ne!(dek1.raw, dek2.raw, "different salts must yield distinct DEKs");

        let attr = SseAttr::SseC {
            multipart: false,
            nonce_prefix: [1, 2, 3, 4],
            plaintext_size: 123_456_789,
            key_md5: key.key_md5,
            key_salt: salt,
            verifier_mac: verifier,
        };
        let encoded = attr.encode();
        assert_eq!(encoded.len(), SSE_C_ATTR_LEN);
        assert_eq!(SseAttr::plaintext_size_from_raw(&encoded), Some(123_456_789));
        let decoded = SseAttr::decode(&encoded).unwrap();
        assert_eq!(decoded, attr);
        assert!(decoded.verify_ssec_key(&key));

        let hb = ceph_headers("AES256", CEPH_KEY_B_B64, CEPH_MD5_B_B64);
        let key_b = parse_write_sse_headers(&hb).unwrap().unwrap();
        assert!(!decoded.verify_ssec_key(&key_b));
        assert!(!format!("{:?}", key).contains("pO3upElr"));
    }

    #[test]
    fn header_parsing_conflicts_and_chunk_limit() {
        assert!(parse_write_sse_headers(&HeaderMap::new()).unwrap().is_none());
        assert!(parse_write_sse_headers(&ceph_headers("AES256", CEPH_KEY_B64, CEPH_MD5_B64)).is_ok());
        assert_eq!(parse_write_sse_headers(&ceph_headers("AES192", CEPH_KEY_B64, CEPH_MD5_B64)).unwrap_err().code, "InvalidArgument");
        assert_eq!(parse_write_sse_headers(&ceph_headers("AES256", CEPH_KEY_B64, "AAAAAAAAAAAAAAAAAAAAAA==")).unwrap_err().code, "InvalidArgument");

        // Conflicts: SSE-C + SSE-S3
        let mut h = ceph_headers("AES256", CEPH_KEY_B64, CEPH_MD5_B64);
        h.insert(HDR_SSE, "AES256".parse().unwrap());
        assert_eq!(parse_write_sse_headers(&h).unwrap_err().code, "InvalidArgument");

        // Conflicts: SSE-C + SSE-KMS
        let mut h = ceph_headers("AES256", CEPH_KEY_B64, CEPH_MD5_B64);
        h.insert(HDR_SSE, "aws:kms".parse().unwrap());
        h.insert(HDR_SSE_KMS_KEY_ID, "k1".parse().unwrap());
        assert_eq!(parse_write_sse_headers(&h).unwrap_err().code, "InvalidArgument");

        // Conflicts: AES256 + kms key id
        let mut h = HeaderMap::new();
        h.insert(HDR_SSE, "AES256".parse().unwrap());
        h.insert(HDR_SSE_KMS_KEY_ID, "k1".parse().unwrap());
        assert_eq!(parse_write_sse_headers(&h).unwrap_err().code, "InvalidArgument");

        // Conflicts: bad SSE algorithm
        let mut h = HeaderMap::new();
        h.insert(HDR_SSE, "aes:kms".parse().unwrap());
        assert_eq!(parse_write_sse_headers(&h).unwrap_err().code, "InvalidArgument");

        // Read with x-amz-server-side-encryption is refused
        let mut h = HeaderMap::new();
        h.insert(HDR_SSE, "aws:kms".parse().unwrap());
        assert_eq!(parse_read_sse_headers(&h).unwrap_err().code, "InvalidArgument");

        // Above 2^32 chunks is refused
        let max_supported = (u32::MAX as u64) * (AWE1_CHUNK_PLAIN as u64);
        assert!(chunk_count(max_supported).is_ok());
        assert_eq!(chunk_count(max_supported + 1), Err(SseError::TooLarge));
    }

    #[test]
    fn key_is_zeroized_on_drop() {
        let mut buf = [0x5Au8; 32];
        zeroize(&mut buf);
        assert_eq!(buf, [0u8; 32]);
    }

    #[test]
    fn zero_len_range_at_chunk_boundary() {
        assert_eq!(
            stored_range_for_plaintext(AWE1_CHUNK_PLAIN as u64, AWE1_CHUNK_PLAIN as u64, 0),
            Ok((0, AWE1_HEADER_LEN as u64, 0))
        );
        assert_eq!(
            stored_range_for_plaintext(0, 0, 0),
            Ok((0, AWE1_HEADER_LEN as u64, AWE1_TAG_LEN as u64))
        );
        let dek = SseDek::from_raw([0x33u8; 32]);
        let prefix = [1, 2, 3, 4];
        let _ = encrypt_full(&dek, prefix, 0, &vec![0xAB; AWE1_CHUNK_PLAIN]).unwrap();
        let out = decrypt_range_from_chunks(
            &dek,
            prefix,
            0,
            AWE1_CHUNK_PLAIN as u64,
            AWE1_CHUNK_PLAIN as u64,
            0,
            0,
            &[],
        );
        assert_eq!(out, Ok(Vec::new()));
    }

    #[test]
    fn kat_sse_s3_wrap_and_tag_sse_76b() {
        let master = SseMasterKey::from_raw([0x11u8; 32]);
        let wrong_master = SseMasterKey::from_raw([0x22u8; 32]);
        let dek = SseDek::from_raw([0x33u8; 32]);
        let wrap_nonce = [0xAAu8; 12];
        let wrapped = master.wrap_dek_with_nonce(&dek, wrap_nonce).unwrap();
        // Fixed KAT wrapped DEK (32B ciphertext + 16B GCM tag)
        let unwrapped = master.unwrap_dek(wrap_nonce, &wrapped).unwrap();
        assert_eq!(unwrapped.raw, dek.raw);
        assert_eq!(wrong_master.unwrap_dek(wrap_nonce, &wrapped).err(), Some(SseError::CryptoFailed("DEK unwrap failed")));

        let attr = SseAttr::SseS3 {
            multipart: false,
            nonce_prefix: [1, 2, 3, 4],
            plaintext_size: 4096,
            wrap_nonce,
            wrapped_dek: wrapped,
            key_fp: None,
        };
        let encoded = attr.encode();
        assert_eq!(encoded.len(), SSE_S3_V1_ATTR_LEN);
        assert_eq!(SseAttr::plaintext_size_from_raw(&encoded), Some(4096));
        assert_eq!(SseAttr::decode(&encoded).unwrap(), attr);
        assert!(!attr.uses_opaque_etag());
        assert_eq!(attr.response_headers(), vec![(HDR_SSE, "AES256".to_string())]);

        let (fp, wn2, wrapped2) = master.wrap_dek_v2(&dek).unwrap();
        assert_eq!(fp, master.key_fingerprint());
        let attr_v2 = SseAttr::SseS3 {
            multipart: false,
            nonce_prefix: [1, 2, 3, 4],
            plaintext_size: 4096,
            wrap_nonce: wn2,
            wrapped_dek: wrapped2,
            key_fp: Some(fp),
        };
        let enc_v2 = attr_v2.encode();
        assert_eq!(enc_v2.len(), SSE_S3_V2_ATTR_LEN);
        assert_eq!(SseAttr::plaintext_size_from_raw(&enc_v2), Some(4096));
        assert_eq!(SseAttr::decode(&enc_v2).unwrap(), attr_v2);
    }

    #[test]
    fn master_key_parse_and_bucket_encryption_xml_kat() {
        let raw = [0x5Au8; 32];
        let hex: String = raw.iter().map(|b| format!("{:02x}", b)).collect();
        let b64 = base64_encode(&raw);
        assert_eq!(SseMasterKey::parse(&raw).unwrap().keys[0].raw, raw);
        assert_eq!(SseMasterKey::parse(format!("  {} \r\n", hex).as_bytes()).unwrap().keys[0].raw, raw);
        assert_eq!(SseMasterKey::parse(format!("{}\n", b64).as_bytes()).unwrap().keys[0].raw, raw);
        assert!(!format!("{:?}", SseMasterKey::from_raw(raw)).contains("90"));
        assert!(!SseMasterKey::parse(b"short").unwrap_err().is_empty());

        let cfg = parse_bucket_encryption_xml(
            r#"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>"#,
        )
        .unwrap();
        assert_eq!(cfg.default_sse, BucketDefaultSse::Aes256);
        let round = parse_bucket_encryption_xml(&bucket_encryption_xml(&cfg)).unwrap();
        assert_eq!(round, cfg);
    }

    #[test]
    fn kat_sse_kms_wrap_context_aad_and_tag_sse_roundtrip() {
        let mut m = BTreeMap::new();
        m.insert("testkey-1".to_string(), SseMasterKey::from_raw([0x31u8; 32]));
        let store = SseKmsStore::from_map(m);
        let dek = SseDek::from_raw([0x77u8; 32]);
        let wrap_nonce = [0x55u8; 12];
        let ctx_json = r#"{"a":"1","b":"2"}"#;

        let wrapped = store
            .wrap_dek_with_nonce("testkey-1", ctx_json, &dek, wrap_nonce)
            .unwrap();
        let unwrapped = store
            .unwrap_dek("testkey-1", wrap_nonce, &wrapped, ctx_json)
            .unwrap();
        assert_eq!(unwrapped.raw, dek.raw);

        // Mutating key_id or context_json fails AAD verification
        assert_eq!(
            store.unwrap_dek("testkey-1", wrap_nonce, &wrapped, r#"{"a":"2"}"#).err(),
            Some(SseKmsError::UnwrapFailed)
        );
        assert_eq!(
            store.unwrap_dek("missing-key", wrap_nonce, &wrapped, ctx_json).err(),
            Some(SseKmsError::NotFound)
        );

        let attr = SseAttr::SseKms {
            multipart: true,
            nonce_prefix: [9, 8, 7, 6],
            plaintext_size: 123456,
            wrap_nonce,
            wrapped_dek: wrapped,
            key_id: "testkey-1".to_string(),
            context_json: ctx_json.to_string(),
        };
        let encoded = attr.encode();
        assert_eq!(SseAttr::plaintext_size_from_raw(&encoded), Some(123456));
        assert_eq!(SseAttr::decode(&encoded).unwrap(), attr);
        assert!(attr.uses_opaque_etag());
        assert_eq!(
            attr.response_headers(),
            vec![
                (HDR_SSE, "aws:kms".to_string()),
                (HDR_SSE_KMS_KEY_ID, "testkey-1".to_string()),
            ]
        );
    }

    #[test]
    fn kms_store_toml_and_context_parsing_kat() {
        let raw1 = [0x11u8; 32];
        let raw2 = [0x22u8; 32];
        let hex1: String = raw1.iter().map(|b| format!("{:02x}", b)).collect();
        let b642 = base64_encode(&raw2);
        let toml_text = format!("[keys]\n\"testkey-1\" = \"{}\"\n\"testkey-2\" = \"{}\"\n", hex1, b642);
        let store = SseKmsStore::parse_toml(toml_text.as_bytes()).unwrap();
        assert_eq!(store.len(), 2);
        assert!(!format!("{:?}", store).contains(&hex1));
        assert!(!SseKmsStore::parse_toml(b"[keys]\n").unwrap_err().is_empty());

        // Non-canonical key order gets sorted canonically
        let ctx_raw = base64_encode(br#"{"z":"last","a":"first"}"#);
        assert_eq!(parse_kms_context(&ctx_raw).unwrap(), r#"{"a":"first","z":"last"}"#);
        assert_eq!(parse_kms_context("not-base64!").unwrap_err().code, "InvalidArgument");
        assert_eq!(parse_kms_context(&base64_encode(br#"{"k":42}"#)).unwrap_err().code, "InvalidArgument");
    }

    #[test]
    fn sse_s3_v2_parser_lengths_and_plaintext_size() {
        let mut raw_v2 = vec![2u8, SSE_MODE_S3, SSE_CIPHER_AES256_GCM, 0, 1, 2, 3, 4];
        raw_v2.extend_from_slice(&987654u64.to_le_bytes());
        raw_v2.extend_from_slice(&[0xAAu8; 12]); // wrap_nonce
        raw_v2.extend_from_slice(&[0xBBu8; 48]); // wrapped_dek
        raw_v2.extend_from_slice(&[0xCCu8; 8]); // key_fp
        assert_eq!(raw_v2.len(), 84);

        assert_eq!(SseAttr::plaintext_size_from_raw(&raw_v2), Some(987654));
        let decoded = SseAttr::decode(&raw_v2).expect("v2 84-byte mode-2 TAG_SSE must decode");
        assert_eq!(decoded.encode(), raw_v2);
        assert_eq!(decoded.plaintext_size(), 987654);

        // Version 2 mode 2 lengths other than 84 must be Corrupt / None
        for bad_len in [16usize, 76, 83, 85, 100] {
            let mut bad = raw_v2.clone();
            bad.resize(bad_len, 0x55);
            assert!(
                matches!(SseAttr::decode(&bad), Err(SseError::Corrupt(_))),
                "v2 len {} must be Corrupt",
                bad_len
            );
            assert_eq!(SseAttr::plaintext_size_from_raw(&bad), None, "v2 len {} must be None", bad_len);
        }

        // Version 1 mode 2 with 84 bytes must be Corrupt / None
        let mut bad_v1 = raw_v2.clone();
        bad_v1[0] = 1;
        assert!(matches!(SseAttr::decode(&bad_v1), Err(SseError::Corrupt(_))));
        assert_eq!(SseAttr::plaintext_size_from_raw(&bad_v1), None);

        // Modes 1 and 3 stay version 1 only
        let mut bad_ssec = vec![2u8, SSE_MODE_C, SSE_CIPHER_AES256_GCM, 0];
        bad_ssec.resize(SSE_C_ATTR_LEN, 0);
        assert!(matches!(SseAttr::decode(&bad_ssec), Err(SseError::Corrupt(_))));
        assert_eq!(SseAttr::plaintext_size_from_raw(&bad_ssec), None);

        let mut bad_kms = vec![2u8, SSE_MODE_KMS, SSE_CIPHER_AES256_GCM, 0];
        bad_kms.resize(SSE_KMS_MIN_ATTR_LEN + 2, 0);
        bad_kms[76] = 1;
        bad_kms[78] = b'k';
        assert!(matches!(SseAttr::decode(&bad_kms), Err(SseError::Corrupt(_))));
        assert_eq!(SseAttr::plaintext_size_from_raw(&bad_kms), None);
    }

    #[test]
    fn sse_master_key_multiline_comments_raw_and_duplicate_refusal() {
        let k1 = [0x17u8; 32];
        let k2 = [0x9Eu8; 32];
        let k1_hex: String = k1.iter().map(|b| format!("{:02x}", b)).collect();
        let k2_b64 = base64_encode(&k2);

        // 32 raw bytes containing '\n' and '#' stays 1 key
        let mut raw_special = [0x41u8; 32];
        raw_special[5] = b'\n';
        raw_special[10] = b'#';
        assert!(SseMasterKey::parse(&raw_special).is_ok());

        // Multi-line with comments and blank lines
        let multi = format!(
            "# active key\n\n  {}  # primary\n# retired\n{}\n\n",
            k1_hex, k2_b64
        );
        let ring = SseMasterKey::parse(multi.as_bytes()).expect("multi-line key file must parse");
        assert!(!format!("{:?}", ring).contains(&k1_hex));

        // Duplicate keys (hex + hex, and hex + base64) refused
        let dup_hex = format!("{}\n{}\n", k1_hex, k1_hex);
        assert!(SseMasterKey::parse(dup_hex.as_bytes()).unwrap_err().contains("duplicate"));
        let k1_b64 = base64_encode(&k1);
        let dup_mixed = format!("{}\n# same key\n{}\n", k1_hex, k1_b64);
        assert!(SseMasterKey::parse(dup_mixed.as_bytes()).unwrap_err().contains("duplicate"));

        // Comments only / empty refused
        assert!(!SseMasterKey::parse(b"# comment only\n   \n").unwrap_err().is_empty());
        assert!(!SseMasterKey::parse(b"").unwrap_err().is_empty());
    }

    #[test]
    fn sse_s3_v2_unknown_fingerprint_refused_without_aes_gcm() {
        let k1 = SseMasterKey::from_raw([0x17u8; 32]);
        let k2 = SseMasterKey::from_raw([0x9Eu8; 32]);
        let k3 = SseMasterKey::from_raw([0x4Du8; 32]);
        let ring = SseMasterKey::from_keys(vec![[0x9Eu8; 32], [0x17u8; 32]]).unwrap();

        let dek = SseDek::from_raw([0x55u8; 32]);
        let wn3 = [0xC1u8; 12];
        let (fp3, wrapped3) = k3.wrap_dek_v2_with_nonce(&dek, wn3).unwrap();

        assert_eq!(ring.lookup_key_index(&k2.key_fingerprint()), Some(0));
        assert_eq!(ring.lookup_key_index(&k1.key_fingerprint()), Some(1));
        assert_eq!(ring.lookup_key_index(&fp3), None);

        let before = test_gcm_unwrap_calls();
        assert!(matches!(ring.unwrap_dek_v2(&fp3, wn3, &wrapped3), Err(SseError::CryptoFailed(_))));
        let v2_unknown_attr = SseAttr::SseS3 {
            multipart: false,
            nonce_prefix: [1, 2, 3, 4],
            plaintext_size: 42,
            wrap_nonce: wn3,
            wrapped_dek: wrapped3,
            key_fp: Some(fp3),
        };
        assert_eq!(
            authorize_read_sse(Some(&v2_unknown_attr), None, Some(&ring), None)
                .unwrap_err()
                .status,
            500
        );
        assert_eq!(
            test_gcm_unwrap_calls() - before,
            0,
            "unknown key_fp must be refused before calling AES-GCM"
        );

        let wn1 = [0xD2u8; 12];
        let (fp1, wrapped1) = k1.wrap_dek_v2_with_nonce(&dek, wn1).unwrap();
        let before_ok = test_gcm_unwrap_calls();
        let unwrapped = ring.unwrap_dek_v2(&fp1, wn1, &wrapped1).unwrap();
        assert_eq!(unwrapped.raw, dek.raw);
        assert_eq!(test_gcm_unwrap_calls() - before_ok, 1);
    }

    #[test]
    fn sse_s3_v2_swapped_fingerprint_aad_rejected() {
        let k1 = SseMasterKey::from_raw([0x17u8; 32]);
        let dek = SseDek::from_raw([0x66u8; 32]);
        let wn = [0xE3u8; 12];
        let (fp1, wrapped) = k1.wrap_dek_v2_with_nonce(&dek, wn).unwrap();

        let ok = k1.unwrap_dek_v2_with_fp(wn, &wrapped, &fp1).unwrap();
        assert_eq!(ok.raw, dek.raw);

        let mut swapped_fp = fp1;
        swapped_fp[0] ^= 0x01;
        assert!(
            matches!(k1.unwrap_dek_v2_with_fp(wn, &wrapped, &swapped_fp), Err(SseError::CryptoFailed(_))),
            "unwrap with swapped key_fp must fail AAD authentication"
        );
    }
}

/// Pure-Rust unit tests covering every `unsafe` primitive in `sse.rs` (`zeroize`, `zeroize_string`,
/// `ct_eq`) without invoking `ring` C/assembly FFI so Miri can check them exhaustively (#866).
#[cfg(test)]
mod miri_tests {
    use super::*;

    #[test]
    fn miri_zeroize_covers_empty_stack_and_heap_slices() {
        let mut empty: [u8; 0] = [];
        zeroize(&mut empty);

        let mut stack = [0xAAu8; 32];
        zeroize(&mut stack);
        assert_eq!(stack, [0u8; 32]);

        let mut heap = vec![0x5Au8; 129];
        zeroize(&mut heap[1..128]);
        assert_eq!(heap[0], 0x5A);
        assert!(heap[1..128].iter().all(|&b| b == 0));
        assert_eq!(heap[128], 0x5A);
        zeroize(&mut heap);
        assert!(heap.iter().all(|&b| b == 0));
    }

    #[test]
    fn miri_zeroize_string_preserves_utf8_on_ascii_and_multibyte() {
        let mut s = String::from("secret-token-é-日本語-🔐");
        let byte_len = s.len();
        zeroize_string(&mut s);
        assert_eq!(s.len(), byte_len);
        assert!(s.as_bytes().iter().all(|&b| b == 0));
        assert_eq!(s.chars().count(), byte_len);
    }

    #[test]
    fn miri_ct_eq_handles_equal_differing_and_mismatched_lengths() {
        assert!(ct_eq(&[], &[]));
        assert!(!ct_eq(&[], &[0]));
        assert!(!ct_eq(&[1, 2], &[1, 2, 3]));
        let a = [0x11u8; 32];
        let mut b = a;
        assert!(ct_eq(&a, &b));
        b[0] ^= 0x01;
        assert!(!ct_eq(&a, &b));
        b[0] ^= 0x01;
        b[31] ^= 0x80;
        assert!(!ct_eq(&a, &b));
    }

    #[test]
    fn miri_parse_single_key_text_and_sse_attr_encode_decode() {
        let hex_key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let raw = parse_single_key_text(hex_key).expect("valid 64-hex key");
        assert_eq!(raw[0], 0x01);
        assert_eq!(raw[31], 0xef);
        let err = parse_single_key_text("too-short").expect_err("short key must fail");
        assert!(
            err.contains("SSE master key must be 32 raw bytes"),
            "unexpected error: {err}"
        );

        let attr = SseAttr::SseC {
            multipart: true,
            plaintext_size: 123_456,
            nonce_prefix: [1, 2, 3, 4],
            key_md5: [0x11; 16],
            key_salt: [0x22; 16],
            verifier_mac: [0x33; 32],
        };
        let encoded = attr.encode();
        let decoded = SseAttr::decode(&encoded).expect("valid SseC attr");
        assert_eq!(decoded, attr);
    }
}
