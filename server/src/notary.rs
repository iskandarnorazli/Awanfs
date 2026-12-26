#![forbid(unsafe_code)]
//! Detached hybrid Ed25519 + NIST FIPS 204 ML-DSA-65 WORM Object-Lock notary receipts
//! (`--features worm-notary`, #900).
//!
//! Receipts are stored strictly outside `AWN3` volumes under `<data-dir>/notary/` so volume bytes
//! (`FORMAT_VERSION == 3`) and `VolumeManager::seal()` remain completely unchanged.

use crate::clock::ClockCheckpoint;
use crate::sse::ZeroizeBytes;
use core::fmt;
use ml_dsa::{
    EncodedSignature, EncodedVerifyingKey, ExpandedSigningKey, MlDsa65, Seed as MlDsaSeed,
    Signature as MlDsaSignature, VerifyingKey as MlDsaVerifyingKey,
};
use parking_lot::Mutex;
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{Ed25519KeyPair, KeyPair, UnparsedPublicKey, ED25519};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

pub const SCHEMA_VERSION: u32 = 1;
pub const ALG_SUITE: &str = "ed25519+ml-dsa-65";
pub const RECEIPT_KIND_OBJECT: &str = "object_compliance";
pub const RECEIPT_KIND_SEALED_VOLUME: &str = "sealed_volume_root";

pub const PUBKEY_DOMAIN_SEP: &[u8] = b"awanfs-notary-pubkey-v1\0";
pub const PREIMAGE_DOMAIN_SEP: &[u8] = b"awanfs-worm-notary-v1\0";
pub const ED25519_SIG_DOMAIN_SEP: &[u8] = b"ed25519\0";
pub const MLDSA65_CTX: &[u8] = b"awanfs-worm-notary-v1";

pub const ED25519_SEED_LEN: usize = 32;
pub const ED25519_PUB_LEN: usize = 32;
pub const ED25519_SIG_LEN: usize = 64;
pub const MLDSA65_SEED_LEN: usize = 32;
pub const MLDSA65_PUB_LEN: usize = 1952;
pub const MLDSA65_SIG_LEN: usize = 3309;

pub const HEADER_RECEIPT_ID: &str = "x-awanfs-notary-receipt-id";
pub const HEADER_KEY_ID: &str = "x-awanfs-notary-key-id";
pub const HEADER_ALG: &str = "x-awanfs-notary-alg";

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Standard RFC 4648 padded base64 encoder.
pub fn b64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 { u32::from(chunk[1]) } else { 0 };
        let b2 = if chunk.len() > 2 { u32::from(chunk[2]) } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Strict RFC 4648 padded base64 decoder: rejects whitespace, unpadded inputs,
/// invalid characters, misplaced `=`, and non-zero canonical padding bits.
pub fn b64_decode_strict(s: &str) -> Result<Vec<u8>, &'static str> {
    let b = s.as_bytes();
    if b.is_empty() {
        return Ok(Vec::new());
    }
    if !b.len().is_multiple_of(4) {
        return Err("base64 length is not a multiple of 4");
    }
    let val = |c: u8| -> Option<u8> {
        match c {
            b'A'..=b'Z' => Some(c - b'A'),
            b'a'..=b'z' => Some(c - b'a' + 26),
            b'0'..=b'9' => Some(c - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity((b.len() / 4) * 3);
    let (quads, _) = b.as_chunks::<4>();
    let num_chunks = quads.len();
    for (idx, chunk) in quads.iter().enumerate() {
        let is_last = idx + 1 == num_chunks;
        let c0 = val(chunk[0]).ok_or("invalid base64 character")?;
        let c1 = val(chunk[1]).ok_or("invalid base64 character")?;
        if chunk[2] == b'=' {
            if !is_last || chunk[3] != b'=' {
                return Err("misplaced base64 padding");
            }
            if (c1 & 0x0F) != 0 {
                return Err("non-canonical base64 padding bits");
            }
            out.push((c0 << 2) | (c1 >> 4));
        } else if chunk[3] == b'=' {
            if !is_last {
                return Err("misplaced base64 padding");
            }
            let c2 = val(chunk[2]).ok_or("invalid base64 character")?;
            if (c2 & 0x03) != 0 {
                return Err("non-canonical base64 padding bits");
            }
            out.push((c0 << 2) | (c1 >> 4));
            out.push((c1 << 4) | (c2 >> 2));
        } else {
            let c2 = val(chunk[2]).ok_or("invalid base64 character")?;
            let c3 = val(chunk[3]).ok_or("invalid base64 character")?;
            out.push((c0 << 2) | (c1 >> 4));
            out.push((c1 << 4) | (c2 >> 2));
            out.push((c2 << 6) | c3);
        }
    }
    Ok(out)
}

/// Encodes `bytes` as lowercase hexadecimal.
pub fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

/// Strict lowercase hexadecimal decoder expecting exactly `expected_bytes` decoded bytes.
pub fn decode_hex_lower_exact(s: &str, expected_bytes: usize) -> Result<Vec<u8>, &'static str> {
    let b = s.as_bytes();
    if b.len() != expected_bytes * 2 {
        return Err("hex string length mismatch");
    }
    let nibble = |c: u8| -> Option<u8> {
        match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity(expected_bytes);
    let (pairs, _) = b.as_chunks::<2>();
    for pair in pairs {
        let hi = nibble(pair[0]).ok_or("non-lowercase or invalid hex digit")?;
        let lo = nibble(pair[1]).ok_or("non-lowercase or invalid hex digit")?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

/// Computes the deterministic 16-lowercase-hex `key_id` for a hybrid notary public key pair.
pub fn compute_key_id(ed25519_pub: &[u8; ED25519_PUB_LEN], mldsa65_pub: &[u8; MLDSA65_PUB_LEN]) -> String {
    let mut h = Sha256::new();
    h.update(PUBKEY_DOMAIN_SEP);
    h.update(ed25519_pub);
    h.update(mldsa65_pub);
    let digest = h.finalize();
    hex_lower(&digest[..8])
}

/// SHA-256 lowercase hex of a UTF-8 object key (used for detached receipt filenames and index lines).
pub fn key_sha256_hex(key: &str) -> String {
    hex_lower(&Sha256::digest(key.as_bytes()))
}

/// SHA-256 lowercase hex of raw bytes.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex_lower(&Sha256::digest(bytes))
}

/// Private key bundle stored at `--worm-notary-key <PATH>` (Unix `0600` enforced).
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NotaryPrivateKeyFile {
    pub schema_version: u32,
    pub alg_suite: String,
    pub key_id: String,
    pub ed25519_seed_b64: String,
    pub mldsa65_seed_b64: String,
}

impl Drop for NotaryPrivateKeyFile {
    fn drop(&mut self) {
        crate::sse::zeroize_string(&mut self.ed25519_seed_b64);
        crate::sse::zeroize_string(&mut self.mldsa65_seed_b64);
    }
}

/// Public key bundle stored at `notary-pubkey.json` and embedded in `GET /_awanfs/notary/pubkey`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NotaryPublicKeyFile {
    pub schema_version: u32,
    pub alg_suite: String,
    pub key_id: String,
    pub ed25519_public_key_b64: String,
    pub mldsa65_public_key_b64: String,
}

/// JSON response payload for `GET /_awanfs/notary/pubkey` when configured.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AdminNotaryPubkeyResponse {
    pub configured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alg_suite: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ed25519_public_key_b64: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mldsa65_public_key_b64: Option<String>,
}

impl AdminNotaryPubkeyResponse {
    pub fn from_public_key(pk: &NotaryPublicKeyFile) -> Self {
        Self {
            configured: true,
            schema_version: Some(pk.schema_version),
            alg_suite: Some(pk.alg_suite.clone()),
            key_id: Some(pk.key_id.clone()),
            ed25519_public_key_b64: Some(pk.ed25519_public_key_b64.clone()),
            mldsa65_public_key_b64: Some(pk.mldsa65_public_key_b64.clone()),
        }
    }
}

/// Input accepted by `awanfs verify-receipt --pubkey <FILE>` (either standalone
/// `notary-pubkey.json` or live `/_awanfs/notary/pubkey` JSON when `"configured": true`).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PubkeyFileInput {
    #[serde(default)]
    configured: Option<bool>,
    #[serde(default)]
    schema_version: Option<u32>,
    #[serde(default)]
    alg_suite: Option<String>,
    #[serde(default)]
    key_id: Option<String>,
    #[serde(default)]
    ed25519_public_key_b64: Option<String>,
    #[serde(default)]
    mldsa65_public_key_b64: Option<String>,
}

/// Parsed and validated notary verification key material.
pub struct ParsedPublicKey {
    pub key_id: String,
    pub ed25519_pub: [u8; ED25519_PUB_LEN],
    pub mldsa65_vk: MlDsaVerifyingKey<MlDsa65>,
}

impl ParsedPublicKey {
    pub fn parse_json(bytes: &[u8]) -> Result<Self, String> {
        let input: PubkeyFileInput =
            serde_json::from_slice(bytes).map_err(|e| format!("malformed pubkey JSON: {}", e))?;
        if input.configured == Some(false) {
            return Err("pubkey bundle reports configured=false (notary disabled)".to_string());
        }
        if input.schema_version != Some(SCHEMA_VERSION) {
            return Err(format!(
                "unsupported pubkey schema_version: {:?}",
                input.schema_version
            ));
        }
        if input.alg_suite.as_deref() != Some(ALG_SUITE) {
            return Err(format!("unsupported pubkey alg_suite: {:?}", input.alg_suite));
        }
        let key_id = input
            .key_id
            .ok_or_else(|| "missing key_id in pubkey bundle".to_string())?;
        decode_hex_lower_exact(&key_id, 8).map_err(|e| format!("invalid pubkey key_id: {}", e))?;

        let ed_b64 = input
            .ed25519_public_key_b64
            .ok_or_else(|| "missing ed25519_public_key_b64 in pubkey bundle".to_string())?;
        let ed_raw = b64_decode_strict(&ed_b64)
            .map_err(|e| format!("invalid ed25519_public_key_b64: {}", e))?;
        let ed25519_pub: [u8; ED25519_PUB_LEN] = ed_raw
            .try_into()
            .map_err(|_| "ed25519_public_key_b64 must decode to 32 bytes".to_string())?;

        let ml_b64 = input
            .mldsa65_public_key_b64
            .ok_or_else(|| "missing mldsa65_public_key_b64 in pubkey bundle".to_string())?;
        let ml_raw = b64_decode_strict(&ml_b64)
            .map_err(|e| format!("invalid mldsa65_public_key_b64: {}", e))?;
        let ml_arr: [u8; MLDSA65_PUB_LEN] = ml_raw
            .try_into()
            .map_err(|_| "mldsa65_public_key_b64 must decode to 1952 bytes".to_string())?;

        let expected_id = compute_key_id(&ed25519_pub, &ml_arr);
        if key_id != expected_id {
            return Err(format!(
                "pubkey key_id {} does not match derived key_id {}",
                key_id, expected_id
            ));
        }
        let enc_vk = EncodedVerifyingKey::<MlDsa65>::try_from(ml_arr.as_slice())
            .map_err(|_| "invalid ML-DSA-65 public key length".to_string())?;
        let mldsa65_vk = MlDsaVerifyingKey::<MlDsa65>::decode(&enc_vk);

        Ok(Self {
            key_id,
            ed25519_pub,
            mldsa65_vk,
        })
    }
}

/// Object-level claim inside an `object_compliance` notary receipt.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ObjectComplianceClaim {
    pub bucket: String,
    pub key: String,
    pub version_id: String,
    pub version_id_u64: u64,
    pub payload_sha256: String,
    pub payload_size: u64,
    pub retain_until_ns: u64,
    pub retain_until_iso8601: String,
    pub lock_mode: String,
    pub legal_hold: bool,
    pub volume_id: u32,
    pub needle_offset: u64,
    pub needle_payload_crc32c: u32,
}

/// Volume-level claim inside a `sealed_volume_root` notary receipt.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SealedVolumeClaim {
    pub volume_id: u32,
    pub volume_committed_end: u64,
    pub receipt_count: u64,
    pub merkle_root_sha256: String,
}

/// ClockGuard checkpoint anchor aligned 1:1 with `ClockCheckpoint` (`server/src/clock.rs`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ClockCheckpointAnchor {
    pub checkpoint_version: u32,
    pub last_persisted_wall_ns: u64,
    pub anchor_wall_ns: Option<u64>,
    pub monotonic_uptime_delta_ns: u64,
    pub os_boot_id: Option<String>,
    pub frozen: bool,
}

impl ClockCheckpointAnchor {
    pub fn from_checkpoint(cp: &ClockCheckpoint) -> Self {
        Self {
            checkpoint_version: cp.version,
            last_persisted_wall_ns: cp.last_persisted_wall_ns,
            anchor_wall_ns: cp.anchor_wall_ns,
            monotonic_uptime_delta_ns: cp.monotonic_uptime_delta,
            os_boot_id: cp.os_boot_id.clone(),
            frozen: cp.frozen,
        }
    }
}

/// Hybrid classical + post-quantum signature pair.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HybridSignatures {
    pub ed25519_b64: String,
    pub mldsa65_b64: String,
}

/// Detached verifiable WORM Object-Lock notary receipt (`*.receipt.json`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NotaryReceipt {
    pub schema_version: u32,
    pub alg_suite: String,
    pub receipt_kind: String,
    pub receipt_id: String,
    pub key_id: String,
    pub issued_at_wall_ns: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object: Option<ObjectComplianceClaim>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed_volume: Option<SealedVolumeClaim>,
    pub clock_checkpoint_anchor: ClockCheckpointAnchor,
    pub signatures: HybridSignatures,
}

fn push_len_prefixed_str(buf: &mut Vec<u8>, s: &str) -> Result<(), String> {
    let len = u16::try_from(s.len())
        .map_err(|_| format!("string field exceeds u16::MAX ({} bytes)", s.len()))?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
    Ok(())
}

fn push_clock_anchor(buf: &mut Vec<u8>, anchor: &ClockCheckpointAnchor) -> Result<(), String> {
    buf.extend_from_slice(&anchor.checkpoint_version.to_le_bytes());
    buf.extend_from_slice(&anchor.last_persisted_wall_ns.to_le_bytes());
    match anchor.anchor_wall_ns {
        None => buf.push(0),
        Some(v) => {
            buf.push(1);
            buf.extend_from_slice(&v.to_le_bytes());
        }
    }
    buf.extend_from_slice(&anchor.monotonic_uptime_delta_ns.to_le_bytes());
    match &anchor.os_boot_id {
        None => buf.push(0),
        Some(s) => {
            buf.push(1);
            push_len_prefixed_str(buf, s)?;
        }
    }
    buf.push(u8::from(anchor.frozen));
    Ok(())
}

/// Encodes the canonical binary signed preimage for an `object_compliance` receipt.
pub fn encode_object_preimage(
    schema_version: u32,
    key_id: &str,
    issued_at_wall_ns: u64,
    obj: &ObjectComplianceClaim,
    anchor: &ClockCheckpointAnchor,
) -> Result<Vec<u8>, String> {
    let payload_sha256_raw = decode_hex_lower_exact(&obj.payload_sha256, 32)
        .map_err(|e| format!("invalid payload_sha256: {}", e))?;
    let lock_mode_code: u8 = match obj.lock_mode.as_str() {
        "COMPLIANCE" => 1,
        "GOVERNANCE" => 2,
        other => return Err(format!("unsupported lock_mode {:?}", other)),
    };
    let mut buf = Vec::with_capacity(256 + obj.bucket.len() + obj.key.len());
    buf.extend_from_slice(PREIMAGE_DOMAIN_SEP);
    buf.extend_from_slice(&schema_version.to_le_bytes());
    buf.push(1u8); // receipt_kind = object_compliance
    push_len_prefixed_str(&mut buf, key_id)?;
    buf.extend_from_slice(&issued_at_wall_ns.to_le_bytes());
    push_len_prefixed_str(&mut buf, &obj.bucket)?;
    push_len_prefixed_str(&mut buf, &obj.key)?;
    push_len_prefixed_str(&mut buf, &obj.version_id)?;
    buf.extend_from_slice(&obj.version_id_u64.to_le_bytes());
    buf.extend_from_slice(&payload_sha256_raw);
    buf.extend_from_slice(&obj.payload_size.to_le_bytes());
    buf.extend_from_slice(&obj.retain_until_ns.to_le_bytes());
    push_len_prefixed_str(&mut buf, &obj.retain_until_iso8601)?;
    buf.push(lock_mode_code);
    buf.push(u8::from(obj.legal_hold));
    buf.extend_from_slice(&obj.volume_id.to_le_bytes());
    buf.extend_from_slice(&obj.needle_offset.to_le_bytes());
    buf.extend_from_slice(&obj.needle_payload_crc32c.to_le_bytes());
    push_clock_anchor(&mut buf, anchor)?;
    Ok(buf)
}

/// Encodes the canonical binary signed preimage for a `sealed_volume_root` receipt.
pub fn encode_sealed_volume_preimage(
    schema_version: u32,
    key_id: &str,
    issued_at_wall_ns: u64,
    vol: &SealedVolumeClaim,
    anchor: &ClockCheckpointAnchor,
) -> Result<Vec<u8>, String> {
    let merkle_raw = decode_hex_lower_exact(&vol.merkle_root_sha256, 32)
        .map_err(|e| format!("invalid merkle_root_sha256: {}", e))?;
    let mut buf = Vec::with_capacity(192);
    buf.extend_from_slice(PREIMAGE_DOMAIN_SEP);
    buf.extend_from_slice(&schema_version.to_le_bytes());
    buf.push(2u8); // receipt_kind = sealed_volume_root
    push_len_prefixed_str(&mut buf, key_id)?;
    buf.extend_from_slice(&issued_at_wall_ns.to_le_bytes());
    buf.extend_from_slice(&vol.volume_id.to_le_bytes());
    buf.extend_from_slice(&vol.volume_committed_end.to_le_bytes());
    buf.extend_from_slice(&vol.receipt_count.to_le_bytes());
    buf.extend_from_slice(&merkle_raw);
    push_clock_anchor(&mut buf, anchor)?;
    Ok(buf)
}

/// Exact RFC 6962 §2.1 Merkle Tree Hash (`MTH`) over ascending-lexicographically sorted
/// 32-byte raw `receipt_id` leaves (`n >= 1`, never duplicating trailing leaves).
pub fn rfc6962_merkle_root(leaves: &[[u8; 32]]) -> Option<[u8; 32]> {
    if leaves.is_empty() {
        return None;
    }
    let mut sorted = leaves.to_vec();
    sorted.sort_unstable();
    Some(mth_recursive(&sorted))
}

fn mth_recursive(slice: &[[u8; 32]]) -> [u8; 32] {
    let n = slice.len();
    debug_assert!(n >= 1);
    if n == 1 {
        let mut h = Sha256::new();
        h.update([0x00u8]);
        h.update(slice[0]);
        return h.finalize().into();
    }
    // Largest power of 2 strictly less than n.
    let k = 1usize << (usize::BITS - 1 - (n - 1).leading_zeros());
    let left = mth_recursive(&slice[..k]);
    let right = mth_recursive(&slice[k..]);
    let mut h = Sha256::new();
    h.update([0x01u8]);
    h.update(left);
    h.update(right);
    h.finalize().into()
}

/// In-memory hybrid Ed25519 + ML-DSA-65 signer. Secret ML-DSA-65 material is zeroized on drop
/// via `ml-dsa/zeroize`; Ed25519 keypair is held inside `ring::signature::Ed25519KeyPair`.
pub struct NotarySigner {
    key_id: String,
    public_key: NotaryPublicKeyFile,
    ed25519_keypair: Ed25519KeyPair,
    mldsa65_sk: ExpandedSigningKey<MlDsa65>,
}

impl fmt::Debug for NotarySigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NotarySigner")
            .field("key_id", &self.key_id)
            .field("alg_suite", &ALG_SUITE)
            .field("secret_keys", &"<redacted>")
            .finish()
    }
}

impl NotarySigner {
    /// Constructs a hybrid signer from raw 32-byte Ed25519 and ML-DSA-65 `xi` seeds.
    pub fn from_seeds(
        ed25519_seed: [u8; ED25519_SEED_LEN],
        mldsa65_seed: [u8; MLDSA65_SEED_LEN],
    ) -> Result<Self, String> {
        let ed_seed = ZeroizeBytes(ed25519_seed.to_vec());
        let ml_seed = ZeroizeBytes(mldsa65_seed.to_vec());

        let ed25519_keypair = Ed25519KeyPair::from_seed_unchecked(&ed_seed.0)
            .map_err(|_| "invalid Ed25519 seed".to_string())?;
        let ed25519_pub: [u8; ED25519_PUB_LEN] = ed25519_keypair
            .public_key()
            .as_ref()
            .try_into()
            .map_err(|_| "unexpected Ed25519 public key length".to_string())?;

        let ml_seed_arr = MlDsaSeed::try_from(ml_seed.0.as_slice())
            .map_err(|_| "invalid ML-DSA-65 seed length".to_string())?;
        let mldsa65_sk = ExpandedSigningKey::<MlDsa65>::from_seed(&ml_seed_arr);
        let ml_vk_bytes = mldsa65_sk.verifying_key().encode();
        let mldsa65_pub: [u8; MLDSA65_PUB_LEN] = ml_vk_bytes
            .as_slice()
            .try_into()
            .map_err(|_| "unexpected ML-DSA-65 public key length".to_string())?;

        let key_id = compute_key_id(&ed25519_pub, &mldsa65_pub);
        let public_key = NotaryPublicKeyFile {
            schema_version: SCHEMA_VERSION,
            alg_suite: ALG_SUITE.to_string(),
            key_id: key_id.clone(),
            ed25519_public_key_b64: b64_encode(&ed25519_pub),
            mldsa65_public_key_b64: b64_encode(&mldsa65_pub),
        };
        drop(ed_seed);
        drop(ml_seed);

        Ok(Self {
            key_id,
            public_key,
            ed25519_keypair,
            mldsa65_sk,
        })
    }

    /// Loads and validates a notary private key JSON file, enforcing Unix `0600` (or root-`0440`
    /// primary-egid mount) permissions via `fstat` and zeroizing raw file/seed buffers on drop.
    pub fn from_file(path: &Path) -> Result<Self, String> {
        let mut f = File::open(path).map_err(|e| format!("{}: {}", path.display(), e))?;
        let meta = f
            .metadata()
            .map_err(|e| format!("{}: {}", path.display(), e))?;
        crate::tls::check_private_key_mode(path, &meta, "the WORM notary private key")?;
        let mut raw = ZeroizeBytes(Vec::new());
        f.read_to_end(&mut raw.0)
            .map_err(|e| format!("{}: {}", path.display(), e))?;

        let parsed: NotaryPrivateKeyFile = serde_json::from_slice(&raw.0)
            .map_err(|e| format!("{}: invalid notary private key JSON: {}", path.display(), e))?;
        drop(raw);

        if parsed.schema_version != SCHEMA_VERSION {
            return Err(format!(
                "{}: unsupported schema_version {}",
                path.display(),
                parsed.schema_version
            ));
        }
        if parsed.alg_suite != ALG_SUITE {
            return Err(format!(
                "{}: unsupported alg_suite {:?}",
                path.display(),
                parsed.alg_suite
            ));
        }
        decode_hex_lower_exact(&parsed.key_id, 8)
            .map_err(|e| format!("{}: invalid key_id: {}", path.display(), e))?;

        let ed_seed_vec = ZeroizeBytes(
            b64_decode_strict(&parsed.ed25519_seed_b64)
                .map_err(|e| format!("{}: invalid ed25519_seed_b64: {}", path.display(), e))?,
        );
        let ml_seed_vec = ZeroizeBytes(
            b64_decode_strict(&parsed.mldsa65_seed_b64)
                .map_err(|e| format!("{}: invalid mldsa65_seed_b64: {}", path.display(), e))?,
        );
        let ed_seed: [u8; ED25519_SEED_LEN] = ed_seed_vec
            .0
            .as_slice()
            .try_into()
            .map_err(|_| format!("{}: ed25519_seed_b64 must decode to 32 bytes", path.display()))?;
        let ml_seed: [u8; MLDSA65_SEED_LEN] = ml_seed_vec
            .0
            .as_slice()
            .try_into()
            .map_err(|_| format!("{}: mldsa65_seed_b64 must decode to 32 bytes", path.display()))?;
        drop(ed_seed_vec);
        drop(ml_seed_vec);

        let signer = Self::from_seeds(ed_seed, ml_seed)?;
        if signer.key_id != parsed.key_id {
            return Err(format!(
                "{}: key_id {:?} does not match derived key_id {:?}",
                path.display(),
                parsed.key_id,
                signer.key_id
            ));
        }
        Ok(signer)
    }

    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    pub fn public_key(&self) -> &NotaryPublicKeyFile {
        &self.public_key
    }

    pub fn admin_pubkey_json(&self) -> String {
        let resp = AdminNotaryPubkeyResponse::from_public_key(&self.public_key);
        serde_json::to_string(&resp).unwrap_or_else(|_| "{\"configured\":false}".to_string())
    }

    fn sign_preimage(&self, preimage: &[u8]) -> Result<(String, HybridSignatures), String> {
        let receipt_id = sha256_hex(preimage);

        let mut ed_msg = Vec::with_capacity(ED25519_SIG_DOMAIN_SEP.len() + preimage.len());
        ed_msg.extend_from_slice(ED25519_SIG_DOMAIN_SEP);
        ed_msg.extend_from_slice(preimage);
        let ed_sig = self.ed25519_keypair.sign(&ed_msg);

        let ml_sig = self
            .mldsa65_sk
            .sign_deterministic(preimage, MLDSA65_CTX)
            .map_err(|_| "ML-DSA-65 signing failed".to_string())?;
        let ml_sig_bytes = ml_sig.encode();
        debug_assert_eq!(ml_sig_bytes.len(), MLDSA65_SIG_LEN);

        Ok((
            receipt_id,
            HybridSignatures {
                ed25519_b64: b64_encode(ed_sig.as_ref()),
                mldsa65_b64: b64_encode(ml_sig_bytes.as_slice()),
            },
        ))
    }

    /// Signs a detached `object_compliance` receipt. Refuses fail-closed if `checkpoint.frozen`
    /// is true or if the claim violates canonical `COMPLIANCE` invariants.
    pub fn sign_object_compliance(
        &self,
        issued_at_wall_ns: u64,
        claim: ObjectComplianceClaim,
        checkpoint: &ClockCheckpoint,
    ) -> Result<NotaryReceipt, String> {
        if checkpoint.frozen {
            return Err("ClockGuardFrozen: refusing to sign WORM receipt while clock guard is frozen".to_string());
        }
        if claim.lock_mode != "COMPLIANCE" {
            return Err(format!(
                "refusing to sign object_compliance receipt for non-COMPLIANCE mode {:?}",
                claim.lock_mode
            ));
        }
        let canonical_vid = crate::versions::id_string(claim.version_id_u64);
        if claim.version_id != canonical_vid {
            return Err(format!(
                "non-canonical version_id {:?} for version_id_u64 {}",
                claim.version_id, claim.version_id_u64
            ));
        }
        let Some((utc_epoch, _)) = crate::object_lock::parse_iso8601_z(&claim.retain_until_iso8601) else {
            return Err(format!(
                "invalid retain_until_iso8601 {:?}",
                claim.retain_until_iso8601
            ));
        };
        if utc_epoch.checked_mul(1_000_000_000) != Some(claim.retain_until_ns) {
            return Err("retain_until_iso8601 does not match retain_until_ns".to_string());
        }

        let anchor = ClockCheckpointAnchor::from_checkpoint(checkpoint);
        let preimage = encode_object_preimage(
            SCHEMA_VERSION,
            &self.key_id,
            issued_at_wall_ns,
            &claim,
            &anchor,
        )?;
        let (receipt_id, signatures) = self.sign_preimage(&preimage)?;

        Ok(NotaryReceipt {
            schema_version: SCHEMA_VERSION,
            alg_suite: ALG_SUITE.to_string(),
            receipt_kind: RECEIPT_KIND_OBJECT.to_string(),
            receipt_id,
            key_id: self.key_id.clone(),
            issued_at_wall_ns,
            object: Some(claim),
            sealed_volume: None,
            clock_checkpoint_anchor: anchor,
            signatures,
        })
    }

    /// Signs a detached `sealed_volume_root` receipt. Refuses fail-closed if `checkpoint.frozen`
    /// is true or if `receipt_count == 0`.
    pub fn sign_sealed_volume_root(
        &self,
        issued_at_wall_ns: u64,
        claim: SealedVolumeClaim,
        checkpoint: &ClockCheckpoint,
    ) -> Result<NotaryReceipt, String> {
        if checkpoint.frozen {
            return Err("ClockGuardFrozen: refusing to sign sealed_volume_root receipt while clock guard is frozen".to_string());
        }
        if claim.receipt_count == 0 {
            return Err("refusing to sign sealed_volume_root with receipt_count == 0".to_string());
        }
        let anchor = ClockCheckpointAnchor::from_checkpoint(checkpoint);
        let preimage = encode_sealed_volume_preimage(
            SCHEMA_VERSION,
            &self.key_id,
            issued_at_wall_ns,
            &claim,
            &anchor,
        )?;
        let (receipt_id, signatures) = self.sign_preimage(&preimage)?;

        Ok(NotaryReceipt {
            schema_version: SCHEMA_VERSION,
            alg_suite: ALG_SUITE.to_string(),
            receipt_kind: RECEIPT_KIND_SEALED_VOLUME.to_string(),
            receipt_id,
            key_id: self.key_id.clone(),
            issued_at_wall_ns,
            object: None,
            sealed_volume: Some(claim),
            clock_checkpoint_anchor: anchor,
            signatures,
        })
    }
}

/// Atomically writes `bytes` to `path` (`tmp + sync_all + rename + sync_dir`).
/// When `private_mode` is true on Unix, creates the temporary file with mode `0600` before
/// writing any secret bytes.
fn atomic_write_file(path: &Path, bytes: &[u8], private_mode: bool) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("notary");
    let tmp_path = path.with_file_name(format!(".{}.{}.{}.tmp", file_name, std::process::id(), seq));

    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(if private_mode { 0o600 } else { 0o644 });
    }
    #[cfg(not(unix))]
    let _ = private_mode;

    let mut f = opts.open(&tmp_path)?;
    if let Err(e) = f.write_all(bytes).and_then(|()| f.sync_all()) {
        drop(f);
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }
    drop(f);

    if let Err(e) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }

    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        let dir = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if let Ok(dir_f) = File::open(dir) {
            let _ = dir_f.sync_all();
        }
    }
    Ok(())
}

/// Generates a fresh hybrid Ed25519 + ML-DSA-65 keypair using the OS CSPRNG (`ring::rand::SystemRandom`)
/// and writes private (`0600` on Unix) and public (`0644`) JSON bundles atomically.
/// Refuses to overwrite existing files unless `force` is true.
pub fn generate_keypair_files(
    out_private: &Path,
    out_public: &Path,
    force: bool,
) -> Result<String, String> {
    if !force {
        if out_private.exists() {
            return Err(format!(
                "{} already exists (pass --force to overwrite)",
                out_private.display()
            ));
        }
        if out_public.exists() {
            return Err(format!(
                "{} already exists (pass --force to overwrite)",
                out_public.display()
            ));
        }
    }

    let rng = SystemRandom::new();
    let mut ed_seed_buf = ZeroizeBytes(vec![0u8; ED25519_SEED_LEN]);
    let mut ml_seed_buf = ZeroizeBytes(vec![0u8; MLDSA65_SEED_LEN]);
    rng.fill(&mut ed_seed_buf.0)
        .map_err(|_| "OS CSPRNG failed for Ed25519 seed".to_string())?;
    rng.fill(&mut ml_seed_buf.0)
        .map_err(|_| "OS CSPRNG failed for ML-DSA-65 seed".to_string())?;

    let ed_seed: [u8; ED25519_SEED_LEN] = ed_seed_buf
        .0
        .as_slice()
        .try_into()
        .map_err(|_| "unexpected Ed25519 seed length".to_string())?;
    let ml_seed: [u8; MLDSA65_SEED_LEN] = ml_seed_buf
        .0
        .as_slice()
        .try_into()
        .map_err(|_| "unexpected ML-DSA-65 seed length".to_string())?;

    let signer = NotarySigner::from_seeds(ed_seed, ml_seed)?;
    let key_id = signer.key_id().to_string();

    let priv_bundle = NotaryPrivateKeyFile {
        schema_version: SCHEMA_VERSION,
        alg_suite: ALG_SUITE.to_string(),
        key_id: key_id.clone(),
        ed25519_seed_b64: b64_encode(&ed_seed_buf.0),
        mldsa65_seed_b64: b64_encode(&ml_seed_buf.0),
    };
    drop(ed_seed_buf);
    drop(ml_seed_buf);

    let mut priv_json = ZeroizeBytes(
        serde_json::to_vec_pretty(&priv_bundle)
            .map_err(|e| format!("failed to serialize private key JSON: {}", e))?,
    );
    priv_json.0.push(b'\n');

    let mut pub_json = serde_json::to_vec_pretty(signer.public_key())
        .map_err(|e| format!("failed to serialize public key JSON: {}", e))?;
    pub_json.push(b'\n');

    atomic_write_file(out_private, &priv_json.0, true)
        .map_err(|e| format!("cannot write {}: {}", out_private.display(), e))?;
    drop(priv_json);

    atomic_write_file(out_public, &pub_json, false)
        .map_err(|e| format!("cannot write {}: {}", out_public.display(), e))?;

    Ok(key_id)
}

/// CLI assertions passed to `verify_receipt`.
#[derive(Clone, Debug, Default)]
pub struct VerifyOptions<'a> {
    pub object_path: Option<&'a Path>,
    pub bucket: Option<&'a str>,
    pub key: Option<&'a str>,
    pub version_id: Option<&'a str>,
    pub min_retention_floor_ns: Option<u64>,
    pub volume_id: Option<u32>,
}

/// Deterministic machine-readable verification result (`awanfs verify-receipt --json`).
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct VerifyOutcome {
    pub ok: bool,
    pub reason_code: &'static str,
    pub detail: String,
    pub receipt_id: Option<String>,
    pub key_id: Option<String>,
}

impl VerifyOutcome {
    pub fn ok(receipt_id: String, key_id: String, detail: impl Into<String>) -> Self {
        Self {
            ok: true,
            reason_code: "OK",
            detail: detail.into(),
            receipt_id: Some(receipt_id),
            key_id: Some(key_id),
        }
    }

    pub fn fail(
        reason_code: &'static str,
        detail: impl Into<String>,
        receipt_id: Option<String>,
        key_id: Option<String>,
    ) -> Self {
        Self {
            ok: false,
            reason_code,
            detail: detail.into(),
            receipt_id,
            key_id,
        }
    }

    pub fn exit_code(&self) -> i32 {
        if self.ok {
            return 0;
        }
        match self.reason_code {
            "ERR_CLI_ARGS" | "ERR_IO" | "ERR_FEATURE_DISABLED" => 2,
            _ => 1,
        }
    }
}

/// Verifies a detached receipt byte slice against a public key JSON byte slice and CLI assertions
/// in the exact deterministic order specified in #900 §4.5 (Steps 1–7).
pub fn verify_receipt_bytes(
    receipt_bytes: &[u8],
    pubkey_bytes: &[u8],
    opts: &VerifyOptions<'_>,
) -> VerifyOutcome {
    // Step 1: Parse JSON (deny_unknown_fields), check schema_version, alg_suite, receipt_kind
    // mutual exclusion, strict lowercase hex, strict padded base64 + exact byte lengths,
    // canonical version_id string, and retain_until_iso8601 <-> retain_until_ns parity.
    let receipt: NotaryReceipt = match serde_json::from_slice(receipt_bytes) {
        Ok(r) => r,
        Err(e) => {
            return VerifyOutcome::fail(
                "ERR_RECEIPT_SCHEMA",
                format!("malformed receipt JSON: {}", e),
                None,
                None,
            );
        }
    };
    if receipt.schema_version != SCHEMA_VERSION {
        return VerifyOutcome::fail(
            "ERR_RECEIPT_SCHEMA",
            format!("unsupported schema_version {}", receipt.schema_version),
            None,
            None,
        );
    }
    if receipt.alg_suite != ALG_SUITE {
        return VerifyOutcome::fail(
            "ERR_RECEIPT_SCHEMA",
            format!("unsupported alg_suite {:?}", receipt.alg_suite),
            None,
            None,
        );
    }
    if decode_hex_lower_exact(&receipt.receipt_id, 32).is_err() {
        return VerifyOutcome::fail(
            "ERR_RECEIPT_SCHEMA",
            "receipt_id must be 64 lowercase hex characters",
            None,
            None,
        );
    }
    if decode_hex_lower_exact(&receipt.key_id, 8).is_err() {
        return VerifyOutcome::fail(
            "ERR_RECEIPT_SCHEMA",
            "key_id must be 16 lowercase hex characters",
            None,
            None,
        );
    }
    let ed_sig_bytes = match b64_decode_strict(&receipt.signatures.ed25519_b64) {
        Ok(b) if b.len() == ED25519_SIG_LEN => b,
        Ok(b) => {
            return VerifyOutcome::fail(
                "ERR_RECEIPT_SCHEMA",
                format!("ed25519_b64 decoded to {} bytes (expected 64)", b.len()),
                None,
                None,
            );
        }
        Err(e) => {
            return VerifyOutcome::fail(
                "ERR_RECEIPT_SCHEMA",
                format!("invalid ed25519_b64: {}", e),
                None,
                None,
            );
        }
    };
    let ml_sig_bytes = match b64_decode_strict(&receipt.signatures.mldsa65_b64) {
        Ok(b) if b.len() == MLDSA65_SIG_LEN => b,
        Ok(b) => {
            return VerifyOutcome::fail(
                "ERR_RECEIPT_SCHEMA",
                format!("mldsa65_b64 decoded to {} bytes (expected 3309)", b.len()),
                None,
                None,
            );
        }
        Err(e) => {
            return VerifyOutcome::fail(
                "ERR_RECEIPT_SCHEMA",
                format!("invalid mldsa65_b64: {}", e),
                None,
                None,
            );
        }
    };

    enum KindRef<'a> {
        Object(&'a ObjectComplianceClaim),
        SealedVolume(&'a SealedVolumeClaim),
    }

    let kind_ref = match (
        receipt.receipt_kind.as_str(),
        receipt.object.as_ref(),
        receipt.sealed_volume.as_ref(),
    ) {
        (RECEIPT_KIND_OBJECT, Some(obj), None) => {
            if decode_hex_lower_exact(&obj.payload_sha256, 32).is_err() {
                return VerifyOutcome::fail(
                    "ERR_RECEIPT_SCHEMA",
                    "object.payload_sha256 must be 64 lowercase hex characters",
                    None,
                    None,
                );
            }
            let expected_vid = crate::versions::id_string(obj.version_id_u64);
            if obj.version_id != expected_vid {
                return VerifyOutcome::fail(
                    "ERR_RECEIPT_SCHEMA",
                    format!(
                        "object.version_id {:?} does not match canonical id_string({}) == {:?}",
                        obj.version_id, obj.version_id_u64, expected_vid
                    ),
                    None,
                    None,
                );
            }
            let Some((utc_epoch, _)) = crate::object_lock::parse_iso8601_z(&obj.retain_until_iso8601) else {
                return VerifyOutcome::fail(
                    "ERR_RECEIPT_SCHEMA",
                    format!("invalid object.retain_until_iso8601 {:?}", obj.retain_until_iso8601),
                    None,
                    None,
                );
            };
            if utc_epoch.checked_mul(1_000_000_000) != Some(obj.retain_until_ns) {
                return VerifyOutcome::fail(
                    "ERR_RECEIPT_SCHEMA",
                    format!(
                        "object.retain_until_iso8601 ({}) does not match object.retain_until_ns ({})",
                        obj.retain_until_iso8601, obj.retain_until_ns
                    ),
                    None,
                    None,
                );
            }
            if !matches!(obj.lock_mode.as_str(), "COMPLIANCE" | "GOVERNANCE") {
                return VerifyOutcome::fail(
                    "ERR_RECEIPT_SCHEMA",
                    format!("invalid object.lock_mode {:?}", obj.lock_mode),
                    None,
                    None,
                );
            }
            KindRef::Object(obj)
        }
        (RECEIPT_KIND_SEALED_VOLUME, None, Some(vol)) => {
            if decode_hex_lower_exact(&vol.merkle_root_sha256, 32).is_err() {
                return VerifyOutcome::fail(
                    "ERR_RECEIPT_SCHEMA",
                    "sealed_volume.merkle_root_sha256 must be 64 lowercase hex characters",
                    None,
                    None,
                );
            }
            if vol.receipt_count == 0 {
                return VerifyOutcome::fail(
                    "ERR_RECEIPT_SCHEMA",
                    "sealed_volume.receipt_count must be >= 1",
                    None,
                    None,
                );
            }
            if opts.object_path.is_some()
                || opts.bucket.is_some()
                || opts.key.is_some()
                || opts.version_id.is_some()
                || opts.min_retention_floor_ns.is_some()
            {
                return VerifyOutcome::fail(
                    "ERR_CLI_ARGS",
                    "object-only flags (--object, --bucket, --key, --version-id, --min-retain-until) cannot be used with a sealed_volume_root receipt",
                    None,
                    None,
                );
            }
            KindRef::SealedVolume(vol)
        }
        _ => {
            return VerifyOutcome::fail(
                "ERR_RECEIPT_SCHEMA",
                format!(
                    "receipt_kind {:?} disagrees with object/sealed_volume fields",
                    receipt.receipt_kind
                ),
                None,
                None,
            );
        }
    };

    let preimage = match kind_ref {
        KindRef::Object(obj) => encode_object_preimage(
            receipt.schema_version,
            &receipt.key_id,
            receipt.issued_at_wall_ns,
            obj,
            &receipt.clock_checkpoint_anchor,
        ),
        KindRef::SealedVolume(vol) => encode_sealed_volume_preimage(
            receipt.schema_version,
            &receipt.key_id,
            receipt.issued_at_wall_ns,
            vol,
            &receipt.clock_checkpoint_anchor,
        ),
    };
    let preimage = match preimage {
        Ok(p) => p,
        Err(e) => return VerifyOutcome::fail("ERR_RECEIPT_SCHEMA", e, None, None),
    };

    let rid = Some(receipt.receipt_id.clone());
    let kid = Some(receipt.key_id.clone());

    // Step 2: Validate --pubkey (reject configured=false) and match key_id.
    let parsed_pk = match ParsedPublicKey::parse_json(pubkey_bytes) {
        Ok(pk) => pk,
        Err(e) => return VerifyOutcome::fail("ERR_PUBKEY_MISMATCH", e, rid, kid),
    };
    if receipt.key_id != parsed_pk.key_id {
        return VerifyOutcome::fail(
            "ERR_PUBKEY_MISMATCH",
            format!(
                "receipt key_id {} does not match pubkey key_id {}",
                receipt.key_id, parsed_pk.key_id
            ),
            rid,
            kid,
        );
    }

    // Step 3: Verify classical Ed25519 signature over b"ed25519\0" || preimage.
    let mut ed_msg = Vec::with_capacity(ED25519_SIG_DOMAIN_SEP.len() + preimage.len());
    ed_msg.extend_from_slice(ED25519_SIG_DOMAIN_SEP);
    ed_msg.extend_from_slice(&preimage);
    let ed_pk = UnparsedPublicKey::new(&ED25519, &parsed_pk.ed25519_pub);
    if ed_pk.verify(&ed_msg, &ed_sig_bytes).is_err() {
        return VerifyOutcome::fail(
            "ERR_ED25519_INVALID",
            "Ed25519 signature verification failed",
            rid,
            kid,
        );
    }

    // Step 4: Verify post-quantum FIPS 204 ML-DSA-65 signature over preimage with ctx.
    let ml_sig_valid = EncodedSignature::<MlDsa65>::try_from(ml_sig_bytes.as_slice())
        .ok()
        .and_then(|enc| MlDsaSignature::<MlDsa65>::decode(&enc))
        .is_some_and(|sig| parsed_pk.mldsa65_vk.verify_with_context(&preimage, MLDSA65_CTX, &sig));
    if !ml_sig_valid {
        return VerifyOutcome::fail(
            "ERR_MLDSA65_INVALID",
            "ML-DSA-65 signature verification failed",
            rid,
            kid,
        );
    }

    // Step 5: Verify receipt_id == hex_lower(SHA-256(canonical_preimage)).
    let computed_id = sha256_hex(&preimage);
    if receipt.receipt_id != computed_id {
        return VerifyOutcome::fail(
            "ERR_RECEIPT_ID_MISMATCH",
            format!(
                "receipt_id {} does not match preimage SHA-256 {}",
                receipt.receipt_id, computed_id
            ),
            rid,
            kid,
        );
    }

    // Step 6: Verify clock_checkpoint_anchor.frozen == false.
    if receipt.clock_checkpoint_anchor.frozen {
        return VerifyOutcome::fail(
            "ERR_CLOCK_FROZEN",
            "receipt clock_checkpoint_anchor.frozen is true",
            rid,
            kid,
        );
    }

    // Step 7: Check CLI assertions in exact order.
    match kind_ref {
        KindRef::Object(obj) => {
            if obj.lock_mode != "COMPLIANCE" {
                return VerifyOutcome::fail(
                    "ERR_RETENTION_TOO_SHORT",
                    format!("object lock_mode {:?} is not COMPLIANCE", obj.lock_mode),
                    rid,
                    kid,
                );
            }
            if let Some(expected_bucket) = opts.bucket {
                if obj.bucket != expected_bucket {
                    return VerifyOutcome::fail(
                        "ERR_BUCKET_MISMATCH",
                        format!("receipt bucket {:?} != expected {:?}", obj.bucket, expected_bucket),
                        rid,
                        kid,
                    );
                }
            }
            if let Some(expected_key) = opts.key {
                if obj.key != expected_key {
                    return VerifyOutcome::fail(
                        "ERR_KEY_MISMATCH",
                        format!("receipt key {:?} != expected {:?}", obj.key, expected_key),
                        rid,
                        kid,
                    );
                }
            }
            if let Some(expected_vid) = opts.version_id {
                if obj.version_id != expected_vid {
                    return VerifyOutcome::fail(
                        "ERR_VERSION_MISMATCH",
                        format!(
                            "receipt version_id {:?} != expected {:?}",
                            obj.version_id, expected_vid
                        ),
                        rid,
                        kid,
                    );
                }
            }
            if let Some(expected_vol) = opts.volume_id {
                if obj.volume_id != expected_vol {
                    return VerifyOutcome::fail(
                        "ERR_VOLUME_MISMATCH",
                        format!(
                            "receipt volume_id {} != expected {}",
                            obj.volume_id, expected_vol
                        ),
                        rid,
                        kid,
                    );
                }
            }
            if let Some(min_floor_ns) = opts.min_retention_floor_ns {
                if obj.retain_until_ns.cmp(&min_floor_ns) == std::cmp::Ordering::Less {
                    return VerifyOutcome::fail(
                        "ERR_RETENTION_TOO_SHORT",
                        format!(
                            "receipt retain_until_ns {} is shorter than required {}",
                            obj.retain_until_ns, min_floor_ns
                        ),
                        rid,
                        kid,
                    );
                }
            }
            if let Some(obj_path) = opts.object_path {
                match stream_sha256_file(obj_path) {
                    Err(e) => {
                        return VerifyOutcome::fail(
                            "ERR_IO",
                            format!("cannot read --object {}: {}", obj_path.display(), e),
                            None,
                            None,
                        );
                    }
                    Ok((len, digest_hex)) => {
                        if len != obj.payload_size {
                            return VerifyOutcome::fail(
                                "ERR_PAYLOAD_SHA256_MISMATCH",
                                format!(
                                    "object length {} bytes != receipt payload_size {}",
                                    len, obj.payload_size
                                ),
                                rid,
                                kid,
                            );
                        }
                        if digest_hex != obj.payload_sha256 {
                            return VerifyOutcome::fail(
                                "ERR_PAYLOAD_SHA256_MISMATCH",
                                format!(
                                    "object SHA-256 {} != receipt payload_sha256 {}",
                                    digest_hex, obj.payload_sha256
                                ),
                                rid,
                                kid,
                            );
                        }
                    }
                }
            }
            VerifyOutcome::ok(
                receipt.receipt_id,
                receipt.key_id,
                format!(
                    "verified object_compliance receipt for s3://{}/{} (version {}, retain until {})",
                    obj.bucket, obj.key, obj.version_id, obj.retain_until_iso8601
                ),
            )
        }
        KindRef::SealedVolume(vol) => {
            if let Some(expected_vol) = opts.volume_id {
                if vol.volume_id != expected_vol {
                    return VerifyOutcome::fail(
                        "ERR_VOLUME_MISMATCH",
                        format!(
                            "receipt volume_id {} != expected {}",
                            vol.volume_id, expected_vol
                        ),
                        rid,
                        kid,
                    );
                }
            }
            VerifyOutcome::ok(
                receipt.receipt_id,
                receipt.key_id,
                format!(
                    "verified sealed_volume_root receipt for volume {} ({} receipts, root {})",
                    vol.volume_id, vol.receipt_count, vol.merkle_root_sha256
                ),
            )
        }
    }
}

/// Streams a file in 64 KiB chunks to compute `(byte_len, sha256_hex)` without loading large objects into RAM.
pub fn stream_sha256_file(path: &Path) -> io::Result<(u64, String)> {
    let mut f = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total = total.saturating_add(n as u64);
    }
    Ok((total, hex_lower(&hasher.finalize())))
}

/// Verifies a detached receipt file on disk against a public key file on disk.
pub fn verify_receipt_files(
    receipt_path: &Path,
    pubkey_path: &Path,
    opts: &VerifyOptions<'_>,
) -> VerifyOutcome {
    let receipt_bytes = match fs::read(receipt_path) {
        Ok(b) => b,
        Err(e) => {
            return VerifyOutcome::fail(
                "ERR_IO",
                format!("cannot read --receipt {}: {}", receipt_path.display(), e),
                None,
                None,
            );
        }
    };
    let pubkey_bytes = match fs::read(pubkey_path) {
        Ok(b) => b,
        Err(e) => {
            return VerifyOutcome::fail(
                "ERR_IO",
                format!("cannot read --pubkey {}: {}", pubkey_path.display(), e),
                None,
                None,
            );
        }
    };
    verify_receipt_bytes(&receipt_bytes, &pubkey_bytes, opts)
}

/// RAII guard tracking an in-flight post-commit notary operation on `volume_id` so post-rollover
/// `sealed_volume_root` issuance waits for all receipts targeting `volume_id` to finish persisting.
pub struct VolumeNotaryGuard<'a> {
    notary: &'a WormNotary,
    volume_id: u32,
}

impl Drop for VolumeNotaryGuard<'_> {
    fn drop(&mut self) {
        let notify = {
            let mut map = self.notary.in_flight_by_volume.lock();
            if let Some(count) = map.get_mut(&self.volume_id) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    map.remove(&self.volume_id);
                    true
                } else {
                    false
                }
            } else {
                false
            }
        };
        if notify {
            self.notary.in_flight_notify.notify_waiters();
        }
    }
}

/// RAII guard tracking an in-flight notarized `COMPLIANCE` write from BEFORE volume needle
/// commit until AFTER detached receipt + `.index` persistence finishes (#900).
pub struct NotaryWriteFlightGuard {
    notary: Arc<WormNotary>,
}

impl Drop for NotaryWriteFlightGuard {
    fn drop(&mut self) {
        if self.notary.in_flight_writes.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.notary.in_flight_notify.notify_waiters();
        }
    }
}

/// Detached on-disk WORM notary store rooted at `<data-dir>/notary/`.
pub struct WormNotary {
    notary_dir: PathBuf,
    signer: Arc<NotarySigner>,
    index_lock: Mutex<()>,
    volume_root_seal_lock: Mutex<()>,
    in_flight_writes: std::sync::atomic::AtomicUsize,
    in_flight_by_volume: Mutex<HashMap<u32, usize>>,
    in_flight_notify: Notify,
    unattested_volumes: Mutex<HashSet<u32>>,
    pending_volume_roots: Mutex<BTreeMap<u32, u64>>,
    fail_next_write: AtomicBool,
}

impl fmt::Debug for WormNotary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WormNotary")
            .field("notary_dir", &self.notary_dir)
            .field("signer", &self.signer)
            .finish()
    }
}

impl WormNotary {
    /// Opens `<data-dir>/notary/`, creating required subdirectories and reconciling any stale
    /// `.latest` hint files left by a crash between receipt rename and `.latest` update.
    pub fn open(data_dir: &Path, signer: Arc<NotarySigner>) -> Result<Self, String> {
        let notary_dir = data_dir.join("notary");
        fs::create_dir_all(notary_dir.join("receipts"))
            .map_err(|e| format!("cannot create {}: {}", notary_dir.join("receipts").display(), e))?;
        fs::create_dir_all(notary_dir.join("volumes"))
            .map_err(|e| format!("cannot create {}: {}", notary_dir.join("volumes").display(), e))?;
        let store = Self {
            notary_dir,
            signer,
            index_lock: Mutex::new(()),
            volume_root_seal_lock: Mutex::new(()),
            in_flight_writes: std::sync::atomic::AtomicUsize::new(0),
            in_flight_by_volume: Mutex::new(HashMap::new()),
            in_flight_notify: Notify::new(),
            unattested_volumes: Mutex::new(HashSet::new()),
            pending_volume_roots: Mutex::new(BTreeMap::new()),
            fail_next_write: AtomicBool::new(false),
        };
        store.reconcile_latest_hints_on_boot();
        Ok(store)
    }

    /// Acquires an owned RAII flight guard spanning needle commit -> detached receipt fsync.
    pub fn begin_write_flight(self: &Arc<Self>) -> NotaryWriteFlightGuard {
        self.in_flight_writes.fetch_add(1, Ordering::SeqCst);
        NotaryWriteFlightGuard {
            notary: Arc::clone(self),
        }
    }

    pub fn signer(&self) -> &NotarySigner {
        &self.signer
    }

    pub fn notary_dir(&self) -> &Path {
        &self.notary_dir
    }

    /// Additive S3 response headers emitted on notarized writes (never mutates S3 XML bodies).
    pub fn response_headers(receipt: &NotaryReceipt) -> Vec<(&'static str, String)> {
        vec![
            (HEADER_RECEIPT_ID, receipt.receipt_id.clone()),
            (HEADER_KEY_ID, receipt.key_id.clone()),
            (HEADER_ALG, ALG_SUITE.to_string()),
        ]
    }

    /// Fault-injection hook for tests: causes the next detached receipt persistence attempt to fail.
    pub fn set_fail_next_write(&self, fail: bool) {
        self.fail_next_write.store(fail, Ordering::SeqCst);
    }

    pub fn begin_volume_write(&self, volume_id: u32) -> VolumeNotaryGuard<'_> {
        *self.in_flight_by_volume.lock().entry(volume_id).or_insert(0) += 1;
        VolumeNotaryGuard {
            notary: self,
            volume_id,
        }
    }

    pub async fn wait_volume_drained(&self, volume_id: u32) {
        loop {
            // Register in Tokio's Notify waiter queue BEFORE checking counters so a concurrent
            // `notify_waiters()` from `Drop` can never be lost between the check and `.await`.
            let notified = self.in_flight_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let vol_busy = self
                .in_flight_by_volume
                .lock()
                .get(&volume_id)
                .copied()
                .unwrap_or(0)
                > 0;
            let flight_busy = self.in_flight_writes.load(Ordering::SeqCst) > 0;
            if !vol_busy && !flight_busy {
                return;
            }
            notified.await;
        }
    }

    pub fn mark_volume_unattested(&self, volume_id: u32) {
        self.unattested_volumes.lock().insert(volume_id);
    }

    pub fn is_volume_unattested(&self, volume_id: u32) -> bool {
        self.unattested_volumes.lock().contains(&volume_id)
    }

    pub fn enqueue_pending_volume_root(&self, volume_id: u32, committed_end: u64) -> u64 {
        let mut guard = self.pending_volume_roots.lock();
        guard.insert(volume_id, committed_end);
        guard.len() as u64
    }

    pub fn pending_volume_roots(&self) -> Vec<(u32, u64)> {
        self.pending_volume_roots
            .lock()
            .iter()
            .map(|(&id, &end)| (id, end))
            .collect()
    }

    pub fn pending_volume_roots_count(&self) -> u64 {
        self.pending_volume_roots.lock().len() as u64
    }

    pub fn bucket_receipts_dir(&self, bucket_id: u32) -> PathBuf {
        self.notary_dir
            .join("receipts")
            .join(format!("b{:04}", bucket_id))
    }

    pub fn latest_hint_path(&self, bucket_id: u32, key: &str, version_id: u64) -> PathBuf {
        let k_hex = key_sha256_hex(key);
        self.bucket_receipts_dir(bucket_id)
            .join(format!("{}_{:016x}.latest", k_hex, version_id))
    }

    pub fn volume_index_path(&self, volume_id: u32) -> PathBuf {
        self.notary_dir
            .join("volumes")
            .join(format!("volume_{:04}.index", volume_id))
    }

    pub fn volume_root_receipt_path(&self, volume_id: u32) -> PathBuf {
        self.notary_dir
            .join("volumes")
            .join(format!("volume_{:04}.receipt.json", volume_id))
    }

    /// Signs and durably persists a detached `object_compliance` receipt, updates `.latest`,
    /// and appends & syncs `volumes/volume_<id:04>.index`.
    pub fn issue_and_persist_object_receipt(
        &self,
        bucket_id: u32,
        issued_at_wall_ns: u64,
        claim: ObjectComplianceClaim,
        checkpoint: &ClockCheckpoint,
    ) -> Result<NotaryReceipt, String> {
        let vol_id = claim.volume_id;
        let _in_flight = self.begin_volume_write(vol_id);

        let key_hex = key_sha256_hex(&claim.key);
        let version_id_u64 = claim.version_id_u64;
        let receipt = self
            .signer
            .sign_object_compliance(issued_at_wall_ns, claim, checkpoint)?;

            if self.fail_next_write.swap(false, Ordering::SeqCst) {
            return Err("injected notary receipt persistence error (ENOSPC)".to_string());
        }

        let mut json = serde_json::to_vec_pretty(&receipt)
            .map_err(|e| format!("failed to serialize notary receipt: {}", e))?;
        json.push(b'\n');

        let bucket_dir = self.bucket_receipts_dir(bucket_id);
        let file_name = format!(
            "{}_{:016x}_{}.receipt.json",
            key_hex,
            version_id_u64,
            &receipt.receipt_id[..16]
        );
        let receipt_path = bucket_dir.join(&file_name);
        atomic_write_file(&receipt_path, &json, false)
            .map_err(|e| format!("failed to write {}: {}", receipt_path.display(), e))?;

        let latest_path = bucket_dir.join(format!("{}_{:016x}.latest", key_hex, version_id_u64));
        let mut hint = file_name.into_bytes();
        hint.push(b'\n');
        atomic_write_file(&latest_path, &hint, false)
            .map_err(|e| format!("failed to update {}: {}", latest_path.display(), e))?;

        let index_path = self.volume_index_path(vol_id);
        let index_line = format!(
            "{} {} {:016x} {}\n",
            bucket_id, key_hex, version_id_u64, receipt.receipt_id
        );
        {
            let _idx_guard = self.index_lock.lock();
            if let Some(parent) = index_path.parent() {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("cannot create {}: {}", parent.display(), e))?;
            }
            let mut idx_f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&index_path)
                .map_err(|e| format!("cannot open {}: {}", index_path.display(), e))?;
            idx_f
                .write_all(index_line.as_bytes())
                .and_then(|()| idx_f.sync_all())
                .map_err(|e| format!("cannot append {}: {}", index_path.display(), e))?;
        }

        Ok(receipt)
    }

    fn receipt_rank(r: &NotaryReceipt) -> Option<(u64, u64, String)> {
        let obj = r.object.as_ref()?;
        Some((obj.retain_until_ns, r.issued_at_wall_ns, r.receipt_id.clone()))
    }

    fn scan_latest_receipt_for_prefix(
        bucket_dir: &Path,
        prefix: &str,
    ) -> io::Result<Option<(String, Vec<u8>)>> {
        let rd = match fs::read_dir(bucket_dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        type ReceiptRank = (u64, u64, String);
        let mut best: Option<(ReceiptRank, String, Vec<u8>)> = None;
        for entry in rd.flatten() {
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if !name.starts_with(prefix) || !name.ends_with(".receipt.json") {
                continue;
            }
            let Ok(bytes) = fs::read(entry.path()) else {
                continue;
            };
            let Ok(parsed) = serde_json::from_slice::<NotaryReceipt>(&bytes) else {
                continue;
            };
            let Some(rank) = Self::receipt_rank(&parsed) else {
                continue;
            };
            if best.as_ref().is_none_or(|(b_rank, _, _)| rank > *b_rank) {
                best = Some((rank, name, bytes));
            }
        }
        Ok(best.map(|(_, name, bytes)| (name, bytes)))
    }

    /// Reads the latest stored `.receipt.json` bytes for `(bucket_id, key, version_id)`.
    /// Uses `.latest` as a fast-path hint and falls back to scanning `*_*.receipt.json` when
    /// `.latest` is missing, unreadable, or corrupt.
    pub fn read_latest_receipt_bytes(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: u64,
    ) -> io::Result<Option<Vec<u8>>> {
        let bucket_dir = self.bucket_receipts_dir(bucket_id);
        let key_hex = key_sha256_hex(key);
        let prefix = format!("{}_{:016x}_", key_hex, version_id);
        let latest_path = bucket_dir.join(format!("{}_{:016x}.latest", key_hex, version_id));

        if let Ok(hint_str) = fs::read_to_string(&latest_path) {
            let candidate = hint_str.trim();
            if candidate.starts_with(&prefix)
                && candidate.ends_with(".receipt.json")
                && !candidate.contains('/')
                && !candidate.contains('\\')
            {
                if let Ok(bytes) = fs::read(bucket_dir.join(candidate)) {
                    if serde_json::from_slice::<NotaryReceipt>(&bytes).is_ok() {
                        return Ok(Some(bytes));
                    }
                }
            }
        }

        Ok(Self::scan_latest_receipt_for_prefix(&bucket_dir, &prefix)?.map(|(_, bytes)| bytes))
    }

    /// Reads and cryptographically verifies the latest stored `object_compliance` receipt
    /// for `(bucket_id, key, version_id)` using the active notary public key, returning
    /// `Ok(Some(receipt))` iff present and validly signed by this notary key.
    pub fn read_latest_verified_object_receipt(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: u64,
    ) -> Result<Option<NotaryReceipt>, String> {
        let bytes = self
            .read_latest_receipt_bytes(bucket_id, key, version_id)
            .map_err(|e| format!("failed reading existing notary receipt: {}", e))?;
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let pub_bytes = serde_json::to_vec(self.signer.public_key())
            .map_err(|e| format!("failed serializing active pubkey: {}", e))?;
        let outcome = verify_receipt_bytes(
            &bytes,
            &pub_bytes,
            &VerifyOptions {
                key: Some(key),
                version_id: Some(&crate::versions::id_string(version_id)),
                ..Default::default()
            },
        );
        if !outcome.ok {
            // If key rotation happened, caller falls back to Case 2 (re-hash from disk).
            if outcome.reason_code == "ERR_PUBKEY_MISMATCH" {
                return Ok(None);
            }
            return Err(format!(
                "existing notary receipt failed verification ({}): {}",
                outcome.reason_code, outcome.detail
            ));
        }
        let receipt: NotaryReceipt = serde_json::from_slice(&bytes)
            .map_err(|e| format!("corrupt receipt JSON: {}", e))?;
        Ok(Some(receipt))
    }

    /// Reconciles any missing or stale `.latest` hint pointers at boot after a crash between
    /// receipt rename and `.latest` update.
    fn reconcile_latest_hints_on_boot(&self) {
        let receipts_root = self.notary_dir.join("receipts");
        let Ok(buckets) = fs::read_dir(&receipts_root) else {
            return;
        };
        for b_entry in buckets.flatten() {
            let b_path = b_entry.path();
            if !b_path.is_dir() {
                continue;
            }
            let Ok(files) = fs::read_dir(&b_path) else {
                continue;
            };
            let mut best_by_prefix: HashMap<String, ((u64, u64, String), String)> = HashMap::new();
            for f_entry in files.flatten() {
                let Some(name) = f_entry.file_name().to_str().map(str::to_string) else {
                    continue;
                };
                if !name.ends_with(".receipt.json") {
                    continue;
                }
                // Format: <64-hex>_<16-hex>_<16-hex>.receipt.json
                let Some(stem) = name.strip_suffix(".receipt.json") else {
                    continue;
                };
                if stem.len() != 64 + 1 + 16 + 1 + 16 {
                    continue;
                }
                let prefix = stem[..64 + 1 + 16].to_string();
                let Ok(bytes) = fs::read(f_entry.path()) else {
                    continue;
                };
                let Ok(parsed) = serde_json::from_slice::<NotaryReceipt>(&bytes) else {
                    continue;
                };
                let Some(rank) = Self::receipt_rank(&parsed) else {
                    continue;
                };
                match best_by_prefix.get(&prefix) {
                    Some((cur_rank, _)) if *cur_rank >= rank => {}
                    _ => {
                        best_by_prefix.insert(prefix, (rank, name));
                    }
                }
            }
            for (prefix, (_, best_name)) in best_by_prefix {
                let latest_path = b_path.join(format!("{}.latest", prefix));
                let current = fs::read_to_string(&latest_path)
                    .ok()
                    .map(|s| s.trim().to_string());
                if current.as_deref() != Some(best_name.as_str()) {
                    let mut hint = best_name.into_bytes();
                    hint.push(b'\n');
                    let _ = atomic_write_file(&latest_path, &hint, false);
                }
            }
        }
    }

    fn collect_volume_receipt_ids(&self, volume_id: u32) -> Result<Vec<[u8; 32]>, String> {
        let index_path = self.volume_index_path(volume_id);
        let mut latest_by_obj: BTreeMap<(u32, String, u64), [u8; 32]> = BTreeMap::new();

        if index_path.exists() {
            let f = File::open(&index_path)
                .map_err(|e| format!("cannot read {}: {}", index_path.display(), e))?;
            for line in BufReader::new(f).lines().map_while(Result::ok) {
                let mut parts = line.split_whitespace();
                let (Some(b), Some(k_hex), Some(v_hex), Some(rid_hex)) =
                    (parts.next(), parts.next(), parts.next(), parts.next())
                else {
                    continue;
                };
                let Ok(b_id) = b.parse::<u32>() else { continue };
                let Ok(vid) = u64::from_str_radix(v_hex, 16) else {
                    continue;
                };
                let Ok(rid_vec) = decode_hex_lower_exact(rid_hex, 32) else {
                    continue;
                };
                if let Ok(rid_arr) = <[u8; 32]>::try_from(rid_vec.as_slice()) {
                    latest_by_obj.insert((b_id, k_hex.to_string(), vid), rid_arr);
                }
            }
        } else {
            // Fallback: scan receipts/ filtering receipt.object.volume_id == volume_id.
            let receipts_root = self.notary_dir.join("receipts");
            type ObjKey = (u32, String, u64);
            type RankedId = ((u64, u64, String), [u8; 32]);
            let mut best_by_obj: BTreeMap<ObjKey, RankedId> = BTreeMap::new();
            if let Ok(buckets) = fs::read_dir(&receipts_root) {
                for b_entry in buckets.flatten() {
                    let b_name = b_entry.file_name();
                    let Some(b_id) = b_name
                        .to_str()
                        .and_then(|s| s.strip_prefix('b'))
                        .and_then(|s| s.parse::<u32>().ok())
                    else {
                        continue;
                    };
                    let Ok(files) = fs::read_dir(b_entry.path()) else {
                        continue;
                    };
                    for f_entry in files.flatten() {
                        if !f_entry
                            .file_name()
                            .to_str()
                            .is_some_and(|n| n.ends_with(".receipt.json"))
                        {
                            continue;
                        }
                        let Ok(bytes) = fs::read(f_entry.path()) else {
                            continue;
                        };
                        let Ok(r) = serde_json::from_slice::<NotaryReceipt>(&bytes) else {
                            continue;
                        };
                        let Some(ref obj) = r.object else { continue };
                        if obj.volume_id != volume_id {
                            continue;
                        }
                        let Ok(rid_vec) = decode_hex_lower_exact(&r.receipt_id, 32) else {
                            continue;
                        };
                        let Ok(rid_arr) = <[u8; 32]>::try_from(rid_vec.as_slice()) else {
                            continue;
                        };
                        let rank = (obj.retain_until_ns, r.issued_at_wall_ns, r.receipt_id.clone());
                        let obj_key = (b_id, key_sha256_hex(&obj.key), obj.version_id_u64);
                        match best_by_obj.get(&obj_key) {
                            Some((cur, _)) if *cur >= rank => {}
                            _ => {
                                best_by_obj.insert(obj_key, (rank, rid_arr));
                            }
                        }
                    }
                }
            }
            for (k, (_, rid)) in best_by_obj {
                latest_by_obj.insert(k, rid);
            }
        }

        Ok(latest_by_obj.into_values().collect())
    }

    /// Idempotently emits `<data-dir>/notary/volumes/volume_<id:04>.receipt.json` for a rolled
    /// or sealed volume once `writers_in_flight == 0` and in-flight notary writes have drained.
    /// Returns `Ok(None)` when the root already exists or when the volume has zero notarized
    /// `COMPLIANCE` objects. Refuses when `volume_id` has unattested `COMPLIANCE` writes or
    /// when `ClockGuard` is frozen.
    pub fn try_issue_sealed_volume_root(
        &self,
        volume_id: u32,
        volume_committed_end: u64,
        issued_at_wall_ns: u64,
        checkpoint: &ClockCheckpoint,
    ) -> Result<Option<NotaryReceipt>, String> {
        let _seal_guard = self.volume_root_seal_lock.lock();
        let root_path = self.volume_root_receipt_path(volume_id);
        if root_path.exists() {
            self.pending_volume_roots.lock().remove(&volume_id);
            return Ok(None);
        }
        if self.is_volume_unattested(volume_id) {
            return Err(format!(
                "refusing sealed_volume_root for volume {}: volume has unattested COMPLIANCE writes",
                volume_id
            ));
        }

        let leaves = self.collect_volume_receipt_ids(volume_id)?;
        if leaves.is_empty() {
            self.pending_volume_roots.lock().remove(&volume_id);
            return Ok(None);
        }
        let Some(merkle_root) = rfc6962_merkle_root(&leaves) else {
            self.pending_volume_roots.lock().remove(&volume_id);
            return Ok(None);
        };

        let claim = SealedVolumeClaim {
            volume_id,
            volume_committed_end,
            receipt_count: leaves.len() as u64,
            merkle_root_sha256: hex_lower(&merkle_root),
        };
        let receipt = self
            .signer
            .sign_sealed_volume_root(issued_at_wall_ns, claim, checkpoint)?;

        let mut json = serde_json::to_vec_pretty(&receipt)
            .map_err(|e| format!("failed to serialize sealed_volume_root receipt: {}", e))?;
        json.push(b'\n');

        atomic_write_file(&root_path, &json, false)
            .map_err(|e| format!("failed to write {}: {}", root_path.display(), e))?;
        self.pending_volume_roots.lock().remove(&volume_id);
        Ok(Some(receipt))
    }

    /// Returns sealed volume IDs on disk that already have a `.index` file or receipts but no
    /// `.receipt.json` yet, so startup recovery can backfill pending volume roots.
    pub fn discover_unsealed_indexed_volumes(&self) -> BTreeSet<u32> {
        let mut out = BTreeSet::new();
        let vol_dir = self.notary_dir.join("volumes");
        let Ok(rd) = fs::read_dir(&vol_dir) else {
            return out;
        };
        for entry in rd.flatten() {
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if let Some(id_str) = name
                .strip_prefix("volume_")
                .and_then(|s| s.strip_suffix(".index"))
            {
                if let Ok(id) = id_str.parse::<u32>() {
                    if !self.volume_root_receipt_path(id).exists() {
                        out.insert(id);
                    }
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_checkpoint(frozen: bool) -> ClockCheckpoint {
        ClockCheckpoint {
            version: 1,
            last_persisted_wall_ns: 1_798_221_395_000_000_000,
            monotonic_uptime_delta: 1_395_000_000_000,
            anchor_wall_ns: Some(1_798_220_000_000_000_000),
            anchor_os_monotonic_ns: Some(500_000_000_000),
            os_boot_id: Some("550e8400-e29b-41d4-a716-446655440000".to_string()),
            os_monotonic_ns: Some(1_895_000_000_000),
            frozen,
        }
    }

    fn sample_object_claim() -> ObjectComplianceClaim {
        let version_id_u64 = 1_798_221_395_000_000_001u64;
        let retain_epoch = 1_955_987_795u64;
        ObjectComplianceClaim {
            bucket: "regulated-ledger".to_string(),
            key: "2026/12/tx-001.parquet".to_string(),
            version_id: crate::versions::id_string(version_id_u64),
            version_id_u64,
            payload_sha256: sha256_hex(b"hello regulated world"),
            payload_size: 21,
            retain_until_ns: retain_epoch * 1_000_000_000,
            retain_until_iso8601: "2031-12-25T17:56:35Z".to_string(),
            lock_mode: "COMPLIANCE".to_string(),
            legal_hold: false,
            volume_id: 1,
            needle_offset: 4096,
            needle_payload_crc32c: 3_819_204_111,
        }
    }

    /// Pinned NIST FIPS 204 ACVP `ML-DSA-keyGen-FIPS204` (`tcId: 26`) + RFC 9881 `ML-DSA-65` KATs.
    #[test]
    fn nist_fips204_mldsa65_keygen_kats() {
        // 1. NIST ACVP ML-DSA-keyGen-FIPS204 tcId=26 (ML-DSA-65).
        let acvp_seed_vec = decode_hex_lower_exact(
            "a991fd42b071d49c48ae3e75c647459e0daad1e1ba356a04801912d3294bcff8",
            32,
        )
        .expect("32B hex");
        let acvp_seed = MlDsaSeed::try_from(acvp_seed_vec.as_slice()).expect("seed");
        let sk = ExpandedSigningKey::<MlDsa65>::from_seed(&acvp_seed);
        let pk = sk.verifying_key().encode();
        assert_eq!(pk.len(), MLDSA65_PUB_LEN);
        assert_eq!(
            sha256_hex(pk.as_slice()),
            "b1a7d0d2f0d7a04b9d5ffccd9bd578864dab4a01cdd7f70a05cd1f4f0672e43a"
        );
        assert_eq!(
            hex_lower(&pk.as_slice()[..32]),
            "36db0b5dce98bd190cb139e80b71b49c7d7040b71c5a1f3412c46bde939192b1"
        );

        // 2. RFC 9881 / IETF LAMPS ML-DSA-65 seed 00..1f.
        let lamps_seed_bytes: [u8; 32] = core::array::from_fn(|i| i as u8);
        let lamps_sk = ExpandedSigningKey::<MlDsa65>::from_seed(&MlDsaSeed::from(lamps_seed_bytes));
        let lamps_pk = lamps_sk.verifying_key().encode();
        assert_eq!(
            sha256_hex(lamps_pk.as_slice()),
            "d666806e11cee19a7c989f7445f90dd419cf4d2d51db8c0fdb4c0f0a542238c9"
        );
    }

    /// Exact RFC 6962 §2.1 Merkle Tree Hash test proving largest-power-of-2 split (no leaf duplication).
    #[test]
    fn rfc6962_merkle_tree_hash_matches_spec_for_odd_and_even_counts() {
        let leaf = |b: u8| -> [u8; 32] { [b; 32] };
        let h_leaf = |d: [u8; 32]| -> [u8; 32] {
            let mut h = Sha256::new();
            h.update([0x00]);
            h.update(d);
            h.finalize().into()
        };
        let h_node = |l: [u8; 32], r: [u8; 32]| -> [u8; 32] {
            let mut h = Sha256::new();
            h.update([0x01]);
            h.update(l);
            h.update(r);
            h.finalize().into()
        };

        assert_eq!(rfc6962_merkle_root(&[]), None);

        // n = 1
        let d0 = leaf(0x01);
        assert_eq!(rfc6962_merkle_root(&[d0]), Some(h_leaf(d0)));

        // n = 2 (unsorted input must sort ascending first)
        let d1 = leaf(0x02);
        let expected_2 = h_node(h_leaf(d0), h_leaf(d1));
        assert_eq!(rfc6962_merkle_root(&[d1, d0]), Some(expected_2));

        // n = 3: k = 2 -> MTH([d0, d1, d2]) = H(0x01 || MTH([d0, d1]) || MTH([d2]))
        let d2 = leaf(0x03);
        let expected_3 = h_node(expected_2, h_leaf(d2));
        let wrong_dup_3 = h_node(expected_2, h_node(h_leaf(d2), h_leaf(d2)));
        assert_eq!(rfc6962_merkle_root(&[d2, d0, d1]), Some(expected_3));
        assert_ne!(expected_3, wrong_dup_3);

        // n = 5: k = 4 -> MTH([d0..d4]) = H(0x01 || MTH([d0..d3]) || MTH([d4]))
        let d3 = leaf(0x04);
        let d4 = leaf(0x05);
        let left4 = h_node(h_node(h_leaf(d0), h_leaf(d1)), h_node(h_leaf(d2), h_leaf(d3)));
        let expected_5 = h_node(left4, h_leaf(d4));
        assert_eq!(rfc6962_merkle_root(&[d4, d2, d0, d3, d1]), Some(expected_5));
    }

    #[test]
    fn strict_base64_and_hex_reject_non_canonical_inputs() {
        assert_eq!(b64_decode_strict("YWJj").expect("abc"), b"abc");
        assert_eq!(b64_decode_strict("YQ==").expect("a"), b"a");
        // Non-canonical padding bits (last 4 bits of 'R' = 17 = 0b010001 != 0)
        assert_eq!(b64_decode_strict("YR=="), Err("non-canonical base64 padding bits"));
        // Unpadded
        assert_eq!(b64_decode_strict("YQ"), Err("base64 length is not a multiple of 4"));
        // Uppercase hex rejected
        assert_eq!(decode_hex_lower_exact("AABB", 2), Err("non-lowercase or invalid hex digit"));
        assert_eq!(decode_hex_lower_exact("aabb", 2), Ok(vec![0xaa, 0xbb]));
    }

    #[test]
    fn hybrid_sign_verify_and_exact_negative_controls() {
        let signer = NotarySigner::from_seeds([0x11u8; 32], [0x22u8; 32]).expect("signer");
        let pub_json = serde_json::to_vec(signer.public_key()).expect("pub json");
        let cp = test_checkpoint(false);

        let receipt = signer
            .sign_object_compliance(1_798_221_395_000_000_000, sample_object_claim(), &cp)
            .expect("sign");
        let receipt_json = serde_json::to_vec_pretty(&receipt).expect("receipt json");

        // Positive control (with standalone pubkey AND with live /_awanfs/notary/pubkey JSON).
        let ok = verify_receipt_bytes(
            &receipt_json,
            &pub_json,
            &VerifyOptions {
                bucket: Some("regulated-ledger"),
                key: Some("2026/12/tx-001.parquet"),
                version_id: Some("18f490d4d47b7e01"),
                volume_id: Some(1),
                min_retention_floor_ns: Some(1_955_987_795_000_000_000),
                ..Default::default()
            },
        );
        assert!(ok.ok, "positive control failed: {:?}", ok);
        assert_eq!(ok.reason_code, "OK");

        let live_pk = signer.admin_pubkey_json();
        let ok_live = verify_receipt_bytes(&receipt_json, live_pk.as_bytes(), &VerifyOptions::default());
        assert!(ok_live.ok, "live pubkey failed: {:?}", ok_live);

        // Negative control: configured=false -> ERR_PUBKEY_MISMATCH
        let unconf = verify_receipt_bytes(&receipt_json, br#"{"configured":false}"#, &VerifyOptions::default());
        assert_eq!(unconf.reason_code, "ERR_PUBKEY_MISMATCH");

        // Negative control: unknown JSON field -> ERR_RECEIPT_SCHEMA
        let mut val: serde_json::Value = serde_json::from_slice(&receipt_json).unwrap();
        val["rogue"] = serde_json::json!(1);
        let res = verify_receipt_bytes(&serde_json::to_vec(&val).unwrap(), &pub_json, &VerifyOptions::default());
        assert_eq!(res.reason_code, "ERR_RECEIPT_SCHEMA");
        assert_eq!(res.receipt_id, None);

        // Negative control: forged non-canonical version_id string -> ERR_RECEIPT_SCHEMA
        let mut forged_vid = receipt.clone();
        forged_vid.object.as_mut().unwrap().version_id = "forged-version-id".to_string();
        let res = verify_receipt_bytes(&serde_json::to_vec(&forged_vid).unwrap(), &pub_json, &VerifyOptions::default());
        assert_eq!(res.reason_code, "ERR_RECEIPT_SCHEMA");

        // Negative control: 1-bit flip in Ed25519 signature -> ERR_ED25519_INVALID
        let mut bad_ed = receipt.clone();
        let mut ed_raw = b64_decode_strict(&bad_ed.signatures.ed25519_b64).unwrap();
        ed_raw[0] ^= 0x01;
        bad_ed.signatures.ed25519_b64 = b64_encode(&ed_raw);
        let res = verify_receipt_bytes(&serde_json::to_vec(&bad_ed).unwrap(), &pub_json, &VerifyOptions::default());
        assert_eq!(res.reason_code, "ERR_ED25519_INVALID");

        // Negative control: 1-bit flip in ML-DSA-65 signature -> ERR_MLDSA65_INVALID
        let mut bad_ml = receipt.clone();
        let mut ml_raw = b64_decode_strict(&bad_ml.signatures.mldsa65_b64).unwrap();
        ml_raw[0] ^= 0x01;
        bad_ml.signatures.mldsa65_b64 = b64_encode(&ml_raw);
        let res = verify_receipt_bytes(&serde_json::to_vec(&bad_ml).unwrap(), &pub_json, &VerifyOptions::default());
        assert_eq!(res.reason_code, "ERR_MLDSA65_INVALID");

        // Negative control: tampered receipt_id (sigs still match preimage) -> ERR_RECEIPT_ID_MISMATCH
        let mut bad_rid = receipt.clone();
        bad_rid.receipt_id = "0".repeat(64);
        let res = verify_receipt_bytes(&serde_json::to_vec(&bad_rid).unwrap(), &pub_json, &VerifyOptions::default());
        assert_eq!(res.reason_code, "ERR_RECEIPT_ID_MISMATCH");

        // Negative control: signer refuses frozen clock fail-closed
        let frozen_cp = test_checkpoint(true);
        let err = signer
            .sign_object_compliance(1_798_221_395_000_000_000, sample_object_claim(), &frozen_cp)
            .expect_err("frozen clock must fail closed");
        assert!(err.contains("ClockGuardFrozen"), "{err}");

        // Negative control: CLI claim mismatches
        assert_eq!(
            verify_receipt_bytes(&receipt_json, &pub_json, &VerifyOptions { bucket: Some("other"), ..Default::default() }).reason_code,
            "ERR_BUCKET_MISMATCH"
        );
        assert_eq!(
            verify_receipt_bytes(&receipt_json, &pub_json, &VerifyOptions { key: Some("other"), ..Default::default() }).reason_code,
            "ERR_KEY_MISMATCH"
        );
        assert_eq!(
            verify_receipt_bytes(&receipt_json, &pub_json, &VerifyOptions { version_id: Some("0000000000000001"), ..Default::default() }).reason_code,
            "ERR_VERSION_MISMATCH"
        );
        assert_eq!(
            verify_receipt_bytes(&receipt_json, &pub_json, &VerifyOptions { volume_id: Some(99), ..Default::default() }).reason_code,
            "ERR_VOLUME_MISMATCH"
        );
        assert_eq!(
            verify_receipt_bytes(&receipt_json, &pub_json, &VerifyOptions { min_retention_floor_ns: Some(u64::MAX), ..Default::default() }).reason_code,
            "ERR_RETENTION_TOO_SHORT"
        );

        // Sealed volume root positive + object-only CLI flag rejection (ERR_CLI_ARGS exit 2)
        let root_receipt = signer
            .sign_sealed_volume_root(
                1_798_221_400_000_000_000,
                SealedVolumeClaim {
                    volume_id: 1,
                    volume_committed_end: 16_384,
                    receipt_count: 1,
                    merkle_root_sha256: hex_lower(
                        &rfc6962_merkle_root(&[[0xAB; 32]]).expect("merkle"),
                    ),
                },
                &cp,
            )
            .expect("sign root");
        let root_json = serde_json::to_vec(&root_receipt).expect("root json");
        let ok_root = verify_receipt_bytes(&root_json, &pub_json, &VerifyOptions { volume_id: Some(1), ..Default::default() });
        assert!(ok_root.ok, "root verify failed: {:?}", ok_root);

        let cli_err = verify_receipt_bytes(&root_json, &pub_json, &VerifyOptions { bucket: Some("b"), ..Default::default() });
        assert_eq!(cli_err.reason_code, "ERR_CLI_ARGS");
        assert_eq!(cli_err.exit_code(), 2);
    }

    #[test]
    fn latest_hint_missing_and_corrupt_falls_back_to_max_receipt() {
        let dir = std::env::temp_dir().join(format!("awanfs_notary_unit_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let signer = Arc::new(NotarySigner::from_seeds([0x33u8; 32], [0x44u8; 32]).unwrap());
        let store = WormNotary::open(&dir, signer).unwrap();
        let cp = test_checkpoint(false);

        let mut claim1 = sample_object_claim();
        let (ep1, iso1) = crate::object_lock::parse_iso8601_z("2030-03-18T01:46:40Z").unwrap();
        claim1.retain_until_ns = ep1 * 1_000_000_000;
        claim1.retain_until_iso8601 = iso1;
        let r1 = store
            .issue_and_persist_object_receipt(1, 1_798_221_395_000_000_000, claim1, &cp)
            .unwrap();

        let claim2 = sample_object_claim(); // later retain_until_ns (2031)
        let r2 = store
            .issue_and_persist_object_receipt(1, 1_798_221_396_000_000_000, claim2.clone(), &cp)
            .unwrap();
        assert_ne!(r1.receipt_id, r2.receipt_id);

        // Delete .latest -> fallback must still return r2.
        let latest = store.latest_hint_path(1, &claim2.key, claim2.version_id_u64);
        fs::remove_file(&latest).unwrap();
        let got_bytes = store
            .read_latest_receipt_bytes(1, &claim2.key, claim2.version_id_u64)
            .unwrap()
            .expect("fallback receipt");
        let got: NotaryReceipt = serde_json::from_slice(&got_bytes).unwrap();
        assert_eq!(got.receipt_id, r2.receipt_id);

        // Corrupt .latest -> fallback must still return r2.
        fs::write(&latest, b"not-a-valid-filename.txt\n").unwrap();
        let got_bytes = store
            .read_latest_receipt_bytes(1, &claim2.key, claim2.version_id_u64)
            .unwrap()
            .expect("corrupt fallback receipt");
        let got: NotaryReceipt = serde_json::from_slice(&got_bytes).unwrap();
        assert_eq!(got.receipt_id, r2.receipt_id);

        // Re-opening reconciles stale .latest back to r2.
        let r1_name = format!(
            "{}_{:016x}_{}.receipt.json\n",
            key_sha256_hex(&claim2.key),
            claim2.version_id_u64,
            &r1.receipt_id[..16]
        );
        fs::write(&latest, r1_name.as_bytes()).unwrap();
        let store2 = WormNotary::open(&dir, Arc::new(NotarySigner::from_seeds([0x33u8; 32], [0x44u8; 32]).unwrap())).unwrap();
        let got_bytes = store2
            .read_latest_receipt_bytes(1, &claim2.key, claim2.version_id_u64)
            .unwrap()
            .expect("reconciled receipt");
        let got: NotaryReceipt = serde_json::from_slice(&got_bytes).unwrap();
        assert_eq!(got.receipt_id, r2.receipt_id);

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wait_volume_drained_never_loses_wakeup_on_concurrent_drop() {
        let dir = std::env::temp_dir().join(format!(
            "awanfs_notary_wait_wakeup_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let signer = Arc::new(NotarySigner::from_seeds([0x55u8; 32], [0x66u8; 32]).unwrap());
        let store = Arc::new(WormNotary::open(&dir, signer).unwrap());

        for _ in 0..200 {
            let fg = store.begin_write_flight();
            let store_c = Arc::clone(&store);
            let waiter = tokio::spawn(async move {
                store_c.wait_volume_drained(1).await;
            });
            // Drop flight guard concurrently while waiter checks counters and awaits Notify.
            tokio::task::yield_now().await;
            drop(fg);
            tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
                .await
                .expect("wait_volume_drained must never lose wakeup and deadlock")
                .unwrap();
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
