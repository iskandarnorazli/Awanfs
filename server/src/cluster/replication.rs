//! Partition log shipping, 3-replica quorum durability, epoch fencing, and binary streaming
//! needle replication backed by `AWN3` `VolumeManager<Fs>` volumes (#799 Step 3, #897).
//!
//! Eliminates `p<id>.json` full-RAM payload dumps (`Owner Decision Option A, 2026-12-25`).
//! All partition storage lives under `<data-dir>/cluster/partitions/p<id:04>/`.
//! Generic over [`VolFs`] (default [`DiskFs`]) so `SimFs` DST drives the exact same code.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, Mutex as AsyncMutex};

use crate::attrs::Attrs;
use crate::clock::{Clock, SystemClock};
use crate::cluster::partition_store::{
    compute_frame_digest, parse_or_hash_etag, ApplyNeedleOutcome, PartitionObjectInfo,
    PartitionStore, PartitionStoreConfig, PreparedLeaderNeedle, ReplTailHeader,
    ReplicatedNeedleSpec, SealedFileKind, SealedVolumeDescriptor, LEGACY_REPL_BUCKET_ID,
    MAX_SEALED_CHUNK_BYTES, TAG_CLUSTER_ETAG_OVERRIDE,
};
use crate::cluster::rlog::ReplRecordKind;
use crate::cluster::rpc::{send_append_needle_with_auth, ClusterRpcAuth};
use crate::cluster::types::{Epoch, NodeId, PartitionAssignment, PartitionId};
use crate::meta_index::{
    FLAG_ACTIVE, FLAG_ATTRS, FLAG_ATTR_UPDATE, FLAG_TOMBSTONE, FLAG_VERSION_DELETE,
};
use crate::vfile::{DiskFs, VolFs};
use crate::volume::{Durability, NeedleLocation, NeedleWriter};

pub const CLUSTER_PROTOCOL_VERSION: u16 = 1;
pub const APPEND_NEEDLE_MAGIC: [u8; 4] = *b"AWNA";
pub const APPEND_NEEDLE_HEADER_LEN: usize = 100;
pub const VOLUME_CHUNK_MAGIC: [u8; 4] = *b"AWNC";
pub const VOLUME_CHUNK_HEADER_LEN: usize = 44;
pub const DEFAULT_STATUS_MAX_ENTRIES: u32 = 64;
pub const MAX_STATUS_ENTRIES: u32 = 256;

fn default_protocol_version() -> u16 {
    CLUSTER_PROTOCOL_VERSION
}

fn default_status_max_entries() -> u32 {
    DEFAULT_STATUS_MAX_ENTRIES
}

/// Partition mutation shipped from leader to followers (legacy/high-level cluster API).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicationOp {
    Put {
        key: String,
        value: Vec<u8>,
        etag: String,
    },
    Delete {
        key: String,
    },
    ConditionalPut {
        key: String,
        value: Vec<u8>,
        etag: String,
        if_none_match: bool,
        if_match: Option<String>,
    },
    ConditionalDelete {
        key: String,
        if_match: Option<String>,
    },
}

impl ReplicationOp {
    pub fn key(&self) -> &str {
        match self {
            Self::Put { key, .. }
            | Self::Delete { key }
            | Self::ConditionalPut { key, .. }
            | Self::ConditionalDelete { key, .. } => key.as_str(),
        }
    }

    /// Convert a high-level `ReplicationOp` into an `AWN3` `ReplicatedNeedleSpec` + payload bytes.
    /// Uses deterministic `created_at_ns = seq` so identical retransmissions produce bit-identical
    /// `frame_digest`s across restarts.
    pub fn to_needle_spec(&self, seq: u64) -> io::Result<(ReplicatedNeedleSpec, Vec<u8>)> {
        let created_at_ns = seq.max(1);
        match self {
            Self::Put { key, value, etag }
            | Self::ConditionalPut {
                key, value, etag, ..
            } => {
                let (etag_hi, etag_lo, is_hex_md5) = parse_or_hash_etag(etag);
                let mut attrs = Attrs::new();
                if !is_hex_md5 {
                    attrs.set(TAG_CLUSTER_ETAG_OVERRIDE, etag.as_bytes());
                }
                let attrs_raw = if attrs.is_empty() {
                    Vec::new()
                } else {
                    attrs
                        .encode()
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("{e:?}")))?
                };
                let flags = FLAG_ACTIVE | if attrs_raw.is_empty() { 0 } else { FLAG_ATTRS };
                let payload_crc = crc32c::crc32c(value);
                let spec = ReplicatedNeedleSpec::new(
                    ReplRecordKind::Put,
                    LEGACY_REPL_BUCKET_ID,
                    key.clone(),
                    flags,
                    created_at_ns,
                    0,
                    etag_hi,
                    etag_lo,
                    value.len() as u64,
                    attrs_raw,
                    payload_crc,
                );
                Ok((spec, value.clone()))
            }
            Self::Delete { key } | Self::ConditionalDelete { key, .. } => {
                let spec = ReplicatedNeedleSpec::new(
                    ReplRecordKind::Delete,
                    LEGACY_REPL_BUCKET_ID,
                    key.clone(),
                    FLAG_TOMBSTONE,
                    created_at_ns,
                    0,
                    0,
                    0,
                    0,
                    Vec::new(),
                    crc32c::crc32c(&[]),
                );
                Ok((spec, Vec::new()))
            }
        }
    }
}

/// Monotonically ordered, epoch-fenced replication log frame (high-level / test API).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationFrame {
    pub partition: PartitionId,
    pub epoch: Epoch,
    pub seq: u64,
    pub op: ReplicationOp,
}

/// High-level request envelope used by `send_replicate_frame` (encoded onto binary `AWNA`
/// `/cluster/replication/append-needle` on the wire).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicateRequest {
    pub frame: ReplicationFrame,
    pub durability: Durability,
}

/// 100-byte little-endian binary header for `POST /cluster/replication/append-needle` (§4.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendNeedleHeader {
    pub protocol_version: u16,
    pub durability: Durability,
    pub op_kind: ReplRecordKind,
    pub partition: PartitionId,
    pub epoch: Epoch,
    pub seq: u64,
    pub bucket_id: u16,
    pub needle_flags: u16,
    pub created_at_ns: u64,
    pub target_version_id: u64,
    pub etag_hi: u64,
    pub etag_lo: u64,
    pub logical_size: u64,
    pub payload_len: u64,
    pub payload_crc32c: u32,
    pub frame_digest: u64,
    pub key_len: u16,
    pub attrs_len: u16,
}

pub fn durability_to_code(d: Durability) -> u8 {
    match d {
        Durability::Fast => 0,
        Durability::Group => 1,
        Durability::Strict => 2,
    }
}

pub fn durability_from_code(c: u8) -> Option<Durability> {
    match c {
        0 => Some(Durability::Fast),
        1 => Some(Durability::Group),
        2 => Some(Durability::Strict),
        _ => None,
    }
}

impl AppendNeedleHeader {
    pub fn from_spec(
        partition: PartitionId,
        epoch: Epoch,
        seq: u64,
        durability: Durability,
        spec: &ReplicatedNeedleSpec,
        payload_len: u64,
    ) -> io::Result<Self> {
        let key_len = u16::try_from(spec.key.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "key too long"))?;
        if key_len > 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "append-needle key_len exceeds 1024",
            ));
        }
        let attrs_len = u16::try_from(spec.attrs_raw.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "attrs too long"))?;
        Ok(Self {
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            durability,
            op_kind: spec.op_kind,
            partition,
            epoch,
            seq,
            bucket_id: spec.bucket_id,
            needle_flags: spec.needle_flags,
            created_at_ns: spec.created_at_ns,
            target_version_id: spec.target_version_id,
            etag_hi: spec.etag_hi,
            etag_lo: spec.etag_lo,
            logical_size: spec.logical_size,
            payload_len,
            payload_crc32c: spec.payload_crc32c,
            frame_digest: spec.frame_digest,
            key_len,
            attrs_len,
        })
    }

    pub fn encode(&self) -> [u8; APPEND_NEEDLE_HEADER_LEN] {
        let mut buf = [0u8; APPEND_NEEDLE_HEADER_LEN];
        buf[0..4].copy_from_slice(&APPEND_NEEDLE_MAGIC);
        buf[4..6].copy_from_slice(&self.protocol_version.to_le_bytes());
        buf[6] = durability_to_code(self.durability);
        buf[7] = self.op_kind as u8;
        buf[8..12].copy_from_slice(&self.partition.to_le_bytes());
        buf[12..20].copy_from_slice(&self.epoch.to_le_bytes());
        buf[20..28].copy_from_slice(&self.seq.to_le_bytes());
        buf[28..30].copy_from_slice(&self.bucket_id.to_le_bytes());
        buf[30..32].copy_from_slice(&self.needle_flags.to_le_bytes());
        buf[32..40].copy_from_slice(&self.created_at_ns.to_le_bytes());
        buf[40..48].copy_from_slice(&self.target_version_id.to_le_bytes());
        buf[48..56].copy_from_slice(&self.etag_hi.to_le_bytes());
        buf[56..64].copy_from_slice(&self.etag_lo.to_le_bytes());
        buf[64..72].copy_from_slice(&self.logical_size.to_le_bytes());
        buf[72..80].copy_from_slice(&self.payload_len.to_le_bytes());
        buf[80..84].copy_from_slice(&self.payload_crc32c.to_le_bytes());
        buf[84..92].copy_from_slice(&self.frame_digest.to_le_bytes());
        buf[92..94].copy_from_slice(&self.key_len.to_le_bytes());
        buf[94..96].copy_from_slice(&self.attrs_len.to_le_bytes());
        let crc = crc32c::crc32c(&buf[0..96]);
        buf[96..100].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode(buf: &[u8]) -> Result<Self, String> {
        if buf.len() < APPEND_NEEDLE_HEADER_LEN {
            return Err("truncated AWNA append-needle header".to_string());
        }
        if buf[0..4] != APPEND_NEEDLE_MAGIC {
            return Err("invalid AWNA magic".to_string());
        }
        let stored_crc = u32::from_le_bytes(buf[96..100].try_into().unwrap());
        let computed_crc = crc32c::crc32c(&buf[0..96]);
        if stored_crc != computed_crc {
            return Err("AWNA header CRC32C mismatch".to_string());
        }
        let protocol_version = u16::from_le_bytes([buf[4], buf[5]]);
        if protocol_version != CLUSTER_PROTOCOL_VERSION {
            return Err(format!("unsupported protocol_version {protocol_version}"));
        }
        let durability = durability_from_code(buf[6])
            .ok_or_else(|| format!("invalid durability_code {}", buf[6]))?;
        let op_kind = match ReplRecordKind::from_u8(buf[7]) {
            Some(k) if k.is_object_op() => k,
            _ => return Err(format!("invalid append-needle op_kind {}", buf[7])),
        };
        let partition = u32::from_le_bytes(buf[8..12].try_into().unwrap());
        let epoch = u64::from_le_bytes(buf[12..20].try_into().unwrap());
        let seq = u64::from_le_bytes(buf[20..28].try_into().unwrap());
        let bucket_id = u16::from_le_bytes([buf[28], buf[29]]);
        let needle_flags = u16::from_le_bytes([buf[30], buf[31]]);
        let created_at_ns = u64::from_le_bytes(buf[32..40].try_into().unwrap());
        let target_version_id = u64::from_le_bytes(buf[40..48].try_into().unwrap());
        let etag_hi = u64::from_le_bytes(buf[48..56].try_into().unwrap());
        let etag_lo = u64::from_le_bytes(buf[56..64].try_into().unwrap());
        let logical_size = u64::from_le_bytes(buf[64..72].try_into().unwrap());
        let payload_len = u64::from_le_bytes(buf[72..80].try_into().unwrap());
        let payload_crc32c = u32::from_le_bytes(buf[80..84].try_into().unwrap());
        let frame_digest = u64::from_le_bytes(buf[84..92].try_into().unwrap());
        let key_len = u16::from_le_bytes([buf[92], buf[93]]);
        let attrs_len = u16::from_le_bytes([buf[94], buf[95]]);

        if key_len > 1024 {
            return Err(format!("append-needle key_len {key_len} exceeds 1024"));
        }
        // Op/flag/payload invariants enforced before disk write or allocation (§4.3 item 1, Finding #4).
        const MAX_ATTR_UPDATE_PAYLOAD: u64 = 8 + 65_535;
        const MAX_REPLICATED_NEEDLE_PAYLOAD: u64 = 5 * 1024 * 1024 * 1024;
        let max_object_body = MAX_REPLICATED_NEEDLE_PAYLOAD;
        match op_kind {
            ReplRecordKind::Put => {
                if payload_len > max_object_body {
                    return Err(format!(
                        "Put payload_len {payload_len} exceeds MAX_OBJECT_BODY ({max_object_body})"
                    ));
                }
            }
            ReplRecordKind::AttrUpdate => {
                if (needle_flags & FLAG_ATTR_UPDATE) == 0
                    || attrs_len != 0
                    || !(8..=MAX_ATTR_UPDATE_PAYLOAD).contains(&payload_len)
                {
                    return Err(format!(
                        "AttrUpdate requires FLAG_ATTR_UPDATE (0x200), attrs_len == 0, payload_len in 8..={MAX_ATTR_UPDATE_PAYLOAD} (got {payload_len})"
                    ));
                }
            }
            ReplRecordKind::Delete => {
                if (needle_flags & FLAG_VERSION_DELETE) != 0 {
                    if attrs_len != 0 || payload_len != 8 {
                        return Err(
                            "FLAG_VERSION_DELETE requires attrs_len == 0 and payload_len == 8"
                                .to_string(),
                        );
                    }
                } else if payload_len != 0 {
                    return Err(format!(
                        "Delete without FLAG_VERSION_DELETE requires payload_len == 0 (got {payload_len})"
                    ));
                }
            }
            _ => {}
        }

        Ok(Self {
            protocol_version,
            durability,
            op_kind,
            partition,
            epoch,
            seq,
            bucket_id,
            needle_flags,
            created_at_ns,
            target_version_id,
            etag_hi,
            etag_lo,
            logical_size,
            payload_len,
            payload_crc32c,
            frame_digest,
            key_len,
            attrs_len,
        })
    }

    pub fn verify_key_and_attrs(&self, key_bytes: &[u8], attrs_raw: &[u8]) -> Result<ReplicatedNeedleSpec, String> {
        let key = std::str::from_utf8(key_bytes)
            .map_err(|_| "append-needle key is not valid UTF-8".to_string())?
            .to_string();
        if !attrs_raw.is_empty() {
            Attrs::decode(attrs_raw)
                .map_err(|e| format!("append-needle attrs_block corrupt: {e:?}"))?;
        }
        let attrs_crc32c = if attrs_raw.is_empty() {
            0
        } else {
            crc32c::crc32c(attrs_raw)
        };
        let expected_digest = compute_frame_digest(
            self.op_kind as u8,
            self.bucket_id,
            &key,
            self.needle_flags,
            self.created_at_ns,
            self.target_version_id,
            self.etag_hi,
            self.etag_lo,
            self.logical_size,
            self.payload_crc32c,
            attrs_crc32c,
        );
        if expected_digest != self.frame_digest {
            return Err(format!(
                "append-needle frame_digest mismatch: declared {:#x} != computed {expected_digest:#x}",
                self.frame_digest
            ));
        }
        Ok(ReplicatedNeedleSpec {
            op_kind: self.op_kind,
            bucket_id: self.bucket_id,
            key,
            needle_flags: self.needle_flags,
            created_at_ns: self.created_at_ns,
            target_version_id: self.target_version_id,
            etag_hi: self.etag_hi,
            etag_lo: self.etag_lo,
            logical_size: self.logical_size,
            attrs_raw: attrs_raw.to_vec(),
            payload_crc32c: self.payload_crc32c,
            frame_digest: self.frame_digest,
        })
    }
}

/// Wire JSON response for `POST /cluster/replication/append-needle` (§4.3 item 1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", deny_unknown_fields)]
pub enum AppendNeedleWireResponse {
    Ack {
        protocol_version: u16,
        epoch: Epoch,
        seq: u64,
        duplicate: bool,
    },
    StaleEpoch {
        protocol_version: u16,
        current_epoch: Epoch,
    },
    SeqGap {
        protocol_version: u16,
        expected_seq: u64,
    },
    DivergedReplica {
        protocol_version: u16,
        local_epoch: Epoch,
        local_seq: u64,
        local_digest: u64,
    },
}

/// 44-byte little-endian binary header for `POST /cluster/replication/volume-chunk` responses (§4.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VolumeChunkHeader {
    pub protocol_version: u16,
    pub file_kind: SealedFileKind,
    pub eof: bool,
    pub partition: PartitionId,
    pub volume_id: u32,
    pub offset: u64,
    pub total_file_len: u64,
    pub chunk_len: u32,
    pub chunk_crc32c: u32,
}

impl VolumeChunkHeader {
    pub fn encode(&self) -> [u8; VOLUME_CHUNK_HEADER_LEN] {
        let mut buf = [0u8; VOLUME_CHUNK_HEADER_LEN];
        buf[0..4].copy_from_slice(&VOLUME_CHUNK_MAGIC);
        buf[4..6].copy_from_slice(&self.protocol_version.to_le_bytes());
        buf[6] = self.file_kind.to_code();
        buf[7] = u8::from(self.eof);
        buf[8..12].copy_from_slice(&self.partition.to_le_bytes());
        buf[12..16].copy_from_slice(&self.volume_id.to_le_bytes());
        buf[16..24].copy_from_slice(&self.offset.to_le_bytes());
        buf[24..32].copy_from_slice(&self.total_file_len.to_le_bytes());
        buf[32..36].copy_from_slice(&self.chunk_len.to_le_bytes());
        buf[36..40].copy_from_slice(&self.chunk_crc32c.to_le_bytes());
        let crc = crc32c::crc32c(&buf[0..40]);
        buf[40..44].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode(buf: &[u8]) -> Result<Self, String> {
        if buf.len() < VOLUME_CHUNK_HEADER_LEN {
            return Err("truncated AWNC volume-chunk header".to_string());
        }
        if buf[0..4] != VOLUME_CHUNK_MAGIC {
            return Err("invalid AWNC magic".to_string());
        }
        let stored_crc = u32::from_le_bytes(buf[40..44].try_into().unwrap());
        if crc32c::crc32c(&buf[0..40]) != stored_crc {
            return Err("AWNC header CRC32C mismatch".to_string());
        }
        let protocol_version = u16::from_le_bytes([buf[4], buf[5]]);
        if protocol_version != CLUSTER_PROTOCOL_VERSION {
            return Err(format!("unsupported AWNC protocol_version {protocol_version}"));
        }
        let file_kind = SealedFileKind::from_code(buf[6])
            .ok_or_else(|| format!("invalid AWNC file_kind {}", buf[6]))?;
        let eof = match buf[7] {
            0 => false,
            1 => true,
            other => return Err(format!("invalid AWNC eof byte {other}")),
        };
        let chunk_len = u32::from_le_bytes(buf[32..36].try_into().unwrap());
        if chunk_len as usize > MAX_SEALED_CHUNK_BYTES {
            return Err(format!("AWNC chunk_len {chunk_len} exceeds 4 MiB"));
        }
        Ok(Self {
            protocol_version,
            file_kind,
            eof,
            partition: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
            volume_id: u32::from_le_bytes(buf[12..16].try_into().unwrap()),
            offset: u64::from_le_bytes(buf[16..24].try_into().unwrap()),
            total_file_len: u64::from_le_bytes(buf[24..32].try_into().unwrap()),
            chunk_len,
            chunk_crc32c: u32::from_le_bytes(buf[36..40].try_into().unwrap()),
        })
    }
}

/// Wire request for `POST /cluster/replication/volume-chunk` (§4.3 item 2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeChunkRequest {
    pub protocol_version: u16,
    pub partition: PartitionId,
    pub epoch: Epoch,
    pub transfer_id: u64,
    pub volume_id: u32,
    pub file_kind: SealedFileKind,
    pub offset: u64,
    pub max_len: u32,
}

/// Wire request for `POST /cluster/replication/install-sealed` (§4.3 item 3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallSealedCommitRequest {
    pub protocol_version: u16,
    pub partition: PartitionId,
    pub epoch: Epoch,
    pub transfer_id: u64,
    pub snapshot_seq: u64,
    pub expected_state_digest: u64,
    pub volumes: Vec<SealedVolumeDescriptor>,
    pub rolled_back_sha256: String,
}

/// Wire response for `POST /cluster/replication/install-sealed` (§4.3 item 3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", deny_unknown_fields)]
pub enum InstallSealedCommitResponse {
    Installed {
        protocol_version: u16,
        data_gen: u64,
        applied_seq: u64,
        state_digest: u64,
    },
    Rejected {
        protocol_version: u16,
        code: String,
        reason: String,
    },
}

/// Wire request for `POST /cluster/replication/fence`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceEpochRequest {
    #[serde(default = "default_protocol_version")]
    pub protocol_version: u16,
    pub partition: PartitionId,
    pub epoch: Epoch,
}

/// Wire response for `POST /cluster/replication/fence`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum FenceEpochResponse {
    Fenced {
        partition: PartitionId,
        max_seen_epoch: Epoch,
    },
    Rejected(ReplicationError),
}

/// Compact legacy request struct (`v060_security_gates_test.rs` compatibility).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaStatusRequest {
    pub partition: PartitionId,
    pub since_seq: u64,
}

/// Full wire request for `POST /cluster/replication/status` (§4.3 item 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaStatusWireRequest {
    #[serde(default = "default_protocol_version")]
    pub protocol_version: u16,
    pub partition: PartitionId,
    #[serde(default)]
    pub since_seq: Option<u64>,
    #[serde(default = "default_status_max_entries")]
    pub max_entries: u32,
    #[serde(default)]
    pub check_bucket_empty: Option<u16>,
    /// When set, seals the active volume (if non-empty) and pins the resulting manifest for
    /// pull-based sealed-volume catch-up under this `transfer_id`.
    #[serde(default)]
    pub seal_for_transfer: Option<u64>,
}

impl From<&ReplicaStatusRequest> for ReplicaStatusWireRequest {
    fn from(r: &ReplicaStatusRequest) -> Self {
        Self {
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            partition: r.partition,
            since_seq: if r.since_seq == u64::MAX {
                None
            } else {
                Some(r.since_seq)
            },
            max_entries: DEFAULT_STATUS_MAX_ENTRIES,
            check_bucket_empty: None,
            seal_for_transfer: None,
        }
    }
}

/// Wire response for `POST /cluster/replication/status` (§4.3 item 4, guaranteed `<= 64 KiB`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaStatusResponse {
    pub protocol_version: u16,
    pub partition: PartitionId,
    pub max_seen_epoch: Epoch,
    pub applied_seq: u64,
    pub min_retained_seq: u64,
    pub data_gen: u64,
    pub state_digest: u64,
    pub sealed_volumes: Vec<SealedVolumeDescriptor>,
    pub tail_headers: Vec<ReplTailHeader>,
    pub has_more: bool,
    pub bucket_empty: Option<bool>,
    #[serde(default)]
    pub rolled_back_sha256: Option<String>,
}

/// Explicit replication, fencing, and quorum errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ReplicationError {
    StaleEpoch {
        partition: PartitionId,
        expected: Epoch,
        got: Epoch,
    },
    OutOfOrderSeq {
        partition: PartitionId,
        expected: u64,
        got: u64,
    },
    DivergedReplica {
        partition: PartitionId,
        local_epoch: Epoch,
        local_seq: u64,
        local_digest: u64,
    },
    QuorumNotMet {
        partition: PartitionId,
        required_acks: usize,
        received_acks: usize,
        durability: Durability,
        details: Vec<String>,
    },
    PreconditionFailed {
        key: String,
        reason: String,
    },
    NotLeader {
        partition: PartitionId,
        node_id: NodeId,
        actual_leader: Option<NodeId>,
    },
    LeaseExpired {
        partition: PartitionId,
        epoch: Epoch,
        now_ms: u64,
        lease_expires_ms: u64,
    },
    NoSuchPartition(PartitionId),
    InvalidArgument(String),
    Storage(String),
}

impl std::fmt::Display for ReplicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StaleEpoch {
                partition,
                expected,
                got,
            } => write!(
                f,
                "stale epoch for partition {partition}: expected >= {expected}, got {got}"
            ),
            Self::OutOfOrderSeq {
                partition,
                expected,
                got,
            } => write!(
                f,
                "out-of-order seq for partition {partition}: expected {expected}, got {got}"
            ),
            Self::DivergedReplica {
                partition,
                local_epoch,
                local_seq,
                local_digest,
            } => write!(
                f,
                "diverged replica for partition {partition}: local epoch={local_epoch} seq={local_seq} digest={local_digest:#x}"
            ),
            Self::QuorumNotMet {
                partition,
                required_acks,
                received_acks,
                durability,
                details,
            } => write!(
                f,
                "quorum not met for partition {partition} ({}): required {required_acks}, received {received_acks} ({})",
                durability.as_str(),
                details.join("; ")
            ),
            Self::PreconditionFailed { key, reason } => {
                write!(f, "precondition failed for key {key}: {reason}")
            }
            Self::NotLeader {
                partition,
                node_id,
                actual_leader,
            } => write!(
                f,
                "node {node_id} is not leader for partition {partition} (actual: {actual_leader:?})"
            ),
            Self::LeaseExpired {
                partition,
                epoch,
                now_ms,
                lease_expires_ms,
            } => write!(
                f,
                "lease expired for partition {partition} epoch {epoch}: now {now_ms} >= expires {lease_expires_ms}"
            ),
            Self::NoSuchPartition(p) => write!(f, "partition {p} does not exist"),
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::Storage(msg) => write!(f, "replication storage error: {msg}"),
        }
    }
}

impl std::error::Error for ReplicationError {}

/// High-level replication response (converted cleanly to/from [`AppendNeedleWireResponse`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicateResponse {
    Ack {
        partition: PartitionId,
        epoch: Epoch,
        seq: u64,
        duplicate: bool,
        synced: bool,
    },
    Rejected(ReplicationError),
}

impl ReplicateResponse {
    pub fn from_wire(
        partition: PartitionId,
        sent_epoch: Epoch,
        sent_seq: u64,
        synced: bool,
        wire: AppendNeedleWireResponse,
    ) -> Self {
        match wire {
            AppendNeedleWireResponse::Ack {
                epoch,
                seq,
                duplicate,
                ..
            } => Self::Ack {
                partition,
                epoch,
                seq,
                duplicate,
                synced,
            },
            AppendNeedleWireResponse::StaleEpoch { current_epoch, .. } => {
                Self::Rejected(ReplicationError::StaleEpoch {
                    partition,
                    expected: current_epoch,
                    got: sent_epoch,
                })
            }
            AppendNeedleWireResponse::SeqGap { expected_seq, .. } => {
                Self::Rejected(ReplicationError::OutOfOrderSeq {
                    partition,
                    expected: expected_seq,
                    got: sent_seq,
                })
            }
            AppendNeedleWireResponse::DivergedReplica {
                local_epoch,
                local_seq,
                local_digest,
                ..
            } => Self::Rejected(ReplicationError::DivergedReplica {
                partition,
                local_epoch,
                local_seq,
                local_digest,
            }),
        }
    }
}

/// Receipt returned to a leader caller once the requested durability quorum is met.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationReceipt {
    pub frame: ReplicationFrame,
    pub acked_replicas: Vec<NodeId>,
    pub required_acks: usize,
}

/// Receipt returned to a leader caller for full S3 `AWN3` needle replication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NeedleReplicationReceipt {
    pub partition: PartitionId,
    pub epoch: Epoch,
    pub seq: u64,
    pub loc: NeedleLocation,
    pub acked_replicas: Vec<NodeId>,
    pub required_acks: usize,
}

/// Fault-injection switches used exclusively by negative-control tests to prove
/// that disabling epoch fencing or quorum wait breaks safety invariants.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplicationFaults {
    pub disable_epoch_fencing: bool,
    pub disable_quorum_wait: bool,
}

/// On-demand cold diagnostic view of one object read from `AWN3` volumes.
/// NEVER retained in RAM inside `ReplicaStore` and NEVER persisted as JSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnosticStoredObject {
    pub value: Vec<u8>,
    pub etag: String,
    pub epoch: Epoch,
    pub seq: u64,
}

/// On-demand cold diagnostic view returned by [`ReplicaStore::partition_state`] for tests and
/// inspection. Reconstructed directly from `AWN3` volumes + bounded `.rlog` headers; NEVER stored
/// in RAM or serialized to `p<id>.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionDiagnosticView {
    pub max_seen_epoch: Epoch,
    pub applied_seq: u64,
    pub min_retained_seq: u64,
    pub data_gen: u64,
    pub state_digest_val: u64,
    pub log: Vec<ReplTailHeader>,
    pub objects: BTreeMap<String, DiagnosticStoredObject>,
}

impl PartitionDiagnosticView {
    /// Returns the partition's exact O(1) incremental `state_digest`.
    pub fn state_digest(&self) -> u64 {
        self.state_digest_val
    }
}

/// Number of follower acknowledgements required in addition to the leader's local write.
///
/// - `Fast`: 0 followers (leader local write only).
/// - `Group`: `replica_count / 2` followers (1 follower in a 3-replica set -> 2 of 3 quorum).
/// - `Strict`: `replica_count - 1` followers (all replicas in the set -> 3 of 3).
pub fn quorum_required_followers(replica_count: usize, durability: Durability) -> usize {
    match durability {
        Durability::Fast => 0,
        Durability::Group => replica_count / 2,
        Durability::Strict => replica_count.saturating_sub(1),
    }
}

/// Precondition helper retained as a modelled symbol (`ClusterReplication.tla`).
pub fn check_precondition(
    store: &PartitionStore<impl VolFs>,
    bucket_id: u16,
    op: &ReplicationOp,
) -> Result<(), ReplicationError> {
    match op {
        ReplicationOp::Put { .. } | ReplicationOp::Delete { .. } => Ok(()),
        ReplicationOp::ConditionalPut {
            key,
            if_none_match,
            if_match,
            ..
        } => store
            .check_precondition(bucket_id, key, *if_none_match, if_match.as_deref())
            .map_err(|reason| ReplicationError::PreconditionFailed {
                key: key.clone(),
                reason,
            }),
        ReplicationOp::ConditionalDelete { key, if_match } => store
            .check_precondition(bucket_id, key, false, if_match.as_deref())
            .map_err(|reason| ReplicationError::PreconditionFailed {
                key: key.clone(),
                reason,
            }),
    }
}

struct ReplicaStoreInner<Fs: VolFs> {
    partitions: BTreeMap<PartitionId, PartitionStore<Fs>>,
    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    faults: ReplicationFaults,
}

impl<Fs: VolFs> ReplicaStoreInner<Fs> {
    fn faults(&self) -> ReplicationFaults {
        #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
        {
            self.faults
        }
        #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
        {
            ReplicationFaults::default()
        }
    }
}

fn parse_partition_dir_id(path: &Path) -> Option<PartitionId> {
    let name = path.file_name()?.to_str()?;
    let rest = name.strip_prefix('p')?;
    rest.parse::<PartitionId>().ok()
}

/// Partition directory path `<cluster_dir>/partitions/p<id:04>`.
pub fn partition_dir_path(partitions_dir: &Path, partition: PartitionId) -> PathBuf {
    partitions_dir.join(format!("p{:04}", partition))
}

/// Durable multi-partition replica store backed by per-partition `AWN3` [`PartitionStore<Fs>`]
/// under `<data-dir>/cluster/partitions/p<id:04>/`.
pub struct ReplicaStore<Fs: VolFs = DiskFs> {
    fs: Arc<Fs>,
    partitions_dir: PathBuf,
    cfg: PartitionStoreConfig,
    clock: Arc<dyn Clock>,
    enable_disk_spill: bool,
    inner: Mutex<ReplicaStoreInner<Fs>>,
    /// Per-`(partition, follower_id)` serialized sender locks preventing out-of-order concurrent
    /// `append-needle` streams to a slow follower (§6).
    #[allow(clippy::type_complexity)]
    follower_send_locks: Mutex<BTreeMap<(PartitionId, NodeId), Arc<AsyncMutex<()>>>>,
}

impl<Fs: VolFs> std::fmt::Debug for ReplicaStore<Fs> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicaStore")
            .field("partitions_dir", &self.partitions_dir)
            .finish()
    }
}

impl ReplicaStore<DiskFs> {
    /// Open or initialize a disk-backed `ReplicaStore` under `<cluster_dir>/partitions/`.
    ///
    /// Refuses startup if legacy pre-AWN3 `<cluster_dir>/replication/p*.json` files are present (§3.2).
    pub fn open(cluster_dir: &Path) -> io::Result<Self> {
        let cfg = PartitionStoreConfig {
            rlog: crate::cluster::rlog::RlogConfig::from_env()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?,
            ..PartitionStoreConfig::default()
        };
        Self::open_with_config(cluster_dir, cfg, Arc::new(SystemClock))
    }

    /// Open a disk-backed `ReplicaStore` with explicit memory-budget / `.rlog` configuration.
    pub fn open_with_config(
        cluster_dir: &Path,
        cfg: PartitionStoreConfig,
        clock: Arc<dyn Clock>,
    ) -> io::Result<Self> {
        Self::open_with_fs(Arc::new(DiskFs), cluster_dir, cfg, clock, true)
    }
}

impl<Fs: VolFs> ReplicaStore<Fs> {
    /// Generic constructor accepting `DiskFs` or `SimFs` for deterministic simulation testing.
    pub fn open_with_fs(
        fs: Arc<Fs>,
        cluster_dir: &Path,
        cfg: PartitionStoreConfig,
        clock: Arc<dyn Clock>,
        enable_disk_spill: bool,
    ) -> io::Result<Self> {
        // Legacy p<id>.json refusal (§3.2): never silently ignore pre-AWN3 JSON payload dumps.
        let legacy_repl_dir = cluster_dir.join("replication");
        for file in fs.list(&legacy_repl_dir)? {
            if let Some(name) = file.file_name().and_then(|n| n.to_str()) {
                if name.starts_with('p') && name.ends_with(".json") {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "legacy pre-AWN3 replication JSON files found under cluster/replication/; migrate or remove before starting",
                    ));
                }
            }
        }

        let partitions_dir = cluster_dir.join("partitions");
        let mut partitions = BTreeMap::new();
        for dir in fs.list_dirs(&partitions_dir)? {
            if let Some(pid) = parse_partition_dir_id(&dir) {
                let store = PartitionStore::open(
                    Arc::clone(&fs),
                    dir,
                    pid,
                    cfg.clone(),
                    Arc::clone(&clock),
                    enable_disk_spill,
                )?;
                partitions.insert(pid, store);
            }
        }

        Ok(Self {
            fs,
            partitions_dir,
            cfg,
            clock,
            enable_disk_spill,
            inner: Mutex::new(ReplicaStoreInner {
                partitions,
                #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
                faults: ReplicationFaults::default(),
            }),
            follower_send_locks: Mutex::new(BTreeMap::new()),
        })
    }

    pub fn partitions_dir(&self) -> &Path {
        &self.partitions_dir
    }

    /// Acquire the serialized sender mutex for `(partition, follower_id)` so concurrent leader
    /// writes ship frames strictly in sequence order to each follower (§6).
    pub fn follower_send_lock(&self, partition: PartitionId, follower_id: NodeId) -> Arc<AsyncMutex<()>> {
        let mut guard = self
            .follower_send_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard
            .entry((partition, follower_id))
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    pub fn set_faults(&self, faults: ReplicationFaults) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.faults = faults;
    }

    pub fn faults(&self) -> ReplicationFaults {
        #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
        {
            self.inner.lock().unwrap_or_else(|e| e.into_inner()).faults
        }
        #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
        {
            let _ = &self.inner;
            ReplicationFaults::default()
        }
    }

    fn get_or_open_partition<'a>(
        fs: &Arc<Fs>,
        partitions_dir: &Path,
        cfg: &PartitionStoreConfig,
        clock: &Arc<dyn Clock>,
        enable_disk_spill: bool,
        map: &'a mut BTreeMap<PartitionId, PartitionStore<Fs>>,
        partition: PartitionId,
    ) -> io::Result<&'a mut PartitionStore<Fs>> {
        if let std::collections::btree_map::Entry::Vacant(e) = map.entry(partition) {
            let pdir = partition_dir_path(partitions_dir, partition);
            let store = PartitionStore::open(
                Arc::clone(fs),
                pdir,
                partition,
                cfg.clone(),
                Arc::clone(clock),
                enable_disk_spill,
            )?;
            e.insert(store);
        }
        Ok(map.get_mut(&partition).unwrap())
    }

    /// Execute a read-only closure against a partition store (returns `None` if partition not yet initialized).
    pub fn with_partition_ro<R>(
        &self,
        partition: PartitionId,
        f: impl FnOnce(&PartitionStore<Fs>) -> R,
    ) -> Option<R> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.partitions.get(&partition).map(f)
    }

    /// Execute a mutating closure against a partition store, lazily initializing it on disk if absent.
    pub fn with_partition_mut<R>(
        &self,
        partition: PartitionId,
        f: impl FnOnce(&mut PartitionStore<Fs>) -> R,
    ) -> io::Result<R> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let store = Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            partition,
        )?;
        Ok(f(store))
    }

    /// Fast O(1) partition watermark `(max_seen_epoch, applied_seq, min_retained_seq, data_gen, state_digest)`
    /// without reading any payloads or allocating object maps.
    pub fn partition_watermark(&self, partition: PartitionId) -> (Epoch, u64, u64, u64, u64) {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match guard.partitions.get(&partition) {
            Some(st) => (
                st.max_seen_epoch(),
                st.applied_seq(),
                st.min_retained_seq(),
                st.data_gen(),
                st.state_digest(),
            ),
            None => (
                0,
                0,
                1,
                1,
                crate::cluster::partition_store::StateDigestTracker::default().state_digest(0),
            ),
        }
    }

    /// Cold on-demand diagnostic view of a partition reconstructed directly from `AWN3` volumes
    /// and `.rlog` headers (NEVER retained in RAM).
    pub fn partition_state(&self, partition: PartitionId) -> PartitionDiagnosticView {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.partitions.get(&partition) else {
            return PartitionDiagnosticView {
                max_seen_epoch: 0,
                applied_seq: 0,
                min_retained_seq: 1,
                data_gen: 1,
                state_digest_val: crate::cluster::partition_store::StateDigestTracker::default()
                    .state_digest(0),
                log: Vec::new(),
                objects: BTreeMap::new(),
            };
        };
        let mut objects = BTreeMap::new();
        if let Ok(raw) = st.read_all_legacy_objects() {
            for (k, (value, etag)) in raw {
                objects.insert(
                    k,
                    DiagnosticStoredObject {
                        value,
                        etag,
                        epoch: st.max_seen_epoch(),
                        seq: st.applied_seq(),
                    },
                );
            }
        }
        let log: Vec<ReplTailHeader> = st
            .rlog_records()
            .iter()
            .filter(|r| r.kind.is_object_op())
            .map(ReplTailHeader::from)
            .collect();
        PartitionDiagnosticView {
            max_seen_epoch: st.max_seen_epoch(),
            applied_seq: st.applied_seq(),
            min_retained_seq: st.min_retained_seq(),
            data_gen: st.data_gen(),
            state_digest_val: st.state_digest(),
            log,
            objects,
        }
    }

    /// Read one object from the legacy cluster namespace directly from `AWN3` volumes (O(1) single needle read).
    #[allow(clippy::type_complexity)]
    pub fn read_legacy_object(
        &self,
        partition: PartitionId,
        key: &str,
        include_payload: bool,
    ) -> io::Result<Option<(Vec<u8>, String, usize, Epoch, u64)>> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.partitions.get(&partition) else {
            return Ok(None);
        };
        match st.read_legacy_object(key, include_payload)? {
            Some((val, etag, len)) => Ok(Some((val, etag, len, st.max_seen_epoch(), st.applied_seq()))),
            None => Ok(None),
        }
    }

    /// Read full S3 object metadata + merged `Attrs` directly from `AWN3` partition store.
    pub fn read_s3_object_info(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        key: &str,
        version_id: Option<u64>,
    ) -> io::Result<Option<PartitionObjectInfo>> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.partitions.get(&partition) else {
            return Ok(None);
        };
        st.read_object_info(bucket_id, key, version_id)
    }

    /// Read verified full payload bytes from an `AWN3` needle.
    pub fn read_s3_payload(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        vol_offset: u64,
    ) -> io::Result<Bytes> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let st = guard.partitions.get(&partition).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("partition {partition} not initialized"))
        })?;
        st.read_payload_verified(bucket_id, vol_offset)
    }

    /// Read a verified byte range from an `AWN3` needle via unmapped positioned reads.
    pub fn read_s3_payload_range(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        vol_offset: u64,
        start: u64,
        len: u64,
    ) -> io::Result<Bytes> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let st = guard.partitions.get(&partition).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("partition {partition} not initialized"))
        })?;
        st.read_payload_range(bucket_id, vol_offset, start, len)
    }

    /// Return paginated status response for `/cluster/replication/status` (§4.3 item 4, guaranteed `<= 64 KiB`).
    pub fn status_v2(&self, req: &ReplicaStatusWireRequest) -> ReplicaStatusResponse {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let max_entries = req.max_entries.clamp(1, MAX_STATUS_ENTRIES) as usize;
        match guard.partitions.get_mut(&req.partition) {
            Some(st) => {
                let (sealed_volumes, rolled_back_sha256) = if let Some(tid) = req.seal_for_transfer {
                    match st.prepare_sealed_manifest(tid) {
                        Ok((_, _, vols, rb_sha)) => (vols, Some(rb_sha)),
                        Err(_) => (st.list_sealed_volumes().unwrap_or_default(), None),
                    }
                } else {
                    (st.list_sealed_volumes().unwrap_or_default(), None)
                };
                let (tail_headers, has_more) = match req.since_seq {
                    Some(since) => st.tail_headers_since(since, max_entries),
                    None => (Vec::new(), false),
                };
                let bucket_empty = req
                    .check_bucket_empty
                    .map(|bid| st.is_bucket_empty(bid));
                ReplicaStatusResponse {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    partition: req.partition,
                    max_seen_epoch: st.max_seen_epoch(),
                    applied_seq: st.applied_seq(),
                    min_retained_seq: st.min_retained_seq(),
                    data_gen: st.data_gen(),
                    state_digest: st.state_digest(),
                    sealed_volumes,
                    tail_headers,
                    has_more,
                    bucket_empty,
                    rolled_back_sha256,
                }
            }
            None => ReplicaStatusResponse {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                partition: req.partition,
                max_seen_epoch: 0,
                applied_seq: 0,
                min_retained_seq: 1,
                data_gen: 1,
                state_digest: crate::cluster::partition_store::StateDigestTracker::default()
                    .state_digest(0),
                sealed_volumes: Vec::new(),
                tail_headers: Vec::new(),
                has_more: false,
                bucket_empty: req.check_bucket_empty.map(|_| true),
                rolled_back_sha256: req
                    .seal_for_transfer
                    .map(|_| crate::cluster::partition_store::empty_sha256_hex()),
            },
        }
    }

    /// Convenience wrapper over [`Self::status_v2`].
    pub fn status_since(&self, partition: PartitionId, since_seq: u64) -> ReplicaStatusResponse {
        self.status_v2(&ReplicaStatusWireRequest {
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            partition,
            since_seq: if since_seq == u64::MAX {
                None
            } else {
                Some(since_seq)
            },
            max_entries: MAX_STATUS_ENTRIES,
            check_bucket_empty: None,
            seal_for_transfer: None,
        })
    }

    /// Read all retained `.rlog` ops with `seq > since_seq` along with their live `AWN3` bytes for tail shipping.
    /// Returns `None` if `since_seq + 1 < min_retained_seq` (meaning `.rlog` was pruned and sealed-volume catch-up is required!).
    #[allow(clippy::type_complexity)]
    pub fn collect_tail_ops_for_shipping(
        &self,
        partition: PartitionId,
        since_seq: u64,
    ) -> io::Result<Option<Vec<(u64, Epoch, ReplicatedNeedleSpec, Bytes)>>> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.partitions.get(&partition) else {
            return Ok(Some(Vec::new()));
        };
        if since_seq >= st.applied_seq() {
            return Ok(Some(Vec::new()));
        }
        if since_seq.saturating_add(1) < st.min_retained_seq() {
            return Ok(None);
        }
        let mut out = Vec::new();
        let mut expected_seq = since_seq.saturating_add(1);
        for rec in st.rlog_records() {
            if !rec.kind.is_object_op() || rec.seq <= since_seq {
                continue;
            }
            if rec.seq != expected_seq {
                return Ok(None);
            }
            let Some((spec, payload)) = st.read_record_for_tail_shipping(rec)? else {
                return Ok(None);
            };
            out.push((rec.seq, rec.epoch, spec, payload));
            expected_seq = expected_seq.saturating_add(1);
        }
        if expected_seq != st.applied_seq().saturating_add(1) {
            return Ok(None);
        }
        Ok(Some(out))
    }

    /// Prepare sealed volumes manifest on a leader for sealed-volume catch-up.
    pub fn prepare_sealed_manifest(
        &self,
        partition: PartitionId,
        transfer_id: u64,
    ) -> io::Result<(u64, u64, Vec<SealedVolumeDescriptor>, String)> {
        self.with_partition_mut(partition, |st| st.prepare_sealed_manifest(transfer_id))?
    }

    pub fn release_transfer_pin(&self, partition: PartitionId, transfer_id: u64) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(st) = guard.partitions.get_mut(&partition) {
            st.release_transfer_pin(transfer_id);
        }
    }

    pub fn read_sealed_chunk(
        &self,
        partition: PartitionId,
        transfer_id: u64,
        volume_id: u32,
        file_kind: SealedFileKind,
        offset: u64,
        max_len: u32,
    ) -> io::Result<(Vec<u8>, u64, bool)> {
        self.with_partition_mut(partition, |st| {
            st.read_sealed_chunk(transfer_id, volume_id, file_kind, offset, max_len)
        })?
    }

    pub fn stage_sealed_chunk(
        &self,
        partition: PartitionId,
        transfer_id: u64,
        volume_id: u32,
        file_kind: SealedFileKind,
        offset: u64,
        chunk: &[u8],
    ) -> io::Result<()> {
        self.with_partition_mut(partition, |st| {
            st.stage_sealed_chunk(transfer_id, volume_id, file_kind, offset, chunk)
        })?
    }

    pub fn commit_install_sealed(
        &self,
        req: &InstallSealedCommitRequest,
    ) -> InstallSealedCommitResponse {
        if req.protocol_version != CLUSTER_PROTOCOL_VERSION {
            return InstallSealedCommitResponse::Rejected {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                code: "VolumeCorrupt".to_string(),
                reason: format!("unsupported protocol_version {}", req.protocol_version),
            };
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let st = match Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            req.partition,
        ) {
            Ok(s) => s,
            Err(e) => {
                return InstallSealedCommitResponse::Rejected {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    code: "VolumeCorrupt".to_string(),
                    reason: e.to_string(),
                };
            }
        };
        match st.commit_install_sealed(
            req.epoch,
            req.transfer_id,
            req.snapshot_seq,
            req.expected_state_digest,
            &req.volumes,
            &req.rolled_back_sha256,
            faults.disable_epoch_fencing,
        ) {
            Ok((data_gen, applied_seq, state_digest)) => InstallSealedCommitResponse::Installed {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                data_gen,
                applied_seq,
                state_digest,
            },
            Err((code, reason)) => InstallSealedCommitResponse::Rejected {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                code: code.to_string(),
                reason,
            },
        }
    }

    /// Advance `max_seen_epoch` for `partition` and persist durably.
    pub fn fence_epoch(&self, partition: PartitionId, epoch: Epoch) -> Result<Epoch, ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let st = Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            partition,
        )
        .map_err(|e| ReplicationError::Storage(e.to_string()))?;

        let cur_epoch = st.max_seen_epoch();
        st.fence_epoch(epoch, faults.disable_epoch_fencing)
            .map_err(|(code, msg)| match code {
                409 => ReplicationError::StaleEpoch {
                    partition,
                    expected: cur_epoch,
                    got: epoch,
                },
                400 => ReplicationError::InvalidArgument(msg),
                _ => ReplicationError::Storage(msg),
            })
    }

    /// Follower binary needle apply (buffered path for payloads <= 4 MiB or in-process DST).
    pub fn apply_needle(
        &self,
        partition: PartitionId,
        epoch: Epoch,
        seq: u64,
        spec: ReplicatedNeedleSpec,
        payload: &[u8],
        durability: Durability,
    ) -> Result<AppendNeedleWireResponse, ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let st = Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            partition,
        )
        .map_err(|e| ReplicationError::Storage(e.to_string()))?;

        let outcome = st
            .apply_follower_needle(
                epoch,
                seq,
                spec,
                payload,
                durability,
                faults.disable_epoch_fencing,
            )
            .map_err(|e| ReplicationError::Storage(e.to_string()))?;
        Ok(match outcome {
            ApplyNeedleOutcome::Applied { epoch, seq } => AppendNeedleWireResponse::Ack {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                epoch,
                seq,
                duplicate: false,
            },
            ApplyNeedleOutcome::Duplicate { epoch, seq } => AppendNeedleWireResponse::Ack {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                epoch,
                seq,
                duplicate: true,
            },
            ApplyNeedleOutcome::StaleEpoch { current_epoch } => {
                AppendNeedleWireResponse::StaleEpoch {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    current_epoch,
                }
            }
            ApplyNeedleOutcome::SeqGap { expected_seq } => AppendNeedleWireResponse::SeqGap {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                expected_seq,
            },
            ApplyNeedleOutcome::DivergedReplica {
                local_epoch,
                local_seq,
                local_digest,
            } => AppendNeedleWireResponse::DivergedReplica {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                local_epoch,
                local_seq,
                local_digest,
            },
        })
    }

    /// Follower streaming start: pre-checks FSM state and opens a streaming `NeedleWriter<Fs>`.
    /// Returns `Ok(Err(early_response))` if the frame is already a duplicate/stale/gap/diverged,
    /// or `Ok(Ok(writer))` when the caller should stream chunks into `writer` and call
    /// [`Self::finish_streamed_follower_needle`].
    pub fn begin_streamed_follower_needle(
        &self,
        hdr: &AppendNeedleHeader,
        spec: &ReplicatedNeedleSpec,
    ) -> Result<Result<NeedleWriter<Fs>, AppendNeedleWireResponse>, ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let st = Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            hdr.partition,
        )
        .map_err(|e| ReplicationError::Storage(e.to_string()))?;

        if let Some(early) = st
            .precheck_follower_frame(
                hdr.epoch,
                hdr.seq,
                hdr.frame_digest,
                faults.disable_epoch_fencing,
            )
            .map_err(|e| ReplicationError::InvalidArgument(e.to_string()))?
        {
            return Ok(Err(match early {
                ApplyNeedleOutcome::Duplicate { epoch, seq } => AppendNeedleWireResponse::Ack {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    epoch,
                    seq,
                    duplicate: true,
                },
                ApplyNeedleOutcome::StaleEpoch { current_epoch } => {
                    AppendNeedleWireResponse::StaleEpoch {
                        protocol_version: CLUSTER_PROTOCOL_VERSION,
                        current_epoch,
                    }
                }
                ApplyNeedleOutcome::SeqGap { expected_seq } => AppendNeedleWireResponse::SeqGap {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    expected_seq,
                },
                ApplyNeedleOutcome::DivergedReplica {
                    local_epoch,
                    local_seq,
                    local_digest,
                } => AppendNeedleWireResponse::DivergedReplica {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    local_epoch,
                    local_seq,
                    local_digest,
                },
                ApplyNeedleOutcome::Applied { epoch, seq } => AppendNeedleWireResponse::Ack {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    epoch,
                    seq,
                    duplicate: false,
                },
            }));
        }

        let writer = st
            .begin_needle_with_rollover(
                spec.bucket_id,
                &spec.key,
                &spec.attrs_raw,
                hdr.payload_len,
                spec.needle_flags,
                spec.created_at_ns,
            )
            .map_err(|e| ReplicationError::Storage(e.to_string()))?;
        Ok(Ok(writer))
    }

    /// Follower streaming finish: verifies CRC32C, finishes `NeedleWriter`, syncs, appends `.rlog`,
    /// and updates live index + O(1) `state_digest`.
    pub fn finish_streamed_follower_needle(
        &self,
        hdr: &AppendNeedleHeader,
        spec: ReplicatedNeedleSpec,
        writer: NeedleWriter<Fs>,
        attr_update_payload: Option<&[u8]>,
    ) -> Result<AppendNeedleWireResponse, ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let st = Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            hdr.partition,
        )
        .map_err(|e| ReplicationError::Storage(e.to_string()))?;

        let outcome = st
            .finish_streamed_follower_needle(
                hdr.epoch,
                hdr.seq,
                spec,
                writer,
                attr_update_payload,
                hdr.durability,
                faults.disable_epoch_fencing,
            )
            .map_err(|e| ReplicationError::Storage(e.to_string()))?;
        Ok(match outcome {
            ApplyNeedleOutcome::Applied { epoch, seq } => AppendNeedleWireResponse::Ack {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                epoch,
                seq,
                duplicate: false,
            },
            ApplyNeedleOutcome::Duplicate { epoch, seq } => AppendNeedleWireResponse::Ack {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                epoch,
                seq,
                duplicate: true,
            },
            ApplyNeedleOutcome::StaleEpoch { current_epoch } => {
                AppendNeedleWireResponse::StaleEpoch {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    current_epoch,
                }
            }
            ApplyNeedleOutcome::SeqGap { expected_seq } => AppendNeedleWireResponse::SeqGap {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                expected_seq,
            },
            ApplyNeedleOutcome::DivergedReplica {
                local_epoch,
                local_seq,
                local_digest,
            } => AppendNeedleWireResponse::DivergedReplica {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                local_epoch,
                local_seq,
                local_digest,
            },
        })
    }

    /// High-level follower path for `ReplicationFrame` (converts directly to `AWN3` needle).
    pub fn apply_frame(
        &self,
        frame: ReplicationFrame,
        durability: Durability,
    ) -> Result<ReplicateResponse, ReplicationError> {
        let (spec, payload) = frame
            .op
            .to_needle_spec(frame.seq)
            .map_err(|e| ReplicationError::InvalidArgument(e.to_string()))?;
        let wire = self.apply_needle(
            frame.partition,
            frame.epoch,
            frame.seq,
            spec,
            &payload,
            durability,
        )?;
        let synced = durability != Durability::Fast;
        match ReplicateResponse::from_wire(frame.partition, frame.epoch, frame.seq, synced, wire) {
            ReplicateResponse::Ack {
                partition,
                epoch,
                seq,
                duplicate,
                synced,
            } => Ok(ReplicateResponse::Ack {
                partition,
                epoch,
                seq,
                duplicate,
                synced,
            }),
            ReplicateResponse::Rejected(err) => Err(err),
        }
    }

    /// Leader Stage 1 (deferred finish): checks preconditions and stages payload into an unfinished
    /// `NeedleWriter<Fs>` without writing header sector 0 or mutating live index.
    pub fn prepare_leader_needle(
        &self,
        partition: PartitionId,
        epoch: Epoch,
        spec: ReplicatedNeedleSpec,
        payload: &[u8],
    ) -> Result<PreparedLeaderNeedle<Fs>, ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let st = Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            partition,
        )
        .map_err(|e| ReplicationError::Storage(e.to_string()))?;
        let cur_epoch = st.max_seen_epoch();
        st.prepare_leader_needle(epoch, spec, payload, faults.disable_epoch_fencing)
            .map_err(|(code, msg)| match code {
                409 => ReplicationError::StaleEpoch {
                    partition,
                    expected: cur_epoch,
                    got: epoch,
                },
                _ => ReplicationError::Storage(msg),
            })
    }

    /// Streaming Leader Stage 1 (Finding #4): open an unfinished `NeedleWriter<Fs>` with declared
    /// `payload_len` without buffering the full object in RAM.
    pub fn begin_streamed_leader_needle(
        &self,
        partition: PartitionId,
        epoch: Epoch,
        spec: ReplicatedNeedleSpec,
        payload_len: u64,
    ) -> Result<PreparedLeaderNeedle<Fs>, ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let st = Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            partition,
        )
        .map_err(|e| ReplicationError::Storage(e.to_string()))?;
        let cur_epoch = st.max_seen_epoch();
        st.begin_streamed_leader_needle(epoch, spec, payload_len, faults.disable_epoch_fencing)
            .map_err(|(code, msg)| match code {
                409 => ReplicationError::StaleEpoch {
                    partition,
                    expected: cur_epoch,
                    got: epoch,
                },
                _ => ReplicationError::Storage(msg),
            })
    }

    /// Leader Stage 2a: commit staged needle after quorum + `CheckLeaseOnCommit` pass.
    pub fn commit_leader_needle(
        &self,
        prepared: PreparedLeaderNeedle<Fs>,
        durability: Durability,
    ) -> Result<NeedleLocation, ReplicationError> {
        let partition = prepared.partition;
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let st = Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            partition,
        )
        .map_err(|e| ReplicationError::Storage(e.to_string()))?;
        st.commit_leader_needle(prepared, durability, faults.disable_epoch_fencing)
            .map_err(|e| ReplicationError::Storage(e.to_string()))
    }

    /// Leader Stage 2b: drop unfinished `NeedleWriter<Fs>` (zero-header gap, no orphan) and record Rollback.
    pub fn abort_leader_needle(
        &self,
        prepared: PreparedLeaderNeedle<Fs>,
        durability: Durability,
    ) -> Result<(), ReplicationError> {
        let partition = prepared.partition;
        let sync = durability != Durability::Fast;
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let st = Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            partition,
        )
        .map_err(|e| ReplicationError::Storage(e.to_string()))?;
        st.abort_leader_needle(prepared, sync)
            .map_err(|e| ReplicationError::Storage(e.to_string()))
    }

    /// Post-finish rollback helper (used by DST/unit callers that call `prepare_and_apply_leader_write_opts` directly).
    pub fn rollback_uncommitted_frame(
        &self,
        partition: PartitionId,
        expected_seq: u64,
        durability: Durability,
    ) -> Result<(), ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.partitions.get_mut(&partition) else {
            return Ok(());
        };
        st.rollback_finished_seq(expected_seq, durability != Durability::Fast)
            .map_err(|e| ReplicationError::Storage(e.to_string()))
    }

    /// Leader local path (used by DST & direct unit tests): check preconditions, assign monotonic
    /// `(epoch, seq)`, commit `AWN3` needle + `.rlog`, and return `ReplicationFrame`.
    pub fn prepare_and_apply_leader_write(
        &self,
        partition: PartitionId,
        epoch: Epoch,
        op: ReplicationOp,
        durability: Durability,
    ) -> Result<ReplicationFrame, ReplicationError> {
        self.prepare_and_apply_leader_write_opts(partition, epoch, op, durability, false)
    }

    /// Leader local path with explicit negative-control toggle to bypass CAS preconditions.
    pub fn prepare_and_apply_leader_write_opts(
        &self,
        partition: PartitionId,
        epoch: Epoch,
        op: ReplicationOp,
        durability: Durability,
        skip_precondition: bool,
    ) -> Result<ReplicationFrame, ReplicationError> {
        #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
        let skip_precondition = {
            let _ = skip_precondition;
            false
        };
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let st = Self::get_or_open_partition(
            &self.fs,
            &self.partitions_dir,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
            &mut guard.partitions,
            partition,
        )
        .map_err(|e| ReplicationError::Storage(e.to_string()))?;

        if !faults.disable_epoch_fencing && (epoch == 0 || epoch < st.max_seen_epoch()) {
            return Err(ReplicationError::StaleEpoch {
                partition,
                expected: st.max_seen_epoch(),
                got: epoch,
            });
        }
        if !skip_precondition {
            check_precondition(st, LEGACY_REPL_BUCKET_ID, &op)?;
        }

        let seq = st.applied_seq().saturating_add(1);
        let (spec, payload) = op
            .to_needle_spec(seq)
            .map_err(|e| ReplicationError::InvalidArgument(e.to_string()))?;
        let cur_epoch = st.max_seen_epoch();
        let prep = st
            .prepare_leader_needle(epoch, spec, &payload, faults.disable_epoch_fencing)
            .map_err(|(code, msg)| match code {
                409 => ReplicationError::StaleEpoch {
                    partition,
                    expected: cur_epoch,
                    got: epoch,
                },
                _ => ReplicationError::Storage(msg),
            })?;
        st.commit_leader_needle(prep, durability, faults.disable_epoch_fencing)
            .map_err(|e| ReplicationError::Storage(e.to_string()))?;

        Ok(ReplicationFrame {
            partition,
            epoch,
            seq,
            op,
        })
    }
}

/// Leader streaming binary `AWN3` replication driver with deferred `NeedleWriter::finish()`,
/// per-follower serialized FIFO queue, and post-quorum `CheckLeaseOnCommit` (§6).
#[allow(clippy::too_many_arguments)]
pub async fn replicate_needle_with_quorum<F>(
    local_node_id: NodeId,
    local_store: &Arc<ReplicaStore>,
    assignment: &PartitionAssignment,
    peer_addrs: &BTreeMap<NodeId, String>,
    spec: ReplicatedNeedleSpec,
    payload: Bytes,
    durability: Durability,
    now_ms: u64,
    skip_lease_check: bool,
    rpc_auth: &ClusterRpcAuth,
    check_lease_on_commit: F,
) -> Result<NeedleReplicationReceipt, ReplicationError>
where
    F: Fn() -> Result<(), ReplicationError>,
{
    #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
    let skip_lease_check = {
        let _ = skip_lease_check;
        false
    };

    if assignment.leader != Some(local_node_id) {
        return Err(ReplicationError::NotLeader {
            partition: assignment.partition,
            node_id: local_node_id,
            actual_leader: assignment.leader,
        });
    }
    if !skip_lease_check && now_ms >= assignment.lease_expires_ms {
        return Err(ReplicationError::LeaseExpired {
            partition: assignment.partition,
            epoch: assignment.epoch,
            now_ms,
            lease_expires_ms: assignment.lease_expires_ms,
        });
    }

    // Stage 1: write payload sectors into unfinished NeedleWriter (header sector 0 NOT written yet!).
    let prepared = local_store.prepare_leader_needle(
        assignment.partition,
        assignment.epoch,
        spec.clone(),
        &payload,
    )?;
    let seq = prepared.seq;

    let faults = local_store.faults();
    let required_followers = if faults.disable_quorum_wait {
        0
    } else {
        quorum_required_followers(assignment.replicas.len(), durability)
    };
    let required_total = required_followers + 1;
    let mut acked_replicas = vec![local_node_id];

    if required_followers == 0 {
        if !skip_lease_check {
            if let Err(err) = check_lease_on_commit() {
                let _ = local_store.abort_leader_needle(prepared, durability);
                return Err(err);
            }
        }
        let loc = local_store.commit_leader_needle(prepared, durability)?;
        return Ok(NeedleReplicationReceipt {
            partition: assignment.partition,
            epoch: assignment.epoch,
            seq,
            loc,
            acked_replicas,
            required_acks: required_total,
        });
    }

    let followers: Vec<(NodeId, Option<String>)> = assignment
        .replicas
        .iter()
        .copied()
        .filter(|id| *id != local_node_id)
        .map(|id| (id, peer_addrs.get(&id).cloned()))
        .collect();

    if followers.len() < required_followers {
        let _ = local_store.abort_leader_needle(prepared, durability);
        return Err(ReplicationError::QuorumNotMet {
            partition: assignment.partition,
            required_acks: required_total,
            received_acks: acked_replicas.len(),
            durability,
            details: vec![format!(
                "only {} follower(s) in replica set, need {required_followers}",
                followers.len()
            )],
        });
    }

    let hdr = AppendNeedleHeader::from_spec(
        assignment.partition,
        assignment.epoch,
        seq,
        durability,
        &spec,
        payload.len() as u64,
    )
    .map_err(|e| ReplicationError::InvalidArgument(e.to_string()))?;

    let (tx, mut rx) =
        mpsc::channel::<(NodeId, Result<AppendNeedleWireResponse, String>)>(followers.len());
    let total_followers = followers.len();

    for (follower_id, maybe_addr) in followers {
        let tx_clone = tx.clone();
        let auth_clone = rpc_auth.clone();
        let key_bytes = Bytes::from(spec.key.clone().into_bytes());
        let attrs_bytes = Bytes::from(spec.attrs_raw.clone());
        let payload_clone = payload.clone();
        let send_lock = local_store.follower_send_lock(assignment.partition, follower_id);
        tokio::spawn(async move {
            let _fifo = send_lock.lock().await;
            let outcome = match maybe_addr {
                Some(addr) => {
                    send_append_needle_with_auth(
                        &addr,
                        &hdr,
                        key_bytes,
                        attrs_bytes,
                        payload_clone,
                        &auth_clone,
                    )
                    .await
                }
                None => Err(format!("missing peer address for node {follower_id}")),
            };
            let _ = tx_clone.send((follower_id, outcome)).await;
        });
    }
    drop(tx);

    let mut received_responses = 0usize;
    let mut details = Vec::new();
    while received_responses < total_followers {
        let Some((follower_id, outcome)) = rx.recv().await else {
            break;
        };
        received_responses += 1;
        match outcome {
            Ok(AppendNeedleWireResponse::Ack { .. }) => {
                acked_replicas.push(follower_id);
                if acked_replicas.len() >= required_total {
                    // Post-quorum CheckLeaseOnCommit BEFORE finishing NeedleWriter / mutating live index (§6)!
                    if !skip_lease_check {
                        if let Err(err) = check_lease_on_commit() {
                            let _ = local_store.abort_leader_needle(prepared, durability);
                            return Err(err);
                        }
                    }
                    let loc = local_store.commit_leader_needle(prepared, durability)?;
                    return Ok(NeedleReplicationReceipt {
                        partition: assignment.partition,
                        epoch: assignment.epoch,
                        seq,
                        loc,
                        acked_replicas,
                        required_acks: required_total,
                    });
                }
            }
            Ok(AppendNeedleWireResponse::StaleEpoch { current_epoch, .. }) => {
                let _ = local_store.abort_leader_needle(prepared, durability);
                return Err(ReplicationError::StaleEpoch {
                    partition: assignment.partition,
                    expected: current_epoch,
                    got: assignment.epoch,
                });
            }
            Ok(AppendNeedleWireResponse::SeqGap { expected_seq, .. }) => {
                details.push(format!(
                    "node {follower_id} rejected: out-of-order seq expected {expected_seq}"
                ));
            }
            Ok(AppendNeedleWireResponse::DivergedReplica {
                local_epoch,
                local_seq,
                local_digest,
                ..
            }) => {
                details.push(format!(
                    "node {follower_id} diverged (epoch={local_epoch} seq={local_seq} digest={local_digest:#x})"
                ));
            }
            Err(transport_err) => {
                details.push(format!("node {follower_id} unreachable: {transport_err}"));
            }
        }
    }

    let _ = local_store.abort_leader_needle(prepared, durability);
    Err(ReplicationError::QuorumNotMet {
        partition: assignment.partition,
        required_acks: required_total,
        received_acks: acked_replicas.len(),
        durability,
        details,
    })
}

/// Leader log-shipping driver (high-level `ReplicationOp` API).
pub async fn replicate_with_assignment(
    local_node_id: NodeId,
    local_store: &Arc<ReplicaStore>,
    assignment: &PartitionAssignment,
    peer_addrs: &BTreeMap<NodeId, String>,
    op: ReplicationOp,
    durability: Durability,
    now_ms: u64,
) -> Result<ReplicationReceipt, ReplicationError> {
    replicate_with_assignment_opts(
        local_node_id,
        local_store,
        assignment,
        peer_addrs,
        op,
        durability,
        now_ms,
        false,
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn replicate_with_assignment_opts(
    local_node_id: NodeId,
    local_store: &Arc<ReplicaStore>,
    assignment: &PartitionAssignment,
    peer_addrs: &BTreeMap<NodeId, String>,
    op: ReplicationOp,
    durability: Durability,
    now_ms: u64,
    skip_lease_check: bool,
    skip_precondition: bool,
) -> Result<ReplicationReceipt, ReplicationError> {
    replicate_with_assignment_opts_with_auth(
        local_node_id,
        local_store,
        assignment,
        peer_addrs,
        op,
        durability,
        now_ms,
        skip_lease_check,
        skip_precondition,
        &ClusterRpcAuth::Disabled,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn replicate_with_assignment_with_auth(
    local_node_id: NodeId,
    local_store: &Arc<ReplicaStore>,
    assignment: &PartitionAssignment,
    peer_addrs: &BTreeMap<NodeId, String>,
    op: ReplicationOp,
    durability: Durability,
    now_ms: u64,
    rpc_auth: &ClusterRpcAuth,
) -> Result<ReplicationReceipt, ReplicationError> {
    replicate_with_assignment_opts_with_auth(
        local_node_id,
        local_store,
        assignment,
        peer_addrs,
        op,
        durability,
        now_ms,
        false,
        false,
        rpc_auth,
    )
    .await
}

/// Authenticated leader log-shipping driver with optional negative-control fault toggles.
#[allow(clippy::too_many_arguments)]
pub async fn replicate_with_assignment_opts_with_auth(
    local_node_id: NodeId,
    local_store: &Arc<ReplicaStore>,
    assignment: &PartitionAssignment,
    peer_addrs: &BTreeMap<NodeId, String>,
    op: ReplicationOp,
    durability: Durability,
    now_ms: u64,
    skip_lease_check: bool,
    skip_precondition: bool,
    rpc_auth: &ClusterRpcAuth,
) -> Result<ReplicationReceipt, ReplicationError> {
    replicate_with_assignment_checked(
        local_node_id,
        local_store,
        assignment,
        peer_addrs,
        op,
        durability,
        now_ms,
        skip_lease_check,
        skip_precondition,
        rpc_auth,
        || Ok(()),
    )
    .await
}

/// Authenticated leader log-shipping driver with an explicit post-quorum `CheckLeaseOnCommit` callback.
#[allow(clippy::too_many_arguments)]
pub async fn replicate_with_assignment_checked<F>(
    local_node_id: NodeId,
    local_store: &Arc<ReplicaStore>,
    assignment: &PartitionAssignment,
    peer_addrs: &BTreeMap<NodeId, String>,
    op: ReplicationOp,
    durability: Durability,
    now_ms: u64,
    skip_lease_check: bool,
    skip_precondition: bool,
    rpc_auth: &ClusterRpcAuth,
    check_lease_on_commit: F,
) -> Result<ReplicationReceipt, ReplicationError>
where
    F: Fn() -> Result<(), ReplicationError>,
{
    #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
    let (skip_lease_check, skip_precondition) = {
        let _ = (skip_lease_check, skip_precondition);
        (false, false)
    };

    if assignment.leader != Some(local_node_id) {
        return Err(ReplicationError::NotLeader {
            partition: assignment.partition,
            node_id: local_node_id,
            actual_leader: assignment.leader,
        });
    }
    if !skip_lease_check && now_ms >= assignment.lease_expires_ms {
        return Err(ReplicationError::LeaseExpired {
            partition: assignment.partition,
            epoch: assignment.epoch,
            now_ms,
            lease_expires_ms: assignment.lease_expires_ms,
        });
    }

    // Check epoch fencing BEFORE CAS preconditions so a stale leader always fails with StaleEpoch.
    let faults = local_store.faults();
    let (local_epoch, cur_seq, _, _, _) = local_store.partition_watermark(assignment.partition);
    if !faults.disable_epoch_fencing && (assignment.epoch == 0 || assignment.epoch < local_epoch) {
        return Err(ReplicationError::StaleEpoch {
            partition: assignment.partition,
            expected: local_epoch,
            got: assignment.epoch,
        });
    }

    // Check CAS preconditions BEFORE staging the needle.
    if !skip_precondition {
        local_store
            .with_partition_mut(assignment.partition, |st| {
                check_precondition(st, LEGACY_REPL_BUCKET_ID, &op)
            })
            .map_err(|e| ReplicationError::Storage(e.to_string()))??;
    }

    let next_seq = cur_seq.saturating_add(1);
    let (spec, payload) = op
        .to_needle_spec(next_seq)
        .map_err(|e| ReplicationError::InvalidArgument(e.to_string()))?;

    let receipt = replicate_needle_with_quorum(
        local_node_id,
        local_store,
        assignment,
        peer_addrs,
        spec,
        Bytes::from(payload),
        durability,
        now_ms,
        skip_lease_check,
        rpc_auth,
        check_lease_on_commit,
    )
    .await?;

    Ok(ReplicationReceipt {
        frame: ReplicationFrame {
            partition: receipt.partition,
            epoch: receipt.epoch,
            seq: receipt.seq,
            op,
        },
        acked_replicas: receipt.acked_replicas,
        required_acks: receipt.required_acks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::SimFs;
    use crate::vfile::VolFile;

    #[test]
    fn quorum_required_followers_matches_durability_modes() {
        assert_eq!(quorum_required_followers(3, Durability::Fast), 0);
        assert_eq!(quorum_required_followers(3, Durability::Group), 1);
        assert_eq!(quorum_required_followers(3, Durability::Strict), 2);

        assert_eq!(quorum_required_followers(5, Durability::Fast), 0);
        assert_eq!(quorum_required_followers(5, Durability::Group), 2);
        assert_eq!(quorum_required_followers(5, Durability::Strict), 4);
    }

    #[test]
    fn append_needle_header_roundtrip_and_invariant_checks() {
        let payload = b"hello-wire".to_vec();
        let spec = ReplicatedNeedleSpec::new(
            ReplRecordKind::Put,
            7,
            "dir/key.bin".to_string(),
            FLAG_ACTIVE,
            1_700_000_000_000,
            0,
            0xAABB,
            0xCCDD,
            payload.len() as u64,
            Vec::new(),
            crc32c::crc32c(&payload),
        );
        let hdr = AppendNeedleHeader::from_spec(3, 2, 11, Durability::Group, &spec, payload.len() as u64)
            .unwrap();
        let raw = hdr.encode();
        let decoded = AppendNeedleHeader::decode(&raw).unwrap();
        assert_eq!(decoded, hdr);
        let verified = decoded
            .verify_key_and_attrs(spec.key.as_bytes(), &spec.attrs_raw)
            .unwrap();
        assert_eq!(verified.frame_digest, spec.frame_digest);

        // Corrupting header CRC must fail closed.
        let mut bad = raw;
        bad[10] ^= 0x01;
        let err = AppendNeedleHeader::decode(&bad).expect_err("corrupt CRC must fail");
        assert!(err.contains("CRC32C mismatch"), "got: {err}");
    }

    #[test]
    fn legacy_p_json_files_refused_on_boot() {
        let fs = Arc::new(SimFs::new());
        let cluster_dir = PathBuf::from("/data/cluster");
        let legacy = cluster_dir.join("replication").join("p0.json");
        let f = fs.open(&legacy, crate::vfile::FileKind::Journal, true).unwrap();
        f.write_at(0, b"{}").unwrap();
        f.sync_all().unwrap();

        let err = ReplicaStore::open_with_fs(
            fs,
            &cluster_dir,
            PartitionStoreConfig::default(),
            Arc::new(SystemClock),
            false,
        )
        .expect_err("legacy p0.json must be refused on boot");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("legacy pre-AWN3 replication JSON files"),
            "unexpected error: {err}"
        );
    }
}
