//! Bounded binary replication metadata/index tail log (`AWRL`), rollback-offset set (`AWRB`),
//! and 2-slot atomic partition checkpoint (`AWRM`, `repl_meta.{0,1}`) (#897).
//!
//! Object payloads are NEVER written to `.rlog`; they live exclusively in unmodified `AWN3`
//! `volume_NNNN.dat` files inside `gen_<data_gen:08>/`. All integers are little-endian.
//! Generic over [`VolFs`] (default [`DiskFs`]) so `SimFs` DST drives the exact same code.

use std::collections::{BTreeMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::meta_index::{FLAG_NULL_ID, FLAG_TOMBSTONE, FLAG_VERSIONED, FLAG_VERSION_DELETE};
use crate::vfile::{DiskFs, FileKind, VolFile, VolFs};

pub const RLOG_SEG_MAGIC: [u8; 4] = *b"AWRL";
pub const RLOG_REC_MAGIC: [u8; 4] = *b"AWRE";
pub const ROLLBACK_REC_MAGIC: [u8; 4] = *b"AWRB";
pub const REPL_META_MAGIC: [u8; 4] = *b"AWRM";

pub const RLOG_VERSION: u16 = 1;
pub const REPL_META_VERSION: u16 = 1;

pub const RLOG_HEADER_LEN: usize = 32;
pub const RLOG_RECORD_FIXED_LEN: usize = 104;
pub const RLOG_MAX_KEY_LEN: usize = 1024;
pub const RLOG_MAX_RECORD_LEN: usize = RLOG_RECORD_FIXED_LEN + RLOG_MAX_KEY_LEN;
pub const ROLLBACK_RECORD_LEN: usize = 20;
pub const REPL_META_LEN: usize = 76;

pub const DEFAULT_RLOG_SEG_BYTES: u64 = 64 * 1024 * 1024;
pub const MIN_RLOG_SEG_BYTES: u64 = 1024 * 1024;
pub const MAX_RLOG_SEG_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_RECORDS_PER_SEGMENT: usize = 65_536;

pub const DEFAULT_RLOG_MAX_SEGMENTS: usize = 4;
pub const MIN_RLOG_MAX_SEGMENTS: usize = 2;
pub const MAX_RLOG_MAX_SEGMENTS: usize = 64;

pub const OP_FLAG_VERSIONED: u8 = 1 << 0;
pub const OP_FLAG_NULL_VERSION: u8 = 1 << 1;
pub const OP_FLAG_DELETE_MARKER: u8 = 1 << 2;
pub const OP_FLAG_VERSION_DELETE: u8 = 1 << 3;

/// Compute canonical `op_flags` byte from `needle_flags` for `kind` in `1..=3`.
#[inline]
pub fn op_flags_from_needle_flags(needle_flags: u16) -> u8 {
    let mut f = 0u8;
    if needle_flags & FLAG_VERSIONED != 0 {
        f |= OP_FLAG_VERSIONED;
    }
    if needle_flags & FLAG_NULL_ID != 0 {
        f |= OP_FLAG_NULL_VERSION;
    }
    if (needle_flags & (FLAG_TOMBSTONE | FLAG_VERSIONED)) == (FLAG_TOMBSTONE | FLAG_VERSIONED) {
        f |= OP_FLAG_DELETE_MARKER;
    }
    if needle_flags & FLAG_VERSION_DELETE != 0 {
        f |= OP_FLAG_VERSION_DELETE;
    }
    f
}

/// Replication log record type (`kind` byte at offset `12`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ReplRecordKind {
    Put = 1,
    Delete = 2,
    AttrUpdate = 3,
    FenceEpoch = 4,
    Rollback = 5,
    SnapshotWatermark = 6,
}

impl ReplRecordKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Put),
            2 => Some(Self::Delete),
            3 => Some(Self::AttrUpdate),
            4 => Some(Self::FenceEpoch),
            5 => Some(Self::Rollback),
            6 => Some(Self::SnapshotWatermark),
            _ => None,
        }
    }

    #[inline]
    pub fn is_object_op(self) -> bool {
        matches!(self, Self::Put | Self::Delete | Self::AttrUpdate)
    }
}

/// Tuning knobs for `.rlog` rotation and bounded pruning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RlogConfig {
    pub max_segment_bytes: u64,
    pub max_records_per_segment: usize,
    pub max_segments: usize,
}

impl Default for RlogConfig {
    fn default() -> Self {
        Self {
            max_segment_bytes: DEFAULT_RLOG_SEG_BYTES,
            max_records_per_segment: MAX_RECORDS_PER_SEGMENT,
            max_segments: DEFAULT_RLOG_MAX_SEGMENTS,
        }
    }
}

impl RlogConfig {
    /// Parse `AWANFS_CLUSTER_RLOG_SEG_BYTES` and `AWANFS_CLUSTER_RLOG_MAX_SEGMENTS` from env.
    pub fn from_env() -> Result<Self, String> {
        let mut cfg = Self::default();
        if let Some(raw) = std::env::var("AWANFS_CLUSTER_RLOG_SEG_BYTES")
            .ok()
            .filter(|s| !s.is_empty())
        {
            let parsed = crate::memory::parse_size(&raw).ok_or_else(|| {
                format!(
                    "AWANFS_CLUSTER_RLOG_SEG_BYTES must be a valid byte size (1MiB..=256MiB), not {:?}",
                    raw
                )
            })?;
            if !(MIN_RLOG_SEG_BYTES..=MAX_RLOG_SEG_BYTES).contains(&parsed) {
                return Err(format!(
                    "AWANFS_CLUSTER_RLOG_SEG_BYTES ({parsed}) out of bounds ({MIN_RLOG_SEG_BYTES}..={MAX_RLOG_SEG_BYTES})"
                ));
            }
            cfg.max_segment_bytes = parsed;
        }
        if let Some(raw) = std::env::var("AWANFS_CLUSTER_RLOG_MAX_SEGMENTS")
            .ok()
            .filter(|s| !s.is_empty())
        {
            let parsed = raw.parse::<usize>().map_err(|_| {
                format!(
                    "AWANFS_CLUSTER_RLOG_MAX_SEGMENTS must be an integer (2..=64), not {:?}",
                    raw
                )
            })?;
            if !(MIN_RLOG_MAX_SEGMENTS..=MAX_RLOG_MAX_SEGMENTS).contains(&parsed) {
                return Err(format!(
                    "AWANFS_CLUSTER_RLOG_MAX_SEGMENTS ({parsed}) out of bounds ({MIN_RLOG_MAX_SEGMENTS}..={MAX_RLOG_MAX_SEGMENTS})"
                ));
            }
            cfg.max_segments = parsed;
        }
        Ok(cfg)
    }

    /// Hard upper bound on segments retained when an active sealed transfer pins `.rlog` pruning.
    #[inline]
    pub fn pinned_hard_cap_segments(&self) -> usize {
        self.max_segments.saturating_mul(2).max(2)
    }
}

/// 32-byte `.rlog` segment header (`AWRL`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RlogSegmentHeader {
    pub version: u16,
    pub flags: u16,
    pub partition_id: u32,
    pub segment_id: u32,
    pub base_seq: u64,
}

impl RlogSegmentHeader {
    pub fn encode(&self) -> [u8; RLOG_HEADER_LEN] {
        let mut buf = [0u8; RLOG_HEADER_LEN];
        buf[0..4].copy_from_slice(&RLOG_SEG_MAGIC);
        buf[4..6].copy_from_slice(&self.version.to_le_bytes());
        buf[6..8].copy_from_slice(&self.flags.to_le_bytes());
        buf[8..12].copy_from_slice(&self.partition_id.to_le_bytes());
        buf[12..16].copy_from_slice(&self.segment_id.to_le_bytes());
        buf[16..24].copy_from_slice(&self.base_seq.to_le_bytes());
        let crc = crc32c::crc32c(&buf[0..24]);
        buf[24..28].copy_from_slice(&crc.to_le_bytes());
        buf[28..32].copy_from_slice(&0u32.to_le_bytes());
        buf
    }

    pub fn decode(buf: &[u8], expected_partition: u32) -> io::Result<Self> {
        if buf.len() < RLOG_HEADER_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated AWRL segment header",
            ));
        }
        if buf[0..4] != RLOG_SEG_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid AWRL segment magic",
            ));
        }
        let version = u16::from_le_bytes([buf[4], buf[5]]);
        if version != RLOG_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unsupported AWRL version {version} (expected {RLOG_VERSION})"),
            ));
        }
        let flags = u16::from_le_bytes([buf[6], buf[7]]);
        if flags != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("nonzero AWRL header flags {flags:#x}"),
            ));
        }
        let partition_id = u32::from_le_bytes(buf[8..12].try_into().unwrap());
        if partition_id != expected_partition {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "AWRL partition_id mismatch: header {partition_id} != dir {expected_partition}"
                ),
            ));
        }
        let segment_id = u32::from_le_bytes(buf[12..16].try_into().unwrap());
        if segment_id == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "AWRL segment_id must be >= 1",
            ));
        }
        let base_seq = u64::from_le_bytes(buf[16..24].try_into().unwrap());
        let stored_crc = u32::from_le_bytes(buf[24..28].try_into().unwrap());
        let computed_crc = crc32c::crc32c(&buf[0..24]);
        if stored_crc != computed_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "AWRL header CRC mismatch: stored {stored_crc:#x} != computed {computed_crc:#x}"
                ),
            ));
        }
        let reserved = u32::from_le_bytes(buf[28..32].try_into().unwrap());
        if reserved != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("nonzero AWRL header reserved field {reserved:#x}"),
            ));
        }
        Ok(Self {
            version,
            flags,
            partition_id,
            segment_id,
            base_seq,
        })
    }
}

/// One zero-payload binary replication metadata record (`AWRE`, `104 + key_len` bytes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RlogRecord {
    pub kind: ReplRecordKind,
    pub op_flags: u8,
    pub bucket_id: u16,
    pub epoch: u64,
    pub seq: u64,
    pub volume_id_hint: u32,
    pub needle_offset_hint: u64,
    pub needle_total_len: u64,
    pub created_at_ns: u64,
    pub target_seq_or_version: u64,
    pub etag_hi: u64,
    pub etag_lo: u64,
    pub logical_size: u64,
    pub frame_digest: u64,
    pub needle_flags: u16,
    pub key: String,
}

impl RlogRecord {
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let key_bytes = self.key.as_bytes();
        if key_bytes.len() > RLOG_MAX_KEY_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("rlog key length {} exceeds {RLOG_MAX_KEY_LEN}", key_bytes.len()),
            ));
        }
        if self.op_flags & 0xF0 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("nonzero reserved op_flags bits: {:#x}", self.op_flags),
            ));
        }
        if self.kind.is_object_op() {
            let expected = op_flags_from_needle_flags(self.needle_flags);
            if self.op_flags != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "op_flags {:#x} disagrees with needle_flags {:#x} (expected {:#x})",
                        self.op_flags, self.needle_flags, expected
                    ),
                ));
            }
        }
        let record_len = (RLOG_RECORD_FIXED_LEN + key_bytes.len()) as u32;
        let mut buf = vec![0u8; record_len as usize];
        buf[0..4].copy_from_slice(&RLOG_REC_MAGIC);
        buf[4..8].copy_from_slice(&record_len.to_le_bytes());
        // [8..12] filled with CRC32C after encoding [12..record_len].
        buf[12] = self.kind as u8;
        buf[13] = self.op_flags;
        buf[14..16].copy_from_slice(&self.bucket_id.to_le_bytes());
        buf[16..24].copy_from_slice(&self.epoch.to_le_bytes());
        buf[24..32].copy_from_slice(&self.seq.to_le_bytes());
        buf[32..36].copy_from_slice(&self.volume_id_hint.to_le_bytes());
        buf[36..44].copy_from_slice(&self.needle_offset_hint.to_le_bytes());
        buf[44..52].copy_from_slice(&self.needle_total_len.to_le_bytes());
        buf[52..60].copy_from_slice(&self.created_at_ns.to_le_bytes());
        buf[60..68].copy_from_slice(&self.target_seq_or_version.to_le_bytes());
        buf[68..76].copy_from_slice(&self.etag_hi.to_le_bytes());
        buf[76..84].copy_from_slice(&self.etag_lo.to_le_bytes());
        buf[84..92].copy_from_slice(&self.logical_size.to_le_bytes());
        buf[92..100].copy_from_slice(&self.frame_digest.to_le_bytes());
        buf[100..102].copy_from_slice(&self.needle_flags.to_le_bytes());
        buf[102..104].copy_from_slice(&(key_bytes.len() as u16).to_le_bytes());
        buf[104..].copy_from_slice(key_bytes);

        let crc = crc32c::crc32c(&buf[12..]);
        buf[8..12].copy_from_slice(&crc.to_le_bytes());
        Ok(buf)
    }

    pub fn decode(buf: &[u8]) -> Result<(Self, usize), RecordDecodeError> {
        if buf.len() < RLOG_RECORD_FIXED_LEN {
            return Err(RecordDecodeError::Truncated);
        }
        if buf[0..4] != RLOG_REC_MAGIC {
            return Err(RecordDecodeError::Corrupt {
                declared_len: None,
                reason: "invalid AWRE record magic",
            });
        }
        let record_len = u32::from_le_bytes(buf[4..8].try_into().unwrap()) as usize;
        if !(RLOG_RECORD_FIXED_LEN..=RLOG_MAX_RECORD_LEN).contains(&record_len) {
            return Err(RecordDecodeError::Corrupt {
                declared_len: None,
                reason: "AWRE record_len out of bounds",
            });
        }
        if buf.len() < record_len {
            return Err(RecordDecodeError::Truncated);
        }
        let frame = &buf[..record_len];
        let stored_crc = u32::from_le_bytes(frame[8..12].try_into().unwrap());
        let computed_crc = crc32c::crc32c(&frame[12..]);
        if stored_crc != computed_crc {
            return Err(RecordDecodeError::Corrupt {
                declared_len: Some(record_len),
                reason: "AWRE record CRC32C mismatch",
            });
        }
        let Some(kind) = ReplRecordKind::from_u8(frame[12]) else {
            return Err(RecordDecodeError::Corrupt {
                declared_len: Some(record_len),
                reason: "unknown AWRE record kind",
            });
        };
        let op_flags = frame[13];
        if op_flags & 0xF0 != 0 {
            return Err(RecordDecodeError::Corrupt {
                declared_len: Some(record_len),
                reason: "nonzero reserved op_flags bits",
            });
        }
        let bucket_id = u16::from_le_bytes([frame[14], frame[15]]);
        let epoch = u64::from_le_bytes(frame[16..24].try_into().unwrap());
        let seq = u64::from_le_bytes(frame[24..32].try_into().unwrap());
        let volume_id_hint = u32::from_le_bytes(frame[32..36].try_into().unwrap());
        let needle_offset_hint = u64::from_le_bytes(frame[36..44].try_into().unwrap());
        let needle_total_len = u64::from_le_bytes(frame[44..52].try_into().unwrap());
        let created_at_ns = u64::from_le_bytes(frame[52..60].try_into().unwrap());
        let target_seq_or_version = u64::from_le_bytes(frame[60..68].try_into().unwrap());
        let etag_hi = u64::from_le_bytes(frame[68..76].try_into().unwrap());
        let etag_lo = u64::from_le_bytes(frame[76..84].try_into().unwrap());
        let logical_size = u64::from_le_bytes(frame[84..92].try_into().unwrap());
        let frame_digest = u64::from_le_bytes(frame[92..100].try_into().unwrap());
        let needle_flags = u16::from_le_bytes([frame[100], frame[101]]);
        let key_len = u16::from_le_bytes([frame[102], frame[103]]) as usize;
        if RLOG_RECORD_FIXED_LEN + key_len != record_len {
            return Err(RecordDecodeError::Corrupt {
                declared_len: Some(record_len),
                reason: "AWRE key_len disagrees with record_len",
            });
        }
        if kind.is_object_op() {
            let expected = op_flags_from_needle_flags(needle_flags);
            if op_flags != expected {
                return Err(RecordDecodeError::Corrupt {
                    declared_len: Some(record_len),
                    reason: "AWRE op_flags disagrees with needle_flags",
                });
            }
        }
        let key = std::str::from_utf8(&frame[104..])
            .map_err(|_| RecordDecodeError::Corrupt {
                declared_len: Some(record_len),
                reason: "AWRE key is not valid UTF-8",
            })?
            .to_string();

        Ok((
            Self {
                kind,
                op_flags,
                bucket_id,
                epoch,
                seq,
                volume_id_hint,
                needle_offset_hint,
                needle_total_len,
                created_at_ns,
                target_seq_or_version,
                etag_hi,
                etag_lo,
                logical_size,
                frame_digest,
                needle_flags,
                key,
            },
            record_len,
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordDecodeError {
    Truncated,
    Corrupt {
        declared_len: Option<usize>,
        reason: &'static str,
    },
}

/// 76-byte 2-slot atomic partition checkpoint (`repl_meta.0` / `repl_meta.1`, `AWRM`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplMeta {
    pub generation: u64,
    pub data_gen: u64,
    pub partition_id: u32,
    pub max_seen_epoch: u64,
    pub applied_seq: u64,
    pub min_retained_seq: u64,
    pub active_rlog_seg: u32,
    pub active_volume_id: u32,
    pub state_digest: u64,
}

impl ReplMeta {
    pub fn initial(partition_id: u32, initial_digest: u64) -> Self {
        Self {
            generation: 0,
            data_gen: 1,
            partition_id,
            max_seen_epoch: 0,
            applied_seq: 0,
            min_retained_seq: 1,
            active_rlog_seg: 1,
            active_volume_id: 1,
            state_digest: initial_digest,
        }
    }

    pub fn encode(&self) -> [u8; REPL_META_LEN] {
        let mut buf = [0u8; REPL_META_LEN];
        buf[0..4].copy_from_slice(&REPL_META_MAGIC);
        buf[4..6].copy_from_slice(&REPL_META_VERSION.to_le_bytes());
        buf[6..8].copy_from_slice(&0u16.to_le_bytes());
        buf[8..16].copy_from_slice(&self.generation.to_le_bytes());
        buf[16..24].copy_from_slice(&self.data_gen.to_le_bytes());
        buf[24..28].copy_from_slice(&self.partition_id.to_le_bytes());
        buf[28..36].copy_from_slice(&self.max_seen_epoch.to_le_bytes());
        buf[36..44].copy_from_slice(&self.applied_seq.to_le_bytes());
        buf[44..52].copy_from_slice(&self.min_retained_seq.to_le_bytes());
        buf[52..56].copy_from_slice(&self.active_rlog_seg.to_le_bytes());
        buf[56..60].copy_from_slice(&self.active_volume_id.to_le_bytes());
        buf[60..68].copy_from_slice(&self.state_digest.to_le_bytes());
        buf[68..72].copy_from_slice(&0u32.to_le_bytes());
        let crc = crc32c::crc32c(&buf[0..72]);
        buf[72..76].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode(buf: &[u8]) -> Option<Self> {
        if buf.len() != REPL_META_LEN {
            return None;
        }
        if buf[0..4] != REPL_META_MAGIC {
            return None;
        }
        let version = u16::from_le_bytes([buf[4], buf[5]]);
        let flags = u16::from_le_bytes([buf[6], buf[7]]);
        if version != REPL_META_VERSION || flags != 0 {
            return None;
        }
        let reserved = u32::from_le_bytes(buf[68..72].try_into().unwrap());
        if reserved != 0 {
            return None;
        }
        let stored_crc = u32::from_le_bytes(buf[72..76].try_into().unwrap());
        if crc32c::crc32c(&buf[0..72]) != stored_crc {
            return None;
        }
        let data_gen = u64::from_le_bytes(buf[16..24].try_into().unwrap());
        if data_gen == 0 {
            return None;
        }
        Some(Self {
            generation: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            data_gen,
            partition_id: u32::from_le_bytes(buf[24..28].try_into().unwrap()),
            max_seen_epoch: u64::from_le_bytes(buf[28..36].try_into().unwrap()),
            applied_seq: u64::from_le_bytes(buf[36..44].try_into().unwrap()),
            min_retained_seq: u64::from_le_bytes(buf[44..52].try_into().unwrap()),
            active_rlog_seg: u32::from_le_bytes(buf[52..56].try_into().unwrap()),
            active_volume_id: u32::from_le_bytes(buf[56..60].try_into().unwrap()),
            state_digest: u64::from_le_bytes(buf[60..68].try_into().unwrap()),
        })
    }
}

pub fn repl_meta_slot_path(part_dir: &Path, slot: usize) -> PathBuf {
    part_dir.join(format!("repl_meta.{}", slot & 1))
}

pub fn gen_dir_path(part_dir: &Path, data_gen: u64) -> PathBuf {
    part_dir.join(format!("gen_{:08}", data_gen))
}

pub fn rlog_segment_path(gen_dir: &Path, segment_id: u32) -> PathBuf {
    gen_dir.join(format!("repl_{:08}.rlog", segment_id))
}

pub fn rolled_back_path(gen_dir: &Path) -> PathBuf {
    gen_dir.join("rolled_back.bin")
}

/// Read both `repl_meta.{0,1}` slots and select the valid slot with the highest `generation`.
pub fn read_repl_meta<Fs: VolFs>(
    fs: &Fs,
    part_dir: &Path,
    expected_partition: u32,
) -> io::Result<Option<(usize, ReplMeta)>> {
    let mut best: Option<(usize, ReplMeta)> = None;
    for slot in 0..2usize {
        let p = repl_meta_slot_path(part_dir, slot);
        if !fs.exists(&p) {
            continue;
        }
        let f = fs.open(&p, FileKind::Segment, false)?;
        let len = f.len()?;
        if len != REPL_META_LEN as u64 {
            continue;
        }
        let mut buf = [0u8; REPL_META_LEN];
        f.read_at(0, &mut buf)?;
        if let Some(meta) = ReplMeta::decode(&buf) {
            if meta.partition_id != expected_partition {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "repl_meta.{slot} partition_id {} != expected {expected_partition}",
                        meta.partition_id
                    ),
                ));
            }
            if best.is_none_or(|(_, cur)| meta.generation > cur.generation) {
                best = Some((slot, meta));
            }
        }
    }
    Ok(best)
}

/// Write an updated checkpoint to the alternate `repl_meta` slot (`slot ^ 1`), incrementing `generation`.
pub fn write_repl_meta_next_slot<Fs: VolFs>(
    fs: &Fs,
    part_dir: &Path,
    current_slot: Option<usize>,
    meta: &mut ReplMeta,
    sync: bool,
) -> io::Result<usize> {
    fs.create_dir_all(part_dir)?;
    let next_slot = match current_slot {
        Some(s) => (s + 1) & 1,
        None => 0,
    };
    meta.generation = meta.generation.saturating_add(1);
    let bytes = meta.encode();
    let path = repl_meta_slot_path(part_dir, next_slot);
    let f = fs.open(&path, FileKind::Segment, true)?;
    f.set_len(0)?;
    f.write_at(0, &bytes)?;
    if sync {
        f.sync_all()?;
        fs.sync_dir(part_dir)?;
    }
    Ok(next_slot)
}

/// Append-only CRC-protected rollback-offset set (`rolled_back.bin`, 20 bytes per record).
#[derive(Debug, Default, Clone)]
pub struct RolledBackSet {
    offsets: HashSet<(u32, u64)>,
}

impl RolledBackSet {
    pub fn contains(&self, volume_id: u32, needle_offset: u64) -> bool {
        self.offsets.contains(&(volume_id, needle_offset))
    }

    pub fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }

    pub fn len(&self) -> usize {
        self.offsets.len()
    }

    pub fn iter(&self) -> impl Iterator<Item = &(u32, u64)> {
        self.offsets.iter()
    }

    pub fn encode_entry(volume_id: u32, needle_offset: u64) -> [u8; ROLLBACK_RECORD_LEN] {
        let mut buf = [0u8; ROLLBACK_RECORD_LEN];
        buf[0..4].copy_from_slice(&ROLLBACK_REC_MAGIC);
        buf[4..8].copy_from_slice(&volume_id.to_le_bytes());
        buf[8..16].copy_from_slice(&needle_offset.to_le_bytes());
        let crc = crc32c::crc32c(&buf[0..16]);
        buf[16..20].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    fn decode_entry(buf: &[u8]) -> Option<(u32, u64)> {
        if buf.len() != ROLLBACK_RECORD_LEN || buf[0..4] != ROLLBACK_REC_MAGIC {
            return None;
        }
        let stored_crc = u32::from_le_bytes(buf[16..20].try_into().unwrap());
        if crc32c::crc32c(&buf[0..16]) != stored_crc {
            return None;
        }
        let vid = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        let off = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        Some((vid, off))
    }

    /// Load `rolled_back.bin` from `gen_dir`, truncating a torn trailing record with WARN
    /// and failing closed on any mid-file CRC/magic corruption.
    pub fn load<Fs: VolFs>(fs: &Fs, gen_dir: &Path) -> io::Result<Self> {
        let path = rolled_back_path(gen_dir);
        if !fs.exists(&path) {
            return Ok(Self::default());
        }
        let f = fs.open(&path, FileKind::Journal, false)?;
        let len = f.len()? as usize;
        if len == 0 {
            return Ok(Self::default());
        }
        let mut buf = vec![0u8; len];
        f.read_at(0, &mut buf)?;

        let mut offsets = HashSet::new();
        let mut pos = 0usize;
        while pos < len {
            let rem = len - pos;
            if rem < ROLLBACK_RECORD_LEN {
                tracing::warn!(
                    path = %path.display(),
                    truncated_at = pos,
                    raw_len = len,
                    "truncating torn trailing record in rolled_back.bin"
                );
                f.set_len(pos as u64)?;
                f.sync_all()?;
                break;
            }
            match Self::decode_entry(&buf[pos..pos + ROLLBACK_RECORD_LEN]) {
                Some(pair) => {
                    offsets.insert(pair);
                    pos += ROLLBACK_RECORD_LEN;
                }
                None => {
                    if pos + ROLLBACK_RECORD_LEN == len {
                        tracing::warn!(
                            path = %path.display(),
                            truncated_at = pos,
                            raw_len = len,
                            "truncating corrupt trailing record in rolled_back.bin"
                        );
                        f.set_len(pos as u64)?;
                        f.sync_all()?;
                        break;
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("corrupt mid-file record in {} at offset {pos}", path.display()),
                    ));
                }
            }
        }
        Ok(Self { offsets })
    }

    /// Append one `(volume_id, needle_offset)` pair to `rolled_back.bin` durably.
    pub fn record<Fs: VolFs>(
        &mut self,
        fs: &Fs,
        gen_dir: &Path,
        volume_id: u32,
        needle_offset: u64,
        sync: bool,
    ) -> io::Result<()> {
        if !self.offsets.insert((volume_id, needle_offset)) {
            return Ok(());
        }
        let path = rolled_back_path(gen_dir);
        let f = fs.open(&path, FileKind::Journal, true)?;
        let end = f.len()?;
        let rec = Self::encode_entry(volume_id, needle_offset);
        f.write_at(end, &rec)?;
        if sync {
            f.sync_all()?;
            fs.sync_dir(gen_dir)?;
        }
        Ok(())
    }

    /// Remove entries belonging to unlinked `volume_id`, atomically rewriting `rolled_back.bin`.
    pub fn prune_volume<Fs: VolFs>(
        &mut self,
        fs: &Fs,
        gen_dir: &Path,
        volume_id: u32,
    ) -> io::Result<()> {
        let before = self.offsets.len();
        self.offsets.retain(|&(vid, _)| vid != volume_id);
        if self.offsets.len() == before {
            return Ok(());
        }
        let path = rolled_back_path(gen_dir);
        let tmp = gen_dir.join("rolled_back.bin.tmp");
        let mut sorted: Vec<(u32, u64)> = self.offsets.iter().copied().collect();
        sorted.sort_unstable();
        let mut data = Vec::with_capacity(sorted.len() * ROLLBACK_RECORD_LEN);
        for (vid, off) in sorted {
            data.extend_from_slice(&Self::encode_entry(vid, off));
        }
        let f = fs.open(&tmp, FileKind::Journal, true)?;
        f.set_len(0)?;
        if !data.is_empty() {
            f.write_at(0, &data)?;
        }
        f.sync_all()?;
        drop(f);
        fs.rename(&tmp, &path)?;
        fs.sync_dir(gen_dir)?;
        Ok(())
    }
}

/// Summary of one retained `.rlog` segment on disk.
#[derive(Debug, Clone)]
pub struct SegmentSummary {
    pub segment_id: u32,
    pub base_seq: u64,
    pub max_seq: u64,
    pub record_count: usize,
    pub file_bytes: u64,
    pub max_volume_id_hint: u32,
}

/// Bounded binary `.rlog` segment manager for one partition incarnation (`gen_<data_gen>/`).
pub struct RlogStore<Fs: VolFs = DiskFs> {
    fs: Arc<Fs>,
    gen_dir: PathBuf,
    partition_id: u32,
    cfg: RlogConfig,
    segments: BTreeMap<u32, SegmentSummary>,
    active_seg_id: u32,
    active_file: Arc<Fs::File>,
    active_offset: u64,
    active_records: usize,
    /// In-memory zero-payload tail ring for O(1) duplicate digest verification & tail shipping.
    records: Vec<RlogRecord>,
}

impl<Fs: VolFs> std::fmt::Debug for RlogStore<Fs> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RlogStore")
            .field("gen_dir", &self.gen_dir)
            .field("partition_id", &self.partition_id)
            .field("active_seg_id", &self.active_seg_id)
            .field("segments", &self.segments.len())
            .field("records", &self.records.len())
            .finish()
    }
}

pub fn parse_rlog_segment_id(path: &Path) -> Option<u32> {
    let name = path.file_name()?.to_str()?;
    let rest = name.strip_prefix("repl_")?.strip_suffix(".rlog")?;
    rest.parse::<u32>().ok().filter(|&id| id > 0)
}

impl<Fs: VolFs> RlogStore<Fs> {
    /// Open or initialize the `.rlog` store inside `gen_dir`, scanning and validating all retained
    /// segments. Truncates a torn final record in the active segment (WARN); fails closed on any
    /// mid-segment corruption or corrupt rotated segment.
    pub fn open(
        fs: Arc<Fs>,
        gen_dir: PathBuf,
        partition_id: u32,
        min_retained_seq: u64,
        cfg: RlogConfig,
    ) -> io::Result<Self> {
        fs.create_dir_all(&gen_dir)?;
        let mut seg_ids: Vec<u32> = fs
            .list(&gen_dir)?
            .into_iter()
            .filter_map(|p| parse_rlog_segment_id(&p))
            .collect();
        seg_ids.sort_unstable();
        seg_ids.dedup();

        if seg_ids.is_empty() {
            let seg_id = 1u32;
            let file = Self::create_segment_file(&*fs, &gen_dir, partition_id, seg_id, 0)?;
            let mut segments = BTreeMap::new();
            segments.insert(
                seg_id,
                SegmentSummary {
                    segment_id: seg_id,
                    base_seq: 0,
                    max_seq: 0,
                    record_count: 0,
                    file_bytes: RLOG_HEADER_LEN as u64,
                    max_volume_id_hint: 0,
                },
            );
            return Ok(Self {
                fs,
                gen_dir,
                partition_id,
                cfg,
                segments,
                active_seg_id: seg_id,
                active_file: file,
                active_offset: RLOG_HEADER_LEN as u64,
                active_records: 0,
                records: Vec::new(),
            });
        }

        let highest_seg_id = *seg_ids.last().unwrap();
        let mut segments = BTreeMap::new();
        let mut all_records = Vec::new();
        let mut active_file_opt: Option<Arc<Fs::File>> = None;
        let mut active_offset = RLOG_HEADER_LEN as u64;
        let mut active_records = 0usize;

        for seg_id in seg_ids {
            let is_active = seg_id == highest_seg_id;
            let path = rlog_segment_path(&gen_dir, seg_id);
            let file = fs.open(&path, FileKind::Journal, false)?;
            let raw_len = file.len()? as usize;
            if raw_len < RLOG_HEADER_LEN {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "corrupt AWRL segment {} (len {} < {RLOG_HEADER_LEN})",
                        path.display(),
                        raw_len
                    ),
                ));
            }
            let mut data = vec![0u8; raw_len];
            file.read_at(0, &mut data)?;
            let hdr = RlogSegmentHeader::decode(&data[..RLOG_HEADER_LEN], partition_id)?;
            if hdr.segment_id != seg_id {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "AWRL segment_id mismatch in {}: header {} != filename {seg_id}",
                        path.display(),
                        hdr.segment_id
                    ),
                ));
            }

            let mut pos = RLOG_HEADER_LEN;
            let mut seg_max_seq = hdr.base_seq;
            let mut seg_base_seq = hdr.base_seq;
            let mut seg_rec_count = 0usize;
            let mut seg_max_vid = 0u32;

            while pos < raw_len {
                match RlogRecord::decode(&data[pos..]) {
                    Ok((rec, consumed)) => {
                        if seg_base_seq == 0 && rec.seq > 0 {
                            seg_base_seq = rec.seq;
                        }
                        if rec.seq > seg_max_seq {
                            seg_max_seq = rec.seq;
                        }
                        if rec.volume_id_hint > seg_max_vid {
                            seg_max_vid = rec.volume_id_hint;
                        }
                        seg_rec_count += 1;
                        if rec.kind == ReplRecordKind::Rollback && rec.target_seq_or_version > 0 {
                            let target = rec.target_seq_or_version;
                            all_records.retain(|r: &RlogRecord| !(r.kind.is_object_op() && r.seq == target));
                        }
                        if rec.seq >= min_retained_seq || !rec.kind.is_object_op() {
                            all_records.push(rec);
                        }
                        pos += consumed;
                    }
                    Err(RecordDecodeError::Truncated) => {
                        if is_active {
                            tracing::warn!(
                                path = %path.display(),
                                truncated_at = pos,
                                raw_len,
                                "truncating torn final record in active AWRL segment"
                            );
                            file.set_len(pos as u64)?;
                            file.sync_all()?;
                            break;
                        }
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "truncated record in rotated AWRL segment {} at offset {pos}",
                                path.display()
                            ),
                        ));
                    }
                    Err(RecordDecodeError::Corrupt {
                        declared_len,
                        reason,
                    }) => {
                        // A corrupt record at the very end of the active segment (no trailing bytes
                        // beyond one record frame AND no subsequent valid record header) is treated
                        // as a torn final append; corruption anywhere earlier in the active segment
                        // or in any rotated segment fails closed.
                        let has_subsequent_record = data
                            .get(pos + 4..)
                            .map(|tail| {
                                tail.windows(4)
                                    .enumerate()
                                    .any(|(off, w)| {
                                        w == b"AWRE"
                                            && RlogRecord::decode(&data[pos + 4 + off..]).is_ok()
                                    })
                            })
                            .unwrap_or(false);
                        let is_final_tail_record = is_active
                            && !has_subsequent_record
                            && match declared_len {
                                Some(dlen) => pos + dlen >= raw_len,
                                None => raw_len - pos <= RLOG_MAX_RECORD_LEN,
                            };
                        if is_final_tail_record {
                            tracing::warn!(
                                path = %path.display(),
                                truncated_at = pos,
                                raw_len,
                                reason,
                                "truncating corrupt final record in active AWRL segment"
                            );
                            file.set_len(pos as u64)?;
                            file.sync_all()?;
                            break;
                        }
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "corrupt mid-segment AWRL record in {} at offset {pos}: {reason}",
                                path.display()
                            ),
                        ));
                    }
                }
            }

            segments.insert(
                seg_id,
                SegmentSummary {
                    segment_id: seg_id,
                    base_seq: seg_base_seq,
                    max_seq: seg_max_seq,
                    record_count: seg_rec_count,
                    file_bytes: pos as u64,
                    max_volume_id_hint: seg_max_vid,
                },
            );
            if is_active {
                active_file_opt = Some(file);
                active_offset = pos as u64;
                active_records = seg_rec_count;
            }
        }

        let active_file = active_file_opt.expect("non-empty seg_ids always sets active_file");
        Ok(Self {
            fs,
            gen_dir,
            partition_id,
            cfg,
            segments,
            active_seg_id: highest_seg_id,
            active_file,
            active_offset,
            active_records,
            records: all_records,
        })
    }

    fn create_segment_file(
        fs: &Fs,
        gen_dir: &Path,
        partition_id: u32,
        segment_id: u32,
        base_seq: u64,
    ) -> io::Result<Arc<Fs::File>> {
        let path = rlog_segment_path(gen_dir, segment_id);
        let file = fs.open(&path, FileKind::Journal, true)?;
        let hdr = RlogSegmentHeader {
            version: RLOG_VERSION,
            flags: 0,
            partition_id,
            segment_id,
            base_seq,
        };
        let bytes = hdr.encode();
        file.set_len(0)?;
        file.write_at(0, &bytes)?;
        file.sync_all()?;
        fs.sync_dir(gen_dir)?;
        Ok(file)
    }

    pub fn active_segment_id(&self) -> u32 {
        self.active_seg_id
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    pub fn segments(&self) -> &BTreeMap<u32, SegmentSummary> {
        &self.segments
    }

    pub fn records(&self) -> &[RlogRecord] {
        &self.records
    }

    pub fn config(&self) -> RlogConfig {
        self.cfg
    }

    /// Append one record, rotating to a new segment when `max_segment_bytes` or
    /// `max_records_per_segment` is reached.
    pub fn append(&mut self, rec: RlogRecord, sync: bool) -> io::Result<()> {
        let encoded = rec.encode()?;
        let need_rotate = self.active_records > 0
            && (self.active_offset.saturating_add(encoded.len() as u64) > self.cfg.max_segment_bytes
                || self.active_records >= self.cfg.max_records_per_segment);

        if need_rotate {
            if sync {
                self.active_file.sync_all()?;
            }
            let next_id = self.active_seg_id.checked_add(1).ok_or_else(|| {
                io::Error::other("rlog segment_id overflow")
            })?;
            let next_file = Self::create_segment_file(
                &*self.fs,
                &self.gen_dir,
                self.partition_id,
                next_id,
                rec.seq,
            )?;
            self.active_seg_id = next_id;
            self.active_file = next_file;
            self.active_offset = RLOG_HEADER_LEN as u64;
            self.active_records = 0;
            self.segments.insert(
                next_id,
                SegmentSummary {
                    segment_id: next_id,
                    base_seq: rec.seq,
                    max_seq: rec.seq,
                    record_count: 0,
                    file_bytes: RLOG_HEADER_LEN as u64,
                    max_volume_id_hint: 0,
                },
            );
        }

        self.active_file.write_at(self.active_offset, &encoded)?;
        if sync {
            self.active_file.sync_data()?;
        }
        self.active_offset += encoded.len() as u64;
        self.active_records += 1;

        if let Some(summary) = self.segments.get_mut(&self.active_seg_id) {
            if summary.base_seq == 0 && rec.seq > 0 {
                summary.base_seq = rec.seq;
            }
            if rec.seq > summary.max_seq {
                summary.max_seq = rec.seq;
            }
            if rec.volume_id_hint > summary.max_volume_id_hint {
                summary.max_volume_id_hint = rec.volume_id_hint;
            }
            summary.record_count = self.active_records;
            summary.file_bytes = self.active_offset;
        }
        if rec.kind == ReplRecordKind::Rollback && rec.target_seq_or_version > 0 {
            let target = rec.target_seq_or_version;
            self.records
                .retain(|r| !(r.kind.is_object_op() && r.seq == target));
        }
        self.records.push(rec);
        Ok(())
    }

    /// Compute which oldest `.rlog` segments may be pruned while honoring `max_segments` and any
    /// active transfer `pinned_min_seq` (up to `pinned_hard_cap_segments`).
    ///
    /// Returns `(segments_to_unlink, new_min_retained_seq, cap_exceeded)`.
    /// The caller MUST sync `repl_meta.{0,1}` with `new_min_retained_seq` BEFORE calling
    /// [`Self::finish_prune`] so a crash never leaves `min_retained_seq` pointing at unlinked logs.
    pub fn plan_prune(
        &self,
        current_min_retained_seq: u64,
        pinned_min_seq: Option<u64>,
    ) -> (Vec<u32>, u64, bool) {
        let total = self.segments.len();
        if total <= self.cfg.max_segments {
            return (Vec::new(), current_min_retained_seq, false);
        }
        let hard_cap = self.cfg.pinned_hard_cap_segments();
        let cap_exceeded = pinned_min_seq.is_some() && total > hard_cap;
        let effective_pin = if cap_exceeded { None } else { pinned_min_seq };

        let excess = total.saturating_sub(self.cfg.max_segments);
        let mut to_unlink = Vec::new();
        let mut new_min_seq = current_min_retained_seq;

        for (&seg_id, summary) in &self.segments {
            if to_unlink.len() >= excess || seg_id == self.active_seg_id {
                break;
            }
            if let Some(pin) = effective_pin {
                // Keep any segment that may hold records at or after `pin`.
                if summary.max_seq >= pin {
                    break;
                }
            }
            to_unlink.push(seg_id);
            if summary.max_seq > 0 {
                new_min_seq = new_min_seq.max(summary.max_seq.saturating_add(1));
            }
        }
        (to_unlink, new_min_seq, cap_exceeded)
    }

    /// Unlink previously planned `.rlog` segments AFTER `repl_meta.{0,1}` has synced `new_min_retained_seq`.
    pub fn finish_prune(&mut self, seg_ids: &[u32], new_min_retained_seq: u64) -> io::Result<()> {
        for &seg_id in seg_ids {
            if seg_id == self.active_seg_id {
                continue;
            }
            let path = rlog_segment_path(&self.gen_dir, seg_id);
            if self.fs.exists(&path) {
                self.fs.remove(&path)?;
            }
            self.segments.remove(&seg_id);
        }
        if !seg_ids.is_empty() {
            self.fs.sync_dir(&self.gen_dir)?;
            self.records
                .retain(|r| !r.kind.is_object_op() || r.seq >= new_min_retained_seq);
        }
        Ok(())
    }

    /// Find the highest `.rlog` `seq` whose advisory `volume_id_hint == old_vid` (used by compaction
    /// to advance `min_retained_seq` before unlinking a compacted volume).
    pub fn max_seq_referencing_volume(&self, old_vid: u32) -> Option<u64> {
        self.records
            .iter()
            .filter(|r| r.volume_id_hint == old_vid && r.seq > 0)
            .map(|r| r.seq)
            .max()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta_index::FLAG_ACTIVE;
    use crate::sim::SimFs;

    fn sample_put_record(seq: u64, key: &str) -> RlogRecord {
        let flags = FLAG_ACTIVE;
        RlogRecord {
            kind: ReplRecordKind::Put,
            op_flags: op_flags_from_needle_flags(flags),
            bucket_id: 1,
            epoch: 1,
            seq,
            volume_id_hint: 1,
            needle_offset_hint: 4096 * seq,
            needle_total_len: 4096,
            created_at_ns: 1_700_000_000_000 + seq,
            target_seq_or_version: 0,
            etag_hi: 0x1111_2222_3333_4444,
            etag_lo: 0x5555_6666_7777_8888,
            logical_size: 128,
            frame_digest: 0xDEAD_BEEF_0000_0000 | seq,
            needle_flags: flags,
            key: key.to_string(),
        }
    }

    #[test]
    fn torn_tail_truncates_and_recovers() {
        let fs = Arc::new(SimFs::new());
        let gen_dir = PathBuf::from("/p0000/gen_00000001");
        let cfg = RlogConfig::default();

        {
            let mut store = RlogStore::open(Arc::clone(&fs), gen_dir.clone(), 0, 1, cfg).unwrap();
            store.append(sample_put_record(1, "alpha"), true).unwrap();
            store.append(sample_put_record(2, "beta"), true).unwrap();
            store.append(sample_put_record(3, "gamma"), true).unwrap();
        }

        // Simulate a torn final record appended partially at the tail of repl_00000001.rlog.
        let seg_path = rlog_segment_path(&gen_dir, 1);
        let f = fs.open(&seg_path, FileKind::Journal, false).unwrap();
        let valid_len = f.len().unwrap();
        let partial = &sample_put_record(4, "torn-key").encode().unwrap()[..45];
        f.write_at(valid_len, partial).unwrap();
        f.sync_all().unwrap();
        assert_eq!(f.len().unwrap(), valid_len + 45);

        // Reopen must truncate back to valid_len and recover records 1..=3 cleanly.
        let reopened = RlogStore::open(Arc::clone(&fs), gen_dir.clone(), 0, 1, cfg).unwrap();
        assert_eq!(reopened.records().len(), 3);
        assert_eq!(reopened.records()[2].seq, 3);
        assert_eq!(reopened.records()[2].key, "gamma");
        assert_eq!(f.len().unwrap(), valid_len);
    }

    #[test]
    fn mid_segment_corrupt_fails_boot_closed() {
        let fs = Arc::new(SimFs::new());
        let gen_dir = PathBuf::from("/p0000/gen_00000001");
        let cfg = RlogConfig::default();

        {
            let mut store = RlogStore::open(Arc::clone(&fs), gen_dir.clone(), 0, 1, cfg).unwrap();
            store.append(sample_put_record(1, "first"), true).unwrap();
            store.append(sample_put_record(2, "second"), true).unwrap();
            store.append(sample_put_record(3, "third"), true).unwrap();
        }

        // Flip a byte inside record #1 (strictly before record #2 and #3).
        let seg_path = rlog_segment_path(&gen_dir, 1);
        let f = fs.open(&seg_path, FileKind::Journal, false).unwrap();
        let mut b = [0u8; 1];
        f.read_at((RLOG_HEADER_LEN + 20) as u64, &mut b).unwrap();
        b[0] ^= 0xFF;
        f.write_at((RLOG_HEADER_LEN + 20) as u64, &b).unwrap();
        f.sync_all().unwrap();

        let err = RlogStore::open(Arc::clone(&fs), gen_dir, 0, 1, cfg)
            .expect_err("mid-segment corruption must fail boot closed");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("mid-segment"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn op_flags_needle_flags_mismatch_rejected_fail_closed() {
        let mut rec = sample_put_record(1, "k");
        let mut raw = rec.encode().unwrap();
        // Tamper op_flags without updating needle_flags, then recompute CRC32C to verify semantic check.
        raw[13] = OP_FLAG_VERSIONED;
        let crc = crc32c::crc32c(&raw[12..]);
        raw[8..12].copy_from_slice(&crc.to_le_bytes());
        let err = RlogRecord::decode(&raw).expect_err("mismatched op_flags must fail decode");
        assert_eq!(
            err,
            RecordDecodeError::Corrupt {
                declared_len: Some(raw.len()),
                reason: "AWRE op_flags disagrees with needle_flags",
            }
        );

        rec.op_flags = OP_FLAG_VERSIONED;
        let enc_err = rec.encode().expect_err("encode must reject mismatched op_flags");
        assert_eq!(enc_err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn rlog_rotation_pruning_and_transfer_pin_cap() {
        let fs = Arc::new(SimFs::new());
        let gen_dir = PathBuf::from("/p0000/gen_00000001");
        let cfg = RlogConfig {
            max_segment_bytes: 512,
            max_records_per_segment: 2,
            max_segments: 2,
        };
        let mut store = RlogStore::open(Arc::clone(&fs), gen_dir.clone(), 0, 1, cfg).unwrap();
        for seq in 1..=8u64 {
            store
                .append(sample_put_record(seq, &format!("key-{seq}")), true)
                .unwrap();
        }
        assert_eq!(store.segment_count(), 4);

        // Pinning at seq=2 prevents pruning segments 1..=3 until hard cap (2 * 2 = 4) is exceeded.
        let (to_unlink_pinned, _, cap_exceeded) = store.plan_prune(1, Some(2));
        assert!(to_unlink_pinned.is_empty());
        assert!(!cap_exceeded);

        // Pushing one more segment (5 > hard_cap 4) triggers CapExceeded!
        store.append(sample_put_record(9, "key-9"), true).unwrap();
        assert_eq!(store.segment_count(), 5);
        let (to_unlink, new_min, cap_exceeded) = store.plan_prune(1, Some(2));
        assert!(cap_exceeded);
        assert_eq!(to_unlink, vec![1, 2, 3]);
        assert_eq!(new_min, 7);

        store.finish_prune(&to_unlink, new_min).unwrap();
        assert_eq!(store.segment_count(), 2);
        assert!(!fs.exists(&rlog_segment_path(&gen_dir, 1)));
        assert!(fs.exists(&rlog_segment_path(&gen_dir, 4)));
        assert!(fs.exists(&rlog_segment_path(&gen_dir, 5)));
    }

    #[test]
    fn repl_meta_two_slot_atomic_fallback_and_rolled_back_set() {
        let fs = Arc::new(SimFs::new());
        let part_dir = PathBuf::from("/p0000");
        let gen_dir = gen_dir_path(&part_dir, 1);
        fs.create_dir_all(&gen_dir).unwrap();

        let mut meta = ReplMeta::initial(0, 0x1234);
        let s0 = write_repl_meta_next_slot(&*fs, &part_dir, None, &mut meta, true).unwrap();
        assert_eq!(s0, 0);
        assert_eq!(meta.generation, 1);

        meta.applied_seq = 5;
        let s1 = write_repl_meta_next_slot(&*fs, &part_dir, Some(s0), &mut meta, true).unwrap();
        assert_eq!(s1, 1);
        assert_eq!(meta.generation, 2);

        // Corrupt slot 1: boot must cleanly fall back to valid slot 0 (generation 1).
        let f1 = fs
            .open(&repl_meta_slot_path(&part_dir, 1), FileKind::Segment, false)
            .unwrap();
        f1.write_at(10, &[0xFF; 8]).unwrap();
        f1.sync_all().unwrap();

        let (selected_slot, recovered) = read_repl_meta(&*fs, &part_dir, 0).unwrap().unwrap();
        assert_eq!(selected_slot, 0);
        assert_eq!(recovered.generation, 1);
        assert_eq!(recovered.applied_seq, 0);

        // RolledBackSet records, reloads across torn tail, and prunes unlinked volume.
        let mut rb = RolledBackSet::default();
        rb.record(&*fs, &gen_dir, 1, 4096, true).unwrap();
        rb.record(&*fs, &gen_dir, 2, 8192, true).unwrap();
        let rb_file = fs
            .open(&rolled_back_path(&gen_dir), FileKind::Journal, false)
            .unwrap();
        let rb_len = rb_file.len().unwrap();
        rb_file.write_at(rb_len, &[0xAA; 7]).unwrap();
        rb_file.sync_all().unwrap();

        let mut rb2 = RolledBackSet::load(&*fs, &gen_dir).unwrap();
        assert!(rb2.contains(1, 4096));
        assert!(rb2.contains(2, 8192));
        rb2.prune_volume(&*fs, &gen_dir, 1).unwrap();
        let rb3 = RolledBackSet::load(&*fs, &gen_dir).unwrap();
        assert!(!rb3.contains(1, 4096));
        assert!(rb3.contains(2, 8192));
    }
}
