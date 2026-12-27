//! Per-partition `AWN3` WORM needle volume store, incarnation directory lifecycle (`gen_<G>/`),
//! O(1) incremental `state_digest`, and atomic sealed-volume catch-up (#897).
//!
//! Eliminates `p<id>.json` full-RAM payload dumps (`Owner Decision Option A, 2026-12-25`).
//! Object payloads live exclusively in unmodified format-3 `AWN3` `volume_NNNN.dat` + `.idx`
//! files managed by [`VolumeManager<Fs>`].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use xxhash_rust::xxh3::xxh3_64;

use crate::attr_updates::{key_hash_of, AttrUpdateStore};
use crate::attrs::{AttrGroup, Attrs};
use crate::clock::Clock;
use crate::cluster::rlog::{
    gen_dir_path, op_flags_from_needle_flags, read_repl_meta, rolled_back_path,
    write_repl_meta_next_slot, ReplMeta, ReplRecordKind, RlogConfig, RlogRecord, RlogStore,
    RolledBackSet,
};
use crate::cluster::types::{Epoch, PartitionId};
use crate::fsm::{
    key_step, replica_log_step, sealed_catchup_step, KeyAttrUpdate, KeyRecord, KeyState,
    KeyVersionEntry, ReplicaLogDecision, ReplicaLogEvent, ReplicaLogState, SealedCatchUpEvent,
    SealedCatchUpPhase, DIVERGED_REPLICA, REPLICATION_SEQ_GAP, STALE_EPOCH,
};
use crate::meta_index::{
    unpack_flags, AwanStorageEngine, ObjectMeta, FLAG_ATTRS, FLAG_ATTR_UPDATE, FLAG_NULL_ID,
    FLAG_TOMBSTONE, FLAG_VERSIONED, FLAG_VERSION_DELETE,
};
use crate::spill::SpillIndex;
use crate::versions::{Event as VersionEvent, Version, VersionStore};
use crate::vfile::{DiskFs, FileKind, VolFile, VolFs};
use crate::volume::{
    global_offset, split_offset, Durability, NeedleLocation, NeedleWriter, ScannedNeedle,
    VolumeError, VolumeManager, MAX_VOLUME_ID, MAX_VOLUME_SPAN,
};

/// Test-range `Attrs` tag (`FORMAT.md`: `0x8000+` reserved for tests) used ONLY when a legacy
/// `ReplicationOp` / `ClusterRequest` caller supplies a non-32-hex symbolic ETag string (e.g. `"etag-1"`).
/// Standard S3 objects never emit this tag.
pub const TAG_CLUSTER_ETAG_OVERRIDE: u16 = 0x80E1;

/// Reserved bucket ID for legacy `ReplicationOp` callers that pass pre-scoped keys without a Raft bucket ID.
/// Raft-assigned S3 bucket IDs start at `1`, so `0` never collides with any S3 bucket.
pub const LEGACY_REPL_BUCKET_ID: u16 = 0;

/// Maximum consecutive volume rollover retries on `VolumeFull` / `ENOSPC` (§6).
pub const MAX_VOLUME_ROLLOVER_RETRIES: usize = 2;

/// Maximum chunk size for `/cluster/replication/volume-chunk` (`4 MiB`).
pub const MAX_SEALED_CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// Maximum idle lifetime of an in-flight volume-transfer pin (§4.1: `10 min`).
pub const TRANSFER_PIN_IDLE_LEASE: Duration = Duration::from_secs(600);

/// File kind for `/cluster/replication/volume-chunk`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum SealedFileKind {
    Dat,
    Idx,
    RolledBack,
}

impl SealedFileKind {
    pub fn to_code(self) -> u8 {
        match self {
            Self::Dat => 1,
            Self::Idx => 2,
            Self::RolledBack => 3,
        }
    }

    pub fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::Dat),
            2 => Some(Self::Idx),
            3 => Some(Self::RolledBack),
            _ => None,
        }
    }
}

/// Manifest descriptor for one sealed `AWN3` volume pair (`volume_NNNN.dat` + `.idx`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SealedVolumeDescriptor {
    pub volume_id: u32,
    pub dat_len: u64,
    pub dat_sha256: String,
    pub idx_len: u64,
    pub idx_sha256: String,
}

/// Compact metadata header returned in paginated `/cluster/replication/status` responses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplTailHeader {
    pub kind: u8,
    pub op_flags: u8,
    pub bucket_id: u16,
    pub epoch: u64,
    pub seq: u64,
    pub created_at_ns: u64,
    pub target_seq_or_version: u64,
    pub etag_hi: u64,
    pub etag_lo: u64,
    pub logical_size: u64,
    pub frame_digest: u64,
    pub needle_flags: u16,
    pub key: String,
}

impl From<&RlogRecord> for ReplTailHeader {
    fn from(r: &RlogRecord) -> Self {
        Self {
            kind: r.kind as u8,
            op_flags: r.op_flags,
            bucket_id: r.bucket_id,
            epoch: r.epoch,
            seq: r.seq,
            created_at_ns: r.created_at_ns,
            target_seq_or_version: r.target_seq_or_version,
            etag_hi: r.etag_hi,
            etag_lo: r.etag_lo,
            logical_size: r.logical_size,
            frame_digest: r.frame_digest,
            needle_flags: r.needle_flags,
            key: r.key.clone(),
        }
    }
}

/// Configuration for opening a [`PartitionStore`].
#[derive(Debug, Clone)]
pub struct PartitionStoreConfig {
    pub rlog: RlogConfig,
    /// Per-volume span ceiling (defaults to `MAX_VOLUME_SPAN = 32 GiB`).
    pub volume_max_span: u64,
    /// Hot in-memory SoA table object cap per partition (spills to `meta/` past this on disk).
    pub hot_objects_cap: usize,
    /// Initial key arena capacity per partition.
    pub key_arena_bytes: usize,
    /// SpillIndex memtable/filter cache budget per partition (`None` disables SpillIndex).
    pub spill_cache_bytes: Option<usize>,
}

impl Default for PartitionStoreConfig {
    fn default() -> Self {
        Self {
            rlog: RlogConfig::default(),
            volume_max_span: MAX_VOLUME_SPAN,
            hot_objects_cap: 1024,
            key_arena_bytes: 32 * 1024,
            spill_cache_bytes: None,
        }
    }
}

impl PartitionStoreConfig {
    /// Partition budget derived from server `--memory-budget` and partition count.
    pub fn for_budget(memory_budget_bytes: usize, num_partitions: usize, enable_spill: bool) -> Self {
        let parts = num_partitions.max(1);
        let per_part = (memory_budget_bytes / 4) / parts;
        let hot_objects_cap = (per_part / 256).clamp(64, 65_536);
        let key_arena_bytes = (hot_objects_cap * 32).clamp(4096, 4 * 1024 * 1024);
        let spill_cache_bytes = if enable_spill {
            Some(per_part.clamp(256 * 1024, 4 * 1024 * 1024))
        } else {
            None
        };
        Self {
            rlog: RlogConfig::from_env().unwrap_or_default(),
            volume_max_span: MAX_VOLUME_SPAN,
            hot_objects_cap,
            key_arena_bytes,
            spill_cache_bytes,
        }
    }
}

/// Deterministic `frame_digest` defined in spec §4.3 item 1.
#[allow(clippy::too_many_arguments)]
pub fn compute_frame_digest(
    op_kind: u8,
    bucket_id: u16,
    key: &str,
    needle_flags: u16,
    created_at_ns: u64,
    target_version_id: u64,
    etag_hi: u64,
    etag_lo: u64,
    logical_size: u64,
    payload_crc32c: u32,
    attrs_crc32c: u32,
) -> u64 {
    let key_bytes = key.as_bytes();
    let mut buf = Vec::with_capacity(61 + key_bytes.len());
    buf.push(op_kind);
    buf.extend_from_slice(&bucket_id.to_le_bytes());
    buf.extend_from_slice(&(key_bytes.len() as u16).to_le_bytes());
    buf.extend_from_slice(key_bytes);
    buf.extend_from_slice(&needle_flags.to_le_bytes());
    buf.extend_from_slice(&created_at_ns.to_le_bytes());
    buf.extend_from_slice(&target_version_id.to_le_bytes());
    buf.extend_from_slice(&etag_hi.to_le_bytes());
    buf.extend_from_slice(&etag_lo.to_le_bytes());
    buf.extend_from_slice(&logical_size.to_le_bytes());
    buf.extend_from_slice(&payload_crc32c.to_le_bytes());
    buf.extend_from_slice(&attrs_crc32c.to_le_bytes());
    xxh3_64(&buf)
}

/// Deterministic per-entry hash defined in spec §4.2.
#[allow(clippy::too_many_arguments)]
pub fn compute_entry_hash(
    bucket_id: u16,
    key: &str,
    version_id: u64,
    flags: u16,
    logical_size: u64,
    etag_hi: u64,
    etag_lo: u64,
    effective_attrs_crc32c: u32,
) -> u64 {
    let key_bytes = key.as_bytes();
    let mut buf = Vec::with_capacity(42 + key_bytes.len());
    buf.extend_from_slice(&bucket_id.to_le_bytes());
    buf.extend_from_slice(&(key_bytes.len() as u16).to_le_bytes());
    buf.extend_from_slice(key_bytes);
    buf.extend_from_slice(&version_id.to_le_bytes());
    buf.extend_from_slice(&flags.to_le_bytes());
    buf.extend_from_slice(&logical_size.to_le_bytes());
    buf.extend_from_slice(&etag_hi.to_le_bytes());
    buf.extend_from_slice(&etag_lo.to_le_bytes());
    buf.extend_from_slice(&effective_attrs_crc32c.to_le_bytes());
    xxh3_64(&buf)
}

/// Compute `effective_attrs_crc32c` for a canonical `Attrs` block (0 when empty).
pub fn attrs_effective_crc32c(attrs: &Attrs) -> u32 {
    if attrs.is_empty() {
        return 0;
    }
    match attrs.encode() {
        Ok(bytes) if !bytes.is_empty() => crc32c::crc32c(&bytes),
        _ => 0,
    }
}

/// O(1) incrementally maintained commutative multiset digest accumulator (§4.2).
#[derive(Debug, Default, Clone)]
pub struct StateDigestTracker {
    live_entry_count: u64,
    digest_xor: u64,
    digest_sum: u64,
    /// `(bucket_id, key_hash, version_id) -> entry_h` (`version_id = 0` for unversioned/null).
    entries: HashMap<(u16, u64, u64), u64>,
}

impl StateDigestTracker {
    pub fn upsert(&mut self, bucket_id: u16, key_hash: u64, version_id: u64, entry_h: u64) {
        if let Some(old) = self.entries.insert((bucket_id, key_hash, version_id), entry_h) {
            self.digest_xor ^= old;
            self.digest_sum = self.digest_sum.wrapping_sub(old);
        } else {
            self.live_entry_count = self.live_entry_count.saturating_add(1);
        }
        self.digest_xor ^= entry_h;
        self.digest_sum = self.digest_sum.wrapping_add(entry_h);
    }

    pub fn remove(&mut self, bucket_id: u16, key_hash: u64, version_id: u64) {
        if let Some(old) = self.entries.remove(&(bucket_id, key_hash, version_id)) {
            self.digest_xor ^= old;
            self.digest_sum = self.digest_sum.wrapping_sub(old);
            self.live_entry_count = self.live_entry_count.saturating_sub(1);
        }
    }

    pub fn live_entry_count(&self) -> u64 {
        self.live_entry_count
    }

    pub fn state_digest(&self, applied_seq: u64) -> u64 {
        let mut buf = [0u8; 32];
        buf[0..8].copy_from_slice(&applied_seq.to_le_bytes());
        buf[8..16].copy_from_slice(&self.live_entry_count.to_le_bytes());
        buf[16..24].copy_from_slice(&self.digest_xor.to_le_bytes());
        buf[24..32].copy_from_slice(&self.digest_sum.to_le_bytes());
        xxh3_64(&buf)
    }
}

/// Parse a canonical 32-hex ETag into `(etag_hi, etag_lo)`, or deterministically hash a symbolic string.
pub fn parse_or_hash_etag(etag: &str) -> (u64, u64, bool) {
    let trimmed = etag.trim_matches('"');
    if trimmed.len() == 32 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        if let (Ok(hi), Ok(lo)) = (
            u64::from_str_radix(&trimmed[0..16], 16),
            u64::from_str_radix(&trimmed[16..32], 16),
        ) {
            return (hi, lo, true);
        }
    }
    let hi = xxh3_64(trimmed.as_bytes());
    let lo = xxhash_rust::xxh3::xxh3_64_with_seed(trimmed.as_bytes(), 0x4554_4147_5345_4544);
    (hi, lo, false)
}

/// Format `(etag_hi, etag_lo)` as lowercase 32-hex MD5 string, respecting optional override tag.
pub fn format_etag(etag_hi: u64, etag_lo: u64, attrs: Option<&Attrs>) -> String {
    if let Some(a) = attrs {
        if let Some(raw) = a.get(TAG_CLUSTER_ETAG_OVERRIDE) {
            if let Ok(s) = std::str::from_utf8(raw) {
                return s.to_string();
            }
        }
    }
    format!("{etag_hi:016x}{etag_lo:016x}")
}

/// Description of one replicated needle mutation applied to a [`PartitionStore`].
#[derive(Debug, Clone)]
pub struct ReplicatedNeedleSpec {
    pub op_kind: ReplRecordKind,
    pub bucket_id: u16,
    pub key: String,
    pub needle_flags: u16,
    pub created_at_ns: u64,
    pub target_version_id: u64,
    pub etag_hi: u64,
    pub etag_lo: u64,
    pub logical_size: u64,
    pub attrs_raw: Vec<u8>,
    pub payload_crc32c: u32,
    pub frame_digest: u64,
}

impl ReplicatedNeedleSpec {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        op_kind: ReplRecordKind,
        bucket_id: u16,
        key: String,
        needle_flags: u16,
        created_at_ns: u64,
        target_version_id: u64,
        etag_hi: u64,
        etag_lo: u64,
        logical_size: u64,
        attrs_raw: Vec<u8>,
        payload_crc32c: u32,
    ) -> Self {
        let attrs_crc32c = if attrs_raw.is_empty() {
            0
        } else {
            crc32c::crc32c(&attrs_raw)
        };
        let frame_digest = compute_frame_digest(
            op_kind as u8,
            bucket_id,
            &key,
            needle_flags,
            created_at_ns,
            target_version_id,
            etag_hi,
            etag_lo,
            logical_size,
            payload_crc32c,
            attrs_crc32c,
        );
        Self {
            op_kind,
            bucket_id,
            key,
            needle_flags,
            created_at_ns,
            target_version_id,
            etag_hi,
            etag_lo,
            logical_size,
            attrs_raw,
            payload_crc32c,
            frame_digest,
        }
    }
}

/// Deferred leader needle handle: payload sectors are staged on disk, but header sector 0
/// (`NeedleWriter::finish`) is NOT written until post-quorum `CheckLeaseOnCommit` succeeds (§6).
pub struct PreparedLeaderNeedle<Fs: VolFs = DiskFs> {
    pub partition: PartitionId,
    pub epoch: Epoch,
    pub seq: u64,
    pub spec: ReplicatedNeedleSpec,
    writer: NeedleWriter<Fs>,
    /// Populated only for `0x200` `AttrUpdate` needles (`target_version_id_le8 || encoded_attrs`).
    pub attr_update_payload: Option<Vec<u8>>,
}

impl<Fs: VolFs> PreparedLeaderNeedle<Fs> {
    pub fn write_payload(&mut self, chunk: &[u8]) -> Result<(), crate::volume::VolumeError> {
        self.writer.write(chunk)
    }

    pub fn volume_id(&self) -> u32 {
        self.writer.volume().id()
    }

    pub fn offset(&self) -> u64 {
        self.writer.offset()
    }

    pub fn total_len(&self) -> u64 {
        self.writer.total_len()
    }

    pub fn crc(&self) -> u32 {
        self.writer.crc()
    }
}

/// Active transfer pin preventing compaction/pruning from deleting volumes/logs mid-transfer.
#[derive(Debug, Clone)]
struct TransferPin {
    snapshot_seq: u64,
    volume_ids: HashSet<u32>,
    last_touched: Instant,
}

/// Staged incoming sealed-volume transfer state on a follower.
#[derive(Debug)]
struct StagedTransfer {
    transfer_id: u64,
    next_data_gen: u64,
    phase: SealedCatchUpPhase,
    last_touched: Instant,
}

/// Result of reading a live object or version from a [`PartitionStore`].
#[derive(Debug, Clone)]
pub struct PartitionObjectInfo {
    pub bucket_id: u16,
    pub key: String,
    pub version_id: u64,
    pub is_null_version: bool,
    pub is_delete_marker: bool,
    pub vol_offset: u64,
    pub logical_size: u64,
    pub etag_hi: u64,
    pub etag_lo: u64,
    pub flags: u16,
    pub created_at_ns: u64,
    pub attrs: Attrs,
}

/// Result of attempting to apply a follower needle or `install-sealed`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyNeedleOutcome {
    Applied { epoch: Epoch, seq: u64 },
    Duplicate { epoch: Epoch, seq: u64 },
    StaleEpoch { current_epoch: Epoch },
    SeqGap { expected_seq: u64 },
    DivergedReplica { local_epoch: Epoch, local_seq: u64, local_digest: u64 },
}

fn parse_volume_dat_id(path: &Path) -> Option<u32> {
    let name = path.file_name()?.to_str()?;
    let rest = name.strip_prefix("volume_")?.strip_suffix(".dat")?;
    rest.parse::<u32>().ok().filter(|&id| id > 0 && id <= MAX_VOLUME_ID)
}

fn parse_gen_dir_num(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let rest = name.strip_prefix("gen_")?;
    rest.parse::<u64>().ok().filter(|&g| g > 0)
}

/// Compute SHA-256 hex digest and exact length of a `VolFile` using streaming 256 KiB reads.
pub fn file_sha256_and_len<F: VolFile>(file: &F) -> io::Result<(u64, String)> {
    let len = file.len()?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; (len as usize).min(256 * 1024)];
    let mut pos = 0u64;
    while pos < len {
        let n = ((len - pos) as usize).min(buf.len());
        file.read_at(pos, &mut buf[..n])?;
        hasher.update(&buf[..n]);
        pos += n as u64;
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok((len, hex))
}

/// Compute SHA-256 hex digest of an empty byte sequence (for absent `rolled_back.bin`).
pub fn empty_sha256_hex() -> String {
    let digest = Sha256::digest([]);
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn decode_attr_update_payload(payload: &[u8]) -> Option<(u64, Attrs)> {
    if payload.len() < 8 {
        return None;
    }
    let target_version_id = u64::from_le_bytes(payload[0..8].try_into().ok()?);
    let attrs = Attrs::decode(&payload[8..]).ok()?;
    Some((target_version_id, attrs))
}

fn ensure_engine_bucket(engine: &mut AwanStorageEngine, bucket_id: u16) {
    let b32 = u32::from(bucket_id);
    if !engine.buckets.contains_key(&b32) {
        engine.restore_bucket_in(b32, "", &format!("__part_b_{bucket_id}"));
    }
}

fn build_engine(
    cfg: &PartitionStoreConfig,
    gen_dir: &Path,
    enable_disk_spill: bool,
) -> io::Result<AwanStorageEngine> {
    let mut engine = AwanStorageEngine::new(
        cfg.hot_objects_cap.max(16),
        cfg.key_arena_bytes.max(4096),
        0,
    );
    if enable_disk_spill {
        if let Some(cache_bytes) = cfg.spill_cache_bytes {
            let spill = SpillIndex::open_with_cache_size(gen_dir, cache_bytes)
                .map_err(|e| io::Error::other(format!("open partition spill index: {e:?}")))?;
            spill
                .clear()
                .map_err(|e| io::Error::other(format!("clear partition spill index: {e:?}")))?;
            engine.attach_spill_index(spill);
        }
    }
    Ok(engine)
}

/// Replay all `AWN3` volumes in `gen_dir` (Stage 1 of boot recovery & `install-sealed` verification),
/// skipping any `(volume_id, offset)` in `rolled_back` and feeding every record through `fsm::key_step`.
struct ReplayOutput<Fs: VolFs> {
    volumes: BTreeMap<u32, Arc<VolumeManager<Fs>>>,
    active_volume_id: u32,
    engine: AwanStorageEngine,
    versions: VersionStore,
    attr_updates: AttrUpdateStore,
    digest: StateDigestTracker,
}

fn stage1_replay_volumes<Fs: VolFs>(
    fs: &Arc<Fs>,
    gen_dir: &Path,
    rolled_back: &RolledBackSet,
    cfg: &PartitionStoreConfig,
    clock: &Arc<dyn Clock>,
    enable_disk_spill: bool,
) -> io::Result<ReplayOutput<Fs>> {
    fs.create_dir_all(gen_dir)?;
    let mut vol_ids: Vec<u32> = fs
        .list(gen_dir)?
        .into_iter()
        .filter_map(|p| parse_volume_dat_id(&p))
        .collect();
    vol_ids.sort_unstable();
    vol_ids.dedup();
    if vol_ids.is_empty() {
        vol_ids.push(1);
    }

    let mut volumes = BTreeMap::new();
    for &vid in &vol_ids {
        let vm = VolumeManager::open_with(&**fs, gen_dir, vid, false, Arc::clone(clock))
            .map_err(|e| io::Error::other(format!("open AWN3 volume {vid}: {e}")))?;
        vm.set_max_span(cfg.volume_max_span);
        volumes.insert(vid, Arc::new(vm));
    }
    let active_volume_id = *vol_ids.last().unwrap();

    let mut engine = build_engine(cfg, gen_dir, enable_disk_spill)?;
    let mut versions = VersionStore::default();
    let attr_updates = AttrUpdateStore::default();
    let mut key_states: HashMap<(u16, String), KeyState> = HashMap::new();
    let mut pending_updates: Vec<(u16, String, u64, u64, u64, u64, Attrs)> = Vec::new();
    // Remember live entries' (bucket_id, key, version_id) -> (vol_offset, flags, logical_size, etag_hi, etag_lo, marker)
    // so we can compute exact effective_attrs_crc32c after folding 0x200 updates.
    #[derive(Clone)]
    struct LiveMeta {
        key: String,
        flags: u16,
        logical_size: u64,
        etag_hi: u64,
        etag_lo: u64,
        vol_offset: u64,
        marker: bool,
    }
    let mut live_entries: HashMap<(u16, u64, u64), LiveMeta> = HashMap::new();

    for (&vid, vm) in &volumes {
        let mut scan_err: Option<io::Error> = None;
        vm.scan_needles(|n: ScannedNeedle| {
            if scan_err.is_some() {
                return;
            }
            if rolled_back.contains(vid, n.offset) {
                return;
            }
            let g_off = global_offset(vid, n.offset);
            let b_id = n.bucket_id;
            let b32 = u32::from(b_id);
            ensure_engine_bucket(&mut engine, b_id);

            if n.flags & FLAG_ATTR_UPDATE != 0 {
                if let Some(ref payload) = n.attr_update_payload {
                    if let Some((target_vid, attrs)) = decode_attr_update_payload(payload) {
                        pending_updates.push((
                            b_id,
                            n.key,
                            target_vid,
                            n.created_at_ns,
                            g_off,
                            n.total_len,
                            attrs,
                        ));
                    }
                }
                return;
            }

            let cur_ks = key_states
                .remove(&(b_id, n.key.clone()))
                .unwrap_or(KeyState::Absent);
            let kh = key_hash_of(&n.key);

            if n.flags & FLAG_VERSION_DELETE != 0 {
                // 8-byte payload holds target_version_id LE.
                let target_vid = match vm.read_needle_unmapped_verified(b32, n.offset) {
                    Ok(bytes) if bytes.len() == 8 => {
                        u64::from_le_bytes(bytes[..8].try_into().unwrap())
                    }
                    _ => return,
                };
                if let Ok(next_ks) = key_step(cur_ks, KeyRecord::VersionDelete { target_version_id: target_vid }) {
                    key_states.insert((b_id, n.key.clone()), next_ks);
                }
                versions.apply(b32, &n.key, VersionEvent::Remove(target_vid));
                live_entries.remove(&(b_id, kh, target_vid));
                sync_engine_from_versions(&mut engine, &versions, b32, &n.key);
                return;
            }

            let versioned = (n.flags & FLAG_VERSIONED) != 0;
            let is_null = (n.flags & FLAG_NULL_ID) != 0;
            let is_tombstone = (n.flags & FLAG_TOMBSTONE) != 0;

            if is_tombstone {
                if let Ok(next_ks) = key_step(
                    cur_ks,
                    KeyRecord::Tombstone {
                        versioned,
                        is_null,
                        created_at_ns: n.created_at_ns,
                        vol_offset: g_off,
                    },
                ) {
                    key_states.insert((b_id, n.key.clone()), next_ks);
                }
                if versioned {
                    let v = Version {
                        ts: n.created_at_ns,
                        modified: n.created_at_ns,
                        null: is_null,
                        marker: true,
                        vol_offset: g_off,
                        size: 0,
                        etag_hi: 0,
                        etag_lo: 0,
                        part_count: 0,
                        flags: n.flags,
                    };
                    let gone = versions.apply(b32, &n.key, VersionEvent::Put(v));
                    for g in gone {
                        live_entries.remove(&(b_id, kh, g.id()));
                    }
                    live_entries.insert(
                        (b_id, kh, v.id()),
                        LiveMeta {
                            key: n.key.clone(),
                            flags: n.flags,
                            logical_size: 0,
                            etag_hi: 0,
                            etag_lo: 0,
                            vol_offset: g_off,
                            marker: true,
                        },
                    );
                    sync_engine_from_versions(&mut engine, &versions, b32, &n.key);
                } else {
                    let _ = engine.delete_object(b32, n.key.as_bytes());
                    live_entries.remove(&(b_id, kh, 0));
                    if versions.has(b32, &n.key) {
                        versions.apply(b32, &n.key, VersionEvent::Remove(0));
                        sync_engine_from_versions(&mut engine, &versions, b32, &n.key);
                    }
                }
                return;
            }

            // Active object needle.
            let logical_size = n.sse_plaintext_size.unwrap_or(n.payload_size);
            if let Ok(next_ks) = key_step(
                cur_ks,
                KeyRecord::Object {
                    versioned,
                    is_null,
                    created_at_ns: n.created_at_ns,
                    vol_offset: g_off,
                    flags: n.flags,
                },
            ) {
                key_states.insert((b_id, n.key.clone()), next_ks);
            }
            if versioned || versions.has(b32, &n.key) {
                if versioned && !versions.has(b32, &n.key) {
                    if let Ok(prev) = engine.get_object(b32, n.key.as_bytes()) {
                        let null_v = Version {
                            ts: 0,
                            modified: prev.created_at.saturating_mul(1_000_000),
                            null: true,
                            marker: false,
                            vol_offset: prev.vol_offset,
                            size: prev.size,
                            etag_hi: prev.etag_hi,
                            etag_lo: prev.etag_lo,
                            part_count: crate::meta_index::unpack_part_count(prev.bucket_flags),
                            flags: crate::meta_index::unpack_flags(prev.bucket_flags),
                        };
                        let _ = versions.apply(b32, &n.key, VersionEvent::Put(null_v));
                    }
                }
                let v = Version {
                    ts: if versioned { n.created_at_ns } else { 0 },
                    modified: n.created_at_ns,
                    null: !versioned || is_null,
                    marker: false,
                    vol_offset: g_off,
                    size: logical_size,
                    etag_hi: n.etag_hi,
                    etag_lo: n.etag_lo,
                    part_count: 0,
                    flags: n.flags,
                };
                let gone = versions.apply(b32, &n.key, VersionEvent::Put(v));
                for g in gone {
                    live_entries.remove(&(b_id, kh, g.id()));
                }
                live_entries.insert(
                    (b_id, kh, v.id()),
                    LiveMeta {
                        key: n.key.clone(),
                        flags: n.flags,
                        logical_size,
                        etag_hi: n.etag_hi,
                        etag_lo: n.etag_lo,
                        vol_offset: g_off,
                        marker: false,
                    },
                );
                sync_engine_from_versions(&mut engine, &versions, b32, &n.key);
            } else {
                let created_ms = n.created_at_ns / 1_000_000;
                if let Err(code) = engine.put_object_at(
                    b32,
                    n.key.as_bytes(),
                    g_off,
                    logical_size,
                    n.etag_hi,
                    n.etag_lo,
                    0,
                    n.flags,
                    created_ms,
                ) {
                    scan_err = Some(io::Error::other(format!(
                        "replay put_object_at failed (code {code})"
                    )));
                    return;
                }
                live_entries.insert(
                    (b_id, kh, 0),
                    LiveMeta {
                        key: n.key.clone(),
                        flags: n.flags,
                        logical_size,
                        etag_hi: n.etag_hi,
                        etag_lo: n.etag_lo,
                        vol_offset: g_off,
                        marker: false,
                    },
                );
            }
        })
        .map_err(|e| io::Error::other(format!("scan AWN3 volume {vid}: {e}")))?;
        if let Some(err) = scan_err {
            return Err(err);
        }
    }

    // Fold 0x200 attribute updates in created_at_ns order through fsm::key_step (#203).
    pending_updates.sort_by_key(|u| (u.3, u.4));
    type MergedAttrMap = HashMap<(u16, u64, u64), Vec<(AttrGroup, Vec<u8>)>>;
    let mut merged_update_attrs: MergedAttrMap = HashMap::new();
    for (b_id, key, target_vid, created_at_ns, g_off, total_len, attrs) in pending_updates {
        let Some(ks) = key_states.remove(&(b_id, key.clone())) else {
            continue;
        };
        let mut cur_ks = ks;
        let groups: Vec<AttrGroup> = attrs_groups(&attrs);
        let mut any_accepted = false;
        for group in &groups {
            if let Ok(next) = key_step(
                cur_ks.clone(),
                KeyRecord::AttrUpdate {
                    target_version_id: target_vid,
                    group: *group,
                    created_at_ns,
                    vol_offset: g_off,
                    total_len,
                },
            ) {
                cur_ks = next;
                any_accepted = true;
            }
        }
        if any_accepted {
            let live_list = key_updates_for(&cur_ks, target_vid);
            attr_updates.set_for_target(u32::from(b_id), &key, target_vid, live_list, None);
            let kh = key_hash_of(&key);
            let slot = merged_update_attrs.entry((b_id, kh, target_vid)).or_default();
            for group in groups {
                let tag = group.tag();
                if let Some(val) = attrs.get(tag) {
                    if let Some(existing) = slot.iter_mut().find(|(g, _)| *g == group) {
                        existing.1 = val.to_vec();
                    } else {
                        slot.push((group, val.to_vec()));
                    }
                }
            }
        }
        key_states.insert((b_id, key), cur_ks);
    }

    // Compute exact O(1) incremental StateDigestTracker from surviving live entries.
    let mut digest = StateDigestTracker::default();
    for ((b_id, kh, vid_ver), lm) in live_entries {
        let effective_attrs_crc32c = if lm.marker {
            0
        } else {
            let mut merged = if lm.flags & FLAG_ATTRS != 0 {
                let (v_id, off) = split_offset(lm.vol_offset);
                volumes
                    .get(&v_id)
                    .and_then(|vm| vm.read_attrs(off).ok())
                    .unwrap_or_default()
            } else {
                Attrs::new()
            };
            if let Some(deltas) = merged_update_attrs.get(&(b_id, kh, vid_ver)) {
                for (group, val) in deltas {
                    merged.set(group.tag(), val);
                }
            }
            attrs_effective_crc32c(&merged)
        };
        let h = compute_entry_hash(
            b_id,
            &lm.key,
            vid_ver,
            lm.flags,
            lm.logical_size,
            lm.etag_hi,
            lm.etag_lo,
            effective_attrs_crc32c,
        );
        digest.upsert(b_id, kh, vid_ver, h);
    }

    Ok(ReplayOutput {
        volumes,
        active_volume_id,
        engine,
        versions,
        attr_updates,
        digest,
    })
}

fn attrs_groups(attrs: &Attrs) -> Vec<AttrGroup> {
    let mut out = Vec::new();
    for tag in [
        crate::attrs::TAG_TAGGING,
        crate::attrs::TAG_ACL,
        crate::attrs::TAG_RETENTION,
        crate::attrs::TAG_LEGAL_HOLD,
        crate::attrs::TAG_STORAGE_CLASS,
    ] {
        if attrs.get(tag).is_some() {
            out.push(AttrGroup::from_tag(tag));
        }
    }
    out
}

fn key_updates_for(ks: &KeyState, target_vid: u64) -> Vec<KeyAttrUpdate> {
    match ks {
        KeyState::Absent => Vec::new(),
        KeyState::Unversioned(obj) if target_vid == 0 => obj.updates.clone(),
        KeyState::Versioned { versions } => versions
            .iter()
            .find_map(|e| match e {
                KeyVersionEntry::Object(obj) if obj.version_id == target_vid => {
                    Some(obj.updates.clone())
                }
                _ => None,
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

fn sync_engine_from_versions(
    engine: &mut AwanStorageEngine,
    versions: &VersionStore,
    b_id: u32,
    key: &str,
) {
    match versions.current(b_id, key) {
        Some(v) if !v.marker => {
            let _ = engine.put_object_at(
                b_id,
                key.as_bytes(),
                v.vol_offset,
                v.size,
                v.etag_hi,
                v.etag_lo,
                v.part_count,
                v.flags,
                v.modified / 1_000_000,
            );
        }
        _ => {
            let _ = engine.delete_object(b_id, key.as_bytes());
        }
    }
}

/// Authoritative per-partition storage backed by `AWN3` `VolumeManager<Fs>` volumes,
/// bounded `.rlog` binary tail log, `rolled_back.bin`, and 2-slot `repl_meta.{0,1}`.
pub struct PartitionStore<Fs: VolFs = DiskFs> {
    partition_id: PartitionId,
    part_dir: PathBuf,
    fs: Arc<Fs>,
    clock: Arc<dyn Clock>,
    cfg: PartitionStoreConfig,
    enable_disk_spill: bool,

    meta_slot: Option<usize>,
    meta: ReplMeta,
    gen_dir: PathBuf,
    volumes: BTreeMap<u32, Arc<VolumeManager<Fs>>>,
    rolled_back: RolledBackSet,
    rlog: RlogStore<Fs>,

    engine: AwanStorageEngine,
    versions: VersionStore,
    attr_updates: AttrUpdateStore,
    digest: StateDigestTracker,

    /// In-memory `(seq -> frame_digest)` ring for `seq >= min_retained_seq`.
    tail_digests: BTreeMap<u64, u64>,
    /// Active outbound volume transfers pinning volumes and `.rlog` segments.
    in_flight_transfers: HashMap<u64, TransferPin>,
    /// Active inbound staged sealed-volume transfer on this follower.
    staged_transfer: Option<StagedTransfer>,
    /// Last committed needle location per seq (used only if post-finish rollback is requested).
    recent_locations: BTreeMap<u64, (u32, u64)>,
}

impl<Fs: VolFs> std::fmt::Debug for PartitionStore<Fs> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartitionStore")
            .field("partition_id", &self.partition_id)
            .field("data_gen", &self.meta.data_gen)
            .field("max_seen_epoch", &self.meta.max_seen_epoch)
            .field("applied_seq", &self.meta.applied_seq)
            .field("min_retained_seq", &self.meta.min_retained_seq)
            .field("volumes", &self.volumes.len())
            .finish()
    }
}

impl<Fs: VolFs> PartitionStore<Fs> {
    /// Two-stage boot recovery for partition `partition_id` under `part_dir` (§4.1).
    pub fn open(
        fs: Arc<Fs>,
        part_dir: PathBuf,
        partition_id: PartitionId,
        cfg: PartitionStoreConfig,
        clock: Arc<dyn Clock>,
        enable_disk_spill: bool,
    ) -> io::Result<Self> {
        fs.create_dir_all(&part_dir)?;
        let empty_digest = StateDigestTracker::default().state_digest(0);
        let (meta_slot, mut meta) = match read_repl_meta(&*fs, &part_dir, partition_id)? {
            Some((slot, m)) => (Some(slot), m),
            None => (None, ReplMeta::initial(partition_id, empty_digest)),
        };

        // Clean up any stale sibling gen_* incarnation directories before accepting traffic (§3.2).
        for dir in fs.list_dirs(&part_dir)? {
            if let Some(g) = parse_gen_dir_num(&dir) {
                if g != meta.data_gen {
                    let _ = fs.remove_dir_all(&dir);
                }
            }
        }

        let gen_dir = gen_dir_path(&part_dir, meta.data_gen);
        fs.create_dir_all(&gen_dir)?;

        // Stage 1: Authoritative AWN3 volume replay.
        let rolled_back = RolledBackSet::load(&*fs, &gen_dir)?;
        let replay = stage1_replay_volumes(
            &fs,
            &gen_dir,
            &rolled_back,
            &cfg,
            &clock,
            enable_disk_spill,
        )?;

        // Stage 2: .rlog tail validation.
        let rlog = RlogStore::open(
            Arc::clone(&fs),
            gen_dir.clone(),
            partition_id,
            meta.min_retained_seq,
            cfg.rlog,
        )?;

        let mut tail_digests = BTreeMap::new();
        let mut recent_locations = BTreeMap::new();
        for rec in rlog.records() {
            if rec.epoch > meta.max_seen_epoch {
                meta.max_seen_epoch = rec.epoch;
            }
            match rec.kind {
                ReplRecordKind::Put | ReplRecordKind::Delete | ReplRecordKind::AttrUpdate => {
                    if rec.seq > meta.applied_seq {
                        meta.applied_seq = rec.seq;
                    }
                    tail_digests.insert(rec.seq, rec.frame_digest);
                    if rec.volume_id_hint > 0 {
                        recent_locations.insert(rec.seq, (rec.volume_id_hint, rec.needle_offset_hint));
                    }
                }
                ReplRecordKind::SnapshotWatermark => {
                    if rec.seq > meta.applied_seq {
                        meta.applied_seq = rec.seq;
                    }
                    meta.min_retained_seq = meta.min_retained_seq.max(rec.seq.saturating_add(1));
                }
                ReplRecordKind::Rollback => {
                    if rec.target_seq_or_version > 0 {
                        tail_digests.remove(&rec.target_seq_or_version);
                        recent_locations.remove(&rec.target_seq_or_version);
                    }
                }
                ReplRecordKind::FenceEpoch => {}
            }
        }
        if meta.min_retained_seq == 0 {
            meta.min_retained_seq = 1;
        }
        meta.active_rlog_seg = rlog.active_segment_id();
        meta.active_volume_id = replay.active_volume_id;
        meta.state_digest = replay.digest.state_digest(meta.applied_seq);

        Ok(Self {
            partition_id,
            part_dir,
            fs,
            clock,
            cfg,
            enable_disk_spill,
            meta_slot,
            meta,
            gen_dir,
            volumes: replay.volumes,
            rolled_back,
            rlog,
            engine: replay.engine,
            versions: replay.versions,
            attr_updates: replay.attr_updates,
            digest: replay.digest,
            tail_digests,
            in_flight_transfers: HashMap::new(),
            staged_transfer: None,
            recent_locations,
        })
    }

    pub fn partition_id(&self) -> PartitionId {
        self.partition_id
    }

    pub fn max_seen_epoch(&self) -> Epoch {
        self.meta.max_seen_epoch
    }

    pub fn applied_seq(&self) -> u64 {
        self.meta.applied_seq
    }

    pub fn min_retained_seq(&self) -> u64 {
        self.meta.min_retained_seq
    }

    pub fn data_gen(&self) -> u64 {
        self.meta.data_gen
    }

    pub fn active_volume_id(&self) -> u32 {
        self.meta.active_volume_id
    }

    pub fn gen_dir(&self) -> &Path {
        &self.gen_dir
    }

    pub fn part_dir(&self) -> &Path {
        &self.part_dir
    }

    pub fn state_digest(&self) -> u64 {
        self.digest.state_digest(self.meta.applied_seq)
    }

    pub fn live_entry_count(&self) -> u64 {
        self.digest.live_entry_count()
    }

    pub fn rlog_segment_count(&self) -> usize {
        self.rlog.segment_count()
    }

    pub fn rlog_records(&self) -> &[RlogRecord] {
        self.rlog.records()
    }

    pub fn tail_headers_since(&self, since_seq: u64, max_entries: usize) -> (Vec<ReplTailHeader>, bool) {
        let cap = max_entries.min(256);
        let mut out = Vec::with_capacity(cap);
        let mut has_more = false;
        for rec in self.rlog.records() {
            if !rec.kind.is_object_op() || rec.seq <= since_seq {
                continue;
            }
            if out.len() >= cap {
                has_more = true;
                break;
            }
            out.push(ReplTailHeader::from(rec));
        }
        (out, has_more)
    }

    /// True when `bucket_id` has zero live objects, zero versions, and zero delete markers in this partition.
    pub fn is_bucket_empty(&self, bucket_id: u16) -> bool {
        let b32 = u32::from(bucket_id);
        if let Some(usage) = self.engine.bucket_usage(b32) {
            if usage.objects > 0 {
                return false;
            }
        }
        if let Some(b) = self.engine.buckets.get(&b32) {
            if !b.key_index.is_empty() {
                return false;
            }
        }
        !self.versions.has_any_in_bucket(b32)
    }

    pub fn active_volume(&self) -> Arc<VolumeManager<Fs>> {
        Arc::clone(
            self.volumes
                .get(&self.meta.active_volume_id)
                .expect("active_volume_id always exists in volumes"),
        )
    }

    fn roll_active_volume(&mut self) -> io::Result<Arc<VolumeManager<Fs>>> {
        let cur = self.active_volume();
        cur.seal();
        let next_id = self
            .meta
            .active_volume_id
            .checked_add(1)
            .filter(|&id| id <= MAX_VOLUME_ID)
            .ok_or_else(|| io::Error::other("partition volume_id exhausted MAX_VOLUME_ID"))?;
        let vm = VolumeManager::open_with(&*self.fs, &self.gen_dir, next_id, false, Arc::clone(&self.clock))
            .map_err(|e| io::Error::other(format!("open rolled AWN3 volume {next_id}: {e}")))?;
        vm.set_max_span(self.cfg.volume_max_span);
        let arc = Arc::new(vm);
        self.volumes.insert(next_id, Arc::clone(&arc));
        self.meta.active_volume_id = next_id;
        Ok(arc)
    }

    /// Reserve and stage a [`NeedleWriter<Fs>`] with bounded volume rollover retries (`<= 2`).
    pub fn begin_needle_with_rollover(
        &mut self,
        bucket_id: u16,
        key: &str,
        attrs_raw: &[u8],
        payload_len: u64,
        needle_flags: u16,
        created_at_ns: u64,
    ) -> io::Result<NeedleWriter<Fs>> {
        for attempt in 0..=MAX_VOLUME_ROLLOVER_RETRIES {
            let vm = self.active_volume();
            match vm.begin_needle_with_attrs(bucket_id, key, attrs_raw, payload_len, needle_flags) {
                Ok(mut writer) => {
                    writer.set_created_at(created_at_ns);
                    return Ok(writer);
                }
                Err(VolumeError::VolumeFull { .. }) if attempt < MAX_VOLUME_ROLLOVER_RETRIES => {
                    self.roll_active_volume()?;
                }
                Err(e) => {
                    return Err(io::Error::other(format!("begin_needle_with_attrs: {e}")));
                }
            }
        }
        Err(io::Error::other("volume rollover retry limit exceeded"))
    }

    /// Leader Stage 1 (deferred finish): stage payload bytes into an unfinished `NeedleWriter<Fs>`
    /// WITHOUT writing header sector 0 or mutating live index/rlog yet (§6).
    pub fn prepare_leader_needle(
        &mut self,
        epoch: Epoch,
        spec: ReplicatedNeedleSpec,
        payload: &[u8],
        disable_epoch_fencing: bool,
    ) -> Result<PreparedLeaderNeedle<Fs>, (u16, String)> {
        if !disable_epoch_fencing && (epoch == 0 || epoch < self.meta.max_seen_epoch) {
            return Err((
                409,
                format!(
                    "stale epoch: expected >= {}, got {epoch}",
                    self.meta.max_seen_epoch
                ),
            ));
        }
        let seq = self.meta.applied_seq.saturating_add(1);
        let mut writer = self
            .begin_needle_with_rollover(
                spec.bucket_id,
                &spec.key,
                &spec.attrs_raw,
                payload.len() as u64,
                spec.needle_flags,
                spec.created_at_ns,
            )
            .map_err(|e| (500, e.to_string()))?;
        if !payload.is_empty() {
            writer.write(payload).map_err(|e| (500, format!("{e}")))?;
        }
        let attr_update_payload = if spec.op_kind == ReplRecordKind::AttrUpdate {
            Some(payload.to_vec())
        } else {
            None
        };
        Ok(PreparedLeaderNeedle {
            partition: self.partition_id,
            epoch,
            seq,
            spec,
            writer,
            attr_update_payload,
        })
    }

    /// Streaming Leader Stage 1 (Finding #4): open an unfinished `NeedleWriter<Fs>` with declared
    /// `payload_len` without buffering the payload in RAM so callers can stream 64 KiB chunks directly
    /// into the local needle and follower RPC channels concurrently.
    pub fn begin_streamed_leader_needle(
        &mut self,
        epoch: Epoch,
        spec: ReplicatedNeedleSpec,
        payload_len: u64,
        disable_epoch_fencing: bool,
    ) -> Result<PreparedLeaderNeedle<Fs>, (u16, String)> {
        if !disable_epoch_fencing && (epoch == 0 || epoch < self.meta.max_seen_epoch) {
            return Err((
                409,
                format!(
                    "stale epoch: expected >= {}, got {epoch}",
                    self.meta.max_seen_epoch
                ),
            ));
        }
        let seq = self.meta.applied_seq.saturating_add(1);
        let writer = self
            .begin_needle_with_rollover(
                spec.bucket_id,
                &spec.key,
                &spec.attrs_raw,
                payload_len,
                spec.needle_flags,
                spec.created_at_ns,
            )
            .map_err(|e| (500, e.to_string()))?;
        Ok(PreparedLeaderNeedle {
            partition: self.partition_id,
            epoch,
            seq,
            spec,
            writer,
            attr_update_payload: None,
        })
    }

    /// Leader Stage 2a (post-quorum & post-`CheckLeaseOnCommit` success):
    /// 1. `NeedleWriter::finish` + `make_durable_with_mode`
    /// 2. `.rlog` append + sync (+ rotate/prune if over cap)
    /// 3. Live index & O(1) `state_digest` commit via [`Self::apply_replicated_op`]
    /// 4. Sync alternate `repl_meta.{0,1}` slot
    pub fn commit_leader_needle(
        &mut self,
        prepared: PreparedLeaderNeedle<Fs>,
        durability: Durability,
        disable_epoch_fencing: bool,
    ) -> io::Result<NeedleLocation> {
        let PreparedLeaderNeedle {
            epoch,
            seq,
            spec,
            writer,
            attr_update_payload,
            ..
        } = prepared;

        let (next_epoch, next_seq) = if !disable_epoch_fencing {
            let cur = ReplicaLogState {
                max_seen_epoch: self.meta.max_seen_epoch,
                applied_seq: self.meta.applied_seq,
            };
            let decision = replica_log_step(
                cur,
                ReplicaLogEvent::ApplyFrameChecked {
                    epoch,
                    seq,
                    digest_matches: false,
                },
            )
            .map_err(|r| io::Error::other(format!("commit_leader_needle fsm refused: {}", r.why)))?;
            match decision {
                ReplicaLogDecision::Applied(next) => (next.max_seen_epoch, next.applied_seq),
                other => {
                    return Err(io::Error::other(format!(
                        "unexpected leader fsm decision: {other:?}"
                    )));
                }
            }
        } else {
            (epoch, seq)
        };

        let vm = Arc::clone(writer.volume());
        let loc = writer
            .finish(spec.etag_hi, spec.etag_lo)
            .map_err(|e| io::Error::other(format!("NeedleWriter::finish: {e}")))?;
        vm.make_durable_with_mode(loc.seq, durability)
            .map_err(|e| io::Error::other(format!("make_durable: {e}")))?;

        let sync = durability != Durability::Fast;
        self.append_rlog_and_commit_index(
            next_epoch,
            next_seq,
            &spec,
            loc,
            attr_update_payload.as_deref(),
            sync,
        )?;
        Ok(loc)
    }

    /// Leader Stage 2b (quorum failed or `CheckLeaseOnCommit` expired): drop unfinished
    /// `NeedleWriter` (leaving a zero-header gap skipped by recovery) and record a `Rollback`
    /// marker in `.rlog` without touching live index or advancing `applied_seq` (§6).
    pub fn abort_leader_needle(
        &mut self,
        prepared: PreparedLeaderNeedle<Fs>,
        sync: bool,
    ) -> io::Result<()> {
        let epoch = prepared.epoch;
        let target_seq = prepared.seq;
        // Explicitly drop unfinished NeedleWriter before writing rollback marker: header sector 0
        // was never written, so no orphan needle exists on disk!
        drop(prepared.writer);
        let rec = RlogRecord {
            kind: ReplRecordKind::Rollback,
            op_flags: 0,
            bucket_id: 0,
            epoch: epoch.max(self.meta.max_seen_epoch).max(1),
            seq: self.meta.applied_seq,
            volume_id_hint: 0,
            needle_offset_hint: 0,
            needle_total_len: 0,
            created_at_ns: self.clock.now_ns(),
            target_seq_or_version: target_seq,
            etag_hi: 0,
            etag_lo: 0,
            logical_size: 0,
            frame_digest: 0,
            needle_flags: 0,
            key: String::new(),
        };
        self.rlog.append(rec, sync)?;
        self.persist_meta_if_needed(sync)?;
        Ok(())
    }

    /// Follower path: validate `(epoch, seq, frame_digest)` via `fsm::replica_log_step`,
    /// write the needle directly into `VolumeManager<Fs>` (`NeedleWriter` + CRC check + `finish` +
    /// `make_durable`), append `.rlog`, and commit live index + O(1) `state_digest`.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_follower_needle(
        &mut self,
        epoch: Epoch,
        seq: u64,
        spec: ReplicatedNeedleSpec,
        payload: &[u8],
        durability: Durability,
        disable_epoch_fencing: bool,
    ) -> io::Result<ApplyNeedleOutcome> {
        let sync = durability != Durability::Fast;

        if !disable_epoch_fencing {
            let cur = ReplicaLogState {
                max_seen_epoch: self.meta.max_seen_epoch,
                applied_seq: self.meta.applied_seq,
            };
            let digest_matches = self
                .tail_digests
                .get(&seq)
                .is_some_and(|&existing| existing == spec.frame_digest);
            match replica_log_step(
                cur,
                ReplicaLogEvent::ApplyFrameChecked {
                    epoch,
                    seq,
                    digest_matches,
                },
            ) {
                Ok(ReplicaLogDecision::IdempotentDuplicate(next)) => {
                    if next.max_seen_epoch > self.meta.max_seen_epoch {
                        self.meta.max_seen_epoch = next.max_seen_epoch;
                        self.persist_meta_if_needed(sync)?;
                    }
                    return Ok(ApplyNeedleOutcome::Duplicate { epoch, seq });
                }
                Ok(ReplicaLogDecision::Applied(_)) => {}
                Err(r) if r.code == STALE_EPOCH.code => {
                    return Ok(ApplyNeedleOutcome::StaleEpoch {
                        current_epoch: self.meta.max_seen_epoch,
                    });
                }
                Err(r) if r.code == REPLICATION_SEQ_GAP.code => {
                    return Ok(ApplyNeedleOutcome::SeqGap {
                        expected_seq: self.meta.applied_seq.saturating_add(1),
                    });
                }
                Err(r) if r.code == DIVERGED_REPLICA.code => {
                    return Ok(ApplyNeedleOutcome::DivergedReplica {
                        local_epoch: self.meta.max_seen_epoch,
                        local_seq: self.meta.applied_seq,
                        local_digest: self.state_digest(),
                    });
                }
                Err(r) => {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, r.why));
                }
                Ok(_) => {
                    return Err(io::Error::other("unexpected replica_log_step decision"));
                }
            }
        }

        // Write via NeedleWriter and verify CRC32C before finish() (§4.3 item 1).
        let mut writer = self.begin_needle_with_rollover(
            spec.bucket_id,
            &spec.key,
            &spec.attrs_raw,
            payload.len() as u64,
            spec.needle_flags,
            spec.created_at_ns,
        )?;
        if !payload.is_empty() {
            writer
                .write(payload)
                .map_err(|e| io::Error::other(format!("follower NeedleWriter::write: {e}")))?;
        }
        if writer.crc() != spec.payload_crc32c {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "follower append-needle payload CRC32C mismatch: computed {:#x} != declared {:#x}",
                    writer.crc(),
                    spec.payload_crc32c
                ),
            ));
        }

        let vm = Arc::clone(writer.volume());
        let loc = writer
            .finish(spec.etag_hi, spec.etag_lo)
            .map_err(|e| io::Error::other(format!("follower NeedleWriter::finish: {e}")))?;
        vm.make_durable_with_mode(loc.seq, durability)
            .map_err(|e| io::Error::other(format!("follower make_durable: {e}")))?;

        let next_epoch = if disable_epoch_fencing {
            epoch
        } else {
            self.meta.max_seen_epoch.max(epoch)
        };

        let attr_upd = if spec.op_kind == ReplRecordKind::AttrUpdate {
            Some(payload)
        } else {
            None
        };
        self.append_rlog_and_commit_index(next_epoch, seq, &spec, loc, attr_upd, sync)?;
        Ok(ApplyNeedleOutcome::Applied { epoch, seq })
    }

    /// Streaming follower commit after chunks have already been streamed into `writer` by the HTTP handler
    /// (`BodyBudget`-bounded 5 GiB streaming path, §4.3 item 1).
    #[allow(clippy::too_many_arguments)]
    pub fn finish_streamed_follower_needle(
        &mut self,
        epoch: Epoch,
        seq: u64,
        spec: ReplicatedNeedleSpec,
        writer: NeedleWriter<Fs>,
        attr_update_payload: Option<&[u8]>,
        durability: Durability,
        disable_epoch_fencing: bool,
    ) -> io::Result<ApplyNeedleOutcome> {
        let sync = durability != Durability::Fast;
        if writer.crc() != spec.payload_crc32c {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "streamed follower payload CRC32C mismatch: computed {:#x} != declared {:#x}",
                    writer.crc(),
                    spec.payload_crc32c
                ),
            ));
        }
        if !disable_epoch_fencing {
            let cur = ReplicaLogState {
                max_seen_epoch: self.meta.max_seen_epoch,
                applied_seq: self.meta.applied_seq,
            };
            let digest_matches = self
                .tail_digests
                .get(&seq)
                .is_some_and(|&existing| existing == spec.frame_digest);
            match replica_log_step(
                cur,
                ReplicaLogEvent::ApplyFrameChecked {
                    epoch,
                    seq,
                    digest_matches,
                },
            ) {
                Ok(ReplicaLogDecision::IdempotentDuplicate(next)) => {
                    drop(writer);
                    if next.max_seen_epoch > self.meta.max_seen_epoch {
                        self.meta.max_seen_epoch = next.max_seen_epoch;
                        self.persist_meta_if_needed(sync)?;
                    }
                    return Ok(ApplyNeedleOutcome::Duplicate { epoch, seq });
                }
                Ok(ReplicaLogDecision::Applied(_)) => {}
                Err(r) if r.code == STALE_EPOCH.code => {
                    drop(writer);
                    return Ok(ApplyNeedleOutcome::StaleEpoch {
                        current_epoch: self.meta.max_seen_epoch,
                    });
                }
                Err(r) if r.code == REPLICATION_SEQ_GAP.code => {
                    drop(writer);
                    return Ok(ApplyNeedleOutcome::SeqGap {
                        expected_seq: self.meta.applied_seq.saturating_add(1),
                    });
                }
                Err(r) if r.code == DIVERGED_REPLICA.code => {
                    drop(writer);
                    return Ok(ApplyNeedleOutcome::DivergedReplica {
                        local_epoch: self.meta.max_seen_epoch,
                        local_seq: self.meta.applied_seq,
                        local_digest: self.state_digest(),
                    });
                }
                Err(r) => {
                    drop(writer);
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, r.why));
                }
                Ok(_) => {
                    drop(writer);
                    return Err(io::Error::other("unexpected replica_log_step decision"));
                }
            }
        }

        let vm = Arc::clone(writer.volume());
        let loc = writer
            .finish(spec.etag_hi, spec.etag_lo)
            .map_err(|e| io::Error::other(format!("streamed follower finish: {e}")))?;
        vm.make_durable_with_mode(loc.seq, durability)
            .map_err(|e| io::Error::other(format!("streamed follower make_durable: {e}")))?;

        let next_epoch = if disable_epoch_fencing {
            epoch
        } else {
            self.meta.max_seen_epoch.max(epoch)
        };

        self.append_rlog_and_commit_index(next_epoch, seq, &spec, loc, attr_update_payload, sync)?;
        Ok(ApplyNeedleOutcome::Applied { epoch, seq })
    }

    /// Pre-check `(epoch, seq, frame_digest)` before opening a streaming `NeedleWriter` on a follower.
    pub fn precheck_follower_frame(
        &self,
        epoch: Epoch,
        seq: u64,
        frame_digest: u64,
        disable_epoch_fencing: bool,
    ) -> Result<Option<ApplyNeedleOutcome>, io::Error> {
        if disable_epoch_fencing {
            return Ok(None);
        }
        let cur = ReplicaLogState {
            max_seen_epoch: self.meta.max_seen_epoch,
            applied_seq: self.meta.applied_seq,
        };
        let digest_matches = self
            .tail_digests
            .get(&seq)
            .is_some_and(|&existing| existing == frame_digest);
        match replica_log_step(
            cur,
            ReplicaLogEvent::ApplyFrameChecked {
                epoch,
                seq,
                digest_matches,
            },
        ) {
            Ok(ReplicaLogDecision::Applied(_)) => Ok(None),
            Ok(ReplicaLogDecision::IdempotentDuplicate(_)) => {
                Ok(Some(ApplyNeedleOutcome::Duplicate { epoch, seq }))
            }
            Err(r) if r.code == STALE_EPOCH.code => Ok(Some(ApplyNeedleOutcome::StaleEpoch {
                current_epoch: self.meta.max_seen_epoch,
            })),
            Err(r) if r.code == REPLICATION_SEQ_GAP.code => Ok(Some(ApplyNeedleOutcome::SeqGap {
                expected_seq: self.meta.applied_seq.saturating_add(1),
            })),
            Err(r) if r.code == DIVERGED_REPLICA.code => {
                Ok(Some(ApplyNeedleOutcome::DivergedReplica {
                    local_epoch: self.meta.max_seen_epoch,
                    local_seq: self.meta.applied_seq,
                    local_digest: self.state_digest(),
                }))
            }
            Err(r) => Err(io::Error::new(io::ErrorKind::InvalidInput, r.why)),
            Ok(_) => Err(io::Error::other("unexpected replica_log_step decision")),
        }
    }

    fn append_rlog_and_commit_index(
        &mut self,
        epoch: Epoch,
        seq: u64,
        spec: &ReplicatedNeedleSpec,
        loc: NeedleLocation,
        attr_update_payload: Option<&[u8]>,
        sync: bool,
    ) -> io::Result<()> {
        let rec = RlogRecord {
            kind: spec.op_kind,
            op_flags: op_flags_from_needle_flags(spec.needle_flags),
            bucket_id: spec.bucket_id,
            epoch,
            seq,
            volume_id_hint: loc.volume_id,
            needle_offset_hint: loc.offset,
            needle_total_len: loc.total_len,
            created_at_ns: spec.created_at_ns,
            target_seq_or_version: spec.target_version_id,
            etag_hi: spec.etag_hi,
            etag_lo: spec.etag_lo,
            logical_size: spec.logical_size,
            frame_digest: spec.frame_digest,
            needle_flags: spec.needle_flags,
            key: spec.key.clone(),
        };
        self.rlog.append(rec, sync)?;
        // Advance durable in-memory watermarks ONLY AFTER finish + make_durable + rlog.append succeed (#897 Finding #6).
        self.meta.max_seen_epoch = epoch;
        self.meta.applied_seq = seq;
        self.tail_digests.insert(seq, spec.frame_digest);
        self.recent_locations.insert(seq, (loc.volume_id, loc.offset));
        if self.recent_locations.len() > 256 {
            if let Some(&oldest) = self.recent_locations.keys().next() {
                self.recent_locations.remove(&oldest);
            }
        }

        // Apply to live index + O(1) incremental state_digest.
        self.apply_replicated_op(spec, loc, attr_update_payload)?;

        // Check bounded .rlog pruning policy (§4.1).
        self.expire_stale_transfer_pins();
        let pinned_min = self
            .in_flight_transfers
            .values()
            .map(|p| p.snapshot_seq)
            .min();
        let (to_unlink, new_min_seq, cap_exceeded) =
            self.rlog.plan_prune(self.meta.min_retained_seq, pinned_min);
        if cap_exceeded {
            // Abort pinned transfers that fell behind the hard 2*max_segments cap.
            self.in_flight_transfers.clear();
        }
        if !to_unlink.is_empty() {
            self.meta.min_retained_seq = new_min_seq;
            self.meta.active_rlog_seg = self.rlog.active_segment_id();
            self.meta.state_digest = self.state_digest();
            // CRITICAL ORDERING: sync repl_meta.{0,1} BEFORE unlinking old .rlog segments!
            self.meta_slot = Some(write_repl_meta_next_slot(
                &*self.fs,
                &self.part_dir,
                self.meta_slot,
                &mut self.meta,
                true,
            )?);
            self.rlog.finish_prune(&to_unlink, new_min_seq)?;
            self.tail_digests.retain(|&s, _| s >= new_min_seq);
        } else {
            self.persist_meta_if_needed(sync)?;
        }
        Ok(())
    }

    /// Modelled live-index state transition (`ClusterReplication.tla` / `modelled-code.json`).
    ///
    /// Commits one durable `AWN3` needle into `AwanStorageEngine`, `VersionStore`,
    /// `AttrUpdateStore`, and the O(1) incremental [`StateDigestTracker`].
    pub fn apply_replicated_op(
        &mut self,
        spec: &ReplicatedNeedleSpec,
        loc: NeedleLocation,
        attr_update_payload: Option<&[u8]>,
    ) -> io::Result<()> {
        let b_id = spec.bucket_id;
        let b32 = u32::from(b_id);
        ensure_engine_bucket(&mut self.engine, b_id);
        let g_off = global_offset(loc.volume_id, loc.offset);
        let kh = key_hash_of(&spec.key);

        match spec.op_kind {
            ReplRecordKind::Put => {
                let versioned = (spec.needle_flags & FLAG_VERSIONED) != 0;
                let is_null = (spec.needle_flags & FLAG_NULL_ID) != 0;
                let base_attrs = if spec.attrs_raw.is_empty() {
                    Attrs::new()
                } else {
                    Attrs::decode(&spec.attrs_raw)
                        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid attrs block"))?
                };
                let eff_crc = attrs_effective_crc32c(&base_attrs);

                if versioned || self.versions.has(b32, &spec.key) {
                    if versioned && !self.versions.has(b32, &spec.key) {
                        if let Ok(prev) = self.engine.get_object(b32, spec.key.as_bytes()) {
                            let null_v = Version {
                                ts: 0,
                                modified: prev.created_at.saturating_mul(1_000_000),
                                null: true,
                                marker: false,
                                vol_offset: prev.vol_offset,
                                size: prev.size,
                                etag_hi: prev.etag_hi,
                                etag_lo: prev.etag_lo,
                                part_count: crate::meta_index::unpack_part_count(prev.bucket_flags),
                                flags: crate::meta_index::unpack_flags(prev.bucket_flags),
                            };
                            let _ = self.versions.apply(b32, &spec.key, VersionEvent::Put(null_v));
                        }
                    }
                    let v = Version {
                        ts: if versioned { spec.created_at_ns } else { 0 },
                        modified: spec.created_at_ns,
                        null: !versioned || is_null,
                        marker: false,
                        vol_offset: g_off,
                        size: spec.logical_size,
                        etag_hi: spec.etag_hi,
                        etag_lo: spec.etag_lo,
                        part_count: 0,
                        flags: spec.needle_flags,
                    };
                    let gone = self.versions.apply(b32, &spec.key, VersionEvent::Put(v));
                    for g in gone {
                        self.digest.remove(b_id, kh, g.id());
                        self.attr_updates.remove_target(b32, &spec.key, g.id(), None);
                    }
                    self.attr_updates.remove_target(b32, &spec.key, v.id(), None);
                    let h = compute_entry_hash(
                        b_id,
                        &spec.key,
                        v.id(),
                        spec.needle_flags,
                        spec.logical_size,
                        spec.etag_hi,
                        spec.etag_lo,
                        eff_crc,
                    );
                    self.digest.upsert(b_id, kh, v.id(), h);
                    sync_engine_from_versions(&mut self.engine, &self.versions, b32, &spec.key);
                } else {
                    let created_ms = spec.created_at_ns / 1_000_000;
                    self.engine
                        .put_object_at(
                            b32,
                            spec.key.as_bytes(),
                            g_off,
                            spec.logical_size,
                            spec.etag_hi,
                            spec.etag_lo,
                            0,
                            spec.needle_flags,
                            created_ms,
                        )
                        .map_err(|code| io::Error::other(format!("engine put_object_at failed: {code}")))?;
                    self.attr_updates.remove_target(b32, &spec.key, 0, None);
                    let h = compute_entry_hash(
                        b_id,
                        &spec.key,
                        0,
                        spec.needle_flags,
                        spec.logical_size,
                        spec.etag_hi,
                        spec.etag_lo,
                        eff_crc,
                    );
                    self.digest.upsert(b_id, kh, 0, h);
                }
            }
            ReplRecordKind::Delete => {
                if (spec.needle_flags & FLAG_VERSION_DELETE) != 0 {
                    let target_vid = spec.target_version_id;
                    self.versions
                        .apply(b32, &spec.key, VersionEvent::Remove(target_vid));
                    self.attr_updates
                        .remove_target(b32, &spec.key, target_vid, None);
                    self.digest.remove(b_id, kh, target_vid);
                    sync_engine_from_versions(&mut self.engine, &self.versions, b32, &spec.key);
                } else if (spec.needle_flags & FLAG_VERSIONED) != 0 {
                    if !self.versions.has(b32, &spec.key) {
                        if let Ok(prev) = self.engine.get_object(b32, spec.key.as_bytes()) {
                            let null_v = Version {
                                ts: 0,
                                modified: prev.created_at.saturating_mul(1_000_000),
                                null: true,
                                marker: false,
                                vol_offset: prev.vol_offset,
                                size: prev.size,
                                etag_hi: prev.etag_hi,
                                etag_lo: prev.etag_lo,
                                part_count: crate::meta_index::unpack_part_count(prev.bucket_flags),
                                flags: crate::meta_index::unpack_flags(prev.bucket_flags),
                            };
                            let _ = self.versions.apply(b32, &spec.key, VersionEvent::Put(null_v));
                        }
                    }
                    let is_null = (spec.needle_flags & FLAG_NULL_ID) != 0;
                    let v = Version {
                        ts: spec.created_at_ns,
                        modified: spec.created_at_ns,
                        null: is_null,
                        marker: true,
                        vol_offset: g_off,
                        size: 0,
                        etag_hi: 0,
                        etag_lo: 0,
                        part_count: 0,
                        flags: spec.needle_flags,
                    };
                    let gone = self.versions.apply(b32, &spec.key, VersionEvent::Put(v));
                    for g in gone {
                        self.digest.remove(b_id, kh, g.id());
                        self.attr_updates.remove_target(b32, &spec.key, g.id(), None);
                    }
                    let h = compute_entry_hash(
                        b_id,
                        &spec.key,
                        v.id(),
                        spec.needle_flags,
                        0,
                        0,
                        0,
                        0,
                    );
                    self.digest.upsert(b_id, kh, v.id(), h);
                    sync_engine_from_versions(&mut self.engine, &self.versions, b32, &spec.key);
                } else {
                    let _ = self.engine.delete_object(b32, spec.key.as_bytes());
                    self.attr_updates.remove_target(b32, &spec.key, 0, None);
                    self.digest.remove(b_id, kh, 0);
                    if self.versions.has(b32, &spec.key) {
                        self.versions.apply(b32, &spec.key, VersionEvent::Remove(0));
                        sync_engine_from_versions(&mut self.engine, &self.versions, b32, &spec.key);
                    }
                }
            }
            ReplRecordKind::AttrUpdate => {
                let raw_payload = attr_update_payload.ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "AttrUpdate requires payload")
                })?;
                let (target_vid, delta_attrs) = decode_attr_update_payload(raw_payload)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "corrupt 0x200 payload"))?;
                let mut existing = self.attr_updates.get(b32, &spec.key, target_vid);
                for group in attrs_groups(&delta_attrs) {
                    let upd = KeyAttrUpdate {
                        group,
                        created_at_ns: spec.created_at_ns,
                        vol_offset: g_off,
                        total_len: loc.total_len,
                    };
                    if let Some(slot) = existing.iter_mut().find(|u| u.group == group) {
                        *slot = upd;
                    } else {
                        existing.push(upd);
                    }
                }
                self.attr_updates
                    .set_for_target(b32, &spec.key, target_vid, existing, None);

                // Refresh target's O(1) entry hash with merged canonical attributes.
                if let Some(info) = self.read_object_info(b_id, &spec.key, Some(target_vid))? {
                    if !info.is_delete_marker {
                        let eff_crc = attrs_effective_crc32c(&info.attrs);
                        let h = compute_entry_hash(
                            b_id,
                            &spec.key,
                            target_vid,
                            info.flags,
                            info.logical_size,
                            info.etag_hi,
                            info.etag_lo,
                            eff_crc,
                        );
                        self.digest.upsert(b_id, kh, target_vid, h);
                    }
                }
            }
            ReplRecordKind::FenceEpoch
            | ReplRecordKind::Rollback
            | ReplRecordKind::SnapshotWatermark => {}
        }
        Ok(())
    }

    fn persist_meta_if_needed(&mut self, sync: bool) -> io::Result<()> {
        self.meta.active_rlog_seg = self.rlog.active_segment_id();
        self.meta.state_digest = self.state_digest();
        self.meta_slot = Some(write_repl_meta_next_slot(
            &*self.fs,
            &self.part_dir,
            self.meta_slot,
            &mut self.meta,
            sync,
        )?);
        Ok(())
    }

    /// Advance `max_seen_epoch` via `fsm::replica_log_step` and persist durably.
    pub fn fence_epoch(
        &mut self,
        epoch: Epoch,
        disable_epoch_fencing: bool,
    ) -> Result<Epoch, (u16, String)> {
        if disable_epoch_fencing {
            self.meta.max_seen_epoch = epoch;
        } else {
            let cur = ReplicaLogState {
                max_seen_epoch: self.meta.max_seen_epoch,
                applied_seq: self.meta.applied_seq,
            };
            match replica_log_step(cur, ReplicaLogEvent::AdvanceEpoch { epoch }) {
                Ok(ReplicaLogDecision::EpochAdvanced(next)) => {
                    self.meta.max_seen_epoch = next.max_seen_epoch;
                }
                Err(r) if r.code == STALE_EPOCH.code => {
                    return Err((409, format!("stale epoch: expected >= {}, got {epoch}", self.meta.max_seen_epoch)));
                }
                Err(r) => return Err((400, r.why.to_string())),
                Ok(_) => {}
            }
        }
        let rec = RlogRecord {
            kind: ReplRecordKind::FenceEpoch,
            op_flags: 0,
            bucket_id: 0,
            epoch: self.meta.max_seen_epoch.max(1),
            seq: self.meta.applied_seq,
            volume_id_hint: 0,
            needle_offset_hint: 0,
            needle_total_len: 0,
            created_at_ns: self.clock.now_ns(),
            target_seq_or_version: 0,
            etag_hi: 0,
            etag_lo: 0,
            logical_size: 0,
            frame_digest: 0,
            needle_flags: 0,
            key: String::new(),
        };
        self.rlog.append(rec, true).map_err(|e| (500, e.to_string()))?;
        self.persist_meta_if_needed(true)
            .map_err(|e| (500, e.to_string()))?;
        Ok(self.meta.max_seen_epoch)
    }

    /// Roll back a previously finished uncommitted frame at `expected_seq` (legacy safety path):
    /// records `(vid, offset)` in `rolled_back.bin`, appends a `Rollback` `.rlog` record, and
    /// rebuilds live state from volumes skipping `rolled_back.bin`.
    pub fn rollback_finished_seq(&mut self, expected_seq: u64, sync: bool) -> io::Result<()> {
        if self.meta.applied_seq != expected_seq || expected_seq == 0 {
            return Ok(());
        }
        if let Some((vid, off)) = self.recent_locations.remove(&expected_seq) {
            self.rolled_back.record(&*self.fs, &self.gen_dir, vid, off, sync)?;
        }
        self.tail_digests.remove(&expected_seq);
        self.meta.applied_seq = expected_seq.saturating_sub(1);
        let rec = RlogRecord {
            kind: ReplRecordKind::Rollback,
            op_flags: 0,
            bucket_id: 0,
            epoch: self.meta.max_seen_epoch.max(1),
            seq: self.meta.applied_seq,
            volume_id_hint: 0,
            needle_offset_hint: 0,
            needle_total_len: 0,
            created_at_ns: self.clock.now_ns(),
            target_seq_or_version: expected_seq,
            etag_hi: 0,
            etag_lo: 0,
            logical_size: 0,
            frame_digest: 0,
            needle_flags: 0,
            key: String::new(),
        };
        self.rlog.append(rec, sync)?;
        for vm in self.volumes.values() {
            let _ = vm.sync_now();
        }
        let replay = stage1_replay_volumes(
            &self.fs,
            &self.gen_dir,
            &self.rolled_back,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
        )?;
        self.volumes = replay.volumes;
        self.engine = replay.engine;
        self.versions = replay.versions;
        self.attr_updates = replay.attr_updates;
        self.digest = replay.digest;
        self.meta.active_volume_id = replay.active_volume_id;
        self.persist_meta_if_needed(sync)?;
        Ok(())
    }

    /// Read live metadata + merged `Attrs` for `(bucket_id, key, optional version_id)` without loading payload bytes.
    pub fn read_object_info(
        &self,
        bucket_id: u16,
        key: &str,
        version_id: Option<u64>,
    ) -> io::Result<Option<PartitionObjectInfo>> {
        let b32 = u32::from(bucket_id);
        let (vol_offset, logical_size, etag_hi, etag_lo, flags, created_at_ns, vid_ver, is_null, is_marker) =
            if let Some(req_vid) = version_id {
                if let Some(v) = self.versions.find(b32, key, req_vid) {
                    (
                        v.vol_offset,
                        v.size,
                        v.etag_hi,
                        v.etag_lo,
                        v.flags,
                        v.modified,
                        v.id(),
                        v.null,
                        v.marker,
                    )
                } else if req_vid == 0 {
                    let Some(meta) = self.engine.get_object(b32, key.as_bytes()).ok() else {
                        return Ok(None);
                    };
                    (
                        meta.vol_offset,
                        meta.size,
                        meta.etag_hi,
                        meta.etag_lo,
                        unpack_flags(meta.bucket_flags),
                        meta.created_at.saturating_mul(1_000_000),
                        0,
                        true,
                        false,
                    )
                } else {
                    return Ok(None);
                }
            } else if let Some(v) = self.versions.current(b32, key) {
                (
                    v.vol_offset,
                    v.size,
                    v.etag_hi,
                    v.etag_lo,
                    v.flags,
                    v.modified,
                    v.id(),
                    v.null,
                    v.marker,
                )
            } else {
                let Some(meta) = self.engine.get_object(b32, key.as_bytes()).ok() else {
                    return Ok(None);
                };
                (
                    meta.vol_offset,
                    meta.size,
                    meta.etag_hi,
                    meta.etag_lo,
                    unpack_flags(meta.bucket_flags),
                    meta.created_at.saturating_mul(1_000_000),
                    0,
                    true,
                    false,
                )
            };

        let mut attrs = if !is_marker && (flags & FLAG_ATTRS != 0) {
            let (vid, off) = split_offset(vol_offset);
            let vm = self.volumes.get(&vid).ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, format!("missing volume {vid}"))
            })?;
            vm.read_attrs(off)
                .map_err(|e| io::Error::other(format!("read_attrs vol {vid}@{off}: {e}")))?
        } else {
            Attrs::new()
        };

        if !is_marker {
            let mut updates = self.attr_updates.get(b32, key, vid_ver);
            updates.sort_by_key(|u| (u.created_at_ns, u.vol_offset));
            for upd in updates {
                let (uvid, uoff) = split_offset(upd.vol_offset);
                if let Some(uvm) = self.volumes.get(&uvid) {
                    if let Ok(raw) = uvm.read_needle_unmapped_verified(b32, uoff) {
                        if let Some((_, delta)) = decode_attr_update_payload(&raw) {
                            let tag = upd.group.tag();
                            if let Some(val) = delta.get(tag) {
                                attrs.set(tag, val);
                            }
                        }
                    }
                }
            }
        }

        Ok(Some(PartitionObjectInfo {
            bucket_id,
            key: key.to_string(),
            version_id: vid_ver,
            is_null_version: is_null,
            is_delete_marker: is_marker,
            vol_offset,
            logical_size,
            etag_hi,
            etag_lo,
            flags,
            created_at_ns,
            attrs,
        }))
    }

    /// Read and CRC32C-verify the full payload bytes of a needle at global `vol_offset`.
    pub fn read_payload_verified(&self, bucket_id: u16, vol_offset: u64) -> io::Result<Bytes> {
        let (vid, off) = split_offset(vol_offset);
        let vm = self
            .volumes
            .get(&vid)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("missing volume {vid}")))?;
        vm.read_needle_unmapped_verified(u32::from(bucket_id), off)
            .map_err(|e| io::Error::other(format!("read_needle_unmapped_verified: {e}")))
    }

    /// Read a byte range `[start, start + len)` of a needle payload via unmapped positioned reads.
    pub fn read_payload_range(
        &self,
        bucket_id: u16,
        vol_offset: u64,
        start: u64,
        len: u64,
    ) -> io::Result<Bytes> {
        let (vid, off) = split_offset(vol_offset);
        let vm = self
            .volumes
            .get(&vid)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("missing volume {vid}")))?;
        vm.read_needle_range_unmapped(u32::from(bucket_id), off, start, len)
            .map_err(|e| io::Error::other(format!("read_needle_range_unmapped: {e}")))
    }

    /// Resolve a logical `.rlog` record to its live `AWN3` needle bytes (attrs + payload) for tail shipping.
    /// Compaction-safe: resolves logically via `AwanStorageEngine`/`VersionStore`/`AttrUpdateStore`
    /// with fallback to advisory `(volume_id_hint, needle_offset_hint)` for tombstones/historical versions.
    pub fn read_record_for_tail_shipping(
        &self,
        rec: &RlogRecord,
    ) -> io::Result<Option<(ReplicatedNeedleSpec, Bytes)>> {
        if !rec.kind.is_object_op() {
            return Ok(None);
        }
        let b32 = u32::from(rec.bucket_id);
        let (vid, off) = match rec.kind {
            ReplRecordKind::Put => {
                let target_vid = if (rec.needle_flags & FLAG_VERSIONED) != 0 {
                    if (rec.needle_flags & FLAG_NULL_ID) != 0 {
                        Some(0)
                    } else {
                        Some(rec.created_at_ns)
                    }
                } else {
                    None
                };
                if let Some(info) = self.read_object_info(rec.bucket_id, &rec.key, target_vid)? {
                    if !info.is_delete_marker && info.created_at_ns == rec.created_at_ns {
                        split_offset(info.vol_offset)
                    } else {
                        (rec.volume_id_hint, rec.needle_offset_hint)
                    }
                } else {
                    (rec.volume_id_hint, rec.needle_offset_hint)
                }
            }
            ReplRecordKind::AttrUpdate => {
                let updates = self
                    .attr_updates
                    .get(b32, &rec.key, rec.target_seq_or_version);
                if let Some(u) = updates.iter().find(|u| u.created_at_ns == rec.created_at_ns) {
                    split_offset(u.vol_offset)
                } else {
                    (rec.volume_id_hint, rec.needle_offset_hint)
                }
            }
            ReplRecordKind::Delete => (rec.volume_id_hint, rec.needle_offset_hint),
            _ => return Ok(None),
        };

        let Some(vm) = self.volumes.get(&vid) else {
            return Ok(None);
        };
        let hdr = match vm.read_header(off) {
            Ok(h) => h,
            Err(_) => return Ok(None),
        };
        let attrs_raw = if hdr.attrs_len > 0 {
            vm.read_attrs_raw(off)
                .map_err(|e| io::Error::other(format!("tail read_attrs_raw: {e}")))?
        } else {
            Vec::new()
        };
        let payload = vm
            .read_needle_unmapped_verified(b32, off)
            .map_err(|e| io::Error::other(format!("tail read_needle: {e}")))?;

        let spec = ReplicatedNeedleSpec {
            op_kind: rec.kind,
            bucket_id: rec.bucket_id,
            key: rec.key.clone(),
            needle_flags: rec.needle_flags,
            created_at_ns: rec.created_at_ns,
            target_version_id: rec.target_seq_or_version,
            etag_hi: rec.etag_hi,
            etag_lo: rec.etag_lo,
            logical_size: rec.logical_size,
            attrs_raw,
            payload_crc32c: hdr.payload_crc32c,
            frame_digest: rec.frame_digest,
        };
        Ok(Some((spec, payload)))
    }

    /// List live unversioned/current objects in `bucket_id` matching `prefix`, ordered lexicographically.
    pub fn list_bucket_objects(&self, bucket_id: u16, prefix: &str) -> Vec<(String, ObjectMeta)> {
        let b32 = u32::from(bucket_id);
        let mut out = Vec::new();
        if let Some(bucket) = self.engine.buckets.get(&b32) {
            for (k_bytes, &row_idx) in &bucket.key_index {
                if let Ok(k) = std::str::from_utf8(k_bytes) {
                    if k.starts_with(prefix) {
                        out.push((k.to_string(), self.engine.table.get(row_idx)));
                    }
                }
            }
        }
        if let Some(ref spill) = self.engine.spill_index {
            if let Ok(rows) = spill.scan_prefix(b32, prefix.as_bytes(), None, usize::MAX) {
                let hot_keys: HashSet<String> = out.iter().map(|(k, _)| k.clone()).collect();
                for (k_bytes, meta) in rows {
                    if let Ok(k) = String::from_utf8(k_bytes) {
                        if !hot_keys.contains(&k) {
                            out.push((k, meta));
                        }
                    }
                }
                out.sort_by(|a, b| a.0.cmp(&b.0));
            }
        }
        out
    }

    /// List all version histories (objects + delete markers) in `bucket_id` matching `prefix`.
    pub fn list_bucket_versions(&self, bucket_id: u16, prefix: &str) -> Vec<(String, Vec<Version>)> {
        let b32 = u32::from(bucket_id);
        let mut by_key: BTreeMap<String, Vec<Version>> = BTreeMap::new();
        for (k, vs) in self.versions.iter_bucket_prefix(b32, prefix) {
            by_key.insert(k, vs);
        }
        // Include unversioned objects that have no VersionStore entry yet as null versions.
        for (k, meta) in self.list_bucket_objects(bucket_id, prefix) {
            by_key.entry(k).or_insert_with(|| {
                vec![Version {
                    ts: 0,
                    modified: meta.created_at.saturating_mul(1_000_000),
                    null: true,
                    marker: false,
                    vol_offset: meta.vol_offset,
                    size: meta.size,
                    etag_hi: meta.etag_hi,
                    etag_lo: meta.etag_lo,
                    part_count: 0,
                    flags: unpack_flags(meta.bucket_flags),
                }]
            });
        }
        by_key.into_iter().collect()
    }

    /// Cold diagnostic helper reading all live objects for `LEGACY_REPL_BUCKET_ID` from `AWN3` volumes.
    /// NEVER called on the request hot path.
    pub fn read_all_legacy_objects(&self) -> io::Result<BTreeMap<String, (Vec<u8>, String)>> {
        let mut out = BTreeMap::new();
        for (key, meta) in self.list_bucket_objects(LEGACY_REPL_BUCKET_ID, "") {
            let (vid, off) = split_offset(meta.vol_offset);
            let vm = self.volumes.get(&vid).ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, format!("missing volume {vid}"))
            })?;
            let payload = vm
                .read_needle_unmapped_verified(u32::from(LEGACY_REPL_BUCKET_ID), off)
                .map_err(|e| io::Error::other(format!("diagnostic read_needle: {e}")))?;
            let attrs = if unpack_flags(meta.bucket_flags) & FLAG_ATTRS != 0 {
                vm.read_attrs(off).ok()
            } else {
                None
            };
            let etag = format_etag(meta.etag_hi, meta.etag_lo, attrs.as_ref());
            out.insert(key, (payload.to_vec(), etag));
        }
        Ok(out)
    }

    /// Read a single legacy object's `(payload, etag, logical_size)` directly from its `AWN3` volume.
    pub fn read_legacy_object(
        &self,
        key: &str,
        include_payload: bool,
    ) -> io::Result<Option<(Vec<u8>, String, usize)>> {
        let Some(info) = self.read_object_info(LEGACY_REPL_BUCKET_ID, key, None)? else {
            return Ok(None);
        };
        if info.is_delete_marker {
            return Ok(None);
        }
        let etag = format_etag(info.etag_hi, info.etag_lo, Some(&info.attrs));
        let payload = if include_payload {
            self.read_payload_verified(LEGACY_REPL_BUCKET_ID, info.vol_offset)?
                .to_vec()
        } else {
            Vec::new()
        };
        Ok(Some((payload, etag, info.logical_size as usize)))
    }

    /// Check `If-None-Match: *` and `If-Match` preconditions against live `AWN3` metadata (zero payload read).
    pub fn check_precondition(
        &self,
        bucket_id: u16,
        key: &str,
        if_none_match: bool,
        if_match: Option<&str>,
    ) -> Result<(), String> {
        let existing = self
            .read_object_info(bucket_id, key, None)
            .map_err(|e| e.to_string())?
            .filter(|i| !i.is_delete_marker);
        if if_none_match && existing.is_some() {
            return Err("If-None-Match: * failed because key already exists".to_string());
        }
        if let Some(expected) = if_match {
            let current = existing
                .as_ref()
                .map(|i| format_etag(i.etag_hi, i.etag_lo, Some(&i.attrs)));
            if current.as_deref() != Some(expected) {
                return Err(format!(
                    "If-Match failed: expected {expected:?}, current {current:?}"
                ));
            }
        }
        Ok(())
    }

    /// Monotonic nanosecond version timestamp for `(bucket_id, key)`.
    pub fn next_version_ts(&self, bucket_id: u16, key: &str, now_ns: u64) -> u64 {
        let b32 = u32::from(bucket_id);
        let mut ts = self.versions.next_ts(b32, key, now_ns);
        if let Some(max_u) = self.attr_updates.max_ts(b32, key, 0) {
            ts = ts.max(max_u.saturating_add(1));
        }
        ts
    }

    // -----------------------------------------------------------------------
    // Sealed-volume catch-up: outbound manifest/chunking & inbound cutover
    // -----------------------------------------------------------------------

    fn expire_stale_transfer_pins(&mut self) {
        let now = Instant::now();
        self.in_flight_transfers
            .retain(|_, p| now.duration_since(p.last_touched) < TRANSFER_PIN_IDLE_LEASE);
    }

    /// Seal the current active volume (if non-empty) and pin all sealed volumes + `.rlog`
    /// watermark for an outbound sealed-volume catch-up transfer (`transfer_id`).
    pub fn prepare_sealed_manifest(
        &mut self,
        transfer_id: u64,
    ) -> io::Result<(u64, u64, Vec<SealedVolumeDescriptor>, String)> {
        self.expire_stale_transfer_pins();
        // If active volume has committed needles, seal it and roll to a fresh active volume so
        // every volume in the manifest is immutable during chunk transfer!
        let cur_active = self.active_volume();
        if cur_active.writers_in_flight() > 0 {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "cannot seal active volume while needle writers are in flight",
            ));
        }
        if cur_active.committed_end() > crate::volume::SECTOR_SIZE as u64 {
            cur_active
                .sync_now()
                .map_err(|e| io::Error::other(format!("sync before seal: {e}")))?;
            self.roll_active_volume()?;
            self.persist_meta_if_needed(true)?;
        }

        let mut descriptors = Vec::new();
        let mut pinned_vids = HashSet::new();
        for &vid in self.volumes.keys() {
            if vid == self.meta.active_volume_id {
                continue;
            }
            let dat_path = self.gen_dir.join(format!("volume_{:04}.dat", vid));
            let idx_path = self.gen_dir.join(format!("volume_{:04}.idx", vid));
            let dat_file = self.fs.open(&dat_path, FileKind::Data, false)?;
            let idx_file = self.fs.open(&idx_path, FileKind::Journal, false)?;
            let (dat_len, dat_sha256) = file_sha256_and_len(&*dat_file)?;
            let (idx_len, idx_sha256) = file_sha256_and_len(&*idx_file)?;
            descriptors.push(SealedVolumeDescriptor {
                volume_id: vid,
                dat_len,
                dat_sha256,
                idx_len,
                idx_sha256,
            });
            pinned_vids.insert(vid);
        }

        let rb_path = rolled_back_path(&self.gen_dir);
        let rolled_back_sha256 = if self.fs.exists(&rb_path) {
            let f = self.fs.open(&rb_path, FileKind::Journal, false)?;
            file_sha256_and_len(&*f)?.1
        } else {
            empty_sha256_hex()
        };

        let snapshot_seq = self.meta.applied_seq;
        let state_digest = self.state_digest();
        if transfer_id != 0 {
            self.in_flight_transfers.insert(
                transfer_id,
                TransferPin {
                    snapshot_seq,
                    volume_ids: pinned_vids,
                    last_touched: Instant::now(),
                },
            );
        }
        Ok((snapshot_seq, state_digest, descriptors, rolled_back_sha256))
    }

    /// Return current sealed-volume descriptors (already sealed volumes only, without rolling).
    pub fn list_sealed_volumes(&self) -> io::Result<Vec<SealedVolumeDescriptor>> {
        let mut descriptors = Vec::new();
        for &vid in self.volumes.keys() {
            if vid == self.meta.active_volume_id {
                continue;
            }
            let dat_path = self.gen_dir.join(format!("volume_{:04}.dat", vid));
            let idx_path = self.gen_dir.join(format!("volume_{:04}.idx", vid));
            if !self.fs.exists(&dat_path) || !self.fs.exists(&idx_path) {
                continue;
            }
            let dat_file = self.fs.open(&dat_path, FileKind::Data, false)?;
            let idx_file = self.fs.open(&idx_path, FileKind::Journal, false)?;
            let (dat_len, dat_sha256) = file_sha256_and_len(&*dat_file)?;
            let (idx_len, idx_sha256) = file_sha256_and_len(&*idx_file)?;
            descriptors.push(SealedVolumeDescriptor {
                volume_id: vid,
                dat_len,
                dat_sha256,
                idx_len,
                idx_sha256,
            });
        }
        Ok(descriptors)
    }

    /// Release an active transfer pin (e.g., on completion or abort).
    pub fn release_transfer_pin(&mut self, transfer_id: u64) {
        self.in_flight_transfers.remove(&transfer_id);
    }

    /// True if `volume_id` is pinned by any in-flight sealed-volume transfer (blocks compaction unlink).
    pub fn is_volume_pinned(&mut self, volume_id: u32) -> bool {
        self.expire_stale_transfer_pins();
        self.in_flight_transfers
            .values()
            .any(|p| p.volume_ids.contains(&volume_id))
    }

    /// Read one CRC-verified chunk (up to `4 MiB`) of a sealed `.dat`, `.idx`, or `rolled_back.bin`.
    pub fn read_sealed_chunk(
        &mut self,
        transfer_id: u64,
        volume_id: u32,
        file_kind: SealedFileKind,
        offset: u64,
        max_len: u32,
    ) -> io::Result<(Vec<u8>, u64, bool)> {
        if max_len == 0 || max_len as usize > MAX_SEALED_CHUNK_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("volume-chunk max_len {max_len} out of bounds (1..={MAX_SEALED_CHUNK_BYTES})"),
            ));
        }
        if let Some(pin) = self.in_flight_transfers.get_mut(&transfer_id) {
            pin.last_touched = Instant::now();
        }
        let (path, fk) = match file_kind {
            SealedFileKind::Dat => {
                if volume_id == 0 || volume_id == self.meta.active_volume_id {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("volume {volume_id} is not sealed"),
                    ));
                }
                (
                    self.gen_dir.join(format!("volume_{:04}.dat", volume_id)),
                    FileKind::Data,
                )
            }
            SealedFileKind::Idx => {
                if volume_id == 0 || volume_id == self.meta.active_volume_id {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("volume {volume_id} is not sealed"),
                    ));
                }
                (
                    self.gen_dir.join(format!("volume_{:04}.idx", volume_id)),
                    FileKind::Journal,
                )
            }
            SealedFileKind::RolledBack => {
                let p = rolled_back_path(&self.gen_dir);
                if !self.fs.exists(&p) {
                    return Ok((Vec::new(), 0, true));
                }
                (p, FileKind::Journal)
            }
        };
        let file = self.fs.open(&path, fk, false)?;
        let total_len = file.len()?;
        if offset >= total_len {
            return Ok((Vec::new(), total_len, true));
        }
        let to_read = ((total_len - offset) as usize).min(max_len as usize);
        let mut buf = vec![0u8; to_read];
        file.read_at(offset, &mut buf)?;
        let eof = offset + (to_read as u64) >= total_len;
        Ok((buf, total_len, eof))
    }

    /// Stage one incoming sealed-volume chunk into `gen_<next_gen:08>/` on a catching-up follower,
    /// driven strictly through [`fsm::sealed_catchup_step`].
    pub fn stage_sealed_chunk(
        &mut self,
        transfer_id: u64,
        volume_id: u32,
        file_kind: SealedFileKind,
        offset: u64,
        chunk: &[u8],
    ) -> io::Result<()> {
        let need_new = self
            .staged_transfer
            .as_ref()
            .is_none_or(|st| st.transfer_id != transfer_id);
        if need_new {
            if let Some(old) = self.staged_transfer.take() {
                let _ = self.fs.remove_dir_all(&gen_dir_path(&self.part_dir, old.next_data_gen));
            }
            let phase = sealed_catchup_step(SealedCatchUpPhase::Idle, SealedCatchUpEvent::Start)
                .map_err(|r| io::Error::other(r.why))?;
            let next_data_gen = self.meta.data_gen.saturating_add(1);
            let staging_dir = gen_dir_path(&self.part_dir, next_data_gen);
            let _ = self.fs.remove_dir_all(&staging_dir);
            self.fs.create_dir_all(&staging_dir)?;
            self.staged_transfer = Some(StagedTransfer {
                transfer_id,
                next_data_gen,
                phase,
                last_touched: Instant::now(),
            });
        }

        let st = self.staged_transfer.as_mut().unwrap();
        st.phase = sealed_catchup_step(st.phase, SealedCatchUpEvent::ChunkVerified)
            .map_err(|r| io::Error::other(r.why))?;
        st.last_touched = Instant::now();

        let staging_dir = gen_dir_path(&self.part_dir, st.next_data_gen);
        let (path, fk) = match file_kind {
            SealedFileKind::Dat => (
                staging_dir.join(format!("volume_{:04}.dat", volume_id)),
                FileKind::Journal,
            ),
            SealedFileKind::Idx => (
                staging_dir.join(format!("volume_{:04}.idx", volume_id)),
                FileKind::Journal,
            ),
            SealedFileKind::RolledBack => (rolled_back_path(&staging_dir), FileKind::Journal),
        };
        let f = self.fs.open(&path, fk, true)?;
        if !chunk.is_empty() {
            f.write_at(offset, chunk)?;
        }
        Ok(())
    }

    /// Atomically verify and commit staged `gen_<next_gen:08>/` via `fsm::sealed_catchup_step`,
    /// `fsm::replica_log_step(InstallSealed)`, `SnapshotWatermark`, and alternate `repl_meta.{0,1}` flip (§4.1, §4.3).
    #[allow(clippy::too_many_arguments)]
    pub fn commit_install_sealed(
        &mut self,
        epoch: Epoch,
        transfer_id: u64,
        snapshot_seq: u64,
        expected_state_digest: u64,
        volumes: &[SealedVolumeDescriptor],
        rolled_back_sha256: &str,
        disable_epoch_fencing: bool,
    ) -> Result<(u64, u64, u64), (&'static str, String)> {
        // 1. Validate epoch/seq via replica_log_step(InstallSealed).
        if !disable_epoch_fencing {
            let cur = ReplicaLogState {
                max_seen_epoch: self.meta.max_seen_epoch,
                applied_seq: self.meta.applied_seq,
            };
            match replica_log_step(
                cur,
                ReplicaLogEvent::InstallSealed {
                    epoch,
                    seq: snapshot_seq,
                },
            ) {
                Ok(ReplicaLogDecision::SealedInstalled(_)) => {}
                Err(r) if r.code == STALE_EPOCH.code => {
                    return Err((
                        "StaleEpoch",
                        format!("stale epoch: expected >= {}, got {epoch}", self.meta.max_seen_epoch),
                    ));
                }
                Err(r) => return Err(("StaleEpoch", r.why.to_string())),
                Ok(_) => return Err(("VolumeCorrupt", "unexpected replica_log_step decision".to_string())),
            }
        }

        // Empty-snapshot cutover (0 volumes): allow creating an empty staged incarnation on demand.
        if self.staged_transfer.is_none() && volumes.is_empty() {
            let phase = sealed_catchup_step(SealedCatchUpPhase::Idle, SealedCatchUpEvent::Start)
                .map_err(|r| ("TransferNotFound", r.why.to_string()))?;
            let next_data_gen = self.meta.data_gen.saturating_add(1);
            let staging_dir = gen_dir_path(&self.part_dir, next_data_gen);
            let _ = self.fs.remove_dir_all(&staging_dir);
            self.fs
                .create_dir_all(&staging_dir)
                .map_err(|e| ("VolumeCorrupt", e.to_string()))?;
            self.staged_transfer = Some(StagedTransfer {
                transfer_id,
                next_data_gen,
                phase,
                last_touched: Instant::now(),
            });
        }

        let Some(mut st) = self.staged_transfer.take() else {
            return Err((
                "TransferNotFound",
                format!("no staged transfer found for transfer_id {transfer_id}"),
            ));
        };
        if st.transfer_id != transfer_id {
            let _ = self.fs.remove_dir_all(&gen_dir_path(&self.part_dir, st.next_data_gen));
            return Err((
                "TransferNotFound",
                format!("transfer_id mismatch: staged {} != {transfer_id}", st.transfer_id),
            ));
        }

        let staging_dir = gen_dir_path(&self.part_dir, st.next_data_gen);
        let cleanup_abort = |fs: &Fs, dir: &Path, phase: SealedCatchUpPhase| {
            let aborted = sealed_catchup_step(phase, SealedCatchUpEvent::TransferError);
            debug_assert_eq!(aborted, Ok(SealedCatchUpPhase::Aborted));
            let _ = fs.remove_dir_all(dir);
        };

        st.phase = match sealed_catchup_step(st.phase, SealedCatchUpEvent::AllVolumesDownloaded) {
            Ok(p) => p,
            Err(r) => {
                let _ = self.fs.remove_dir_all(&staging_dir);
                return Err(("VolumeCorrupt", r.why.to_string()));
            }
        };

        // 2. Verify SHA-256 and exact length of every staged volume (.dat & .idx) and rolled_back.bin.
        let mut max_installed_vid = 0u32;
        for desc in volumes {
            max_installed_vid = max_installed_vid.max(desc.volume_id);
            let dat_path = staging_dir.join(format!("volume_{:04}.dat", desc.volume_id));
            let idx_path = staging_dir.join(format!("volume_{:04}.idx", desc.volume_id));
            let dat_file = match self.fs.open(&dat_path, FileKind::Journal, false) {
                Ok(f) => f,
                Err(e) => {
                    cleanup_abort(&self.fs, &staging_dir, st.phase);
                    return Err(("VolumeCorrupt", format!("missing staged dat {}: {e}", desc.volume_id)));
                }
            };
            let idx_file = match self.fs.open(&idx_path, FileKind::Journal, false) {
                Ok(f) => f,
                Err(e) => {
                    cleanup_abort(&self.fs, &staging_dir, st.phase);
                    return Err(("VolumeCorrupt", format!("missing staged idx {}: {e}", desc.volume_id)));
                }
            };
            if let Err(e) = dat_file.sync_all().and_then(|()| idx_file.sync_all()) {
                cleanup_abort(&self.fs, &staging_dir, st.phase);
                return Err(("VolumeCorrupt", format!("sync staged volume {}: {e}", desc.volume_id)));
            }
            let (dat_len, dat_sha) = match file_sha256_and_len(&*dat_file) {
                Ok(pair) => pair,
                Err(e) => {
                    cleanup_abort(&self.fs, &staging_dir, st.phase);
                    return Err(("VolumeCorrupt", e.to_string()));
                }
            };
            let (idx_len, idx_sha) = match file_sha256_and_len(&*idx_file) {
                Ok(pair) => pair,
                Err(e) => {
                    cleanup_abort(&self.fs, &staging_dir, st.phase);
                    return Err(("VolumeCorrupt", e.to_string()));
                }
            };
            if dat_len != desc.dat_len || dat_sha != desc.dat_sha256 {
                cleanup_abort(&self.fs, &staging_dir, st.phase);
                return Err((
                    "VolumeCorrupt",
                    format!(
                        "staged volume_{:04}.dat mismatch: len {dat_len}/{} sha {dat_sha}/{}",
                        desc.volume_id, desc.dat_len, desc.dat_sha256
                    ),
                ));
            }
            if idx_len != desc.idx_len || idx_sha != desc.idx_sha256 {
                cleanup_abort(&self.fs, &staging_dir, st.phase);
                return Err((
                    "VolumeCorrupt",
                    format!(
                        "staged volume_{:04}.idx mismatch: len {idx_len}/{} sha {idx_sha}/{}",
                        desc.volume_id, desc.idx_len, desc.idx_sha256
                    ),
                ));
            }
        }

        let rb_path = rolled_back_path(&staging_dir);
        let actual_rb_sha = if self.fs.exists(&rb_path) {
            match self.fs.open(&rb_path, FileKind::Journal, false).and_then(|f| {
                f.sync_all()?;
                file_sha256_and_len(&*f)
            }) {
                Ok((_, sha)) => sha,
                Err(e) => {
                    cleanup_abort(&self.fs, &staging_dir, st.phase);
                    return Err(("VolumeCorrupt", e.to_string()));
                }
            }
        } else {
            empty_sha256_hex()
        };
        if actual_rb_sha != rolled_back_sha256 {
            cleanup_abort(&self.fs, &staging_dir, st.phase);
            return Err((
                "VolumeCorrupt",
                format!("rolled_back.bin sha mismatch: {actual_rb_sha} != {rolled_back_sha256}"),
            ));
        }

        st.phase = match sealed_catchup_step(st.phase, SealedCatchUpEvent::VolumesVerified) {
            Ok(p) => p,
            Err(r) => {
                cleanup_abort(&self.fs, &staging_dir, st.phase);
                return Err(("VolumeCorrupt", r.why.to_string()));
            }
        };

        // 3. Stage-1 replay staged volumes and verify exact state_digest == expected_state_digest!
        let new_rb = match RolledBackSet::load(&*self.fs, &staging_dir) {
            Ok(rb) => rb,
            Err(e) => {
                cleanup_abort(&self.fs, &staging_dir, st.phase);
                return Err(("VolumeCorrupt", e.to_string()));
            }
        };
        let mut replay = match stage1_replay_volumes(
            &self.fs,
            &staging_dir,
            &new_rb,
            &self.cfg,
            &self.clock,
            self.enable_disk_spill,
        ) {
            Ok(r) => r,
            Err(e) => {
                cleanup_abort(&self.fs, &staging_dir, st.phase);
                return Err(("VolumeCorrupt", e.to_string()));
            }
        };
        let computed_digest = replay.digest.state_digest(snapshot_seq);
        let digest_matches = computed_digest == expected_state_digest;
        st.phase = match sealed_catchup_step(
            st.phase,
            SealedCatchUpEvent::TailReplayed { digest_matches },
        ) {
            Ok(p) => p,
            Err(r) => {
                cleanup_abort(&self.fs, &staging_dir, st.phase);
                return Err((
                    "DigestMismatch",
                    format!(
                        "{}: computed {computed_digest:#x} != expected {expected_state_digest:#x}",
                        r.why
                    ),
                ));
            }
        };
        debug_assert_eq!(st.phase, SealedCatchUpPhase::Committed);

        // Seal installed volumes and open a fresh active volume so subsequent writes never touch
        // the installed sealed volumes.
        if !volumes.is_empty() {
            for vm in replay.volumes.values() {
                vm.seal();
            }
            let next_active_vid = replay.active_volume_id.saturating_add(1);
            let active_vm = VolumeManager::open_with(
                &*self.fs,
                &staging_dir,
                next_active_vid,
                false,
                Arc::clone(&self.clock),
            )
            .map_err(|e| ("VolumeCorrupt", format!("open fresh active volume: {e}")))?;
            active_vm.set_max_span(self.cfg.volume_max_span);
            replay.volumes.insert(next_active_vid, Arc::new(active_vm));
            replay.active_volume_id = next_active_vid;
        }

        // 4. Write SnapshotWatermark as the first record of gen_<next>/repl_00000001.rlog (§4.1).
        let min_retained_seq = snapshot_seq.saturating_add(1);
        let mut new_rlog = RlogStore::open(
            Arc::clone(&self.fs),
            staging_dir.clone(),
            self.partition_id,
            min_retained_seq,
            self.cfg.rlog,
        )
        .map_err(|e| ("VolumeCorrupt", e.to_string()))?;
        let wm = RlogRecord {
            kind: ReplRecordKind::SnapshotWatermark,
            op_flags: 0,
            bucket_id: 0,
            epoch: epoch.max(1),
            seq: snapshot_seq,
            volume_id_hint: max_installed_vid,
            needle_offset_hint: 0,
            needle_total_len: 0,
            created_at_ns: self.clock.now_ns(),
            target_seq_or_version: 0,
            etag_hi: 0,
            etag_lo: 0,
            logical_size: 0,
            frame_digest: computed_digest,
            needle_flags: 0,
            key: String::new(),
        };
        new_rlog
            .append(wm, true)
            .map_err(|e| ("VolumeCorrupt", e.to_string()))?;
        let _ = self.fs.sync_dir(&staging_dir);

        // 5. Atomic repl_meta.{0,1} cutover pointing to data_gen = st.next_data_gen!
        let old_gen_dir = self.gen_dir.clone();
        let mut next_meta = ReplMeta {
            generation: self.meta.generation,
            data_gen: st.next_data_gen,
            partition_id: self.partition_id,
            max_seen_epoch: if disable_epoch_fencing {
                epoch
            } else {
                self.meta.max_seen_epoch.max(epoch)
            },
            applied_seq: snapshot_seq,
            min_retained_seq,
            active_rlog_seg: new_rlog.active_segment_id(),
            active_volume_id: replay.active_volume_id,
            state_digest: computed_digest,
        };
        let new_slot = write_repl_meta_next_slot(
            &*self.fs,
            &self.part_dir,
            self.meta_slot,
            &mut next_meta,
            true,
        )
        .map_err(|e| ("VolumeCorrupt", format!("sync repl_meta cutover: {e}")))?;

        // 6. Swap live state in memory and unlink the old incarnation directory!
        self.meta_slot = Some(new_slot);
        self.meta = next_meta;
        self.gen_dir = staging_dir;
        self.volumes = replay.volumes;
        self.rolled_back = new_rb;
        self.rlog = new_rlog;
        self.engine = replay.engine;
        self.versions = replay.versions;
        self.attr_updates = replay.attr_updates;
        self.digest = replay.digest;
        self.tail_digests.clear();
        self.recent_locations.clear();
        self.in_flight_transfers.clear();
        let _ = self.fs.remove_dir_all(&old_gen_dir);
        let _ = self.fs.sync_dir(&self.part_dir);

        Ok((self.meta.data_gen, self.meta.applied_seq, computed_digest))
    }

    /// Helper to read the active staging directory path for leader-local uncommitted multipart parts.
    pub fn staging_dir(&self) -> PathBuf {
        self.gen_dir.join(".staging")
    }
}

/// Extension on `VersionStore` needed for partition emptiness and version listing without
/// exposing private fields.
trait VersionStoreClusterExt {
    fn has_any_in_bucket(&self, b_id: u32) -> bool;
    fn iter_bucket_prefix(&self, b_id: u32, prefix: &str) -> Vec<(String, Vec<Version>)>;
}

impl VersionStoreClusterExt for VersionStore {
    fn has_any_in_bucket(&self, b_id: u32) -> bool {
        !self.keys_of(b_id, "").is_empty()
    }

    fn iter_bucket_prefix(&self, b_id: u32, prefix: &str) -> Vec<(String, Vec<Version>)> {
        self.keys_of(b_id, prefix)
            .into_iter()
            .filter_map(|k| self.versions(b_id, &k).map(|vs| (k, vs.to_vec())))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::ManualClock;
    use crate::meta_index::FLAG_ACTIVE;
    use crate::sim::SimFs;

    #[test]
    fn partition_store_round_trips_awn3_needles_attrs_and_state_digest_across_restart() {
        let fs = Arc::new(SimFs::new());
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(1_700_000_000_000_000_000));
        let part_dir = PathBuf::from("/cluster/partitions/p0000");
        let cfg = PartitionStoreConfig::default();

        let digest_before;
        {
            let mut store =
                PartitionStore::open(Arc::clone(&fs), part_dir.clone(), 0, cfg.clone(), Arc::clone(&clock), false)
                    .unwrap();
            let mut attrs = Attrs::new();
            attrs.set(crate::attrs::TAG_CONTENT_TYPE, b"text/plain");
            let attrs_raw = attrs.encode().unwrap();
            let payload = b"hello-awn3-cluster".to_vec();
            let (ehi, elo, _) = parse_or_hash_etag("0123456789abcdef0123456789abcdef");
            let spec = ReplicatedNeedleSpec::new(
                ReplRecordKind::Put,
                1,
                "greeting.txt".to_string(),
                FLAG_ACTIVE | FLAG_ATTRS,
                1_700_000_000_000_000_001,
                0,
                ehi,
                elo,
                payload.len() as u64,
                attrs_raw,
                crc32c::crc32c(&payload),
            );
            let prep = store.prepare_leader_needle(1, spec, &payload, false).unwrap();
            store.commit_leader_needle(prep, Durability::Strict, false).unwrap();
            digest_before = store.state_digest();
            assert_eq!(store.applied_seq(), 1);
            assert_eq!(store.max_seen_epoch(), 1);
            assert_eq!(store.live_entry_count(), 1);
        }

        // Reopen from SimFs: Stage-1 AWN3 replay + Stage-2 .rlog validation must preserve exact digest & payload!
        let reopened =
            PartitionStore::open(Arc::clone(&fs), part_dir, 0, cfg, clock, false).unwrap();
        assert_eq!(reopened.applied_seq(), 1);
        assert_eq!(reopened.max_seen_epoch(), 1);
        assert_eq!(reopened.state_digest(), digest_before);
        let info = reopened.read_object_info(1, "greeting.txt", None).unwrap().unwrap();
        assert_eq!(info.attrs.content_type(), Some("text/plain"));
        let bytes = reopened.read_payload_verified(1, info.vol_offset).unwrap();
        assert_eq!(&bytes[..], b"hello-awn3-cluster");
    }

    #[test]
    fn deferred_leader_abort_leaves_zero_orphan_on_restart() {
        let fs = Arc::new(SimFs::new());
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(1_700_000_000_000_000_000));
        let part_dir = PathBuf::from("/cluster/partitions/p0001");
        let cfg = PartitionStoreConfig::default();

        {
            let mut store =
                PartitionStore::open(Arc::clone(&fs), part_dir.clone(), 1, cfg.clone(), Arc::clone(&clock), false)
                    .unwrap();
            let payload = b"uncommitted-payload-never-visible".to_vec();
            let spec = ReplicatedNeedleSpec::new(
                ReplRecordKind::Put,
                1,
                "ghost.txt".to_string(),
                FLAG_ACTIVE,
                1_700_000_000_000_000_002,
                0,
                1,
                2,
                payload.len() as u64,
                Vec::new(),
                crc32c::crc32c(&payload),
            );
            let prep = store.prepare_leader_needle(1, spec, &payload, false).unwrap();
            store.abort_leader_needle(prep, true).unwrap();
            assert_eq!(store.applied_seq(), 0);
            assert!(store.read_object_info(1, "ghost.txt", None).unwrap().is_none());
        }

        let reopened = PartitionStore::open(fs, part_dir, 1, cfg, clock, false).unwrap();
        assert_eq!(reopened.applied_seq(), 0);
        assert_eq!(reopened.live_entry_count(), 0);
        assert!(reopened.read_object_info(1, "ghost.txt", None).unwrap().is_none());
    }

    #[test]
    fn sealed_volume_cutover_transfers_awn3_volumes_and_rejects_digest_mismatch() {
        let fs = Arc::new(SimFs::new());
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(1_700_000_000_000_000_000));
        let leader_dir = PathBuf::from("/leader/p0000");
        let follower_dir = PathBuf::from("/follower/p0000");
        let cfg = PartitionStoreConfig::default();

        let mut leader = PartitionStore::open(
            Arc::clone(&fs),
            leader_dir,
            0,
            cfg.clone(),
            Arc::clone(&clock),
            false,
        )
        .unwrap();
        for i in 1..=5u64 {
            let payload = format!("sealed-val-{i}").into_bytes();
            let spec = ReplicatedNeedleSpec::new(
                ReplRecordKind::Put,
                1,
                format!("obj-{i}"),
                FLAG_ACTIVE,
                1_700_000_000_000_000_000 + i,
                0,
                i,
                i * 10,
                payload.len() as u64,
                Vec::new(),
                crc32c::crc32c(&payload),
            );
            let prep = leader.prepare_leader_needle(1, spec, &payload, false).unwrap();
            leader.commit_leader_needle(prep, Durability::Strict, false).unwrap();
        }

        let (snap_seq, snap_digest, volumes, rb_sha) = leader.prepare_sealed_manifest(42).unwrap();
        assert_eq!(snap_seq, 5);
        assert!(!volumes.is_empty());

        let mut follower = PartitionStore::open(
            Arc::clone(&fs),
            follower_dir.clone(),
            0,
            cfg.clone(),
            Arc::clone(&clock),
            false,
        )
        .unwrap();

        // Stream all sealed chunks from leader to follower.
        for desc in &volumes {
            for fk in [SealedFileKind::Dat, SealedFileKind::Idx] {
                let mut offset = 0u64;
                loop {
                    let (chunk, _, eof) = leader
                        .read_sealed_chunk(42, desc.volume_id, fk, offset, 65_536)
                        .unwrap();
                    follower
                        .stage_sealed_chunk(42, desc.volume_id, fk, offset, &chunk)
                        .unwrap();
                    offset += chunk.len() as u64;
                    if eof {
                        break;
                    }
                }
            }
        }

        // Negative control: wrong expected_state_digest MUST be rejected and leave gen_00000001 intact.
        let bad = follower.commit_install_sealed(
            2,
            42,
            snap_seq,
            snap_digest ^ 1,
            &volumes,
            &rb_sha,
            false,
        );
        assert!(matches!(bad, Err(("DigestMismatch", _))));
        assert_eq!(follower.data_gen(), 1);
        assert_eq!(follower.applied_seq(), 0);

        // Re-stage and commit with matching digest: atomic data_gen 1 -> 2 cutover succeeds!
        for desc in &volumes {
            for fk in [SealedFileKind::Dat, SealedFileKind::Idx] {
                let mut offset = 0u64;
                loop {
                    let (chunk, _, eof) = leader
                        .read_sealed_chunk(43, desc.volume_id, fk, offset, 65_536)
                        .unwrap();
                    follower
                        .stage_sealed_chunk(43, desc.volume_id, fk, offset, &chunk)
                        .unwrap();
                    offset += chunk.len() as u64;
                    if eof {
                        break;
                    }
                }
            }
        }
        let (new_gen, applied, digest) = follower
            .commit_install_sealed(2, 43, snap_seq, snap_digest, &volumes, &rb_sha, false)
            .unwrap();
        assert_eq!(new_gen, 2);
        assert_eq!(applied, 5);
        assert_eq!(digest, snap_digest);
        assert_eq!(follower.min_retained_seq(), 6);

        // Restart follower and verify all 5 objects survived in gen_00000002 AWN3 volumes!
        drop(follower);
        let restarted = PartitionStore::open(fs, follower_dir, 0, cfg, clock, false).unwrap();
        assert_eq!(restarted.data_gen(), 2);
        assert_eq!(restarted.applied_seq(), 5);
        assert_eq!(restarted.state_digest(), snap_digest);
        for i in 1..=5u64 {
            let info = restarted
                .read_object_info(1, &format!("obj-{i}"), None)
                .unwrap()
                .unwrap();
            let got = restarted.read_payload_verified(1, info.vol_offset).unwrap();
            assert_eq!(got.as_ref(), format!("sealed-val-{i}").as_bytes());
        }
    }
}
