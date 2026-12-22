//! Multi-drive JBOD volume pool & hybrid SIMD Reed-Solomon erasure coding (#27).
//!
//! Owner decision (https://github.com/iskandarnorazli/Awanfs/issues/27#issuecomment-7673365223):
//! - Keep `FORMAT_VERSION = 3` volume/needle bytes completely unchanged.
//! - Small objects (`< erasure_threshold`, including all objects `< 1 MiB`) write whole
//!   needles across the JBOD volume pool using least-loaded + round-robin drive selection
//!   (zero chunk-splitting write amplification).
//! - Large objects (`>= erasure_threshold`, default 5 MiB) are striped across drives using
//!   SIMD Reed-Solomon (`K+M`) in dedicated `.ec` sidecar files + replicated JSON manifests,
//!   surviving up to `M` drive dropouts and returning a clean error on `M+1` failures.

use crate::erasure::{encode_stripe, reconstruct_stripe, ChecksummedShard, ErasureConfig, ErasureError};
use bytes::Bytes;

/// Narrow observability sink for erasure-coded reads so the storage pool stays independent
/// of the HTTP/Prometheus metrics layer.
pub trait ErasureMetrics {
    fn record_erasure_reconstruction(&self);
    fn record_erasure_degraded_read(&self);
}

impl<T: ErasureMetrics + ?Sized> ErasureMetrics for std::sync::Arc<T> {
    fn record_erasure_reconstruction(&self) {
        (**self).record_erasure_reconstruction();
    }
    fn record_erasure_degraded_read(&self) {
        (**self).record_erasure_degraded_read();
    }
}

/// Minimal part-extent view needed when streaming multipart parts into Reed-Solomon stripes.
pub trait PartExtentRef {
    fn part_size(&self) -> u64;
}
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};

/// Default threshold above which objects use Reed-Solomon striping across pool drives (5 MiB).
pub const DEFAULT_ERASURE_THRESHOLD: u64 = 5 * 1024 * 1024;

/// Default unencoded payload size per Reed-Solomon stripe (4 MiB).
pub const DEFAULT_STRIPE_DATA_SIZE: usize = 4 * 1024 * 1024;

const EC_SHARD_MAGIC: &[u8; 4] = b"AWEC";
const EC_SHARD_VERSION: u32 = 1;
const EC_HEADER_LEN: usize = 4 + 4 + 2 + 2 + 2 + 4 + 8 + 4; // 30 bytes

#[derive(Debug, Clone)]
pub struct PoolConfig {
    pub dirs: Vec<PathBuf>,
    pub erasure: ErasureConfig,
    pub erasure_threshold: u64,
    pub stripe_data_size: usize,
}

impl PoolConfig {
    pub fn new(dirs: Vec<PathBuf>) -> Result<Self, String> {
        if dirs.len() < 2 {
            return Err("JBOD volume pool requires at least 2 drive directories".to_string());
        }
        let erasure = ErasureConfig::for_drive_count(dirs.len())
            .map_err(|e| format!("invalid pool drive count {}: {}", dirs.len(), e))?;
        Ok(Self {
            dirs,
            erasure,
            erasure_threshold: DEFAULT_ERASURE_THRESHOLD,
            stripe_data_size: DEFAULT_STRIPE_DATA_SIZE,
        })
    }

    pub fn with_erasure(mut self, erasure: ErasureConfig) -> Result<Self, String> {
        if erasure.total_shards() > self.dirs.len() {
            return Err(format!(
                "erasure layout {}+{} requires {} drives, but only {} were configured",
                erasure.data_shards,
                erasure.parity_shards,
                erasure.total_shards(),
                self.dirs.len()
            ));
        }
        self.erasure = erasure;
        Ok(self)
    }

    pub fn with_erasure_threshold(mut self, threshold: u64) -> Self {
        self.erasure_threshold = threshold;
        self
    }

    pub fn with_stripe_data_size(mut self, stripe_data_size: usize) -> Self {
        self.stripe_data_size = stripe_data_size.max(4096);
        self
    }
}

/// Outcome of scrubbing one `.ec` sidecar shard on a pool drive (#864).
#[derive(Debug, Clone)]
pub enum EcShardScrubResult {
    Good {
        drive_idx: usize,
        ec_id: String,
        key: String,
    },
    Bad {
        drive_idx: usize,
        ec_id: String,
        key: String,
        error: String,
    },
}

#[derive(Debug)]
pub enum PoolError {
    Io(io::Error),
    Erasure(ErasureError),
    InsufficientShards { available: usize, required: usize },
    NoOnlineDrives,
    CorruptManifest(String),
}

impl std::fmt::Display for PoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "pool I/O error: {}", e),
            Self::Erasure(e) => write!(f, "erasure coding error: {}", e),
            Self::InsufficientShards { available, required } => write!(
                f,
                "insufficient healthy erasure shards: {} available, {} required",
                available, required
            ),
            Self::NoOnlineDrives => write!(f, "no online drives available in volume pool"),
            Self::CorruptManifest(msg) => write!(f, "corrupt pool manifest: {}", msg),
        }
    }
}

impl std::error::Error for PoolError {}

impl From<io::Error> for PoolError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<ErasureError> for PoolError {
    fn from(e: ErasureError) -> Self {
        match e {
            ErasureError::TooFewShards { available, required } => {
                Self::InsufficientShards { available, required }
            }
            other => Self::Erasure(other),
        }
    }
}

pub struct DriveSlot {
    pub index: usize,
    pub dir: PathBuf,
    pub active_volume_id: AtomicU32,
    pub bytes_written: AtomicU64,
    pub object_count: AtomicU64,
    pub online: AtomicBool,
}

impl DriveSlot {
    pub fn is_available(&self) -> bool {
        let cur = if self.online.load(Ordering::Relaxed) {
            crate::fsm::DriveHealth::Online
        } else {
            crate::fsm::DriveHealth::Offline
        };
        let ev = if self.dir.exists() {
            crate::fsm::DriveHealthEvent::ProbeDirPresent
        } else {
            crate::fsm::DriveHealthEvent::ProbeDirMissing
        };
        crate::fsm::drive_health_step(cur, ev) == crate::fsm::DriveHealth::Online
    }
}

/// Replicated sidecar metadata for one erasure-coded object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EcObjectRecord {
    pub ec_id: String,
    pub bucket_id: u32,
    pub key: String,
    #[serde(default)]
    pub version_id: Option<String>,
    pub size: u64,
    pub etag_hi: u64,
    pub etag_lo: u64,
    pub etag: String,
    pub part_count: u16,
    pub created_at_ns: u64,
    pub flags: u16,
    pub data_shards: usize,
    pub parity_shards: usize,
    pub stripe_data_size: usize,
    pub stripe_count: u32,
    pub vol_offset: u64,
    pub deleted: bool,
}

type EcObjectKey = (u32, String, Option<String>);

pub struct VolumePool {
    drives: Vec<DriveSlot>,
    erasure: ErasureConfig,
    erasure_threshold: u64,
    stripe_data_size: usize,
    rr_cursor: AtomicUsize,
    ec_objects: RwLock<HashMap<EcObjectKey, EcObjectRecord>>,
    next_ec_seq: AtomicU64,
}

impl VolumePool {
    pub fn new(config: PoolConfig) -> Result<Self, String> {
        if config.dirs.len() < 2 {
            return Err("JBOD volume pool requires at least 2 drive directories".to_string());
        }
        if config.erasure.total_shards() > config.dirs.len() {
            return Err("erasure shard count exceeds drive count".to_string());
        }
        let mut drives = Vec::with_capacity(config.dirs.len());
        for (idx, dir) in config.dirs.into_iter().enumerate() {
            let _ = fs::create_dir_all(&dir);
            let active_vol_id = (idx as u32) + 1;
            drives.push(DriveSlot {
                index: idx,
                dir,
                active_volume_id: AtomicU32::new(active_vol_id),
                bytes_written: AtomicU64::new(0),
                object_count: AtomicU64::new(0),
                online: AtomicBool::new(true),
            });
        }
        Ok(Self {
            drives,
            erasure: config.erasure,
            erasure_threshold: config.erasure_threshold,
            stripe_data_size: config.stripe_data_size,
            rr_cursor: AtomicUsize::new(0),
            ec_objects: RwLock::new(HashMap::new()),
            next_ec_seq: AtomicU64::new(1),
        })
    }

    pub fn drive_count(&self) -> usize {
        self.drives.len()
    }

    pub fn drives(&self) -> &[DriveSlot] {
        &self.drives
    }

    pub fn erasure_config(&self) -> ErasureConfig {
        self.erasure
    }

    pub fn erasure_threshold(&self) -> u64 {
        self.erasure_threshold
    }

    pub fn stripe_data_size(&self) -> usize {
        self.stripe_data_size
    }

    pub fn set_active_volume_id(&self, drive_idx: usize, vol_id: u32) {
        if let Some(slot) = self.drives.get(drive_idx) {
            slot.active_volume_id.store(vol_id, Ordering::Release);
        }
    }

    pub fn active_volume_id(&self, drive_idx: usize) -> Option<u32> {
        self.drives
            .get(drive_idx)
            .map(|s| s.active_volume_id.load(Ordering::Acquire))
    }

    /// Returns `true` if `vol_id` is currently the active write volume on any drive in the pool (#838).
    pub fn is_active_volume_id(&self, vol_id: u32) -> bool {
        self.drives
            .iter()
            .any(|s| s.active_volume_id.load(Ordering::Acquire) == vol_id)
    }

    /// Returns the drive index whose active write volume is `vol_id`, if any (#838).
    pub fn drive_index_for_active_volume(&self, vol_id: u32) -> Option<usize> {
        self.drives
            .iter()
            .find(|s| s.active_volume_id.load(Ordering::Acquire) == vol_id)
            .map(|s| s.index)
    }

    pub fn set_drive_offline(&self, drive_idx: usize, offline: bool) {
        if let Some(slot) = self.drives.get(drive_idx) {
            let cur = if slot.online.load(Ordering::Acquire) {
                crate::fsm::DriveHealth::Online
            } else {
                crate::fsm::DriveHealth::Offline
            };
            let ev = if offline {
                crate::fsm::DriveHealthEvent::MarkOffline
            } else {
                crate::fsm::DriveHealthEvent::MarkOnline
            };
            let next = crate::fsm::drive_health_step(cur, ev);
            slot.online
                .store(next == crate::fsm::DriveHealth::Online, Ordering::Release);
        }
    }

    pub fn drives_online(&self) -> usize {
        self.drives.iter().filter(|d| d.is_available()).count()
    }

    /// Returns `(drive_index, object_count, bytes_written, online)` for each drive.
    pub fn drive_stats(&self) -> Vec<(usize, u64, u64, bool)> {
        self.drives
            .iter()
            .map(|d| {
                (
                    d.index,
                    d.object_count.load(Ordering::Relaxed),
                    d.bytes_written.load(Ordering::Relaxed),
                    d.is_available(),
                )
            })
            .collect()
    }

    /// Selects the least-loaded online drive for a whole-needle small object write,
    /// breaking ties via round-robin so equal-size objects spread evenly across all drives.
    pub fn select_drive_for_small_object(&self) -> Result<usize, PoolError> {
        let n = self.drives.len();
        let start = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % n;
        let mut best: Option<(usize, u64, u64)> = None;
        for step in 0..n {
            let idx = (start + step) % n;
            let d = &self.drives[idx];
            if !d.is_available() {
                continue;
            }
            let bytes = d.bytes_written.load(Ordering::Relaxed);
            let objs = d.object_count.load(Ordering::Relaxed);
            match best {
                None => best = Some((idx, bytes, objs)),
                Some((_, b_bytes, b_objs)) if (bytes, objs) < (b_bytes, b_objs) => {
                    best = Some((idx, bytes, objs));
                }
                _ => {}
            }
        }
        best.map(|(idx, _, _)| idx).ok_or(PoolError::NoOnlineDrives)
    }

    pub fn record_small_object_write(&self, drive_idx: usize, bytes: u64) {
        if let Some(slot) = self.drives.get(drive_idx) {
            slot.bytes_written.fetch_add(bytes, Ordering::Relaxed);
            slot.object_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn is_ec_object(&self, bucket_id: u32, key: &str) -> bool {
        self.is_ec_object_version(bucket_id, key, None)
    }

    pub fn is_ec_object_version(&self, bucket_id: u32, key: &str, version_id: Option<&str>) -> bool {
        self.ec_objects
            .read()
            .contains_key(&(bucket_id, key.to_string(), version_id.map(str::to_string)))
    }

    pub fn get_ec_record(&self, bucket_id: u32, key: &str) -> Option<EcObjectRecord> {
        self.get_ec_record_version(bucket_id, key, None)
    }

    pub fn get_ec_record_version(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: Option<&str>,
    ) -> Option<EcObjectRecord> {
        self.ec_objects
            .read()
            .get(&(bucket_id, key.to_string(), version_id.map(str::to_string)))
            .cloned()
    }

    /// Removes a stale EC entry from the in-memory index without writing a tombstone (used on
    /// boot when a newer volume needle or tombstone supersedes an unversioned EC manifest).
    pub fn remove_ec_in_memory(&self, bucket_id: u32, key: &str, version_id: Option<&str>) {
        self.ec_objects
            .write()
            .remove(&(bucket_id, key.to_string(), version_id.map(str::to_string)));
    }

    /// Updates `vol_offset` on any in-memory EC record whose needle was relocated by compaction (#862).
    pub fn update_ec_vol_offset(&self, bucket_id: u32, key: &str, old_offset: u64, new_offset: u64) {
        let mut map = self.ec_objects.write();
        for ((b, k, _), rec) in map.iter_mut() {
            if *b == bucket_id && k == key && rec.vol_offset == old_offset {
                rec.vol_offset = new_offset;
            }
        }
    }

    fn alloc_ec_id(&self, bucket_id: u32, key: &str, created_at_ns: u64) -> String {
        let seq = self.next_ec_seq.fetch_add(1, Ordering::Relaxed);
        let kh = xxhash_rust::xxh3::xxh3_64(key.as_bytes());
        format!("{:08x}-{:016x}-{:016x}-{:08x}", bucket_id, kh, created_at_ns, seq)
    }

    /// Writes a large object from an in-memory slice as Reed-Solomon (`K+M`) `.ec` shard files.
    #[allow(clippy::too_many_arguments)]
    pub fn write_ec_object_from_slice(
        &self,
        bucket_id: u32,
        key: &str,
        data: &[u8],
        etag_hi: u64,
        etag_lo: u64,
        etag: String,
        part_count: u16,
        created_at_ns: u64,
        flags: u16,
        vol_offset: u64,
    ) -> Result<EcObjectRecord, PoolError> {
        self.write_ec_object_from_slice_version(
            bucket_id,
            key,
            None,
            data,
            etag_hi,
            etag_lo,
            etag,
            part_count,
            created_at_ns,
            flags,
            vol_offset,
        )
    }

    /// Version-aware variant of `write_ec_object_from_slice` (#862).
    #[allow(clippy::too_many_arguments)]
    pub fn write_ec_object_from_slice_version(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: Option<String>,
        data: &[u8],
        etag_hi: u64,
        etag_lo: u64,
        etag: String,
        part_count: u16,
        created_at_ns: u64,
        flags: u16,
        vol_offset: u64,
    ) -> Result<EcObjectRecord, PoolError> {
        let mut cursor = io::Cursor::new(data);
        self.write_ec_object_from_reader_version(
            bucket_id,
            key,
            version_id,
            &mut cursor,
            data.len() as u64,
            etag_hi,
            etag_lo,
            etag,
            part_count,
            created_at_ns,
            flags,
            vol_offset,
        )
    }

    /// Writes a large multipart object by streaming its staged part files stripe-by-stripe
    /// into Reed-Solomon (`K+M`) `.ec` shard files across drives.
    #[allow(clippy::too_many_arguments)]
    pub fn write_ec_object_from_parts<E, F>(
        &self,
        bucket_id: u32,
        key: &str,
        extents: &[E],
        total_size: u64,
        etag_hi: u64,
        etag_lo: u64,
        etag: String,
        created_at_ns: u64,
        flags: u16,
        vol_offset: u64,
        read_part: F,
    ) -> Result<EcObjectRecord, PoolError>
    where
        E: PartExtentRef,
        F: Fn(&E) -> io::Result<Bytes>,
    {
        self.write_ec_object_from_parts_version(
            bucket_id,
            key,
            None,
            extents,
            total_size,
            etag_hi,
            etag_lo,
            etag,
            created_at_ns,
            flags,
            vol_offset,
            read_part,
        )
    }

    /// Version-aware variant of `write_ec_object_from_parts` (#862).
    #[allow(clippy::too_many_arguments)]
    pub fn write_ec_object_from_parts_version<E, F>(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: Option<String>,
        extents: &[E],
        total_size: u64,
        etag_hi: u64,
        etag_lo: u64,
        etag: String,
        created_at_ns: u64,
        flags: u16,
        vol_offset: u64,
        read_part: F,
    ) -> Result<EcObjectRecord, PoolError>
    where
        E: PartExtentRef,
        F: Fn(&E) -> io::Result<Bytes>,
    {
        let mut reader = PartChainReader::new(extents, read_part);
        self.write_ec_object_from_reader_version(
            bucket_id,
            key,
            version_id,
            &mut reader,
            total_size,
            etag_hi,
            etag_lo,
            etag,
            extents.len() as u16,
            created_at_ns,
            flags,
            vol_offset,
        )
    }

    /// Streams an arbitrary `std::io::Read` source stripe-by-stripe into Reed-Solomon (`K+M`)
    /// `.ec` shard files and replicated JSON manifests without materializing the full object in
    /// heap RAM (#862).
    #[allow(clippy::too_many_arguments)]
    pub fn write_ec_object_from_reader_version<R: Read>(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: Option<String>,
        reader: &mut R,
        total_size: u64,
        etag_hi: u64,
        etag_lo: u64,
        etag: String,
        part_count: u16,
        created_at_ns: u64,
        flags: u16,
        vol_offset: u64,
    ) -> Result<EcObjectRecord, PoolError> {
        let k = self.erasure.data_shards;
        let m = self.erasure.parity_shards;
        let total_shards = k + m;
        let stripe_size = self.stripe_data_size;
        let stripe_count = if total_size == 0 {
            0u32
        } else {
            total_size.div_ceil(stripe_size as u64) as u32
        };

        let ec_id = self.alloc_ec_id(bucket_id, key, created_at_ns);

        // Open one temporary `.ec.tmp` file per shard drive (drives 0..total_shards).
        let mut temp_files: Vec<Option<(PathBuf, PathBuf, File)>> = Vec::with_capacity(total_shards);
        let mut writable_drives = 0usize;
        for (shard_idx, slot) in self.drives.iter().enumerate().take(total_shards) {
            if !slot.is_available() {
                temp_files.push(None);
                continue;
            }
            let ec_dir = slot.dir.join("ec");
            if fs::create_dir_all(&ec_dir).is_err() {
                temp_files.push(None);
                continue;
            }
            let tmp_path = ec_dir.join(format!("{}.ec.tmp", ec_id));
            let final_path = ec_dir.join(format!("{}.ec", ec_id));
            match File::create(&tmp_path) {
                Ok(mut f) => {
                    let hdr = encode_ec_header(
                        shard_idx as u16,
                        k as u16,
                        m as u16,
                        stripe_count,
                        total_size,
                        stripe_size as u32,
                    );
                    if f.write_all(&hdr).is_ok() {
                        writable_drives += 1;
                        temp_files.push(Some((tmp_path, final_path, f)));
                    } else {
                        let _ = fs::remove_file(&tmp_path);
                        temp_files.push(None);
                    }
                }
                Err(_) => temp_files.push(None),
            }
        }

        if writable_drives < k {
            for (tmp, _, _) in temp_files.into_iter().flatten() {
                let _ = fs::remove_file(tmp);
            }
            return Err(PoolError::InsufficientShards {
                available: writable_drives,
                required: k,
            });
        }

        // Stream input stripe-by-stripe and encode each stripe with SIMD Reed-Solomon.
        let mut remaining = total_size;
        let mut stripe_buf = vec![0u8; stripe_size];
        for _ in 0..stripe_count {
            let to_read = (remaining as usize).min(stripe_size);
            let slice = &mut stripe_buf[..to_read];
            reader.read_exact(slice)?;
            remaining -= to_read as u64;

            let shards = encode_stripe(slice, k, m)?;
            let mut ok_writes = 0usize;
            for (shard_idx, shard) in shards.iter().enumerate() {
                let mut failed_tmp: Option<PathBuf> = None;
                if let Some((ref tmp_path, _, ref mut file)) = temp_files[shard_idx] {
                    let mut prefix = [0u8; 8];
                    prefix[0..4].copy_from_slice(&(shard.data.len() as u32).to_le_bytes());
                    prefix[4..8].copy_from_slice(&shard.crc32c.to_le_bytes());
                    if file.write_all(&prefix).is_ok() && file.write_all(&shard.data).is_ok() {
                        ok_writes += 1;
                    } else {
                        failed_tmp = Some(tmp_path.clone());
                    }
                }
                if let Some(tmp) = failed_tmp {
                    temp_files[shard_idx] = None;
                    let _ = fs::remove_file(tmp);
                }
            }
            if ok_writes < k {
                for (tmp, _, _) in temp_files.into_iter().flatten() {
                    let _ = fs::remove_file(tmp);
                }
                return Err(PoolError::InsufficientShards {
                    available: ok_writes,
                    required: k,
                });
            }
        }

        // Sync and atomically rename every written `.ec` shard file.
        let mut committed_shards = 0usize;
        for (shard_idx, entry) in temp_files.into_iter().enumerate() {
            if let Some((tmp_path, final_path, file)) = entry {
                let sync_ok = file.sync_data().is_ok();
                drop(file);
                if sync_ok
                    && fs::rename(&tmp_path, &final_path).is_ok()
                    && final_path
                        .parent()
                        .is_none_or(|p| crate::vfile::sync_dir_path(p).is_ok())
                {
                    committed_shards += 1;
                    let shard_bytes = total_size.div_ceil(k as u64);
                    self.drives[shard_idx]
                        .bytes_written
                        .fetch_add(shard_bytes, Ordering::Relaxed);
                } else {
                    let _ = fs::remove_file(&tmp_path);
                }
            }
        }

        if committed_shards < k {
            return Err(PoolError::InsufficientShards {
                available: committed_shards,
                required: k,
            });
        }

        let record = EcObjectRecord {
            ec_id: ec_id.clone(),
            bucket_id,
            key: key.to_string(),
            version_id: version_id.clone(),
            size: total_size,
            etag_hi,
            etag_lo,
            etag,
            part_count,
            created_at_ns,
            flags,
            data_shards: k,
            parity_shards: m,
            stripe_data_size: stripe_size,
            stripe_count,
            vol_offset,
            deleted: false,
        };

        self.persist_ec_manifest(&record)?;
        let prev = self
            .ec_objects
            .write()
            .insert((bucket_id, key.to_string(), version_id), record.clone());
        // Clean up superseded `.ec` shards and `.json` manifests after committing the replacement
        // so repeated overwrites of the same key/version never leak disk space (#862).
        if let Some(old) = prev {
            if old.ec_id != record.ec_id {
                self.remove_ec_files(&old.ec_id, true);
            }
        }
        Ok(record)
    }

    fn remove_ec_files(&self, ec_id: &str, remove_manifest: bool) {
        for slot in &self.drives {
            if !slot.is_available() {
                continue;
            }
            let shard_path = slot.dir.join("ec").join(format!("{}.ec", ec_id));
            let _ = fs::remove_file(shard_path);
            if remove_manifest {
                let manifest_path = slot.dir.join("ec").join("manifests").join(format!("{}.json", ec_id));
                let _ = fs::remove_file(manifest_path);
            }
        }
    }

    fn persist_ec_manifest(&self, record: &EcObjectRecord) -> Result<(), PoolError> {
        let json = serde_json::to_vec(record)
            .map_err(|e| PoolError::CorruptManifest(format!("serialize manifest: {}", e)))?;
        let mut written = 0usize;
        for slot in &self.drives {
            if !slot.is_available() {
                continue;
            }
            let dir = slot.dir.join("ec").join("manifests");
            if fs::create_dir_all(&dir).is_err() {
                continue;
            }
            let tmp = dir.join(format!("{}.json.tmp", record.ec_id));
            let dst = dir.join(format!("{}.json", record.ec_id));
            if let Ok(mut f) = File::create(&tmp) {
                if f.write_all(&json).is_ok() && f.sync_data().is_ok() {
                    drop(f);
                    if fs::rename(&tmp, &dst).is_ok() && crate::vfile::sync_dir_path(&dir).is_ok() {
                        written += 1;
                    } else {
                        let _ = fs::remove_file(&tmp);
                    }
                } else {
                    drop(f);
                    let _ = fs::remove_file(&tmp);
                }
            }
        }
        if written == 0 {
            return Err(PoolError::NoOnlineDrives);
        }
        Ok(())
    }

    /// Reads an entire erasure-coded object, transparently reconstructing up to `M` missing
    /// or corrupt shards via SIMD Reed-Solomon.
    pub fn read_ec_object<M: ErasureMetrics>(
        &self,
        bucket_id: u32,
        key: &str,
        metrics: &M,
    ) -> Result<Option<Bytes>, PoolError> {
        self.read_ec_object_version(bucket_id, key, None, metrics)
    }

    /// Version-aware variant of `read_ec_object` (#862).
    pub fn read_ec_object_version<M: ErasureMetrics>(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: Option<&str>,
        metrics: &M,
    ) -> Result<Option<Bytes>, PoolError> {
        let record = match self.get_ec_record_version(bucket_id, key, version_id) {
            Some(r) => r,
            None => return Ok(None),
        };
        let bytes = self.read_ec_range_inner(&record, 0, record.size, metrics)?;
        Ok(Some(bytes))
    }

    /// Reads byte range `[start, start + len)` of an erasure-coded object, decoding only
    /// the stripes overlapping the requested range.
    pub fn read_ec_range<M: ErasureMetrics>(
        &self,
        bucket_id: u32,
        key: &str,
        start: u64,
        len: u64,
        metrics: &M,
    ) -> Result<Option<Bytes>, PoolError> {
        self.read_ec_range_version(bucket_id, key, None, start, len, metrics)
    }

    /// Version-aware variant of `read_ec_range` (#862).
    pub fn read_ec_range_version<M: ErasureMetrics>(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: Option<&str>,
        start: u64,
        len: u64,
        metrics: &M,
    ) -> Result<Option<Bytes>, PoolError> {
        let record = match self.get_ec_record_version(bucket_id, key, version_id) {
            Some(r) => r,
            None => return Ok(None),
        };
        let bytes = self.read_ec_range_inner(&record, start, len, metrics)?;
        Ok(Some(bytes))
    }

    /// Streams an erasure-coded object stripe-by-stripe into `sink`, transparently reconstructing
    /// up to `M` missing or corrupt shards without materializing the full object in RAM (#862).
    pub fn stream_ec_object_version<M: ErasureMetrics, F>(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: Option<&str>,
        metrics: &M,
        mut sink: F,
    ) -> Result<Option<u64>, PoolError>
    where
        F: FnMut(&[u8]) -> Result<(), PoolError>,
    {
        let record = match self.get_ec_record_version(bucket_id, key, version_id) {
            Some(r) => r,
            None => return Ok(None),
        };
        if record.size == 0 {
            return Ok(Some(0));
        }
        let stripe_size = record.stripe_data_size as u64;
        let mut pos = 0u64;
        while pos < record.size {
            let chunk_len = (record.size - pos).min(stripe_size);
            let chunk = self.read_ec_range_inner(&record, pos, chunk_len, metrics)?;
            sink(&chunk)?;
            pos += chunk_len;
        }
        Ok(Some(record.size))
    }

    fn read_ec_range_inner<M: ErasureMetrics>(
        &self,
        record: &EcObjectRecord,
        start: u64,
        len: u64,
        metrics: &M,
    ) -> Result<Bytes, PoolError> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let end = start.checked_add(len).ok_or_else(|| {
            PoolError::CorruptManifest("range overflow".to_string())
        })?;
        if end > record.size {
            return Err(PoolError::CorruptManifest(format!(
                "range {}..{} exceeds object size {}",
                start, end, record.size
            )));
        }

        let k = record.data_shards;
        let m = record.parity_shards;
        let total_shards = k + m;
        let stripe_size = record.stripe_data_size as u64;
        let first_stripe = (start / stripe_size) as u32;
        let last_stripe = ((end - 1) / stripe_size) as u32;

        // Open shard files across drives 0..total_shards and validate headers.
        let mut shard_files: Vec<Option<File>> = Vec::with_capacity(total_shards);
        let mut open_count = 0usize;
        for shard_idx in 0..total_shards {
            let slot = match self.drives.get(shard_idx) {
                Some(s) if s.is_available() => s,
                _ => {
                    shard_files.push(None);
                    continue;
                }
            };
            let path = slot.dir.join("ec").join(format!("{}.ec", record.ec_id));
            match open_and_verify_ec_shard(&path, shard_idx as u16, record) {
                Ok(f) => {
                    open_count += 1;
                    shard_files.push(Some(f));
                }
                Err(_) => {
                    shard_files.push(None);
                }
            }
        }

        if open_count < k {
            return Err(PoolError::InsufficientShards {
                available: open_count,
                required: k,
            });
        }

        // Advance past stripes before `first_stripe` by reading record headers sequentially.
        // Each stripe record is `[len: u32][crc: u32][len bytes]`.
        let mut out = Vec::with_capacity(len as usize);
        let mut any_degraded = false;

        for stripe_idx in 0..=last_stripe {
            let stripe_start = (stripe_idx as u64) * stripe_size;
            let stripe_orig_len = (record.size - stripe_start).min(stripe_size) as usize;
            let expected_shard_len = stripe_orig_len.div_ceil(k);
            let need_stripe = stripe_idx >= first_stripe;

            let mut stripe_shards: Vec<Option<ChecksummedShard>> =
                if need_stripe { Vec::with_capacity(total_shards) } else { Vec::new() };

            for shard_slot in &mut shard_files {
                if !need_stripe {
                    if let Some(ref mut f) = shard_slot {
                        if skip_stripe_record(f, expected_shard_len).is_err() {
                            *shard_slot = None;
                        }
                    }
                    continue;
                }
                let shard = match shard_slot {
                    Some(ref mut f) => match read_stripe_record(f, expected_shard_len) {
                        Ok(s) => Some(s),
                        Err(_) => {
                            *shard_slot = None;
                            None
                        }
                    },
                    None => None,
                };
                stripe_shards.push(shard);
            }

            if !need_stripe {
                continue;
            }

            let (stripe_bytes, degraded) =
                reconstruct_stripe(&mut stripe_shards, k, m, stripe_orig_len)?;
            if degraded {
                any_degraded = true;
                metrics.record_erasure_reconstruction();
            }

            let slice_lo = start.saturating_sub(stripe_start) as usize;
            let slice_hi = (end.min(stripe_start + stripe_orig_len as u64) - stripe_start) as usize;
            out.extend_from_slice(&stripe_bytes[slice_lo..slice_hi]);
        }

        if any_degraded {
            metrics.record_erasure_degraded_read();
        }

        Ok(Bytes::from(out))
    }

    /// Opens an incremental stripe-by-stripe reader for `[start, start + len)` of an erasure-coded
    /// object, validating that at least `K` online shards have intact `AWEC` headers synchronously
    /// before returning so HTTP handlers can fail closed with `503 ServiceUnavailable` before
    /// sending response headers (F69, #884).
    pub fn open_ec_range_stream(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: Option<&str>,
        start: u64,
        len: u64,
    ) -> Result<Option<EcRangeStream>, PoolError> {
        let record = match self.get_ec_record_version(bucket_id, key, version_id) {
            Some(r) => r,
            None => return Ok(None),
        };
        if record.stripe_data_size == 0 || record.data_shards == 0 {
            return Err(PoolError::CorruptManifest(format!(
                "invalid EC geometry stripe_data_size={} data_shards={}",
                record.stripe_data_size, record.data_shards
            )));
        }
        let end = start.checked_add(len).ok_or_else(|| {
            PoolError::CorruptManifest("range overflow".to_string())
        })?;
        if end > record.size {
            return Err(PoolError::CorruptManifest(format!(
                "range {}..{} exceeds object size {}",
                start, end, record.size
            )));
        }

        let k = record.data_shards;
        let m = record.parity_shards;
        let total_shards = k + m;
        let mut shard_files: Vec<Option<File>> = Vec::with_capacity(total_shards);
        let mut open_count = 0usize;
        for shard_idx in 0..total_shards {
            let slot = match self.drives.get(shard_idx) {
                Some(s) if s.is_available() => s,
                _ => {
                    shard_files.push(None);
                    continue;
                }
            };
            let path = slot.dir.join("ec").join(format!("{}.ec", record.ec_id));
            match open_and_verify_ec_shard(&path, shard_idx as u16, &record) {
                Ok(f) => {
                    open_count += 1;
                    shard_files.push(Some(f));
                }
                Err(_) => {
                    shard_files.push(None);
                }
            }
        }
        if open_count < k {
            return Err(PoolError::InsufficientShards {
                available: open_count,
                required: k,
            });
        }

        let stripe_size = record.stripe_data_size as u64;
        let (first_stripe, last_stripe, done) = if len == 0 {
            (0, 0, true)
        } else {
            ((start / stripe_size) as u32, ((end - 1) / stripe_size) as u32, false)
        };
        Ok(Some(EcRangeStream {
            record,
            shard_files,
            start,
            end,
            first_stripe,
            last_stripe,
            next_stripe: 0,
            any_degraded: false,
            done,
        }))
    }

    /// Deletes an erasure-coded object from the in-memory index and writes a tombstone
    /// manifest across online drives (and removes its `.ec` shard files).
    pub fn delete_ec_object(&self, bucket_id: u32, key: &str, deleted_at_ns: u64) {
        self.delete_ec_object_version(bucket_id, key, None, deleted_at_ns);
    }

    /// Version-aware variant of `delete_ec_object` (#862).
    pub fn delete_ec_object_version(
        &self,
        bucket_id: u32,
        key: &str,
        version_id: Option<&str>,
        deleted_at_ns: u64,
    ) {
        let removed = self
            .ec_objects
            .write()
            .remove(&(bucket_id, key.to_string(), version_id.map(str::to_string)));
        if let Some(mut rec) = removed {
            rec.deleted = true;
            rec.created_at_ns = deleted_at_ns.max(rec.created_at_ns.saturating_add(1));
            let _ = self.persist_ec_manifest(&rec);
            self.remove_ec_files(&rec.ec_id, false);
        }
    }

    /// Replicates `buckets.manifest` from the primary drive to every other online drive
    /// so bucket definitions survive Drive 0 dropout across restarts.
    pub fn replicate_buckets_manifest(&self, primary_manifest: &Path) {
        let Ok(bytes) = fs::read(primary_manifest) else {
            return;
        };
        for slot in &self.drives {
            if !slot.is_available() {
                continue;
            }
            let dst = slot.dir.join("buckets.manifest");
            if dst == primary_manifest {
                continue;
            }
            let tmp = slot.dir.join("buckets.manifest.tmp");
            if let Ok(mut f) = File::create(&tmp) {
                if f.write_all(&bytes).is_ok() && f.sync_data().is_ok() {
                    drop(f);
                    if fs::rename(&tmp, &dst).is_ok() {
                        let _ = crate::vfile::sync_dir_path(&slot.dir);
                    }
                } else {
                    drop(f);
                    let _ = fs::remove_file(&tmp);
                }
            }
        }
    }

    /// Scans `ec/manifests/*.json` across all online drives at boot, deduplicates by
    /// `(bucket_id, key, version_id)` keeping the newest `created_at_ns`, populates the in-memory
    /// EC index, and returns all live (non-deleted) `EcObjectRecord`s.
    pub fn load_ec_manifests_at_boot(&self) -> Vec<EcObjectRecord> {
        let mut latest: HashMap<EcObjectKey, EcObjectRecord> = HashMap::new();
        for slot in &self.drives {
            if !slot.is_available() {
                continue;
            }
            let dir = slot.dir.join("ec").join("manifests");
            let Ok(entries) = fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) != Some("json") {
                    continue;
                }
                let Ok(bytes) = fs::read(&path) else {
                    continue;
                };
                let Ok(rec) = serde_json::from_slice::<EcObjectRecord>(&bytes) else {
                    continue;
                };
                if rec.ec_id.is_empty()
                    || !rec
                        .ec_id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
                    || (!rec.deleted && (rec.stripe_data_size == 0 || rec.data_shards == 0))
                {
                    continue;
                }
                let k = (rec.bucket_id, rec.key.clone(), rec.version_id.clone());
                match latest.get(&k) {
                    Some(prev) if prev.created_at_ns > rec.created_at_ns => {}
                    Some(prev) if prev.created_at_ns == rec.created_at_ns && prev.deleted && !rec.deleted => {}
                    _ => {
                        latest.insert(k, rec);
                    }
                }
            }
        }
        let mut live = Vec::new();
        let mut map = self.ec_objects.write();
        map.clear();
        for (k, rec) in latest {
            if !rec.deleted {
                live.push(rec.clone());
                map.insert(k, rec);
            }
        }
        live
    }

    /// Scrubs every `.ec` sidecar shard of every live erasure-coded object across all online
    /// pool drives at up to `rate_bytes_per_sec` (0 = unlimited), verifying both the `AWEC`
    /// header and per-stripe CRC32C checksums (#864).
    pub fn scrub_ec_shards<F>(&self, rate_bytes_per_sec: u64, stop: &AtomicBool, mut visitor: F)
    where
        F: FnMut(EcShardScrubResult),
    {
        let records: Vec<EcObjectRecord> = self.ec_objects.read().values().cloned().collect();
        let started = std::time::Instant::now();
        let mut spent: u64 = 0;

        for rec in records {
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let total_shards = rec.data_shards + rec.parity_shards;
            let stripe_size = rec.stripe_data_size as u64;
            for shard_idx in 0..total_shards {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let Some(slot) = self.drives.get(shard_idx) else {
                    continue;
                };
                if !slot.is_available() {
                    continue;
                }
                let path = slot.dir.join("ec").join(format!("{}.ec", rec.ec_id));
                let mut err_msg: Option<String> = None;
                match open_and_verify_ec_shard(&path, shard_idx as u16, &rec) {
                    Ok(mut file) => {
                        for stripe_idx in 0..rec.stripe_count {
                            if stop.load(Ordering::Relaxed) {
                                break;
                            }
                            let stripe_start = (stripe_idx as u64) * stripe_size;
                            let stripe_orig_len =
                                (rec.size.saturating_sub(stripe_start)).min(stripe_size) as usize;
                            let expected_shard_len = stripe_orig_len.div_ceil(rec.data_shards);
                            match read_stripe_record(&mut file, expected_shard_len) {
                                Ok(shard) => {
                                    spent = spent.saturating_add(shard.data.len() as u64);
                                    if crc32c::crc32c(&shard.data) != shard.crc32c {
                                        err_msg = Some(format!(
                                            "stripe {} CRC32C mismatch in {}",
                                            stripe_idx,
                                            path.display()
                                        ));
                                        break;
                                    }
                                }
                                Err(e) => {
                                    err_msg = Some(format!(
                                        "stripe {} read/format error in {}: {}",
                                        stripe_idx,
                                        path.display(),
                                        e
                                    ));
                                    break;
                                }
                            }
                            if rate_bytes_per_sec > 0 {
                                let want_secs = spent as f64 / rate_bytes_per_sec as f64;
                                let elapsed = started.elapsed().as_secs_f64();
                                if want_secs > elapsed {
                                    std::thread::sleep(std::time::Duration::from_secs_f64(
                                        (want_secs - elapsed).min(0.25),
                                    ));
                                }
                            }
                        }
                    }
                    Err(e) => {
                        err_msg = Some(format!("header/open error in {}: {}", path.display(), e));
                    }
                }
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                match err_msg {
                    None => visitor(EcShardScrubResult::Good {
                        drive_idx: shard_idx,
                        ec_id: rec.ec_id.clone(),
                        key: rec.key.clone(),
                    }),
                    Some(error) => visitor(EcShardScrubResult::Bad {
                        drive_idx: shard_idx,
                        ec_id: rec.ec_id.clone(),
                        key: rec.key.clone(),
                        error,
                    }),
                }
            }
        }
    }
}

/// Incremental stripe-by-stripe reader for `[start, end)` of an erasure-coded object (F69, #884).
/// Holds open shard file descriptors once and reconstructs at most one stripe in RAM at a time.
pub struct EcRangeStream {
    record: EcObjectRecord,
    shard_files: Vec<Option<File>>,
    start: u64,
    end: u64,
    first_stripe: u32,
    last_stripe: u32,
    next_stripe: u32,
    any_degraded: bool,
    done: bool,
}

impl EcRangeStream {
    /// Reads and reconstructs the next stripe overlapping `[start, end)`, returning the exact
    /// requested byte slice for that stripe, or `Ok(None)` when the range is complete.
    pub fn next_chunk<M: ErasureMetrics>(
        &mut self,
        metrics: &M,
    ) -> Result<Option<Vec<u8>>, PoolError> {
        if self.done {
            return Ok(None);
        }
        let k = self.record.data_shards;
        let m = self.record.parity_shards;
        let total_shards = k + m;
        let stripe_size = self.record.stripe_data_size as u64;

        // Skip stripes strictly before `first_stripe` once on the first call.
        while self.next_stripe < self.first_stripe {
            let stripe_start = (self.next_stripe as u64) * stripe_size;
            let stripe_orig_len = (self.record.size - stripe_start).min(stripe_size) as usize;
            let expected_shard_len = stripe_orig_len.div_ceil(k);
            for shard_slot in &mut self.shard_files {
                if let Some(ref mut f) = shard_slot {
                    if skip_stripe_record(f, expected_shard_len).is_err() {
                        *shard_slot = None;
                    }
                }
            }
            self.next_stripe += 1;
        }

        if self.next_stripe > self.last_stripe {
            self.done = true;
            if self.any_degraded {
                metrics.record_erasure_degraded_read();
            }
            return Ok(None);
        }

        let stripe_idx = self.next_stripe;
        self.next_stripe += 1;

        let stripe_start = (stripe_idx as u64) * stripe_size;
        let stripe_orig_len = (self.record.size - stripe_start).min(stripe_size) as usize;
        let expected_shard_len = stripe_orig_len.div_ceil(k);

        let mut stripe_shards: Vec<Option<ChecksummedShard>> = Vec::with_capacity(total_shards);
        for shard_slot in &mut self.shard_files {
            let shard = match shard_slot {
                Some(ref mut f) => match read_stripe_record(f, expected_shard_len) {
                    Ok(s) => Some(s),
                    Err(_) => {
                        *shard_slot = None;
                        None
                    }
                },
                None => None,
            };
            stripe_shards.push(shard);
        }

        let (stripe_bytes, degraded) =
            reconstruct_stripe(&mut stripe_shards, k, m, stripe_orig_len)?;
        if degraded {
            self.any_degraded = true;
            metrics.record_erasure_reconstruction();
        }

        let slice_lo = self.start.saturating_sub(stripe_start) as usize;
        let slice_hi = (self.end.min(stripe_start + stripe_orig_len as u64) - stripe_start) as usize;
        let out = if slice_lo == 0 && slice_hi == stripe_bytes.len() {
            stripe_bytes
        } else {
            stripe_bytes[slice_lo..slice_hi].to_vec()
        };

        if self.next_stripe > self.last_stripe {
            self.done = true;
            if self.any_degraded {
                metrics.record_erasure_degraded_read();
            }
        }
        Ok(Some(out))
    }
}

fn encode_ec_header(
    shard_index: u16,
    data_shards: u16,
    parity_shards: u16,
    stripe_count: u32,
    original_size: u64,
    stripe_data_size: u32,
) -> [u8; EC_HEADER_LEN] {
    let mut hdr = [0u8; EC_HEADER_LEN];
    hdr[0..4].copy_from_slice(EC_SHARD_MAGIC);
    hdr[4..8].copy_from_slice(&EC_SHARD_VERSION.to_le_bytes());
    hdr[8..10].copy_from_slice(&shard_index.to_le_bytes());
    hdr[10..12].copy_from_slice(&data_shards.to_le_bytes());
    hdr[12..14].copy_from_slice(&parity_shards.to_le_bytes());
    hdr[14..18].copy_from_slice(&stripe_count.to_le_bytes());
    hdr[18..26].copy_from_slice(&original_size.to_le_bytes());
    hdr[26..30].copy_from_slice(&stripe_data_size.to_le_bytes());
    hdr
}

fn open_and_verify_ec_shard(
    path: &Path,
    expected_shard_idx: u16,
    record: &EcObjectRecord,
) -> io::Result<File> {
    let mut f = File::open(path)?;
    let mut hdr = [0u8; EC_HEADER_LEN];
    f.read_exact(&mut hdr)?;
    if &hdr[0..4] != EC_SHARD_MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad AWEC magic"));
    }
    let version = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
    let shard_idx = u16::from_le_bytes(hdr[8..10].try_into().unwrap());
    let data_shards = u16::from_le_bytes(hdr[10..12].try_into().unwrap());
    let parity_shards = u16::from_le_bytes(hdr[12..14].try_into().unwrap());
    let stripe_count = u32::from_le_bytes(hdr[14..18].try_into().unwrap());
    let original_size = u64::from_le_bytes(hdr[18..26].try_into().unwrap());
    let stripe_data_size = u32::from_le_bytes(hdr[26..30].try_into().unwrap());
    if version != EC_SHARD_VERSION
        || shard_idx != expected_shard_idx
        || data_shards as usize != record.data_shards
        || parity_shards as usize != record.parity_shards
        || stripe_count != record.stripe_count
        || original_size != record.size
        || stripe_data_size as usize != record.stripe_data_size
    {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "AWEC header mismatch"));
    }
    Ok(f)
}

fn skip_stripe_record(f: &mut File, expected_len: usize) -> io::Result<()> {
    let mut prefix = [0u8; 8];
    f.read_exact(&mut prefix)?;
    let len = u32::from_le_bytes(prefix[0..4].try_into().unwrap()) as usize;
    if len != expected_len {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "shard stripe len mismatch"));
    }
    use std::io::Seek;
    f.seek(io::SeekFrom::Current(len as i64))?;
    Ok(())
}

fn read_stripe_record(f: &mut File, expected_len: usize) -> io::Result<ChecksummedShard> {
    let mut prefix = [0u8; 8];
    f.read_exact(&mut prefix)?;
    let len = u32::from_le_bytes(prefix[0..4].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(prefix[4..8].try_into().unwrap());
    if len != expected_len {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "shard stripe len mismatch"));
    }
    let mut data = vec![0u8; len];
    f.read_exact(&mut data)?;
    Ok(ChecksummedShard { data, crc32c: crc })
}

struct PartChainReader<'a, E, F> {
    extents: &'a [E],
    read_part: F,
    idx: usize,
    cur: Bytes,
    pos: usize,
}

impl<'a, E, F> PartChainReader<'a, E, F> {
    fn new(extents: &'a [E], read_part: F) -> Self {
        Self {
            extents,
            read_part,
            idx: 0,
            cur: Bytes::new(),
            pos: 0,
        }
    }
}

impl<E, F> Read for PartChainReader<'_, E, F>
where
    E: PartExtentRef,
    F: Fn(&E) -> io::Result<Bytes>,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.pos >= self.cur.len() {
            if self.idx >= self.extents.len() {
                return Ok(0);
            }
            let ext = &self.extents[self.idx];
            self.idx += 1;
            let bytes = (self.read_part)(ext)?;
            let take = (ext.part_size() as usize).min(bytes.len());
            self.cur = bytes.slice(..take);
            self.pos = 0;
        }
        let avail = self.cur.len() - self.pos;
        let n = avail.min(buf.len());
        buf[..n].copy_from_slice(&self.cur[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct TestErasureMetrics {
        reconstructions: AtomicU64,
        degraded_reads: AtomicU64,
    }

    impl ErasureMetrics for TestErasureMetrics {
        fn record_erasure_reconstruction(&self) {
            self.reconstructions.fetch_add(1, Ordering::Relaxed);
        }
        fn record_erasure_degraded_read(&self) {
            self.degraded_reads.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl TestErasureMetrics {
        fn erasure_degraded_reads(&self) -> u64 {
            self.degraded_reads.load(Ordering::Relaxed)
        }
        fn erasure_reconstructions(&self) -> u64 {
            self.reconstructions.load(Ordering::Relaxed)
        }
    }

    fn temp_dirs(tag: &str, n: usize) -> Vec<PathBuf> {
        use crate::clock::{Clock, SystemClock};
        let nanos = SystemClock.now_ns();
        let base = std::env::temp_dir().join(format!("awanfs_pool_unit_{}_{}_{}", tag, std::process::id(), nanos));
        (0..n)
            .map(|i| {
                let d = base.join(format!("d{}", i));
                fs::create_dir_all(&d).unwrap();
                d
            })
            .collect()
    }

    #[test]
    fn small_drive_selection_is_balanced() {
        let dirs = temp_dirs("bal", 4);
        let pool = VolumePool::new(PoolConfig::new(dirs).unwrap()).unwrap();
        for _ in 0..100 {
            let idx = pool.select_drive_for_small_object().unwrap();
            pool.record_small_object_write(idx, 64 * 1024);
        }
        for (_, count, _, online) in pool.drive_stats() {
            assert!(online);
            assert_eq!(count, 25);
        }
    }

    #[test]
    fn ec_write_degraded_read_and_m_plus_1_failure() {
        let dirs = temp_dirs("ec_unit", 4);
        let cfg = PoolConfig::new(dirs.clone())
            .unwrap()
            .with_erasure_threshold(1024)
            .with_stripe_data_size(64 * 1024);
        let pool = VolumePool::new(cfg).unwrap();
        let metrics = TestErasureMetrics::default();

        let payload: Vec<u8> = (0..200_000).map(|i| (i * 13 % 251) as u8).collect();
        pool.write_ec_object_from_slice(
            1,
            "large.bin",
            &payload,
            1,
            2,
            "etag-1".to_string(),
            0,
            1000,
            1,
            4096,
        )
        .unwrap();

        // Healthy read
        let got = pool.read_ec_object(1, "large.bin", &metrics).unwrap().unwrap();
        assert_eq!(&got[..], &payload[..]);
        assert_eq!(metrics.erasure_degraded_reads(), 0);

        // 1 drive offline -> degraded reconstruction succeeds
        pool.set_drive_offline(0, true);
        let got = pool.read_ec_object(1, "large.bin", &metrics).unwrap().unwrap();
        assert_eq!(&got[..], &payload[..]);
        assert_eq!(metrics.erasure_degraded_reads(), 1);
        assert!(metrics.erasure_reconstructions() >= 1);

        // Range read under 1-drive failure
        let range = pool
            .read_ec_range(1, "large.bin", 50_000, 30_000, &metrics)
            .unwrap()
            .unwrap();
        assert_eq!(&range[..], &payload[50_000..80_000]);

        // 2 drives offline (M+1) -> InsufficientShards error
        pool.set_drive_offline(1, true);
        let err = pool.read_ec_object(1, "large.bin", &metrics).unwrap_err();
        assert!(matches!(err, PoolError::InsufficientShards { available: 2, required: 3 }));
    }
}
