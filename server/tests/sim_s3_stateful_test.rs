//! #771: Expanded deterministic simulation covering:
//! 1. Parent-directory fsync loss and torn-rename recovery over `SimFs::new_with_dir_fsync()`.
//! 2. Combined stateful S3 DST interleaving bucket versioning, multipart uploads, Object Lock
//!    retention/legal hold (`Attrs` + `0x200` attr-update needles), lifecycle expiration
//!    (`expiry_step`), and background volume compaction with seeded crashes and restarts.

use s3_server::attrs::{decode_attr_update, encode_attr_update, Attrs};
use s3_server::clock::{Clock, ManualClock};
use s3_server::fsm::{
    expiry_step, lock_step_with_clock, upload_step, versioning_step, ExpiryAction, ExpiryFacts,
    ExpiryRuleAction, LifecycleTarget, Lock, LockEvent, PartSseC, RetentionMode, UploadEncryption,
    UploadEvent, UploadState,
};
use s3_server::manifest::{MetaStore, ReplayFrom};
use s3_server::meta_compaction::Policy;
use s3_server::meta_index::{
    FLAG_ACTIVE, FLAG_ATTR_UPDATE, FLAG_MULTIPART, FLAG_TOMBSTONE, FLAG_VERSIONED,
    FLAG_VERSION_DELETE,
};
use s3_server::multipart::{decode_extents_manifest, encode_extents_manifest, PartExtent};
use s3_server::object_lock::Retention;
use s3_server::segment::{sort_key, Entry, SegEntry};
use s3_server::sim::{CrashMode, FaultPoint, SimFault, SimFs, SimRng};
use s3_server::sim_joint::{meta_from_put, open_sim_volume, volume_ids_in_fs};
use s3_server::versions::{iso8601, Event as VersionEvent, Version, VersionStore, Versioning};
use s3_server::vfile::{FileKind, VolFile, VolFs};
use s3_server::volume::{global_offset, split_offset, VolumeError, VolumeManager};
use s3_server::work::WorkCounters;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const BUCKET_ID: u32 = 1;
const BUCKET_ID_U16: u16 = 1;
const DAY_SECONDS: u64 = 86_400;
const BASE_EPOCH_SEC: u64 = 1_800_000_000;
const DEFAULT_S3_SEEDS: u64 = 120;
const OPS_PER_S3_SEED: usize = 72;

fn s3_seed_budget() -> u64 {
    std::env::var("AWAN_SIM_S3_SEEDS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_S3_SEEDS)
}

fn fnv1a_mix(hash: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *hash ^= u64::from(b);
        *hash = hash.wrapping_mul(0x1000_0000_01B3);
    }
}

fn deterministic_payload(seed_tag: u64, len: usize) -> Vec<u8> {
    let mut rng = SimRng::new(seed_tag ^ 0xA5A5_5A5A_7710_0001);
    let mut out = vec![0u8; len];
    for chunk in out.chunks_mut(8) {
        let word = rng.next_u64().to_le_bytes();
        let n = chunk.len();
        chunk.copy_from_slice(&word[..n]);
    }
    out
}

fn open_volume(
    fs: &Arc<SimFs>,
    dir: &Path,
    vol_id: u32,
    max_span: u64,
    clock: Arc<ManualClock>,
    work: &Arc<WorkCounters>,
) -> Result<Arc<VolumeManager<SimFs>>, VolumeError> {
    open_sim_volume(fs, dir, vol_id, max_span, clock, work)
}

fn volume_ids(fs: &SimFs, dir: &Path) -> Vec<u32> {
    volume_ids_in_fs(fs, dir)
}

fn lock_from_attrs(attrs: &Attrs) -> Lock {
    let retention = attrs
        .retention()
        .expect("valid retention attr")
        .map(|r| (r.mode, r.retain_until_epoch));
    let legal_hold = attrs.legal_hold().expect("valid legal hold attr").unwrap_or(false);
    Lock {
        retention,
        legal_hold,
    }
}

fn attrs_from_lock(lock: Lock) -> Attrs {
    let mut attrs = Attrs::new();
    let ret = lock.retention.map(|(mode, until)| Retention {
        mode,
        retain_until_epoch: until,
        retain_until_date: iso8601(until.saturating_mul(1_000_000_000)),
    });
    attrs.set_retention(ret.as_ref());
    attrs.set_legal_hold(lock.legal_hold);
    attrs
}

// ============================================================================
// Pillar 1: Dir-fsync / torn-rename recovery DST
// ============================================================================

#[test]
fn negative_control_unsynced_rename_lost_on_crash() {
    let fs = SimFs::new_with_dir_fsync();
    let dir = Path::new("sim_dir_neg");
    let config = dir.join("bucket_manifest.log");
    let tmp = dir.join("bucket_manifest.tmp");

    let f1 = fs.open(&config, FileKind::Segment, true).unwrap();
    f1.write_at(0, b"gen=1").unwrap();
    f1.sync_data().unwrap();
    fs.sync_dir(dir).unwrap();

    // Write + sync_data + rename WITHOUT sync_dir.
    let f2 = fs.open(&tmp, FileKind::Segment, true).unwrap();
    f2.write_at(0, b"gen=2").unwrap();
    f2.sync_data().unwrap();
    fs.rename(&tmp, &config).unwrap();

    // Negative control: crashing without sync_dir MUST lose the rename.
    let (crashed, stats) = fs.crashed_with_stats(CrashMode::DropUnsynced, &mut SimRng::new(771));
    assert_eq!(stats.reverted_renames, 1);
    assert_eq!(
        crashed.open(&config, FileKind::Segment, false).unwrap().contents(),
        b"gen=1",
        "negative control: un-fsynced rename must revert on crash"
    );

    // Positive control: sync_dir persists the rename across crash.
    fs.sync_dir(dir).unwrap();
    let (durable, stats_ok) = fs.crashed_with_stats(CrashMode::DropUnsynced, &mut SimRng::new(771));
    assert_eq!(stats_ok.reverted_renames, 0);
    assert_eq!(
        durable.open(&config, FileKind::Segment, false).unwrap().contents(),
        b"gen=2",
        "sync_dir must make rename durable"
    );
}

#[test]
fn dir_fsync_recovery_handles_unsynced_entries_and_reverted_renames() {
    let dir = PathBuf::from("sim_dir_fsync");
    let meta_dir = dir.join("meta");
    let cfg_path = dir.join("config.json");
    let cfg_tmp = dir.join("config.tmp");

    let mut total_dir_eio = 0u64;
    let mut total_dir_lost = 0u64;
    let mut total_reverted_renames = 0u64;

    for seed in 0..60u64 {
        let mut rng = SimRng::new(seed ^ 0x7710_D12F_5A1C_0001);
        let clock = Arc::new(ManualClock::new(BASE_EPOCH_SEC * 1_000_000_000));
        let work = Arc::new(WorkCounters::default());
        let mut fs = Arc::new(SimFs::new_with_dir_fsync());
        let max_span = 128 * 1024u64;

        // Baseline durable config file.
        let base_cfg = fs.open(&cfg_path, FileKind::Segment, true).unwrap();
        base_cfg.write_at(0, b"cfg=0").unwrap();
        base_cfg.sync_data().unwrap();
        fs.sync_dir(&dir).unwrap();
        let mut durable_cfg = b"cfg=0".to_vec();
        let mut cfg_gen = 0u64;

        let mut volumes: BTreeMap<u32, Arc<VolumeManager<SimFs>>> = BTreeMap::new();
        volumes.insert(1, open_volume(&fs, &dir, 1, max_span, Arc::clone(&clock), &work).unwrap());
        let mut active_id = 1u32;
        let mut meta = MetaStore::open(Arc::clone(&fs), &dir, Arc::clone(&work)).unwrap();
        let mut memtable: BTreeMap<Vec<u8>, Entry> = BTreeMap::new();
        let mut durable_kv: BTreeMap<String, Vec<u8>> = BTreeMap::new();

        for step in 0..24u64 {
            match rng.below(5) {
                0..=1 => {
                    // Durable PUT (with rollover if needed).
                    let key = format!("k{:02}", rng.below(10));
                    let payload = deterministic_payload((seed << 16) | step, 4096);
                    let res = volumes[&active_id].write_needle_with_attrs(
                        BUCKET_ID_U16,
                        &key,
                        &[],
                        &payload,
                        FLAG_ACTIVE,
                        step + 1,
                        payload.len() as u64,
                        None,
                    );
                    let loc = match res {
                        Ok(l) => l,
                        Err(VolumeError::VolumeFull { .. }) => {
                            let next_id = active_id + 1;
                            if rng.below(4) == 0 {
                                fs.arm_dir_sync(&dir, SimFault::Eio);
                            }
                            match open_volume(&fs, &dir, next_id, max_span, Arc::clone(&clock), &work) {
                                Ok(vm) => {
                                    volumes.insert(next_id, vm);
                                    active_id = next_id;
                                    match volumes[&active_id].write_needle_with_attrs(
                                        BUCKET_ID_U16,
                                        &key,
                                        &[],
                                        &payload,
                                        FLAG_ACTIVE,
                                        step + 1,
                                        payload.len() as u64,
                                        None,
                                    ) {
                                        Ok(l) => l,
                                        Err(_) => continue,
                                    }
                                }
                                Err(_) => continue,
                            }
                        }
                        Err(_) => continue,
                    };
                    if volumes[&active_id].sync_now().is_ok() {
                        let goff = global_offset(active_id, loc.offset);
                        let meta_row = meta_from_put(
                            goff,
                            payload.len() as u32,
                            step + 1,
                            clock.now_ns(),
                        );
                        memtable.insert(sort_key(BUCKET_ID, key.as_bytes()), Entry::Row(meta_row));
                        durable_kv.insert(key, payload);
                    }
                }
                2 => {
                    // Flush MetaStore, occasionally arming a dir-sync fault on dir/meta.
                    if !memtable.is_empty() {
                        if rng.below(3) == 0 {
                            let fault = if rng.below(2) == 0 {
                                SimFault::Eio
                            } else {
                                SimFault::NoSpace
                            };
                            fs.arm_dir_sync(&meta_dir, fault);
                        }
                        let entries: Vec<SegEntry> = memtable
                            .iter()
                            .map(|(k, e)| SegEntry {
                                key: k.clone(),
                                entry: *e,
                            })
                            .collect();
                        let rf = ReplayFrom {
                            volume_id: active_id,
                            offset: volumes[&active_id].current_offset(),
                        };
                        if meta.flush(&entries, rf, clock.now_ns()).is_ok() {
                            memtable.clear();
                            let _ = meta.compact_all(&Policy::default(), clock.now_ns());
                        }
                    }
                }
                3 => {
                    // Atomic config rename: sometimes skip sync_dir before crash!
                    cfg_gen += 1;
                    let body = format!("cfg={}", cfg_gen).into_bytes();
                    let tf = fs.open(&cfg_tmp, FileKind::Segment, true).unwrap();
                    tf.set_len(0).unwrap();
                    tf.write_at(0, &body).unwrap();
                    tf.sync_data().unwrap();
                    fs.rename(&cfg_tmp, &cfg_path).unwrap();
                    if rng.below(2) == 0 {
                        if rng.below(3) == 0 {
                            fs.arm_dir_sync(&dir, SimFault::Eio);
                        }
                        if fs.sync_dir(&dir).is_ok() {
                            durable_cfg = body;
                        }
                    }
                }
                _ => {
                    // Crash and recover!
                    let mode = if rng.below(2) == 0 {
                        CrashMode::DropUnsynced
                    } else {
                        CrashMode::SeededPrefix
                    };
                    let (crashed_fs, stats) = fs.crashed_with_stats(mode, &mut rng);
                    total_dir_lost += stats.dropped_dir_ops as u64;
                    total_reverted_renames += stats.reverted_renames as u64;
                    fs = Arc::new(crashed_fs);

                    // Config file must be either durable_cfg or a newer valid `cfg=<n>` (never corrupt).
                    let got_cfg = fs.open(&cfg_path, FileKind::Segment, false).unwrap().contents();
                    assert!(
                        got_cfg.starts_with(b"cfg="),
                        "seed {} step {}: corrupt config after crash: {:?}",
                        seed,
                        step,
                        got_cfg
                    );
                    if mode == CrashMode::DropUnsynced {
                        assert_eq!(
                            got_cfg, durable_cfg,
                            "seed {} step {}: DropUnsynced must match last sync_dir'd config",
                            seed, step
                        );
                    } else {
                        durable_cfg = got_cfg;
                    }

                    // Reopen surviving volumes + MetaStore and replay tail needles.
                    volumes.clear();
                    let ids = volume_ids(&fs, &dir);
                    assert!(!ids.is_empty(), "seed {}: at least volume 1 must survive", seed);
                    for id in ids {
                        volumes.insert(
                            id,
                            open_volume(&fs, &dir, id, max_span, Arc::clone(&clock), &work)
                                .expect("volume recovery after dir-fsync crash"),
                        );
                    }
                    active_id = *volumes.keys().max().unwrap();
                    meta = MetaStore::open(Arc::clone(&fs), &dir, Arc::clone(&work))
                        .expect("MetaStore::open after dir-fsync crash");
                    memtable.clear();

                    // Reconstruct latest live offsets by scanning all volumes in order.
                    let mut recovered: BTreeMap<String, (u32, u64)> = BTreeMap::new();
                    for (&vid, vm) in &volumes {
                        vm.scan_needles(|n| {
                            if n.flags & FLAG_ACTIVE != 0 {
                                recovered.insert(n.key.clone(), (vid, n.offset));
                            }
                        })
                        .expect("scan_needles");
                    }
                    for (k, expected) in &durable_kv {
                        let &(vid, off) = recovered.get(k).unwrap_or_else(|| {
                            panic!("seed {} step {}: durable key {} lost after crash", seed, step, k)
                        });
                        let actual = volumes[&vid]
                            .read_needle_bytes_verified(BUCKET_ID, off)
                            .expect("read verified needle");
                        assert_eq!(
                            actual.as_ref(),
                            expected.as_slice(),
                            "seed {} step {}: payload mismatch for key {}",
                            seed,
                            step,
                            k
                        );
                    }
                }
            }
        }

        total_dir_eio += fs.fault_tracker().count(FaultPoint::DirSyncEio)
            + fs.fault_tracker().count(FaultPoint::DirSyncNoSpace);
    }

    assert!(total_dir_eio > 0, "expected dir sync EIO/NoSpace faults to fire");
    assert!(total_dir_lost > 0, "expected un-fsynced dir entries to be dropped on crash");
    assert!(total_reverted_renames > 0, "expected un-fsynced renames to revert on crash");
}

// ============================================================================
// Pillar 2: Combined S3 stateful DST (versioning + multipart + lock + lifecycle + compaction)
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq)]
struct ModelVersion {
    version_id: u64,
    is_delete_marker: bool,
    is_multipart: bool,
    payload: Vec<u8>,
    lock: Lock,
    created_sec: u64,
}

#[derive(Clone, Debug)]
struct OpenUpload {
    upload_id: u64,
    key: String,
    state: UploadState,
    initiated_sec: u64,
    parts: BTreeMap<u32, (u64, Vec<u8>)>, // part_number -> (global_offset, payload)
}

#[derive(Clone, Debug)]
struct LiveVersionRecord {
    version: Version,
    lock: Lock,
}

struct CombinedS3Harness {
    dir: PathBuf,
    staging_dir: PathBuf,
    fs: Arc<SimFs>,
    clock: Arc<ManualClock>,
    work: Arc<WorkCounters>,
    max_span: u64,
    volumes: BTreeMap<u32, Arc<VolumeManager<SimFs>>>,
    active_vol: u32,
    versioning: Versioning,
    object_lock_enabled: bool,
    version_store: VersionStore,
    /// Latest lock state per `(key, version_id)` (including `0x200` attr updates).
    locks: BTreeMap<(String, u64), Lock>,
    /// Latest `0x200` attr update needle global offset per `(key, version_id)` for compaction.
    attr_update_offsets: BTreeMap<(String, u64), u64>,
    /// In-flight multipart uploads (lost on crash, just like in-memory upload sessions).
    uploads: BTreeMap<u64, OpenUpload>,
    next_upload_id: u64,
    /// Reference model of durably committed versions per key (newest first).
    model: BTreeMap<String, Vec<ModelVersion>>,
    /// Fault injection flag for negative control.
    inject_bug_ignore_lock_on_lifecycle: bool,
    trace_hash: u64,
    compactions_done: u64,
    crashes_done: u64,
    lifecycle_sweeps_done: u64,
    multipart_completed: u64,
}

impl CombinedS3Harness {
    fn new(seed: u64, inject_bug_ignore_lock_on_lifecycle: bool) -> Self {
        let dir = PathBuf::from(format!("sim_s3_{}", seed));
        let staging_dir = dir.join("multipart");
        let fs = Arc::new(SimFs::new_with_dir_fsync());
        let clock = Arc::new(ManualClock::new(BASE_EPOCH_SEC * 1_000_000_000));
        let work = Arc::new(WorkCounters::default());
        let max_span = 192 * 1024;
        let vm = open_volume(&fs, &dir, 1, max_span, Arc::clone(&clock), &work).unwrap();
        let mut volumes = BTreeMap::new();
        volumes.insert(1, vm);
        // Object Lock buckets require versioning = Enabled (`versioning_step` enforces this).
        let versioning = versioning_step(Versioning::Unset, Versioning::Enabled, true).unwrap();
        assert_eq!(
            versioning_step(versioning, Versioning::Suspended, true),
            Err(s3_server::fsm::INVALID_BUCKET_STATE)
        );

        Self {
            dir,
            staging_dir,
            fs,
            clock,
            work,
            max_span,
            volumes,
            active_vol: 1,
            versioning,
            object_lock_enabled: true,
            version_store: VersionStore::default(),
            locks: BTreeMap::new(),
            attr_update_offsets: BTreeMap::new(),
            uploads: BTreeMap::new(),
            next_upload_id: 1,
            model: BTreeMap::new(),
            inject_bug_ignore_lock_on_lifecycle,
            trace_hash: 0xcbf2_9ce4_8422_2325,
            compactions_done: 0,
            crashes_done: 0,
            lifecycle_sweeps_done: 0,
            multipart_completed: 0,
        }
    }

    fn now_sec(&self) -> u64 {
        self.clock.now_ns() / 1_000_000_000
    }

    #[allow(clippy::too_many_arguments)]
    fn write_needle_durable(
        &mut self,
        key: &str,
        attrs_bytes: &[u8],
        payload: &[u8],
        flags: u16,
        etag_hi: u64,
        etag_lo: u64,
        created_ns: u64,
    ) -> Result<u64, VolumeError> {
        let res = self.volumes[&self.active_vol].write_needle_with_attrs(
            BUCKET_ID_U16,
            key,
            attrs_bytes,
            payload,
            flags,
            etag_hi,
            etag_lo,
            Some(created_ns),
        );
        let loc = match res {
            Ok(l) => l,
            Err(VolumeError::VolumeFull { .. }) => {
                let next_id = self.active_vol + 1;
                let vm = open_volume(
                    &self.fs,
                    &self.dir,
                    next_id,
                    self.max_span,
                    Arc::clone(&self.clock),
                    &self.work,
                )?;
                self.volumes.insert(next_id, vm);
                self.active_vol = next_id;
                self.volumes[&self.active_vol].write_needle_with_attrs(
                    BUCKET_ID_U16,
                    key,
                    attrs_bytes,
                    payload,
                    flags,
                    etag_hi,
                    etag_lo,
                    Some(created_ns),
                )?
            }
            Err(e) => return Err(e),
        };
        self.volumes[&self.active_vol].sync_now()?;
        Ok(global_offset(self.active_vol, loc.offset))
    }

    fn put_object(&mut self, key: &str, payload: Vec<u8>, initial_lock: Lock) {
        let now_ns = self.version_store.next_ts(BUCKET_ID, key, self.clock.now_ns());
        let created_sec = now_ns / 1_000_000_000;
        let attrs = attrs_from_lock(initial_lock);
        let attrs_bytes = attrs.encode().expect("encode attrs");
        let flags = FLAG_ACTIVE | FLAG_VERSIONED;
        let goff = self
            .write_needle_durable(
                key,
                &attrs_bytes,
                &payload,
                flags,
                now_ns,
                payload.len() as u64,
                now_ns,
            )
            .expect("durable put");
        let v = Version {
            ts: now_ns,
            modified: now_ns,
            null: false,
            marker: false,
            vol_offset: goff,
            size: payload.len() as u64,
            etag_hi: now_ns,
            etag_lo: payload.len() as u64,
            part_count: 0,
            flags,
        };
        self.version_store.apply(BUCKET_ID, key, VersionEvent::Put(v));
        self.locks.insert((key.to_string(), now_ns), initial_lock);
        self.model
            .entry(key.to_string())
            .or_default()
            .insert(
                0,
                ModelVersion {
                    version_id: now_ns,
                    is_delete_marker: false,
                    is_multipart: false,
                    payload,
                    lock: initial_lock,
                    created_sec,
                },
            );
        fnv1a_mix(&mut self.trace_hash, b"PUT");
        fnv1a_mix(&mut self.trace_hash, key.as_bytes());
        fnv1a_mix(&mut self.trace_hash, &now_ns.to_le_bytes());
    }

    fn update_lock(&mut self, key: &str, version_id: u64, event: LockEvent) {
        let Some(cur_lock) = self.locks.get(&(key.to_string(), version_id)).copied() else {
            return;
        };
        let now_sec = self.now_sec();
        match lock_step_with_clock(cur_lock, event, now_sec, false) {
            Ok(next_lock) => {
                let attrs = attrs_from_lock(next_lock);
                let update_payload =
                    encode_attr_update(version_id, &attrs).expect("encode attr update");
                let now_ns = self.clock.now_ns();
                let flags = FLAG_ACTIVE | FLAG_ATTR_UPDATE;
                let goff = self
                    .write_needle_durable(
                        key,
                        &[],
                        &update_payload,
                        flags,
                        version_id,
                        update_payload.len() as u64,
                        now_ns,
                    )
                    .expect("durable attr update");
                self.locks.insert((key.to_string(), version_id), next_lock);
                self.attr_update_offsets
                    .insert((key.to_string(), version_id), goff);
                if let Some(list) = self.model.get_mut(key) {
                    if let Some(mv) = list.iter_mut().find(|v| v.version_id == version_id) {
                        mv.lock = next_lock;
                    }
                }
                fnv1a_mix(&mut self.trace_hash, b"LOCK_OK");
                fnv1a_mix(&mut self.trace_hash, &version_id.to_le_bytes());
            }
            Err(_) => {
                // Refusal: active compliance cannot be shortened or cleared, past dates rejected.
                fnv1a_mix(&mut self.trace_hash, b"LOCK_ERR");
            }
        }
    }

    fn delete_key_add_marker(&mut self, key: &str) {
        let now_ns = self.version_store.next_ts(BUCKET_ID, key, self.clock.now_ns());
        let created_sec = now_ns / 1_000_000_000;
        let flags = FLAG_TOMBSTONE | FLAG_VERSIONED;
        let goff = self
            .write_needle_durable(key, &[], &[], flags, now_ns, 0, now_ns)
            .expect("durable delete marker");
        let v = Version {
            ts: now_ns,
            modified: now_ns,
            null: false,
            marker: true,
            vol_offset: goff,
            size: 0,
            etag_hi: now_ns,
            etag_lo: 0,
            part_count: 0,
            flags,
        };
        self.version_store
            .apply(BUCKET_ID, key, VersionEvent::Put(v));
        self.model
            .entry(key.to_string())
            .or_default()
            .insert(
                0,
                ModelVersion {
                    version_id: now_ns,
                    is_delete_marker: true,
                    is_multipart: false,
                    payload: Vec::new(),
                    lock: Lock::default(),
                    created_sec,
                },
            );
        fnv1a_mix(&mut self.trace_hash, b"DEL_MARKER");
        fnv1a_mix(&mut self.trace_hash, &now_ns.to_le_bytes());
    }

    fn delete_version(&mut self, key: &str, version_id: u64, bypass_governance: bool) {
        let Some(v) = self.version_store.find(BUCKET_ID, key, version_id) else {
            return;
        };
        let lock = self
            .locks
            .get(&(key.to_string(), version_id))
            .copied()
            .unwrap_or_default();
        if !v.marker
            && lock.may_delete_with_clock(self.now_sec(), bypass_governance, false).is_err()
        {
            fnv1a_mix(&mut self.trace_hash, b"DEL_LOCKED");
            return;
        }
        self.commit_version_removal(key, version_id, bypass_governance, false);
    }

    fn commit_version_removal(
        &mut self,
        key: &str,
        version_id: u64,
        bypass_governance: bool,
        from_lifecycle: bool,
    ) {
        // Invariant check BEFORE applying removal: a locked version must NEVER be removed
        // unless bypass_governance is explicitly true for Governance (never Compliance/LegalHold).
        if let Some(mv) = self
            .model
            .get(key)
            .and_then(|list| list.iter().find(|v| v.version_id == version_id))
        {
            if !mv.is_delete_marker {
                let effective_bypass = if from_lifecycle { false } else { bypass_governance };
                assert!(
                    mv.lock.may_delete_with_clock(self.now_sec(), effective_bypass, false).is_ok(),
                    "OBJECT LOCK VIOLATION: attempted to delete locked version {} of key {} (lock={:?}, now={}, from_lifecycle={})",
                    version_id,
                    key,
                    mv.lock,
                    self.now_sec(),
                    from_lifecycle
                );
            }
        }

        let now_ns = self.clock.now_ns();
        let flags = FLAG_TOMBSTONE | FLAG_VERSION_DELETE;
        // Payload carries the 8-byte LE target version ID being permanently deleted.
        let _goff = self
            .write_needle_durable(
                key,
                &[],
                &version_id.to_le_bytes(),
                flags,
                version_id,
                8,
                now_ns,
            )
            .expect("durable version delete");
        self.version_store
            .apply(BUCKET_ID, key, VersionEvent::Remove(version_id));
        self.version_store.tidy(BUCKET_ID, key);
        self.locks.remove(&(key.to_string(), version_id));
        self.attr_update_offsets
            .remove(&(key.to_string(), version_id));
        if let Some(list) = self.model.get_mut(key) {
            list.retain(|v| v.version_id != version_id);
            if list.is_empty() {
                self.model.remove(key);
            }
        }
        fnv1a_mix(&mut self.trace_hash, b"DEL_VER");
        fnv1a_mix(&mut self.trace_hash, &version_id.to_le_bytes());
    }

    fn initiate_multipart(&mut self, key: &str) -> u64 {
        let id = self.next_upload_id;
        self.next_upload_id += 1;
        self.uploads.insert(
            id,
            OpenUpload {
                upload_id: id,
                key: key.to_string(),
                state: UploadState::Open(UploadEncryption::None),
                initiated_sec: self.now_sec(),
                parts: BTreeMap::new(),
            },
        );
        fnv1a_mix(&mut self.trace_hash, b"MPU_INIT");
        fnv1a_mix(&mut self.trace_hash, &id.to_le_bytes());
        id
    }

    fn upload_part(&mut self, upload_id: u64, part_num: u32, payload: Vec<u8>) {
        let Some(up) = self.uploads.get(&upload_id) else {
            return;
        };
        let next_state = match upload_step(
            up.state,
            UploadEvent::UploadPart {
                sse_c: PartSseC::Absent,
            },
        ) {
            Ok(s) => s,
            Err(_) => return,
        };
        let part_key = format!("__mpu_part/{}/{}", upload_id, part_num);
        let now_ns = self.clock.now_ns();
        let goff = self
            .write_needle_durable(
                &part_key,
                &[],
                &payload,
                FLAG_ACTIVE,
                upload_id,
                u64::from(part_num),
                now_ns,
            )
            .expect("durable part needle");
        if let Some(up) = self.uploads.get_mut(&upload_id) {
            up.state = next_state;
            up.parts.insert(part_num, (goff, payload));
        }
        fnv1a_mix(&mut self.trace_hash, b"MPU_PART");
        fnv1a_mix(&mut self.trace_hash, &upload_id.to_le_bytes());
    }

    fn complete_multipart(&mut self, upload_id: u64, lock: Lock) {
        let Some(up) = self.uploads.get(&upload_id).cloned() else {
            return;
        };
        if up.parts.is_empty() {
            return;
        }
        let next_state = match upload_step(
            up.state,
            UploadEvent::Complete {
                sse_c: PartSseC::Absent,
            },
        ) {
            Ok(s) => s,
            Err(_) => return,
        };
        let mut extents = Vec::with_capacity(up.parts.len());
        let mut combined = Vec::new();
        let mut cumulative = 0u64;
        for (goff, bytes) in up.parts.values() {
            cumulative += bytes.len() as u64;
            combined.extend_from_slice(bytes);
            extents.push(PartExtent {
                vol_offset: *goff,
                part_size: bytes.len() as u64,
                cumulative_end: cumulative,
                ref_count: 1,
                raw_md5: [0u8; 16],
                staged_path: None,
                checksum: None,
            });
        }
        let manifest_bytes = encode_extents_manifest(&self.staging_dir, cumulative, &extents);
        let now_ns = self
            .version_store
            .next_ts(BUCKET_ID, &up.key, self.clock.now_ns());
        let created_sec = now_ns / 1_000_000_000;
        let attrs = attrs_from_lock(lock);
        let attrs_bytes = attrs.encode().expect("encode attrs");
        let flags = FLAG_ACTIVE | FLAG_MULTIPART | FLAG_VERSIONED;
        let goff = self
            .write_needle_durable(
                &up.key,
                &attrs_bytes,
                &manifest_bytes,
                flags,
                now_ns,
                cumulative,
                now_ns,
            )
            .expect("durable multipart manifest");
        let v = Version {
            ts: now_ns,
            modified: now_ns,
            null: false,
            marker: false,
            vol_offset: goff,
            size: cumulative,
            etag_hi: now_ns,
            etag_lo: cumulative,
            part_count: extents.len() as u16,
            flags,
        };
        self.version_store
            .apply(BUCKET_ID, &up.key, VersionEvent::Put(v));
        self.locks.insert((up.key.clone(), now_ns), lock);
        self.model.entry(up.key.clone()).or_default().insert(
            0,
            ModelVersion {
                version_id: now_ns,
                is_delete_marker: false,
                is_multipart: true,
                payload: combined,
                lock,
                created_sec,
            },
        );
        if let Some(entry) = self.uploads.get_mut(&upload_id) {
            entry.state = next_state;
        }
        self.uploads.remove(&upload_id);
        self.multipart_completed += 1;
        fnv1a_mix(&mut self.trace_hash, b"MPU_DONE");
        fnv1a_mix(&mut self.trace_hash, &now_ns.to_le_bytes());
    }

    fn abort_multipart(&mut self, upload_id: u64) {
        let Some(up) = self.uploads.get_mut(&upload_id) else {
            return;
        };
        if upload_step(up.state, UploadEvent::Abort).is_ok() {
            self.uploads.remove(&upload_id);
            fnv1a_mix(&mut self.trace_hash, b"MPU_ABORT");
            fnv1a_mix(&mut self.trace_hash, &upload_id.to_le_bytes());
        }
    }

    fn run_lifecycle_sweep(&mut self) {
        self.lifecycle_sweeps_done += 1;
        let now_sec = self.now_sec();
        let rules = [
            ExpiryRuleAction::ExpireDays(5),
            ExpiryRuleAction::ExpiredObjectDeleteMarker(true),
            ExpiryRuleAction::NoncurrentExpiration {
                noncurrent_days: 3,
                newer_noncurrent_versions: Some(1),
            },
            ExpiryRuleAction::AbortMultipart(2),
        ];

        // 1. Abort aged incomplete multipart uploads.
        let to_abort: Vec<u64> = self
            .uploads
            .values()
            .filter_map(|up| {
                let facts = ExpiryFacts {
                    target: LifecycleTarget::MultipartUpload {
                        initiated_sec: up.initiated_sec,
                    },
                    lock: Lock::default(),
                    now_sec,
                    day_seconds: DAY_SECONDS,
                    clock_frozen: false,
                };
                (expiry_step(facts, &rules) == ExpiryAction::AbortUpload).then_some(up.upload_id)
            })
            .collect();
        for id in to_abort {
            self.abort_multipart(id);
        }

        // 2. Evaluate every version of every key using `expiry_step`.
        let keys: Vec<String> = self.version_store.keys_of(BUCKET_ID, "").into_iter().collect();
        let mut add_markers = Vec::new();
        let mut remove_versions = Vec::new();

        for key in keys {
            let Some(versions) = self.version_store.versions(BUCKET_ID, &key) else {
                continue;
            };
            let sole = versions.len() == 1;
            for (idx, v) in versions.iter().enumerate() {
                let lock = self
                    .locks
                    .get(&(key.clone(), v.id()))
                    .copied()
                    .unwrap_or_default();
                let effective_lock = if self.inject_bug_ignore_lock_on_lifecycle {
                    Lock::default()
                } else {
                    lock
                };
                let target = if idx == 0 {
                    if v.marker {
                        LifecycleTarget::CurrentDeleteMarker {
                            created_sec: v.ts / 1_000_000_000,
                            sole_version: sole,
                        }
                    } else {
                        LifecycleTarget::CurrentVersion {
                            created_sec: v.ts / 1_000_000_000,
                        }
                    }
                } else {
                    let noncurrent_since_sec = versions[idx - 1].ts / 1_000_000_000;
                    LifecycleTarget::NoncurrentVersion {
                        noncurrent_since_sec,
                        newer_noncurrent_count: (idx - 1) as u32,
                        is_marker: v.marker,
                    }
                };
                let facts = ExpiryFacts {
                    target,
                    lock: effective_lock,
                    now_sec,
                    day_seconds: DAY_SECONDS,
                    clock_frozen: false,
                };
                match expiry_step(facts, &rules) {
                    ExpiryAction::Keep => {}
                    ExpiryAction::AddDeleteMarker => add_markers.push(key.clone()),
                    ExpiryAction::RemoveVersion | ExpiryAction::RemoveMarker => {
                        remove_versions.push((key.clone(), v.id()));
                    }
                    ExpiryAction::Expire | ExpiryAction::AbortUpload => {}
                }
            }
        }

        for key in add_markers {
            self.delete_key_add_marker(&key);
        }
        for (key, vid) in remove_versions {
            self.commit_version_removal(&key, vid, false, true);
        }
        fnv1a_mix(&mut self.trace_hash, b"SWEEP");
    }

    fn compact_oldest_volume(&mut self) {
        if self.volumes.len() < 2 {
            return;
        }
        let oldest_id = *self.volumes.keys().next().unwrap();
        if oldest_id == self.active_vol {
            return;
        }
        let oldest = Arc::clone(&self.volumes[&oldest_id]);
        oldest.seal();

        // Collect all multipart part offsets referenced by any live multipart version (or open upload).
        let mut live_part_offsets: BTreeSet<u64> = BTreeSet::new();
        for key in self.version_store.keys_of(BUCKET_ID, "") {
            if let Some(versions) = self.version_store.versions(BUCKET_ID, &key) {
                for v in versions {
                    if v.flags & FLAG_MULTIPART != 0 {
                        let (vid, off) = split_offset(v.vol_offset);
                        if let Some(vm) = self.volumes.get(&vid) {
                            if let Ok(raw) = vm.read_needle_bytes_verified(BUCKET_ID, off) {
                                if let Ok((_, extents)) =
                                    decode_extents_manifest(&self.staging_dir, &raw)
                                {
                                    for ext in extents {
                                        live_part_offsets.insert(ext.vol_offset);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        for up in self.uploads.values() {
            for &(goff, _) in up.parts.values() {
                live_part_offsets.insert(goff);
            }
        }

        // Scan the sealed oldest volume and copy live parts first (tracking old->new offset map),
        // then live object/delete-marker versions (rewriting multipart manifests if parts moved),
        // then live `0x200` attr updates.
        let mut scanned = Vec::new();
        oldest
            .scan_needles(|n| {
                scanned.push(n);
            })
            .expect("scan sealed volume");

        let mut moved_parts: BTreeMap<u64, u64> = BTreeMap::new();
        for n in &scanned {
            let old_goff = global_offset(oldest_id, n.offset);
            if live_part_offsets.contains(&old_goff) {
                let bytes = oldest
                    .read_needle_bytes_verified(BUCKET_ID, n.offset)
                    .expect("read live part");
                let new_goff = self
                    .write_needle_durable(
                        &n.key,
                        &[],
                        &bytes,
                        n.flags,
                        n.etag_hi,
                        n.etag_lo,
                        n.created_at_ns,
                    )
                    .expect("relocate live part");
                moved_parts.insert(old_goff, new_goff);
            }
        }

        // Update any open uploads whose parts moved.
        for up in self.uploads.values_mut() {
            for (goff, _) in up.parts.values_mut() {
                if let Some(&new_goff) = moved_parts.get(goff) {
                    *goff = new_goff;
                }
            }
        }

        // Rewrite any live multipart manifests on OTHER volumes if they referenced moved parts.
        if !moved_parts.is_empty() {
            let all_keys: Vec<String> = self.version_store.keys_of(BUCKET_ID, "").into_iter().collect();
            for key in all_keys {
                let versions: Vec<Version> = self
                    .version_store
                    .versions(BUCKET_ID, &key)
                    .map(|s| s.to_vec())
                    .unwrap_or_default();
                for v in versions {
                    let (vid, off) = split_offset(v.vol_offset);
                    if vid == oldest_id || v.flags & FLAG_MULTIPART == 0 {
                        continue;
                    }
                    let raw = self.volumes[&vid]
                        .read_needle_bytes_verified(BUCKET_ID, off)
                        .expect("read mp manifest");
                    let (total_size, mut extents) =
                        decode_extents_manifest(&self.staging_dir, &raw).expect("decode manifest");
                    let mut changed = false;
                    for ext in &mut extents {
                        if let Some(&new_goff) = moved_parts.get(&ext.vol_offset) {
                            ext.vol_offset = new_goff;
                            changed = true;
                        }
                    }
                    if changed {
                        let new_manifest =
                            encode_extents_manifest(&self.staging_dir, total_size, &extents);
                        let attrs = self.volumes[&vid].read_attrs(off).unwrap_or_default();
                        let attrs_bytes = attrs.encode().expect("encode attrs");
                        let new_goff = self
                            .write_needle_durable(
                                &key,
                                &attrs_bytes,
                                &new_manifest,
                                v.flags,
                                v.etag_hi,
                                v.etag_lo,
                                v.ts,
                            )
                            .expect("rewrite mp manifest");
                        self.version_store
                            .move_offset(BUCKET_ID, &key, v.vol_offset, new_goff);
                    }
                }
            }
        }

        // Copy live version needles and live `0x200` attr updates from `oldest`.
        for n in &scanned {
            let old_goff = global_offset(oldest_id, n.offset);
            if n.flags & FLAG_ATTR_UPDATE != 0 {
                let payload = oldest
                    .read_needle_bytes_verified(BUCKET_ID, n.offset)
                    .expect("read attr update");
                if let Ok((vid, _)) = decode_attr_update(&payload) {
                    if self.attr_update_offsets.get(&(n.key.clone(), vid)) == Some(&old_goff) {
                        let new_goff = self
                            .write_needle_durable(
                                &n.key,
                                &[],
                                &payload,
                                n.flags,
                                n.etag_hi,
                                n.etag_lo,
                                n.created_at_ns,
                            )
                            .expect("relocate attr update");
                        self.attr_update_offsets
                            .insert((n.key.clone(), vid), new_goff);
                    }
                }
                continue;
            }
            if self.version_store.holds_offset(BUCKET_ID, &n.key, old_goff) {
                let attrs = oldest.read_attrs(n.offset).unwrap_or_default();
                let attrs_bytes = attrs.encode().expect("encode attrs");
                let mut payload = oldest
                    .read_needle_bytes_verified(BUCKET_ID, n.offset)
                    .expect("read live version")
                    .to_vec();
                if n.flags & FLAG_MULTIPART != 0 {
                    let (total_size, mut extents) =
                        decode_extents_manifest(&self.staging_dir, &payload)
                            .expect("decode mp manifest");
                    for ext in &mut extents {
                        if let Some(&new_goff) = moved_parts.get(&ext.vol_offset) {
                            ext.vol_offset = new_goff;
                        }
                    }
                    payload = encode_extents_manifest(&self.staging_dir, total_size, &extents);
                }
                let new_goff = self
                    .write_needle_durable(
                        &n.key,
                        &attrs_bytes,
                        &payload,
                        n.flags,
                        n.etag_hi,
                        n.etag_lo,
                        n.created_at_ns,
                    )
                    .expect("relocate live version");
                self.version_store
                    .move_offset(BUCKET_ID, &n.key, old_goff, new_goff);
            }
        }

        // Remove the compacted old volume and sync the directory.
        self.volumes.remove(&oldest_id);
        let dat = self.dir.join(format!("volume_{:04}.dat", oldest_id));
        let idx = self.dir.join(format!("volume_{:04}.idx", oldest_id));
        let _ = self.fs.remove(&dat);
        let _ = self.fs.remove(&idx);
        let _ = self.fs.sync_dir(&self.dir);
        self.compactions_done += 1;
        fnv1a_mix(&mut self.trace_hash, b"COMPACT");
        fnv1a_mix(&mut self.trace_hash, &oldest_id.to_le_bytes());
    }

    fn crash_and_recover(&mut self, mode: CrashMode, rng: &mut SimRng) {
        self.crashes_done += 1;
        let crashed = self.fs.crashed(mode, rng);
        self.fs = Arc::new(crashed);
        self.volumes.clear();
        // In-flight uncommitted multipart uploads do not survive a crash.
        self.uploads.clear();

        let ids = volume_ids(&self.fs, &self.dir);
        assert!(!ids.is_empty(), "at least one volume must survive crash");
        for id in ids {
            let vm = open_volume(
                &self.fs,
                &self.dir,
                id,
                self.max_span,
                Arc::clone(&self.clock),
                &self.work,
            )
            .expect("reopen volume after crash");
            self.volumes.insert(id, vm);
        }
        self.active_vol = *self.volumes.keys().max().unwrap();

        // Rebuild VersionStore, locks, and attr_update_offsets from surviving volumes in order.
        self.version_store = VersionStore::default();
        self.locks.clear();
        self.attr_update_offsets.clear();

        // Replay needles in (volume_id, offset) order.
        let mut live_by_key_ver: BTreeMap<(String, u64), LiveVersionRecord> = BTreeMap::new();
        for (&vid, vm) in &self.volumes {
            vm.scan_needles(|n| {
                if n.key.starts_with("__mpu_part/") {
                    return;
                }
                let goff = global_offset(vid, n.offset);
                if n.flags & FLAG_ATTR_UPDATE != 0 {
                    let bytes = vm
                        .read_needle_bytes_verified(BUCKET_ID, n.offset)
                        .expect("read attr update on recovery");
                    let (target_vid, attrs) =
                        decode_attr_update(&bytes).expect("decode attr update on recovery");
                    let lock = lock_from_attrs(&attrs);
                    self.locks.insert((n.key.clone(), target_vid), lock);
                    self.attr_update_offsets
                        .insert((n.key.clone(), target_vid), goff);
                    if let Some(rec) = live_by_key_ver.get_mut(&(n.key.clone(), target_vid)) {
                        rec.lock = lock;
                    }
                    return;
                }
                if n.flags & FLAG_VERSION_DELETE != 0 {
                    let bytes = vm
                        .read_needle_bytes_verified(BUCKET_ID, n.offset)
                        .expect("read version delete on recovery");
                    let target_vid = u64::from_le_bytes(bytes[..8].try_into().unwrap());
                    self.version_store
                        .apply(BUCKET_ID, &n.key, VersionEvent::Remove(target_vid));
                    self.version_store.tidy(BUCKET_ID, &n.key);
                    self.locks.remove(&(n.key.clone(), target_vid));
                    self.attr_update_offsets.remove(&(n.key.clone(), target_vid));
                    live_by_key_ver.remove(&(n.key.clone(), target_vid));
                    return;
                }
                if n.flags & FLAG_VERSIONED != 0 {
                    let is_marker = n.flags & FLAG_TOMBSTONE != 0;
                    let v = Version {
                        ts: n.created_at_ns,
                        modified: n.created_at_ns,
                        null: false,
                        marker: is_marker,
                        vol_offset: goff,
                        size: n.etag_lo,
                        etag_hi: n.etag_hi,
                        etag_lo: n.etag_lo,
                        part_count: 0,
                        flags: n.flags,
                    };
                    if let Some(existing) = live_by_key_ver.get_mut(&(n.key.clone(), v.id())) {
                        // Relocated by compaction or multipart manifest rewrite: update offset only.
                        let old_off = existing.version.vol_offset;
                        existing.version.vol_offset = goff;
                        self.version_store
                            .move_offset(BUCKET_ID, &n.key, old_off, goff);
                    } else {
                        let lock = if is_marker {
                            self.version_store
                                .apply(BUCKET_ID, &n.key, VersionEvent::Put(v));
                            Lock::default()
                        } else {
                            let l = if let Some(&updated) = self.locks.get(&(n.key.clone(), v.id())) {
                                // A `0x200` attr update already landed earlier in a later volume before
                                // compaction relocated this version needle: never clobber it with stale
                                // write-time attrs.
                                updated
                            } else {
                                let attrs = vm.read_attrs(n.offset).unwrap_or_default();
                                let initial = lock_from_attrs(&attrs);
                                self.locks.insert((n.key.clone(), v.id()), initial);
                                initial
                            };
                            self.version_store
                                .apply(BUCKET_ID, &n.key, VersionEvent::Put(v));
                            l
                        };
                        live_by_key_ver.insert(
                            (n.key.clone(), v.id()),
                            LiveVersionRecord {
                                version: v,
                                lock,
                            },
                        );
                    }
                }
            })
            .expect("scan_needles on recovery");
        }
        fnv1a_mix(&mut self.trace_hash, b"CRASH");
    }

    fn verify_all_invariants(&self, context: &str) {
        // 1. Bucket lock invariant: object lock bucket stays Enabled.
        assert!(self.object_lock_enabled);
        assert_eq!(self.versioning, Versioning::Enabled);

        // 2. Every key in the reference model matches VersionStore + payloads + locks byte-for-byte.
        let store_keys = self.version_store.keys_of(BUCKET_ID, "");
        let model_keys: BTreeSet<String> = self.model.keys().cloned().collect();
        assert_eq!(
            store_keys, model_keys,
            "{}: key sets diverge between VersionStore and model",
            context
        );

        for (key, expected_versions) in &self.model {
            let actual_versions = self
                .version_store
                .versions(BUCKET_ID, key)
                .unwrap_or_else(|| panic!("{}: missing key {} in VersionStore", context, key));
            assert_eq!(
                actual_versions.len(),
                expected_versions.len(),
                "{}: version count mismatch for key {}",
                context,
                key
            );
            for (actual, expected) in actual_versions.iter().zip(expected_versions.iter()) {
                assert_eq!(
                    actual.id(),
                    expected.version_id,
                    "{}: version id mismatch for key {}",
                    context,
                    key
                );
                assert_eq!(
                    actual.marker,
                    expected.is_delete_marker,
                    "{}: delete marker mismatch for key {} ver {}",
                    context,
                    key,
                    expected.version_id
                );
                if expected.is_delete_marker {
                    continue;
                }
                // Verify lock state matches model.
                let actual_lock = self
                    .locks
                    .get(&(key.clone(), expected.version_id))
                    .copied()
                    .unwrap_or_default();
                assert_eq!(
                    actual_lock, expected.lock,
                    "{}: lock mismatch for key {} ver {}",
                    context, key, expected.version_id
                );
                // Verify payload bytes match model with zero silent corruption.
                let (vid, off) = split_offset(actual.vol_offset);
                let vm = self.volumes.get(&vid).unwrap_or_else(|| {
                    panic!(
                        "{}: missing volume {} for key {} ver {}",
                        context, vid, key, expected.version_id
                    )
                });
                let raw = vm
                    .read_needle_bytes_verified(BUCKET_ID, off)
                    .unwrap_or_else(|e| {
                        panic!(
                            "{}: read failed for key {} ver {}: {:?}",
                            context, key, expected.version_id, e
                        )
                    });
                let actual_payload = if expected.is_multipart {
                    let (total_size, extents) = decode_extents_manifest(&self.staging_dir, &raw)
                        .expect("decode multipart manifest");
                    assert_eq!(total_size as usize, expected.payload.len());
                    let mut assembled = Vec::with_capacity(expected.payload.len());
                    for ext in extents {
                        let (pvid, poff) = split_offset(ext.vol_offset);
                        let pvm = self.volumes.get(&pvid).unwrap_or_else(|| {
                            panic!(
                                "{}: missing part volume {} for key {} ver {}",
                                context, pvid, key, expected.version_id
                            )
                        });
                        let part_bytes = pvm
                            .read_needle_bytes_verified(BUCKET_ID, poff)
                            .expect("read multipart part");
                        assembled.extend_from_slice(&part_bytes);
                    }
                    assembled
                } else {
                    raw.to_vec()
                };
                assert_eq!(
                    actual_payload, expected.payload,
                    "{}: payload corruption for key {} ver {}",
                    context, key, expected.version_id
                );
            }
        }
    }

    fn run_seeded_workload(&mut self, seed: u64, ops: usize) -> u64 {
        let mut rng = SimRng::new(seed ^ 0x7710_5353_D570_0001);
        let keys = ["alpha", "beta", "gamma", "delta", "epsilon"];

        for step in 0..ops {
            let key = keys[rng.below(keys.len() as u64) as usize];
            match rng.below(10) {
                0..=1 => {
                    // PUT object version with random initial retention/legal-hold.
                    let len = 1024 + (rng.below(16) as usize) * 512;
                    let payload = deterministic_payload((seed << 20) | (step as u64), len);
                    let now_sec = self.now_sec();
                    let retention = match rng.below(3) {
                        0 => None,
                        1 => Some((RetentionMode::Governance, now_sec + (2 + rng.below(6)) * DAY_SECONDS)),
                        _ => Some((RetentionMode::Compliance, now_sec + (2 + rng.below(6)) * DAY_SECONDS)),
                    };
                    let legal_hold = rng.below(4) == 0;
                    self.put_object(
                        key,
                        payload,
                        Lock {
                            retention,
                            legal_hold,
                        },
                    );
                }
                2 => {
                    // Update Object Lock via `0x200` attr-update needle (`lock_step_with_clock`).
                    if let Some(versions) = self.model.get(key) {
                        let non_markers: Vec<u64> = versions
                            .iter()
                            .filter(|v| !v.is_delete_marker)
                            .map(|v| v.version_id)
                            .collect();
                        if !non_markers.is_empty() {
                            let vid = non_markers[rng.below(non_markers.len() as u64) as usize];
                            let now_sec = self.now_sec();
                            let ev = match rng.below(4) {
                                0 => LockEvent::PutLegalHold {
                                    on: rng.below(2) == 0,
                                },
                                1 => LockEvent::PutRetention {
                                    mode: RetentionMode::Compliance,
                                    until: now_sec + (3 + rng.below(5)) * DAY_SECONDS,
                                    bypass_governance: false,
                                },
                                2 => LockEvent::PutRetention {
                                    mode: RetentionMode::Governance,
                                    until: now_sec + (1 + rng.below(4)) * DAY_SECONDS,
                                    bypass_governance: rng.below(2) == 0,
                                },
                                _ => LockEvent::ClearRetention {
                                    bypass_governance: rng.below(2) == 0,
                                },
                            };
                            self.update_lock(key, vid, ev);
                        }
                    }
                }
                3 => {
                    // Multipart upload step: initiate, upload part, complete, or abort.
                    let open_ids: Vec<u64> = self.uploads.keys().copied().collect();
                    if open_ids.is_empty() || rng.below(3) == 0 {
                        let id = self.initiate_multipart(key);
                        let p1 = deterministic_payload((seed << 20) | (step as u64) | 0x100, 2048);
                        self.upload_part(id, 1, p1);
                    } else {
                        let id = open_ids[rng.below(open_ids.len() as u64) as usize];
                        match rng.below(3) {
                            0 => {
                                let part_num = (self.uploads[&id].parts.len() as u32) + 1;
                                let p = deterministic_payload(
                                    (seed << 20) | (step as u64) | u64::from(part_num),
                                    1536,
                                );
                                self.upload_part(id, part_num, p);
                            }
                            1 => {
                                let now_sec = self.now_sec();
                                let lock = if rng.below(2) == 0 {
                                    Lock {
                                        retention: Some((
                                            RetentionMode::Compliance,
                                            now_sec + 4 * DAY_SECONDS,
                                        )),
                                        legal_hold: rng.below(3) == 0,
                                    }
                                } else {
                                    Lock::default()
                                };
                                self.complete_multipart(id, lock);
                            }
                            _ => self.abort_multipart(id),
                        }
                    }
                }
                4 => {
                    // User DELETE (add delete marker or delete specific version).
                    if rng.below(2) == 0 {
                        self.delete_key_add_marker(key);
                    } else if let Some(versions) = self.model.get(key) {
                        if !versions.is_empty() {
                            let vid =
                                versions[rng.below(versions.len() as u64) as usize].version_id;
                            let bypass = rng.below(2) == 0;
                            self.delete_version(key, vid, bypass);
                        }
                    }
                }
                5 => {
                    // Advance ManualClock by 1..=3 days and run lifecycle sweep (`expiry_step`).
                    let days = 1 + rng.below(3);
                    self.clock.advance(days * DAY_SECONDS * 1_000_000_000);
                    self.run_lifecycle_sweep();
                }
                6 => {
                    // Background volume compaction.
                    self.compact_oldest_volume();
                }
                7 => {
                    // Crash and full restart recovery!
                    let mode = if rng.below(2) == 0 {
                        CrashMode::DropUnsynced
                    } else {
                        CrashMode::SeededPrefix
                    };
                    self.crash_and_recover(mode, &mut rng);
                }
                _ => {
                    // Larger PUT to force volume rollovers and compaction opportunities.
                    let payload = deterministic_payload((seed << 20) | (step as u64) | 0x9000, 24 * 1024);
                    self.put_object(key, payload, Lock::default());
                }
            }
            self.verify_all_invariants(&format!("seed={} step={}", seed, step));
        }
        // Final crash & full verification at end of seed.
        self.crash_and_recover(CrashMode::DropUnsynced, &mut rng);
        self.verify_all_invariants(&format!("seed={} final", seed));
        self.trace_hash
    }
}

#[test]
fn combined_s3_versioning_multipart_lock_lifecycle_compaction_dst() {
    let seeds = s3_seed_budget();
    let mut total_compactions = 0u64;
    let mut total_crashes = 0u64;
    let mut total_sweeps = 0u64;
    let mut total_multipart = 0u64;

    for seed in 0..seeds {
        let mut harness = CombinedS3Harness::new(seed, false);
        harness.run_seeded_workload(seed, OPS_PER_S3_SEED);
        total_compactions += harness.compactions_done;
        total_crashes += harness.crashes_done;
        total_sweeps += harness.lifecycle_sweeps_done;
        total_multipart += harness.multipart_completed;
    }

    assert!(total_compactions > 0, "combined DST must exercise volume compaction");
    assert!(total_crashes > 0, "combined DST must exercise crash recovery");
    assert!(total_sweeps > 0, "combined DST must exercise lifecycle sweeps");
    assert!(total_multipart > 0, "combined DST must exercise multipart completion");
    println!(
        "sim_s3_stateful_test: {} seeds passed (compactions={}, crashes={}, sweeps={}, multipart={})",
        seeds, total_compactions, total_crashes, total_sweeps, total_multipart
    );
}

#[test]
fn combined_s3_dst_determinism_same_seed_same_trace_hash() {
    let mut hashes = BTreeSet::new();
    for seed in [0u64, 1, 7, 42, 771] {
        let mut h1 = CombinedS3Harness::new(seed, false);
        let t1 = h1.run_seeded_workload(seed, OPS_PER_S3_SEED);
        let mut h2 = CombinedS3Harness::new(seed, false);
        let t2 = h2.run_seeded_workload(seed, OPS_PER_S3_SEED);
        assert_eq!(t1, t2, "seed {} must produce identical trace hash", seed);
        hashes.insert(t1);
    }
    assert_eq!(hashes.len(), 5, "distinct seeds must produce distinct trace hashes");
}

#[test]
fn negative_control_lifecycle_ignoring_lock_violates_invariant() {
    let result = std::panic::catch_unwind(|| {
        let mut harness = CombinedS3Harness::new(771, true);
        let now_sec = harness.now_sec();
        // Put a Compliance-locked version (locked for 30 days) and overwrite it so it becomes noncurrent.
        harness.put_object(
            "locked-key",
            deterministic_payload(1, 2048),
            Lock {
                retention: Some((RetentionMode::Compliance, now_sec + 30 * DAY_SECONDS)),
                legal_hold: true,
            },
        );
        harness.clock.advance(DAY_SECONDS * 1_000_000_000);
        harness.put_object("locked-key", deterministic_payload(2, 2048), Lock::default());
        harness.clock.advance(DAY_SECONDS * 1_000_000_000);
        harness.put_object("locked-key", deterministic_payload(3, 2048), Lock::default());
        // Advance 10 days: noncurrent age (10d) > NoncurrentExpiration (3d), but Compliance lock (30d) is active!
        harness.clock.advance(10 * DAY_SECONDS * 1_000_000_000);
        harness.run_lifecycle_sweep();
    });
    let panic_payload = result.expect_err(
        "negative control: lifecycle sweep ignoring Object Lock MUST trip the DST invariant",
    );
    let panic_msg = panic_payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic_payload.downcast_ref::<&str>().copied())
        .unwrap_or("");
    assert!(
        panic_msg.contains("OBJECT LOCK VIOLATION"),
        "expected OBJECT LOCK VIOLATION panic, got: {panic_msg}"
    );
}

#[test]
fn sim_fs_object_versions_trace_matches_committed_tlc_trace_data() {
    // #891: Drive real VolumeManager<SimFs> + VersionStore across unversioned PUT,
    // enabling bucket versioning, versioned PUT, 0x200 attribute update, and versioned DELETE;
    // verify exact parity with verification/tla/ObjectVersionsTraceData.tla (replayed against ObjectVersions.tla).
    #[derive(Clone)]
    struct OvStep {
        op: &'static str,
        p: &'static str,
        present: bool,
        val: &'static str,
        attr: &'static str,
        hist: bool,
        versioning: bool,
    }

    let dir = PathBuf::from("sim/tlc_ov_trace");
    let clock = Arc::new(ManualClock::new(BASE_EPOCH_SEC * 1_000_000_000));
    let work = Arc::new(WorkCounters::default());
    let fs = Arc::new(SimFs::new());
    let vm = open_volume(&fs, &dir, 1, 256 * 1024, Arc::clone(&clock), &work).unwrap();
    let mut versions = VersionStore::default();
    let mut versioning_on = false;
    let mut unversioned_val: Option<&'static str> = None;
    let unversioned_attr: &'static str = "none";
    let mut ver_labels: BTreeMap<u64, (&'static str, &'static str)> = BTreeMap::new();
    let mut steps: Vec<OvStep> = Vec::new();

    let observe = |versions: &VersionStore,
                   versioning_on: bool,
                   unver_val: Option<&'static str>,
                   unver_attr: &'static str,
                   labels: &BTreeMap<u64, (&'static str, &'static str)>|
     -> (bool, &'static str, &'static str, bool, bool) {
        if let Some(cur) = versions.current(BUCKET_ID, "k1") {
            if cur.marker {
                (false, "none", "none", true, versioning_on)
            } else {
                let &(v, a) = labels.get(&cur.ts).unwrap_or(&("w1", "none"));
                (true, v, a, true, versioning_on)
            }
        } else {
            match unver_val {
                Some(v) => (true, v, unver_attr, false, versioning_on),
                None => (false, "none", "none", false, versioning_on),
            }
        }
    };

    let push = |steps: &mut Vec<OvStep>,
                op: &'static str,
                p: &'static str,
                obs: (bool, &'static str, &'static str, bool, bool)| {
        steps.push(OvStep {
            op,
            p,
            present: obs.0,
            val: obs.1,
            attr: obs.2,
            hist: obs.3,
            versioning: obs.4,
        });
    };

    // 1. Unversioned PUT w1: Acquire -> Reserve -> Write -> Index -> Release
    push(&mut steps, "Acquire", "w1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    push(&mut steps, "Reserve", "w1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    let _loc1 = vm.write_needle_with_attrs(BUCKET_ID_U16, "k1", &[], b"body-w1", FLAG_ACTIVE, 1, 7, None).unwrap();
    vm.sync_now().unwrap();
    push(&mut steps, "Write", "w1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    unversioned_val = Some("w1");
    push(&mut steps, "Index", "w1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    push(&mut steps, "Release", "w1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));

    // 2. VersionOn (PutBucketVersioning Enabled)
    versioning_on = true;
    push(&mut steps, "VersionOn", "w1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));

    // 3. Versioned PUT w2: Acquire -> Reserve -> Write -> Index -> Release
    push(&mut steps, "Acquire", "w2", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    push(&mut steps, "Reserve", "w2", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    let ts2 = clock.now_ns() + 1;
    let loc2 = vm
        .write_needle_with_attrs(BUCKET_ID_U16, "k1", &[], b"body-w2", FLAG_ACTIVE | FLAG_VERSIONED, 2, 7, Some(ts2))
        .unwrap();
    vm.sync_now().unwrap();
    push(&mut steps, "Write", "w2", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    // Promote unversioned row as null version (ts=0) and record w2 as current version.
    let null_ver = Version {
        ts: 0,
        modified: 0,
        null: true,
        marker: false,
        vol_offset: global_offset(1, 0),
        size: 7,
        etag_hi: 1,
        etag_lo: 7,
        part_count: 0,
        flags: FLAG_ACTIVE,
    };
    versions.apply(BUCKET_ID, "k1", VersionEvent::Put(null_ver));
    let w2_ver = Version {
        ts: ts2,
        modified: ts2,
        null: false,
        marker: false,
        vol_offset: global_offset(1, loc2.offset),
        size: 7,
        etag_hi: 2,
        etag_lo: 7,
        part_count: 0,
        flags: FLAG_ACTIVE | FLAG_VERSIONED,
    };
    versions.apply(BUCKET_ID, "k1", VersionEvent::Put(w2_ver));
    ver_labels.insert(ts2, ("w2", "none"));
    push(&mut steps, "Index", "w2", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    push(&mut steps, "Release", "w2", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));

    // 4. Attribute update u1 (0x200 needle targeting w2)
    push(&mut steps, "Acquire", "u1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    push(&mut steps, "Reserve", "u1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    let mut attrs = Attrs::new();
    attrs.set_legal_hold(true);
    let attr_bytes = encode_attr_update(ts2, &attrs).expect("encode attr update");
    let _loc_u1 = vm
        .write_needle_with_attrs(BUCKET_ID_U16, "k1", &[], &attr_bytes, FLAG_ACTIVE | FLAG_ATTR_UPDATE, ts2, attr_bytes.len() as u64, Some(ts2 + 1))
        .unwrap();
    vm.sync_now().unwrap();
    push(&mut steps, "Write", "u1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    ver_labels.insert(ts2, ("w2", "u1"));
    push(&mut steps, "Index", "u1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    push(&mut steps, "Release", "u1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));

    // 5. Versioned DELETE d1 (delete marker becomes current)
    push(&mut steps, "Acquire", "d1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    push(&mut steps, "Reserve", "d1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    let ts_del = ts2 + 2;
    let loc_d1 = vm
        .write_needle_with_attrs(BUCKET_ID_U16, "k1", &[], &[], FLAG_TOMBSTONE | FLAG_VERSIONED, 0, 0, Some(ts_del))
        .unwrap();
    vm.sync_now().unwrap();
    push(&mut steps, "Write", "d1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    let del_ver = Version {
        ts: ts_del,
        modified: ts_del,
        null: false,
        marker: true,
        vol_offset: global_offset(1, loc_d1.offset),
        size: 0,
        etag_hi: 0,
        etag_lo: 0,
        part_count: 0,
        flags: FLAG_TOMBSTONE | FLAG_VERSIONED,
    };
    versions.apply(BUCKET_ID, "k1", VersionEvent::Put(del_ver));
    push(&mut steps, "Index", "d1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));
    push(&mut steps, "Release", "d1", observe(&versions, versioning_on, unversioned_val, unversioned_attr, &ver_labels));

    assert_eq!(steps.len(), 21);

    // Negative control: corrupt Index(d1) (index 19) so key stays present=TRUE ("w2") after delete marker.
    let mut illegal_steps = steps.clone();
    assert_eq!(illegal_steps[19].op, "Index");
    assert_eq!(illegal_steps[19].p, "d1");
    illegal_steps[19].present = true;
    illegal_steps[19].val = "w2";

    let b = |v: bool| if v { "TRUE" } else { "FALSE" };
    let format_steps = |list: &[OvStep]| -> String {
        let mut out = String::new();
        for (idx, s) in list.iter().enumerate() {
            let comma = if idx + 1 < list.len() { "," } else { "" };
            out.push_str(&format!(
                "  [op |-> \"{}\", p |-> \"{}\", present |-> {}, val |-> \"{}\", attr |-> \"{}\", hist |-> {}, versioning |-> {}]{}\n",
                s.op, s.p, b(s.present), s.val, s.attr, b(s.hist), b(s.versioning), comma
            ));
        }
        out
    };

    let rendered = format!(
        "--------------------- MODULE ObjectVersionsTraceData ---------------------\n\
         \\* Auto-verified by server/tests/sim_s3_stateful_test.rs::sim_fs_object_versions_trace_matches_committed_tlc_trace_data (#891).\n\
         \\* Do not hand-edit; run with UPDATE_TLC_TRACE=1 if the deterministic ObjectVersions DST trace changes.\n\
         ValidTrace == <<\n\
         {}>>\n\
         \n\
         IllegalTrace == <<\n\
         {}>>\n\
         ================================================================================\n",
        format_steps(&steps),
        format_steps(&illegal_steps),
    );

    let trace_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("verification")
        .join("tla")
        .join("ObjectVersionsTraceData.tla");

    if std::env::var("UPDATE_TLC_TRACE").ok().as_deref() == Some("1") {
        std::fs::write(&trace_path, &rendered).unwrap();
    }

    let committed = std::fs::read_to_string(&trace_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {}", trace_path.display(), e))
        .replace("\r\n", "\n");
    assert_eq!(
        committed, rendered,
        "verification/tla/ObjectVersionsTraceData.tla is out of sync with real ObjectVersions DST execution; re-run with UPDATE_TLC_TRACE=1 and re-verify with verification/run_tlc.sh"
    );
}
