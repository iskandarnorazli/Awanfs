//! Shared deterministic joint `VolumeManager<SimFs>` + `MetaStore<SimFs>` simulation
//! harness and fuzz decoder (#408, #588).

use crate::clock::{Clock, ManualClock};
use crate::meta_index::{AWAN_FLAG_ACTIVE, AWAN_FLAG_TOMBSTONE};
use crate::manifest::{read_manifest, segment_path, slot_path, Manifest, MetaStore, ReplayFrom};
use crate::meta_compaction::Policy;
use crate::meta_index::ObjectMeta;
use crate::segment::{sort_key, Entry, SegEntry, SegmentError};
use crate::sim::{CrashMode, FaultPoint, FaultTracker, SimFault, SimFs, SimOp, SimRng};
use crate::sim_gen::{generate_joint_unguided, JointFileKind, JointOp, JOINT_KEY_SPACE};
use crate::sim_model::{Outcome, SimModel, Survives};
use crate::vfile::{VolFile, VolFs};
use crate::volume::{
    global_offset, split_offset, NeedleLocation, ScannedNeedle, VolumeError, VolumeManager,
};
use crate::work::WorkCounters;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use xxhash_rust::xxh3::xxh3_64;

pub const SECTOR_SIZE: u64 = 4096;
pub const BUCKET_ID: u16 = 1;

/// Upper bounds for decoding arbitrary fuzzer bytes into `JointOp` sequences.
pub const JOINT_FUZZ_MAX_OPS: usize = 40;
pub const JOINT_FUZZ_MAX_PAYLOAD: u32 = 8 * 1024;
pub const JOINT_FUZZ_SPANS: [u64; 4] = [32 * 1024, 64 * 1024, 128 * 1024, 256 * 1024];

pub fn key_name(key: u8) -> String {
    format!("k{:03}", key)
}

pub fn parse_key(name: &str) -> Option<u8> {
    name.strip_prefix('k')?.parse::<u8>().ok()
}

pub fn sort_key_for(key: u8) -> Vec<u8> {
    sort_key(u32::from(BUCKET_ID), key_name(key).as_bytes())
}

pub fn joint_max_span(seed: u64) -> u64 {
    if seed.is_multiple_of(2) {
        64 * 1024
    } else {
        128 * 1024
    }
}

pub fn joint_policy() -> Policy {
    Policy {
        l0_trigger: 3,
        level1_bytes: 12 * 1024,
        ratio: 2,
        segment_bytes: 16 * 1024,
        max_level: 4,
    }
}

pub fn payload_bytes(len: u32, fill: u64) -> Vec<u8> {
    let mut rng = SimRng::new(fill ^ (len as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let mut out = vec![0u8; len as usize];
    let mut i = 0usize;
    while i + 8 <= out.len() {
        out[i..i + 8].copy_from_slice(&rng.next_u64().to_le_bytes());
        i += 8;
    }
    if i < out.len() {
        let rem = out.len() - i;
        out[i..].copy_from_slice(&rng.next_u64().to_le_bytes()[..rem]);
    }
    out
}

pub fn data_path(dir: &Path, id: u32) -> PathBuf {
    dir.join(format!("volume_{:04}.dat", id))
}

pub fn idx_path(dir: &Path, id: u32) -> PathBuf {
    dir.join(format!("volume_{:04}.idx", id))
}

pub fn volume_ids_in_fs(fs: &SimFs, dir: &Path) -> Vec<u32> {
    let mut ids: Vec<u32> = fs
        .list(dir)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|p| {
            let name = p.file_name()?.to_str()?;
            name.strip_prefix("volume_")?.strip_suffix(".dat")?.parse().ok()
        })
        .collect();
    ids.sort_unstable();
    ids
}

pub fn open_sim_volume(
    fs: &SimFs,
    dir: &Path,
    id: u32,
    max_span: u64,
    clock: Arc<ManualClock>,
    work: &Arc<WorkCounters>,
) -> Result<Arc<VolumeManager<SimFs>>, VolumeError> {
    let mut vm = VolumeManager::open_with(fs, dir, id, false, clock)?;
    vm.set_max_span(max_span);
    vm.set_growth_step(SECTOR_SIZE);
    vm.attach_work_counters(Arc::clone(work));
    Ok(Arc::new(vm))
}

pub fn read_needle_payload(vm: &VolumeManager<SimFs>, offset: u64, crc: u32) -> Result<Vec<u8>, VolumeError> {
    let mut out = Vec::new();
    vm.copy_payload(offset, crc, |piece| {
        out.extend_from_slice(piece);
        Ok(())
    })?;
    Ok(out)
}

pub fn meta_from_put(g: u64, len: u32, fill: u64, created_ns: u64) -> ObjectMeta {
    ObjectMeta {
        key_hash: fill ^ (g << 1),
        bucket_flags: (u64::from(BUCKET_ID) << 32) | u64::from(AWAN_FLAG_ACTIVE),
        vol_offset: g,
        size: len as u64,
        etag_hi: fill,
        etag_lo: len as u64,
        created_at: created_ns / 1_000_000,
        key_slice: 0,
    }
}

fn meta_from_scanned(vol_id: u32, n: &ScannedNeedle) -> ObjectMeta {
    ObjectMeta {
        key_hash: n.etag_hi ^ (global_offset(vol_id, n.offset) << 1),
        bucket_flags: (u64::from(BUCKET_ID) << 32) | u64::from(n.flags),
        vol_offset: global_offset(vol_id, n.offset),
        size: n.payload_size,
        etag_hi: n.etag_hi,
        etag_lo: n.etag_lo,
        created_at: n.created_at_ns / 1_000_000,
        key_slice: 0,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LiveObj {
    pub vol_offset: u64,
    pub value: (u32, u64),
    pub crc: u32,
}

type JointVolumeMap = BTreeMap<u32, Arc<VolumeManager<SimFs>>>;
type JointScanResult = (JointVolumeMap, BTreeMap<u8, LiveObj>, BTreeMap<u8, Option<(u32, u64)>>);
type ReplayMetaResult = (BTreeMap<u8, (u64, u32, u64)>, BTreeMap<Vec<u8>, Entry>);

fn scan_full_volumes(
    fs: &SimFs,
    dir: &Path,
    max_span: u64,
    clock: Arc<ManualClock>,
    work: &Arc<WorkCounters>,
) -> Result<JointScanResult, String> {
    let mut ids = volume_ids_in_fs(fs, dir);
    if ids.is_empty() {
        ids.push(1);
    }
    let mut volumes = BTreeMap::new();
    let mut live = BTreeMap::new();
    let mut values = BTreeMap::new();

    for id in ids {
        let vm = open_sim_volume(fs, dir, id, max_span, Arc::clone(&clock), work)
            .map_err(|e| format!("reopen volume {}: {:?}", id, e))?;
        let mut scanned: Vec<ScannedNeedle> = Vec::new();
        vm.scan_needles(|n| scanned.push(n))
            .map_err(|e| format!("scan volume {}: {:?}", id, e))?;
        for n in scanned {
            let Some(k) = parse_key(&n.key) else {
                return Err(format!("recovered unexpected key {:?}", n.key));
            };
            if n.flags & AWAN_FLAG_TOMBSTONE != 0 {
                values.insert(k, None);
                live.remove(&k);
                continue;
            }
            let got = read_needle_payload(&vm, n.offset, n.payload_crc32c)
                .map_err(|e| format!("read needle key={} off={}: {:?}", n.key, n.offset, e))?;
            if got.len() as u64 != n.payload_size {
                return Err(format!("key {} length mismatch: {} vs {}", n.key, n.payload_size, got.len()));
            }
            let expected = payload_bytes(n.payload_size as u32, n.etag_hi);
            if got != expected {
                return Err(format!("key {} payload corruption at vol {} off {}", n.key, id, n.offset));
            }
            let g = global_offset(id, n.offset);
            let val = (n.payload_size as u32, n.etag_hi);
            values.insert(k, Some(val));
            live.insert(
                k,
                LiveObj {
                    vol_offset: g,
                    value: val,
                    crc: n.payload_crc32c,
                },
            );
        }
        volumes.insert(id, vm);
    }
    Ok((volumes, live, values))
}

fn named_meta_files_only(fs: &SimFs, dir: &Path, st: &MetaStore<SimFs>) -> Result<(), String> {
    if st.manifest().generation == 0 {
        return Ok(());
    }
    let mut want: Vec<PathBuf> = st
        .manifest()
        .segments
        .iter()
        .map(|l| segment_path(dir, l.seq))
        .collect();
    for s in 0..2 {
        let p = slot_path(dir, s);
        if fs.exists(&p) {
            want.push(p);
        }
    }
    want.sort();
    let got = fs
        .list(&dir.join("meta"))
        .map_err(|e| format!("list meta dir: {}", e))?;
    if got != want {
        return Err(format!("orphan meta files on disk: got={:?}, want={:?}", got, want));
    }
    Ok(())
}

fn replay_meta_and_tail(
    meta: &MetaStore<SimFs>,
    volumes: &BTreeMap<u32, Arc<VolumeManager<SimFs>>>,
) -> Result<ReplayMetaResult, String> {
    // Validate level invariants & get-vs-range consistency across segments.
    for (lvl_idx, lvl) in meta.segments().levels().iter().enumerate().skip(1) {
        for w in lvl.windows(2) {
            if w[0].range.as_ref().unwrap().1 >= w[1].range.as_ref().unwrap().0 {
                return Err(format!("meta level {} overlapping segments", lvl_idx));
            }
        }
    }
    let rows = meta
        .segments()
        .range(&sort_key(0, b""), None, usize::MAX)
        .map_err(|e| format!("meta range scan failed: {:?}", e))?;
    let mut state: BTreeMap<u8, (u64, u32, u64)> = BTreeMap::new();
    for (sk, m) in rows {
        let name = std::str::from_utf8(&sk[4..]).map_err(|_| "non-utf8 sort key".to_string())?;
        let Some(k) = parse_key(name) else {
            return Err(format!("unexpected meta sort key {:?}", name));
        };
        state.insert(k, (m.vol_offset, m.size as u32, m.etag_hi));
    }
    for k in 0..JOINT_KEY_SPACE {
        let sk = sort_key_for(k);
        let got_get = meta
            .segments()
            .get(&sk)
            .map_err(|e| format!("meta get {:?} failed: {:?}", k, e))?
            .map(|m| (m.vol_offset, m.size as u32, m.etag_hi));
        let got_range = state.get(&k).copied();
        if got_get != got_range {
            return Err(format!("meta get vs range mismatch on key {}: {:?} vs {:?}", k, got_get, got_range));
        }
    }

    // Replay needles from `replay_from` onward.
    let rf = meta.manifest().replay_from;
    let mut tail_memtable: BTreeMap<Vec<u8>, Entry> = BTreeMap::new();
    for (&vol_id, vm) in volumes {
        if vol_id < rf.volume_id {
            continue;
        }
        let mut tail_needles = Vec::new();
        vm.scan_needles(|n| {
            if vol_id > rf.volume_id || n.offset >= rf.offset {
                tail_needles.push(n);
            }
        })
        .map_err(|e| format!("tail scan vol {}: {:?}", vol_id, e))?;
        for n in tail_needles {
            let Some(k) = parse_key(&n.key) else {
                return Err(format!("unexpected tail key {:?}", n.key));
            };
            let sk = sort_key_for(k);
            if n.flags & AWAN_FLAG_TOMBSTONE != 0 {
                state.remove(&k);
                tail_memtable.insert(sk, Entry::Tombstone);
            } else {
                let g = global_offset(vol_id, n.offset);
                state.insert(k, (g, n.payload_size as u32, n.etag_hi));
                tail_memtable.insert(sk, Entry::Row(meta_from_scanned(vol_id, &n)));
            }
        }
    }
    Ok((state, tail_memtable))
}

pub struct JointHarness {
    dir: PathBuf,
    max_span: u64,
    policy: Policy,
    clock: Arc<ManualClock>,
    work: Arc<WorkCounters>,
    fs: Arc<SimFs>,
    volumes: BTreeMap<u32, Arc<VolumeManager<SimFs>>>,
    active_id: u32,
    meta: MetaStore<SimFs>,
    memtable: BTreeMap<Vec<u8>, Entry>,
    live: BTreeMap<u8, LiveObj>,
    model: SimModel,
    writes_since_sync: bool,
    crash_rng: SimRng,
    trace: Vec<u8>,
}

impl JointHarness {
    fn new(seed: u64, max_span: u64) -> Result<Self, String> {
        let dir = PathBuf::from("sim/joint");
        let clock = Arc::new(ManualClock::new(1_800_000_000_000_000_000));
        let work = Arc::new(WorkCounters::default());
        let fs = Arc::new(SimFs::new());
        let vm = open_sim_volume(&fs, &dir, 1, max_span, Arc::clone(&clock), &work)
            .map_err(|e| format!("initial volume open: {:?}", e))?;
        let mut volumes = BTreeMap::new();
        volumes.insert(1, vm);
        let meta = MetaStore::open(Arc::clone(&fs), &dir, Arc::clone(&work))
            .map_err(|e| format!("initial meta open: {:?}", e))?;
        Ok(Self {
            dir,
            max_span,
            policy: joint_policy(),
            clock,
            work,
            fs,
            volumes,
            active_id: 1,
            meta,
            memtable: BTreeMap::new(),
            live: BTreeMap::new(),
            model: SimModel::new(),
            writes_since_sync: false,
            crash_rng: SimRng::new(seed ^ 0x408C_9A1B_55E2_3017),
            trace: Vec::new(),
        })
    }

    fn tracker(&self) -> Arc<FaultTracker> {
        self.fs.fault_tracker()
    }

    fn push_u8(&mut self, tag: u8) {
        self.trace.push(tag);
    }

    fn push_u64(&mut self, v: u64) {
        self.trace.extend_from_slice(&v.to_le_bytes());
    }

    fn active_vm(&self) -> Arc<VolumeManager<SimFs>> {
        Arc::clone(&self.volumes[&self.active_id])
    }

    fn roll_volume(&mut self, full_id: u32) -> Result<(), VolumeError> {
        if self.active_id != full_id {
            return Ok(());
        }
        let next_id = self.volumes.keys().next_back().copied().unwrap_or(full_id).max(full_id) + 1;
        let vm = open_sim_volume(&self.fs, &self.dir, next_id, self.max_span, Arc::clone(&self.clock), &self.work)?;
        self.volumes.insert(next_id, vm);
        self.active_id = next_id;
        self.tracker().record(FaultPoint::VolumeRollover);
        Ok(())
    }

    fn write_to_active(
        &mut self,
        key: u8,
        payload: &[u8],
        flags: u16,
        fill: u64,
        len: u64,
    ) -> Result<(NeedleLocation, u64), VolumeError> {
        let key_str = key_name(key);
        let mut attempts = 0;
        loop {
            let vm = self.active_vm();
            match vm.write_needle_with_attrs(BUCKET_ID, &key_str, &[], payload, flags, fill, len, None) {
                Ok(loc) => {
                    let g = global_offset(vm.id(), loc.offset);
                    return Ok((loc, g));
                }
                Err(VolumeError::VolumeFull { len: l, .. }) if l + SECTOR_SIZE > vm.max_span() => {
                    return Err(VolumeError::VolumeFull { offset: 0, len: l });
                }
                Err(VolumeError::VolumeFull { .. }) if attempts < 8 => {
                    attempts += 1;
                    self.roll_volume(vm.id())?;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn exec_put(&mut self, key: u8, len: u32, fill: u64) {
        let payload = payload_bytes(len, fill);
        let flags = if len == 0 {
            crate::meta_index::AWAN_FLAG_ACTIVE | crate::meta_index::AWAN_FLAG_ZERO_BYTE
        } else {
            crate::meta_index::AWAN_FLAG_ACTIVE
        };
        let now = self.clock.now_ns();
        let res = self.write_to_active(key, &payload, flags, fill, len as u64);
        let op = crate::sim_gen::SimOperation::Put { key, len, fill };
        match res {
            Ok((loc, g)) => {
                self.writes_since_sync = true;
                self.live.insert(key, LiveObj { vol_offset: g, value: (len, fill), crc: loc.payload_crc32c });
                self.memtable.insert(sort_key_for(key), Entry::Row(meta_from_put(g, len, fill, now)));
                self.model.record(&op, Outcome::Ok);
                self.push_u8(1);
                self.push_u64(g);
            }
            Err(VolumeError::AfterRecord { loc, .. }) => {
                let g = global_offset(loc.volume_id, loc.offset);
                self.writes_since_sync = true;
                self.tracker().record(FaultPoint::LateFailJournalAfterRecord);
                self.live.insert(key, LiveObj { vol_offset: g, value: (len, fill), crc: loc.payload_crc32c });
                self.memtable.insert(sort_key_for(key), Entry::Row(meta_from_put(g, len, fill, now)));
                self.model.record(&op, Outcome::Failed);
                self.push_u8(2);
                self.push_u64(g);
            }
            Err(_) => {
                self.model.record(&op, Outcome::Failed);
                self.push_u8(3);
            }
        }
    }

    fn exec_delete(&mut self, key: u8) {
        let res = self.write_to_active(key, &[], crate::meta_index::AWAN_FLAG_TOMBSTONE, 0, 0);
        let op = crate::sim_gen::SimOperation::Delete { key };
        match res {
            Ok((_loc, g)) => {
                self.writes_since_sync = true;
                self.live.remove(&key);
                self.memtable.insert(sort_key_for(key), Entry::Tombstone);
                self.model.record(&op, Outcome::Ok);
                self.push_u8(4);
                self.push_u64(g);
            }
            Err(VolumeError::AfterRecord { loc, .. }) => {
                self.writes_since_sync = true;
                self.tracker().record(FaultPoint::LateFailJournalAfterRecord);
                self.live.remove(&key);
                self.memtable.insert(sort_key_for(key), Entry::Tombstone);
                self.model.record(&op, Outcome::Failed);
                self.push_u8(5);
                self.push_u64(global_offset(loc.volume_id, loc.offset));
            }
            Err(_) => {
                self.model.record(&op, Outcome::Failed);
                self.push_u8(6);
            }
        }
    }

    fn sync_all_volumes(&mut self) -> Result<bool, ()> {
        let had_pending = self.volumes.values().any(|vm| vm.pending_journal_len() > 0);
        for vm in self.volumes.values() {
            if vm.sync_now().is_err() {
                if self.writes_since_sync {
                    self.tracker().record(FaultPoint::LateFailSyncAfterRecord);
                }
                self.model.record(&crate::sim_gen::SimOperation::Sync, Outcome::Failed);
                return Err(());
            }
        }
        if had_pending && self.volumes.values().all(|vm| vm.pending_journal_len() == 0) {
            self.tracker().record(FaultPoint::JournalRetryFlushed);
        }
        self.writes_since_sync = false;
        self.model.record(&crate::sim_gen::SimOperation::Sync, Outcome::Ok);
        Ok(true)
    }

    fn exec_sync(&mut self) -> Result<(), String> {
        if self.sync_all_volumes().is_err() {
            self.push_u8(7);
            return Ok(());
        }
        let snap = self.fs.crashed(CrashMode::DropUnsynced, &mut SimRng::new(0));
        let w = Arc::new(WorkCounters::default());
        let (_, rec_live, _) = scan_full_volumes(&snap, &self.dir, self.max_span, Arc::clone(&self.clock), &w)?;
        let live_vals: BTreeMap<u8, (u32, u64)> = self.live.iter().map(|(&k, e)| (k, e.value)).collect();
        let rec_vals: BTreeMap<u8, (u32, u64)> = rec_live.iter().map(|(&k, e)| (k, e.value)).collect();
        if live_vals != rec_vals {
            return Err(format!("post-sync live vs scan divergence: live={:?}, rec={:?}", live_vals, rec_vals));
        }
        self.push_u8(8);
        Ok(())
    }

    fn exec_flush_meta(&mut self) -> Result<(), String> {
        if self.sync_all_volumes().is_err() {
            self.push_u8(9);
            return Ok(());
        }
        if self.memtable.is_empty() {
            self.push_u8(10);
            return Ok(());
        }
        let rf = ReplayFrom {
            volume_id: self.active_id,
            offset: self.active_vm().committed_end(),
        };
        let entries: Vec<SegEntry> = self
            .memtable
            .iter()
            .map(|(k, &entry)| SegEntry { key: k.clone(), entry })
            .collect();
        let gen_before = self.meta.manifest().generation;
        match self.meta.flush(&entries, rf, self.clock.now_ns()) {
            Ok(seq) => {
                self.memtable.clear();
                self.tracker().record(FaultPoint::MetaFlushCommitted);
                if self.meta.manifest().generation >= 2 {
                    self.tracker().record(FaultPoint::MetaManifestSlotSwitch);
                }
                self.push_u8(11);
                self.push_u64(seq);
            }
            Err(_) => {
                if self.meta.manifest().generation != gen_before {
                    self.memtable.clear();
                    self.tracker().record(FaultPoint::MetaFlushCommitted);
                    self.meta = MetaStore::open(Arc::clone(&self.fs), &self.dir, Arc::clone(&self.work))
                        .map_err(|e| format!("reopen meta after post-switch flush error: {:?}", e))?;
                }
                self.push_u8(12);
            }
        }
        Ok(())
    }

    fn exec_compact_meta(&mut self, all: bool) -> Result<(), String> {
        let mut ran = 0u64;
        loop {
            let gen_before = self.meta.manifest().generation;
            match self.meta.compact(&self.policy, self.clock.now_ns()) {
                Ok(Some(job)) => {
                    ran += 1;
                    if job.from == 0 {
                        self.tracker().record(FaultPoint::MetaCompactL0ToL1);
                    } else {
                        self.tracker().record(FaultPoint::MetaCompactDeeperLevel);
                    }
                    if self.meta.manifest().generation >= 2 {
                        self.tracker().record(FaultPoint::MetaManifestSlotSwitch);
                    }
                    if !all {
                        break;
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    if self.meta.manifest().generation != gen_before {
                        self.meta = MetaStore::open(Arc::clone(&self.fs), &self.dir, Arc::clone(&self.work))
                            .map_err(|e| format!("reopen meta after post-switch compact error: {:?}", e))?;
                    }
                    self.push_u8(13);
                    self.push_u64(ran);
                    return Ok(());
                }
            }
        }
        self.push_u8(14);
        self.push_u64(ran);
        Ok(())
    }

    fn exec_compact_volume(&mut self, seal_if_single: bool) -> Result<(), String> {
        if self.volumes.len() == 1 && seal_if_single && self.roll_volume(self.active_id).is_err() {
            self.push_u8(15);
            return Ok(());
        }
        if self.volumes.len() < 2 {
            self.push_u8(16);
            return Ok(());
        }
        let old_id = *self.volumes.keys().next().unwrap();
        if old_id == self.active_id {
            self.push_u8(16);
            return Ok(());
        }
        let old_vm = Arc::clone(&self.volumes[&old_id]);
        old_vm.seal();
        let mut needles = Vec::new();
        if old_vm.scan_needles(|n| needles.push(n)).is_err() {
            self.push_u8(17);
            return Ok(());
        }
        let mut copied = 0usize;
        let now = self.clock.now_ns();
        for n in needles {
            if n.flags & crate::meta_index::AWAN_FLAG_TOMBSTONE != 0 {
                continue;
            }
            let Some(k) = parse_key(&n.key) else {
                continue;
            };
            let g_old = global_offset(old_id, n.offset);
            let Some(entry) = self.live.get(&k).copied() else {
                continue;
            };
            if entry.vol_offset != g_old {
                continue;
            }
            let bytes = if n.payload_size == 0 {
                Vec::new()
            } else {
                match read_needle_payload(&old_vm, n.offset, n.payload_crc32c) {
                    Ok(b) => b,
                    Err(_) => {
                        self.push_u8(18);
                        return Ok(());
                    }
                }
            };
            match self.write_to_active(k, &bytes, n.flags, n.etag_hi, n.payload_size) {
                Ok((loc, g_new)) => {
                    self.writes_since_sync = true;
                    let (len, fill) = entry.value;
                    self.live.insert(k, LiveObj { vol_offset: g_new, value: (len, fill), crc: loc.payload_crc32c });
                    self.memtable.insert(sort_key_for(k), Entry::Row(meta_from_put(g_new, len, fill, now)));
                    copied += 1;
                }
                Err(VolumeError::AfterRecord { loc, .. }) => {
                    let g_new = global_offset(loc.volume_id, loc.offset);
                    self.writes_since_sync = true;
                    self.tracker().record(FaultPoint::LateFailJournalAfterRecord);
                    let (len, fill) = entry.value;
                    self.live.insert(k, LiveObj { vol_offset: g_new, value: (len, fill), crc: loc.payload_crc32c });
                    self.memtable.insert(sort_key_for(k), Entry::Row(meta_from_put(g_new, len, fill, now)));
                    copied += 1;
                }
                Err(_) => {
                    self.push_u8(19);
                    return Ok(());
                }
            }
        }
        // Sync all volumes (including `old_id` and its `.idx` journal) before committing metadata
        // past `old_id` and removing `old_id` (#919). While `old_id` remains on disk, `meta.flush`
        // records entries from `self.memtable` (such as deletes written to `old_id`) and writes a
        // manifest whose `replay_from` skips `old_id`; if `manifest` sync fails or a crash hits
        // before unlink, an unsynced or poisoned `old_id` could drop a newer delete/overwrite and
        // diverge from the checkpoint.
        if self.sync_all_volumes().is_err() {
            self.push_u8(20);
            return Ok(());
        }
        if !self.memtable.is_empty() {
            let rf = ReplayFrom {
                volume_id: self.active_id,
                offset: self.active_vm().committed_end(),
            };
            let entries: Vec<SegEntry> = self
                .memtable
                .iter()
                .map(|(k, &entry)| SegEntry { key: k.clone(), entry })
                .collect();
            let gen_before = self.meta.manifest().generation;
            match self.meta.flush(&entries, rf, self.clock.now_ns()) {
                Ok(_) => {
                    self.memtable.clear();
                    self.tracker().record(FaultPoint::MetaFlushCommitted);
                    if self.meta.manifest().generation >= 2 {
                        self.tracker().record(FaultPoint::MetaManifestSlotSwitch);
                    }
                }
                Err(_) => {
                    if self.meta.manifest().generation != gen_before {
                        self.memtable.clear();
                        self.meta = MetaStore::open(Arc::clone(&self.fs), &self.dir, Arc::clone(&self.work))
                            .map_err(|e| format!("reopen meta after post-switch compact-vol flush: {:?}", e))?;
                    } else {
                        self.push_u8(20);
                        return Ok(());
                    }
                }
            }
        }
        self.volumes.remove(&old_id);
        drop(old_vm);
        let _ = self.fs.remove(&data_path(&self.dir, old_id));
        let _ = self.fs.remove(&idx_path(&self.dir, old_id));
        if copied > 0 {
            self.tracker().record(FaultPoint::CompactionMovedLive);
        }
        self.push_u8(21);
        self.push_u64(copied as u64);
        Ok(())
    }

    fn exec_verify_lookup(&mut self, key: u8) -> Result<(), String> {
        let sk = sort_key_for(key);
        let meta_entry = match self.meta.segments().get(&sk) {
            Ok(entry) => entry,
            Err(SegmentError::Io(_)) => {
                self.push_u8(23);
                return Ok(());
            }
            Err(e) => return Err(format!("live meta get {:?}: {:?}", key, e)),
        };
        let combined = match self.memtable.get(&sk) {
            Some(Entry::Row(m)) => Some(*m),
            Some(Entry::Tombstone) => None,
            None => meta_entry,
        };
        let want = self.live.get(&key).map(|e| (e.vol_offset, e.value.0 as u64, e.value.1));
        let got = combined.map(|m| (m.vol_offset, m.size, m.etag_hi));
        if want != got {
            return Err(format!("live lookup vs meta/memtable divergence on key {}: want={:?}, got={:?}", key, want, got));
        }
        if let Some(entry) = self.live.get(&key).copied() {
            let (vid, local) = split_offset(entry.vol_offset);
            let vm = &self.volumes[&vid];
            match read_needle_payload(vm, local, entry.crc) {
                Ok(bytes) => {
                    if bytes != payload_bytes(entry.value.0, entry.value.1) {
                        return Err(format!("live verify read byte mismatch on key {}", key));
                    }
                    self.push_u8(22);
                }
                Err(VolumeError::Io(_)) => {
                    self.push_u8(23);
                }
                Err(e) => return Err(format!("live verify read unexpected error on key {}: {:?}", key, e)),
            }
        } else {
            self.push_u8(24);
        }
        Ok(())
    }

    fn exec_fault(&mut self, file: JointFileKind, op: SimOp, fault: SimFault) {
        match file {
            JointFileKind::Data => {
                let p = data_path(&self.dir, self.active_id);
                self.fs.arm(&p, op, fault);
            }
            JointFileKind::Journal => {
                let p = idx_path(&self.dir, self.active_id);
                if op == SimOp::SetLen {
                    // Rollback `set_len` in `flush_pending_journal` runs when `write_at` fails.
                    self.fs.arm(&p, SimOp::Write, fault);
                    self.fs.arm(&p, SimOp::SetLen, fault);
                    if let Some(vm) = self.volumes.get(&self.active_id) {
                        vm.fail_next_index();
                    }
                } else {
                    let armed = self.fs.arm(&p, op, fault);
                    if armed && op == SimOp::Write {
                        if let Some(vm) = self.volumes.get(&self.active_id) {
                            vm.fail_next_index();
                        }
                    }
                }
            }
            JointFileKind::Segment => {
                if op == SimOp::Read {
                    if let Some(live) = self.meta.segments().levels().iter().flatten().next() {
                        let existing = segment_path(&self.dir, live.seq);
                        self.fs.arm(&existing, SimOp::Read, fault);
                    }
                }
                let next_seg = segment_path(&self.dir, self.meta.manifest().next_seq);
                self.fs.arm_on_open(&next_seg, op, fault);
            }
            JointFileKind::Manifest => {
                let next_slot = if self.meta.manifest().generation == 0 {
                    0
                } else {
                    1 - ((self.meta.manifest().generation - 1) as usize % 2)
                };
                let target = slot_path(&self.dir, next_slot);
                self.fs.arm_on_open(&target, op, fault);
            }
        }
        self.push_u8(25);
    }

    fn exec_probe_read_fault(&mut self, file: JointFileKind, fault: SimFault) -> Result<(), String> {
        let snap = Arc::new(self.fs.crashed(CrashMode::DropUnsynced, &mut SimRng::new(0)));
        match file {
            JointFileKind::Journal => {
                let id = self.active_id;
                let idx = idx_path(&self.dir, id);
                let len = snap.file(&idx).and_then(|f| f.len().ok()).unwrap_or(0);
                if len == 0 {
                    self.push_u8(26);
                    return Ok(());
                }
                snap.arm(&idx, SimOp::Read, fault);
                if VolumeManager::open_with(&*snap, &self.dir, id, false, self.clock.clone()).is_ok() {
                    return Err(format!("expected volume open to fail with journal read fault {:?}", fault));
                }
                VolumeManager::open_with(&*snap, &self.dir, id, false, self.clock.clone())
                    .map_err(|e| format!("reopen after journal read fault failed: {:?}", e))?;
            }
            JointFileKind::Manifest => {
                let target = [0usize, 1]
                    .into_iter()
                    .map(|s| slot_path(&self.dir, s))
                    .find(|p| snap.file(p).and_then(|f| f.len().ok()).unwrap_or(0) > 0);
                let Some(p) = target else {
                    self.push_u8(26);
                    return Ok(());
                };
                snap.arm(&p, SimOp::Read, fault);
                if MetaStore::open(Arc::clone(&snap), &self.dir, Arc::clone(&self.work)).is_ok() {
                    return Err(format!("expected MetaStore::open to fail with manifest read fault {:?}", fault));
                }
                MetaStore::open(Arc::clone(&snap), &self.dir, Arc::clone(&self.work))
                    .map_err(|e| format!("reopen after manifest read fault failed: {:?}", e))?;
            }
            JointFileKind::Segment | JointFileKind::Data => {
                let Some(first_seg) = self.meta.manifest().segments.first() else {
                    self.push_u8(26);
                    return Ok(());
                };
                let p = segment_path(&self.dir, first_seg.seq);
                snap.arm(&p, SimOp::Read, fault);
                if MetaStore::open(Arc::clone(&snap), &self.dir, Arc::clone(&self.work)).is_ok() {
                    return Err(format!("expected MetaStore::open to fail with segment read fault {:?}", fault));
                }
                MetaStore::open(Arc::clone(&snap), &self.dir, Arc::clone(&self.work))
                    .map_err(|e| format!("reopen after segment read fault failed: {:?}", e))?;
            }
        }
        self.push_u8(27);
        Ok(())
    }

    fn exec_crash(&mut self, mode: CrashMode) -> Result<(), String> {
        self.volumes.clear();
        self.tracker().record(match mode {
            CrashMode::DropUnsynced => FaultPoint::CrashDropUnsynced,
            CrashMode::SeededPrefix => FaultPoint::CrashSeededPrefix,
        });
        if self.writes_since_sync {
            self.tracker().record(FaultPoint::CrashBeforeSync);
        } else {
            self.tracker().record(FaultPoint::CrashAfterSync);
        }
        let (crashed_fs, stats) = self.fs.crashed_with_stats(mode, &mut self.crash_rng);
        if stats.torn_writes > 0 {
            self.tracker().record(FaultPoint::CrashTornWrite);
        }
        if stats.torn_4k_blocks > 0 {
            self.tracker().record(FaultPoint::CrashTorn4kBlock);
        }
        self.fs = Arc::new(crashed_fs);

        // Detect valid fallback when the other manifest slot exists and is corrupt/torn.
        let mut invalid_slot = false;
        let mut valid_slot = false;
        for s in [0usize, 1] {
            if let Some(f) = self.fs.file(&slot_path(&self.dir, s)) {
                let bytes = f.contents();
                if Manifest::decode(&bytes).is_some() {
                    valid_slot = true;
                } else {
                    invalid_slot = true;
                }
            }
        }
        if invalid_slot && valid_slot && read_manifest(&*self.fs, &self.dir).map_err(|e| format!("{:?}", e))?.is_some() {
            self.tracker().record(FaultPoint::MetaManifestTornFallback);
        }

        let meta = MetaStore::open(Arc::clone(&self.fs), &self.dir, Arc::clone(&self.work))
            .map_err(|e| format!("post-crash MetaStore::open failed: {:?}", e))?;
        named_meta_files_only(&self.fs, &self.dir, &meta)?;

        let (volumes, rec_live, rec_values) = scan_full_volumes(
            &self.fs,
            &self.dir,
            self.max_span,
            Arc::clone(&self.clock),
            &self.work,
        )?;
        let (meta_state, tail_memtable) = replay_meta_and_tail(&meta, &volumes)?;

        let full_state: BTreeMap<u8, (u64, u32, u64)> = rec_live
            .iter()
            .map(|(&k, e)| (k, (e.vol_offset, e.value.0, e.value.1)))
            .collect();
        if meta_state != full_state {
            return Err(format!(
                "joint recovery divergence (replay_from={:?}): full_scan={:?}, meta_plus_tail={:?}",
                meta.manifest().replay_from,
                full_state,
                meta_state
            ));
        }

        self.model.check(&rec_values)?;
        for key in 0..JOINT_KEY_SPACE {
            let found = rec_values.get(&key).copied().flatten();
            if self.model.survival(key, found) == Survives::No {
                return Err(format!("key {} survival check returned No for {:?}", key, found));
            }
        }
        self.model.after_recovery(&rec_values);

        self.volumes = volumes;
        self.active_id = *self.volumes.keys().next_back().unwrap();
        self.meta = meta;
        self.memtable = tail_memtable;
        self.live = rec_live;
        self.writes_since_sync = false;

        self.push_u8(28);
        self.push_u64(rec_values.len() as u64);
        for (&k, &v) in &rec_values {
            self.push_u8(k);
            match v {
                Some((l, f)) => {
                    self.push_u8(1);
                    self.push_u64(l as u64);
                    self.push_u64(f);
                }
                None => self.push_u8(0),
            }
        }
        Ok(())
    }

    fn step(&mut self, op: &JointOp) -> Result<(), String> {
        self.clock.advance(1_000_000);
        match op {
            JointOp::Put { key, len, fill } => {
                self.exec_put(*key, *len, *fill);
                Ok(())
            }
            JointOp::Delete { key } => {
                self.exec_delete(*key);
                Ok(())
            }
            JointOp::Sync => self.exec_sync(),
            JointOp::FlushMeta => self.exec_flush_meta(),
            JointOp::CompactMeta { all } => self.exec_compact_meta(*all),
            JointOp::CompactVolume { seal_if_single } => self.exec_compact_volume(*seal_if_single),
            JointOp::VerifyLookup { key } => self.exec_verify_lookup(*key),
            JointOp::Fault { file, op, fault } => {
                self.exec_fault(*file, *op, *fault);
                Ok(())
            }
            JointOp::ProbeReadFault { file, fault } => self.exec_probe_read_fault(*file, *fault),
            JointOp::Crash { mode } => self.exec_crash(*mode),
        }
    }
}

pub struct JointRunSummary {
    pub trace_hash: u64,
    pub trace: Vec<u8>,
    pub state_bucket: u64,
    pub fault_mask: u64,
}

pub fn run_joint_ops_with_summary(
    seed: u64,
    max_span: u64,
    ops: &[JointOp],
    global_tracker: Option<&FaultTracker>,
) -> Result<JointRunSummary, String> {
    let mut harness = JointHarness::new(seed, max_span)?;
    for (idx, op) in ops.iter().enumerate() {
        if let Err(err) = harness.step(op) {
            return Err(format!("step {} ({:?}): {}", idx, op, err));
        }
    }
    let tracker = harness.tracker();
    if let Some(gt) = global_tracker {
        gt.merge(&tracker);
    }
    let trace_hash = xxh3_64(&harness.trace);
    let vol_b = harness.volumes.len().min(3) as u64;
    let live_b = match harness.live.len() {
        0 => 0u64,
        1..=8 => 1,
        9..=24 => 2,
        _ => 3,
    };
    let gen_b = match harness.meta.manifest().generation {
        0 => 0u64,
        1..=2 => 1,
        3..=6 => 2,
        _ => 3,
    };
    let levels = harness.meta.segments().levels();
    let l0_b = levels.first().map(|l| l.len()).unwrap_or(0).min(3) as u64;
    let deeper_b = levels
        .iter()
        .skip(1)
        .map(|l| l.len())
        .sum::<usize>()
        .min(3) as u64;
    let mut flags = 0u64;
    for (bit, fp) in [
        FaultPoint::VolumeRollover,
        FaultPoint::MetaFlushCommitted,
        FaultPoint::MetaManifestSlotSwitch,
        FaultPoint::MetaCompactL0ToL1,
        FaultPoint::MetaCompactDeeperLevel,
        FaultPoint::MetaManifestTornFallback,
    ]
    .into_iter()
    .enumerate()
    {
        if tracker.count(fp) > 0 {
            flags |= 1u64 << bit;
        }
    }
    let state_bucket =
        vol_b | (live_b << 2) | (gen_b << 4) | (l0_b << 6) | (deeper_b << 8) | (flags << 10);
    Ok(JointRunSummary {
        trace_hash,
        trace: harness.trace,
        state_bucket,
        fault_mask: tracker.mask(),
    })
}

pub fn run_joint_ops(
    seed: u64,
    max_span: u64,
    ops: &[JointOp],
    global_tracker: Option<&FaultTracker>,
) -> Result<(u64, Vec<u8>), String> {
    let summary = run_joint_ops_with_summary(seed, max_span, ops, global_tracker)?;
    Ok((summary.trace_hash, summary.trace))
}


#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedJointFuzzInput {
    pub seed: u64,
    pub max_span: u64,
    pub ops: Vec<JointOp>,
}

struct JointByteCursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> JointByteCursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn has_remaining(&self) -> bool {
        self.pos < self.data.len()
    }

    fn next_u8(&mut self) -> u8 {
        if self.pos < self.data.len() {
            let b = self.data[self.pos];
            self.pos += 1;
            b
        } else {
            0
        }
    }

    fn next_u16(&mut self) -> u16 {
        let lo = self.next_u8();
        let hi = self.next_u8();
        u16::from_le_bytes([lo, hi])
    }

    fn next_u64_padded(&mut self) -> u64 {
        let mut buf = [0u8; 8];
        for slot in &mut buf {
            if !self.has_remaining() {
                break;
            }
            *slot = self.next_u8();
        }
        u64::from_le_bytes(buf)
    }
}

fn decode_joint_file(b: u8) -> JointFileKind {
    match b & 0x03 {
        0 => JointFileKind::Data,
        1 => JointFileKind::Journal,
        2 => JointFileKind::Segment,
        _ => JointFileKind::Manifest,
    }
}

fn encode_joint_file(f: JointFileKind) -> u8 {
    match f {
        JointFileKind::Data => 0,
        JointFileKind::Journal => 1,
        JointFileKind::Segment => 2,
        JointFileKind::Manifest => 3,
    }
}

/// Deterministically decodes arbitrary bytes into a bounded joint simulation schedule.
pub fn decode_joint_fuzz_input(data: &[u8]) -> DecodedJointFuzzInput {
    let mut cur = JointByteCursor::new(data);
    let seed = cur.next_u64_padded();
    let span_idx = if cur.has_remaining() {
        (cur.next_u8() & 0x03) as usize
    } else {
        2
    };
    let max_span = JOINT_FUZZ_SPANS[span_idx];
    let mut ops = Vec::new();
    while cur.has_remaining() && ops.len() < JOINT_FUZZ_MAX_OPS {
        let op = match cur.next_u8() % 10 {
            0 => JointOp::Put {
                key: cur.next_u8() % JOINT_KEY_SPACE,
                len: (cur.next_u16() as u32).min(JOINT_FUZZ_MAX_PAYLOAD),
                fill: cur.next_u16() as u64,
            },
            1 => JointOp::Delete {
                key: cur.next_u8() % JOINT_KEY_SPACE,
            },
            2 => JointOp::Sync,
            3 => JointOp::FlushMeta,
            4 => JointOp::CompactMeta {
                all: (cur.next_u8() & 1) != 0,
            },
            5 => JointOp::CompactVolume {
                seal_if_single: (cur.next_u8() & 1) != 0,
            },
            6 => JointOp::VerifyLookup {
                key: cur.next_u8() % JOINT_KEY_SPACE,
            },
            7 => {
                let b = cur.next_u8();
                let file = decode_joint_file(b);
                let sim_op = match (b >> 2) & 0x03 {
                    0 => SimOp::Write,
                    1 => SimOp::Read,
                    2 => SimOp::SetLen,
                    _ => SimOp::Sync,
                };
                let fault = if (b >> 4) & 1 == 0 {
                    SimFault::Eio
                } else {
                    SimFault::NoSpace
                };
                JointOp::Fault {
                    file,
                    op: sim_op,
                    fault,
                }
            }
            8 => {
                let b = cur.next_u8();
                let file = decode_joint_file(b);
                let fault = if (b >> 2) & 1 == 0 {
                    SimFault::Eio
                } else {
                    SimFault::NoSpace
                };
                JointOp::ProbeReadFault { file, fault }
            }
            _ => JointOp::Crash {
                mode: if cur.next_u8() & 1 == 0 {
                    CrashMode::DropUnsynced
                } else {
                    CrashMode::SeededPrefix
                },
            },
        };
        ops.push(op);
    }
    DecodedJointFuzzInput {
        seed,
        max_span,
        ops,
    }
}

/// Encodes a seed, span index (`0..=3`), and `JointOp` schedule into bytes accepted by [`decode_joint_fuzz_input`].
pub fn encode_joint_fuzz_input(seed: u64, span_idx: u8, ops: &[JointOp]) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + ops.len() * 6);
    out.extend_from_slice(&seed.to_le_bytes());
    out.push(span_idx & 0x03);
    for op in ops.iter().take(JOINT_FUZZ_MAX_OPS) {
        match op {
            JointOp::Put { key, len, fill } => {
                out.push(0);
                out.push(*key % JOINT_KEY_SPACE);
                out.extend_from_slice(&((*len).min(JOINT_FUZZ_MAX_PAYLOAD) as u16).to_le_bytes());
                out.extend_from_slice(&(*fill as u16).to_le_bytes());
            }
            JointOp::Delete { key } => {
                out.push(1);
                out.push(*key % JOINT_KEY_SPACE);
            }
            JointOp::Sync => out.push(2),
            JointOp::FlushMeta => out.push(3),
            JointOp::CompactMeta { all } => {
                out.push(4);
                out.push(u8::from(*all));
            }
            JointOp::CompactVolume { seal_if_single } => {
                out.push(5);
                out.push(u8::from(*seal_if_single));
            }
            JointOp::VerifyLookup { key } => {
                out.push(6);
                out.push(*key % JOINT_KEY_SPACE);
            }
            JointOp::Fault { file, op, fault } => {
                out.push(7);
                let mut b = encode_joint_file(*file);
                b |= match op {
                    SimOp::Write => 0,
                    SimOp::Read => 1 << 2,
                    SimOp::SetLen => 2 << 2,
                    SimOp::Sync => 3 << 2,
                };
                if matches!(fault, SimFault::NoSpace) {
                    b |= 1 << 4;
                }
                out.push(b);
            }
            JointOp::ProbeReadFault { file, fault } => {
                out.push(8);
                let mut b = encode_joint_file(*file);
                if matches!(fault, SimFault::NoSpace) {
                    b |= 1 << 2;
                }
                out.push(b);
            }
            JointOp::Crash { mode } => {
                out.push(9);
                out.push(match mode {
                    CrashMode::DropUnsynced => 0,
                    CrashMode::SeededPrefix => 1,
                });
            }
        }
    }
    out
}

/// Decodes arbitrary fuzz bytes as a structured joint op stream and runs [`run_joint_ops`].
pub fn run_joint_fuzz_input(data: &[u8]) -> Result<(u64, Vec<u8>), String> {
    run_joint_fuzz_input_with_tracker(data, None)
}

/// Decodes arbitrary fuzz bytes as a structured joint op stream and runs [`run_joint_ops`] with tracker.
pub fn run_joint_fuzz_input_with_tracker(
    data: &[u8],
    global_tracker: Option<&FaultTracker>,
) -> Result<(u64, Vec<u8>), String> {
    let decoded = decode_joint_fuzz_input(data);
    run_joint_ops(decoded.seed, decoded.max_span, &decoded.ops, global_tracker)
}

/// Routes libFuzzer bytes 80% through structured op-stream decoding and 20% through
/// [`generate_joint_unguided`] (`data[0] % 5 == 0` -> unguided).
pub fn run_joint_fuzz_input_routed(
    data: &[u8],
    global_tracker: Option<&FaultTracker>,
) -> Result<(u64, Vec<u8>), String> {
    if !data.is_empty() && data[0].is_multiple_of(5) {
        let seed = xxh3_64(data);
        let op_count = ((seed % JOINT_FUZZ_MAX_OPS as u64) as usize).max(1);
        let max_span = JOINT_FUZZ_SPANS[((seed >> 8) as usize) % JOINT_FUZZ_SPANS.len()];
        let mut ops = generate_joint_unguided(seed, op_count);
        for op in &mut ops {
            if let JointOp::Put { len, .. } = op {
                *len = (*len).min(JOINT_FUZZ_MAX_PAYLOAD);
            }
        }
        run_joint_ops(seed, max_span, &ops, global_tracker)
    } else {
        run_joint_fuzz_input_with_tracker(data, global_tracker)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fuzz_joint_decoder_round_trips_and_caps_bounds() {
        let all_ops = vec![
            JointOp::Put { key: 5, len: 4096, fill: 11 },
            JointOp::Delete { key: 5 },
            JointOp::Sync,
            JointOp::FlushMeta,
            JointOp::CompactMeta { all: true },
            JointOp::CompactVolume { seal_if_single: true },
            JointOp::VerifyLookup { key: 1 },
            JointOp::Fault { file: JointFileKind::Manifest, op: SimOp::Sync, fault: SimFault::NoSpace },
            JointOp::ProbeReadFault { file: JointFileKind::Segment, fault: SimFault::Eio },
            JointOp::Crash { mode: CrashMode::SeededPrefix },
        ];
        let encoded = encode_joint_fuzz_input(93, 2, &all_ops);
        let decoded = decode_joint_fuzz_input(&encoded);
        assert_eq!(decoded.seed, 93);
        assert_eq!(decoded.max_span, JOINT_FUZZ_SPANS[2]);
        assert_eq!(decoded.ops, all_ops);

        let mut rng = SimRng::new(0x588_1111);
        let big: Vec<u8> = (0..1024).map(|_| (rng.next_u64() & 0xff) as u8).collect();
        let capped = decode_joint_fuzz_input(&big);
        assert!(capped.ops.len() <= JOINT_FUZZ_MAX_OPS);
        for op in &capped.ops {
            if let JointOp::Put { key, len, .. } = op {
                assert!(*key < JOINT_KEY_SPACE);
                assert!(*len <= JOINT_FUZZ_MAX_PAYLOAD);
            }
        }
    }

    #[test]
    fn fuzz_joint_routed_80_20_is_deterministic_and_runs_smoke() {
        let guided_bytes = encode_joint_fuzz_input(
            93,
            2,
            &[
                JointOp::Fault { file: JointFileKind::Manifest, op: SimOp::Sync, fault: SimFault::NoSpace },
                JointOp::Put { key: 41, len: 0, fill: 42 },
                JointOp::FlushMeta,
                JointOp::Fault { file: JointFileKind::Segment, op: SimOp::Sync, fault: SimFault::NoSpace },
                JointOp::FlushMeta,
                JointOp::Crash { mode: CrashMode::SeededPrefix },
            ],
        );
        assert_ne!(guided_bytes[0] % 5, 0);
        assert_eq!(
            run_joint_fuzz_input_routed(&guided_bytes, None).unwrap(),
            run_joint_fuzz_input_routed(&guided_bytes, None).unwrap(),
        );

        let unguided_bytes = vec![0u8, 17, 29, 43, 61, 79, 88, 99, 101];
        assert_eq!(unguided_bytes[0] % 5, 0);
        let seed = xxh3_64(&unguided_bytes);
        let op_count = ((seed % JOINT_FUZZ_MAX_OPS as u64) as usize).max(1);
        let max_span = JOINT_FUZZ_SPANS[((seed >> 8) as usize) % JOINT_FUZZ_SPANS.len()];
        let mut expected_ops = generate_joint_unguided(seed, op_count);
        for op in &mut expected_ops {
            if let JointOp::Put { len, .. } = op {
                *len = (*len).min(JOINT_FUZZ_MAX_PAYLOAD);
            }
        }
        assert_eq!(
            run_joint_fuzz_input_routed(&unguided_bytes, None).unwrap(),
            run_joint_ops(seed, max_span, &expected_ops, None).unwrap(),
        );

        let mut rng = SimRng::new(0x588_2222);
        for case in 0..80u64 {
            let len = (rng.next_u64() % 140) as usize;
            let buf: Vec<u8> = (0..len).map(|_| (rng.next_u64() & 0xff) as u8).collect();
            if let Err(err) = run_joint_fuzz_input_routed(&buf, None) {
                panic!("joint routed fuzz smoke case {} failed: {}", case, err);
            }
        }
    }

    #[test]
    fn regression_issue_919_routed_46_byte_crash() {
        let bytes: [u8; 46] = [
            93, 1, 0, 0, 0, 0, 0, 26, 0, 4, 0, 31, 7, 41, 0, 0, 42, 0, 3, 7, 30, 7, 30, 3, 255,
            255, 0, 0, 4, 0, 31, 7, 41, 0, 0, 42, 0, 3, 7, 30, 7, 255, 255, 3, 9, 1,
        ];
        let r1 = run_joint_fuzz_input_routed(&bytes, None)
            .expect("46-byte #919 crash input must recover without divergence");
        let r2 = run_joint_fuzz_input_routed(&bytes, None)
            .expect("46-byte #919 crash input repeat must succeed");
        assert_eq!(r1, r2);
    }
}
