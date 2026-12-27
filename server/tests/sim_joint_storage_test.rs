//! #408: Joint deterministic simulation of `VolumeManager<SimFs>` and `MetaStore<SimFs>`
//! with deterministic I/O amplification budgets (`SimFile::calls`, `SimFile::bytes_written`,
//! and `WorkCounters`).
//!
//! Exercises buffered PUTs, DELETE tombstones, volume rollover, memtable flushes to L0 metadata
//! segments, two-slot manifest switches, leveled compaction across L0/L1/L2+, volume compaction,
//! `DropUnsynced` and `SeededPrefix` crashes (with torn writes/4 KiB blocks and torn-manifest
//! fallback), and `Eio`/`NoSpace` faults across data, journal, segment, and manifest files.

use s3_server::clock::{Clock, ManualClock};
use s3_server::manifest::{segment_path, MetaStore, ReplayFrom};
use s3_server::meta_compaction::Policy;
use s3_server::segment::{sort_key, Entry, SegEntry};
use s3_server::sim::{CrashMode, FaultPoint, FaultTracker, SimFault, SimFs, SimOp, SimRng};
use s3_server::sim_gen::{
    generate_joint, generate_joint_regime, generate_joint_unguided, joint_unguided_span,
    mutate_joint_ops, shrink_joint, sim_mode_for_index, GuidedCorpus, JointFileKind, JointOp,
    JointRegime, SimMode,
};
use s3_server::sim_joint::{
    data_path, joint_max_span, key_name, meta_from_put, open_sim_volume, parse_key, payload_bytes,
    read_needle_payload, run_joint_ops, run_joint_ops_with_summary, sort_key_for,
    volume_ids_in_fs, LiveObj, BUCKET_ID,
};
use s3_server::meta_index::{AWAN_FLAG_ACTIVE, AWAN_FLAG_TOMBSTONE};
use s3_server::volume::{global_offset, VolumeError, VolumeManager};
use s3_server::work::WorkCounters;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const OPS_PER_SEED: usize = 64;
const DEFAULT_CI_SEEDS: u64 = 400;

// Explicit upper-bound constants for `io_amplification_bounds_hold_for_writes_recovery_and_compaction`.
// Each bound is derived directly below in terms of per-operation I/O invariants.

/// Unbatched durable write syncs: 1 `file.sync_data()` + 1 `journal.sync_data()` = 2.0 syncs/write.
const MAX_VOL_SYNCS_PER_ACK_WRITE: f64 = 2.0;

/// Joint write + amortized checkpoint syncs: 2.0 volume syncs/write plus 2 checkpoint syncs
/// (1 new L0 segment `sync_data` + 1 manifest slot `sync_data`) every `FLUSH_BATCH = 16` writes
/// -> `2.0 + 2.0 / 16.0 = 2.125`, capped at `2.15`.
const MAX_JOINT_SYNCS_PER_ACK_WRITE: f64 = 2.15;

/// Tail recovery scan reads: `AlignedScanWindow` uses `SCAN_BATCH_BYTES = 1 MiB` per refill.
/// A tail volume spanning `T` bytes needs at most `ceil(T / 1 MiB) + 1` aligned batch reads
/// (plus 0 `scan_needles` reads on older checkpointed volumes `vol_id < replay_from.volume_id`).
const MAX_TAIL_SCAN_READS_PER_MIB: u64 = 2;

/// Volume open reads (`VolumeManager::open_with`): 1 superblock sector read + up to 2 reads for
/// journal scan / 1 MiB aligned tail verification window per open volume <= 4 reads/MiB.
const MAX_OPEN_READS_PER_VOLUME_MIB: u64 = 4;

/// Metadata store open reads (`MetaStore::open`): 2 manifest slot reads total + at most 4 reads
/// per live segment (header block + trailer block + index blocks).
const MAX_META_OPEN_READS_PER_SEG: u64 = 4;

/// Volume compaction rewrite amplification: surviving 4 KiB-aligned needles are copied once
/// (`rewritten_bytes / live_needle_bytes <= 1.0`).
const MAX_VOL_COMPACTION_REWRITE_PER_LIVE_NEEDLE_BYTE: f64 = 1.0;

/// Volume compaction payload amplification for 8 KiB objects: an 8 KiB payload fits in one
/// 4096B header+key sector + two 4096B data sectors = 12 KiB aligned needle (`12 / 8 = 1.50 <= 1.60`).
const MAX_VOL_COMPACTION_REWRITE_PER_LIVE_PAYLOAD_BYTE: f64 = 1.6;

/// Leveled metadata compaction rewrite amplification (`ratio = 3, max_level = 4`): across `L`
/// levels a key is merged up at most once per level (~`<= ratio * L`), well under `8.0x`.
const MAX_META_COMPACTION_REWRITE_PER_LIVE_BYTE: f64 = 8.0;

fn seed_budget() -> u64 {
    std::env::var("AWAN_SIM_JOINT_SEEDS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_CI_SEEDS)
}


struct JointCampaignResult {
    trace_hashes: Vec<u64>,
    guided_runs: u64,
    unguided_runs: u64,
    novel_features: usize,
    corpus_len: usize,
    coverage: FaultTracker,
}

struct JointFailure {
    seed: u64,
    max_span: u64,
    ops: Vec<JointOp>,
    err: String,
}

fn next_guided_joint_case(
    seed: u64,
    guided_step: usize,
    ops_per_seed: usize,
    corpus: &GuidedCorpus<JointOp>,
    rng: &mut SimRng,
) -> (u64, Vec<JointOp>) {
    let warmup_limit = JointRegime::ALL.len() * 2;
    if corpus.is_empty() || guided_step < warmup_limit || rng.below(6) == 0 {
        let regime = JointRegime::ALL[guided_step % JointRegime::ALL.len()];
        let span = joint_max_span(seed ^ (guided_step as u64));
        return (span, generate_joint_regime(seed, ops_per_seed, regime));
    }
    let parent = corpus.select_parent(rng).expect("non-empty corpus");
    let mate = (rng.below(2) == 0)
        .then(|| corpus.select_parent(rng).map(|m| m.ops.as_slice()))
        .flatten();
    let target_fp = if rng.below(4) != 0 {
        corpus.rarest_missing_or_low_fp(FaultPoint::JOINT_ALL, rng)
    } else {
        None
    };
    let max_span = if rng.below(4) == 0 {
        joint_max_span(seed)
    } else {
        parent.max_span
    };
    let ops = mutate_joint_ops(&parent.ops, mate, rng, ops_per_seed, target_fp);
    (max_span, ops)
}

fn run_joint_campaign(
    seeds: u64,
    ops_per_seed: usize,
    workers: usize,
    pure_unguided: bool,
) -> Result<JointCampaignResult, JointFailure> {
    let coverage = FaultTracker::new();
    let worker_count = workers.clamp(1, seeds.max(1) as usize);
    let min_fail = AtomicU64::new(u64::MAX);
    let failure: Mutex<Option<JointFailure>> = Mutex::new(None);
    let chunk = seeds.div_ceil(worker_count as u64);

    type JointWorkerRow = (u64, Vec<u64>, u64, u64, GuidedCorpus<JointOp>);
    let per_worker: Vec<JointWorkerRow> =
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(worker_count);
            for w in 0..worker_count {
                let start = (w as u64) * chunk;
                let end = (start + chunk).min(seeds);
                let cov_ref = &coverage;
                let min_fail_ref = &min_fail;
                let failure_ref = &failure;
                handles.push(scope.spawn(move || {
                    let local_cov = FaultTracker::new();
                    let mut corpus: GuidedCorpus<JointOp> = GuidedCorpus::new(128);
                    let mut rng = SimRng::new(
                        0x5872_6666_7777_8888u64 ^ (w as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
                    );
                    let mut hashes = Vec::with_capacity((end - start) as usize);
                    let mut guided_runs = 0u64;
                    let mut unguided_runs = 0u64;
                    let mut guided_step = 0usize;

                    for seed in start..end {
                        if seed >= min_fail_ref.load(Ordering::Acquire) {
                            break;
                        }
                        let mode = if pure_unguided {
                            SimMode::Unguided
                        } else {
                            sim_mode_for_index(seed)
                        };
                        let (max_span, ops) = match mode {
                            SimMode::Unguided => {
                                unguided_runs += 1;
                                (
                                    joint_unguided_span(seed),
                                    generate_joint_unguided(seed, ops_per_seed),
                                )
                            }
                            SimMode::Guided => {
                                let res = next_guided_joint_case(
                                    seed,
                                    guided_step,
                                    ops_per_seed,
                                    &corpus,
                                    &mut rng,
                                );
                                guided_step += 1;
                                guided_runs += 1;
                                res
                            }
                        };
                        match run_joint_ops_with_summary(seed, max_span, &ops, Some(&local_cov)) {
                            Ok(summary) => {
                                hashes.push(summary.trace_hash);
                                corpus.record(
                                    ops,
                                    max_span,
                                    summary.fault_mask,
                                    summary.state_bucket,
                                );
                            }
                            Err(err) => {
                                min_fail_ref.fetch_min(seed, Ordering::AcqRel);
                                let mut guard = failure_ref.lock().unwrap();
                                if guard.as_ref().is_none_or(|best| seed < best.seed) {
                                    *guard = Some(JointFailure {
                                        seed,
                                        max_span,
                                        ops,
                                        err,
                                    });
                                }
                                break;
                            }
                        }
                    }
                    cov_ref.merge(&local_cov);
                    (start, hashes, guided_runs, unguided_runs, corpus)
                }));
            }
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

    if let Some(fail) = failure.into_inner().unwrap() {
        return Err(fail);
    }

    let mut ordered = per_worker;
    ordered.sort_by_key(|(start, _, _, _, _)| *start);
    let mut trace_hashes = Vec::with_capacity(seeds as usize);
    let mut guided_runs = 0u64;
    let mut unguided_runs = 0u64;
    let mut merged_corpus = GuidedCorpus::new(128);
    for (_, hashes, g, u, corpus) in ordered {
        trace_hashes.extend(hashes);
        guided_runs += g;
        unguided_runs += u;
        merged_corpus.merge_from(corpus);
    }

    Ok(JointCampaignResult {
        trace_hashes,
        guided_runs,
        unguided_runs,
        novel_features: merged_corpus.novel_feature_count(),
        corpus_len: merged_corpus.len(),
        coverage,
    })
}

#[test]
fn seeded_joint_simulation_matches_model_and_covers_both_layers() {
    let seeds = seed_budget();
    let workers = std::thread::available_parallelism()
        .map(|n| n.get().clamp(1, 8))
        .unwrap_or(1)
        .min(seeds.max(1) as usize);

    let result = match run_joint_campaign(seeds, OPS_PER_SEED, workers, false) {
        Ok(res) => res,
        Err(fail) => {
            let shrunk = shrink_joint(&fail.ops, |cand| {
                run_joint_ops(fail.seed, fail.max_span, cand, None).is_err()
            });
            let shrunk_err = run_joint_ops(fail.seed, fail.max_span, &shrunk, None).unwrap_err();
            panic!(
                "joint simulation failed on seed {} (AWAN_SIM_JOINT_SEEDS={}, span={}):\n  full error: {}\n  shrunk ({} ops): {:?}\n  shrunk error: {}",
                fail.seed,
                seeds,
                fail.max_span,
                fail.err,
                shrunk.len(),
                shrunk,
                shrunk_err
            );
        }
    };

    let expected_unguided = (0..seeds)
        .filter(|&i| sim_mode_for_index(i) == SimMode::Unguided)
        .count() as u64;
    let expected_guided = seeds - expected_unguided;
    assert_eq!(result.guided_runs, expected_guided);
    assert_eq!(result.unguided_runs, expected_unguided);

    if seeds >= 200 {
        let missing = result.coverage.missing(FaultPoint::JOINT_ALL);
        let snap = result.coverage.snapshot();
        if !missing.is_empty() {
            let names: Vec<&str> = missing.iter().map(|f| f.name()).collect();
            panic!(
                "joint fault coverage missing {} points over {} seeds: {:?}\nsnapshot: {:?}",
                names.len(),
                seeds,
                names,
                snap
            );
        }
        let summary: Vec<String> = FaultPoint::JOINT_ALL
            .iter()
            .map(|fp| format!("{}={}", fp.name(), snap.get(fp).copied().unwrap_or(0)))
            .collect();
        println!(
            "sim_joint_storage_test: {} seeds passed (guided={}, unguided={}, novel_features={}) across {} worker(s); {}/{} fault points covered: {}",
            seeds,
            result.guided_runs,
            result.unguided_runs,
            result.novel_features,
            workers,
            FaultPoint::JOINT_ALL.len(),
            FaultPoint::JOINT_ALL.len(),
            summary.join(", ")
        );
    }
}

#[test]
fn determinism_same_seed_produces_identical_joint_trace_hashes() {
    let mut hashes = Vec::new();
    for seed in [0u64, 1, 7, 42, 213, 399] {
        let max_span = joint_max_span(seed);
        let ops = generate_joint(seed, OPS_PER_SEED);
        let (h1, t1) = run_joint_ops(seed, max_span, &ops, None).expect("first run");
        let (h2, t2) = run_joint_ops(seed, max_span, &ops, None).expect("second run");
        assert_eq!(t1, t2, "seed {} must produce byte-for-byte identical traces", seed);
        assert_eq!(h1, h2, "seed {} must produce identical trace hashes", seed);
        hashes.push(h1);
    }
    hashes.sort_unstable();
    hashes.dedup();
    assert!(hashes.len() >= 5, "distinct seeds must produce distinct traces: {:?}", hashes);
}

#[test]
fn scenario_compact_then_crash_and_manifest_torn_fallback() {
    let mut ops = Vec::new();
    for i in 0..36u8 {
        ops.push(JointOp::Put {
            key: i,
            len: 4096,
            fill: 100 + i as u64,
        });
        if (i + 1) % 12 == 0 {
            ops.push(JointOp::FlushMeta);
        }
    }
    ops.push(JointOp::CompactMeta { all: true });
    ops.push(JointOp::Delete { key: 5 });
    ops.push(JointOp::Fault {
        file: JointFileKind::Manifest,
        op: SimOp::Sync,
        fault: SimFault::Eio,
    });
    ops.push(JointOp::FlushMeta);
    ops.push(JointOp::Crash {
        mode: CrashMode::SeededPrefix,
    });
    ops.push(JointOp::VerifyLookup { key: 5 });
    ops.push(JointOp::VerifyLookup { key: 6 });

    let tracker = FaultTracker::new();
    run_joint_ops(408, 128 * 1024, &ops, Some(&tracker)).expect("compact + torn manifest crash must recover");
    assert!(tracker.count(FaultPoint::MetaCompactL0ToL1) >= 1);
    assert!(tracker.count(FaultPoint::ManifestSyncEio) >= 1);
}

#[test]
fn io_amplification_bounds_hold_for_writes_recovery_and_compaction() {
    let dir = PathBuf::from("sim/io_budget");
    let clock = Arc::new(ManualClock::new(1_800_000_000_000_000_000));
    let work = Arc::new(WorkCounters::default());
    let fs = Arc::new(SimFs::new());
    let max_span = 256 * 1024u64;

    let mut volumes: BTreeMap<u32, Arc<VolumeManager<SimFs>>> = BTreeMap::new();
    volumes.insert(1, open_sim_volume(&fs, &dir, 1, max_span, Arc::clone(&clock), &work).unwrap());
    let mut active_id = 1u32;
    let mut meta = MetaStore::open(Arc::clone(&fs), &dir, Arc::clone(&work)).unwrap();
    let mut memtable: BTreeMap<Vec<u8>, Entry> = BTreeMap::new();
    let mut live: BTreeMap<u8, LiveObj> = BTreeMap::new();

    // Phase A: 64 unbatched durable writes (4 batches x 16 writes flushed to MetaStore).
    const TOTAL_WRITES: u64 = 64;
    const FLUSH_BATCH: u64 = 16;
    let work_a0 = work.snapshot();
    for i in 0..TOTAL_WRITES {
        let k = (i % 32) as u8;
        let payload = payload_bytes(8192, 1000 + i);
        let key_str = key_name(k);
        let loc = match volumes[&active_id].write_needle_with_attrs(
            BUCKET_ID,
            &key_str,
            &[],
            &payload,
            AWAN_FLAG_ACTIVE,
            1000 + i,
            8192,
            None,
        ) {
            Ok(l) => l,
            Err(VolumeError::VolumeFull { .. }) => {
                active_id += 1;
                volumes.insert(
                    active_id,
                    open_sim_volume(&fs, &dir, active_id, max_span, Arc::clone(&clock), &work).unwrap(),
                );
                volumes[&active_id]
                    .write_needle_with_attrs(BUCKET_ID, &key_str, &[], &payload, AWAN_FLAG_ACTIVE, 1000 + i, 8192, None)
                    .unwrap()
            }
            Err(e) => panic!("Phase A write failed: {:?}", e),
        };
        volumes[&active_id].sync_now().unwrap();
        let g = global_offset(active_id, loc.offset);
        live.insert(k, LiveObj { vol_offset: g, value: (8192, 1000 + i), crc: loc.payload_crc32c });
        memtable.insert(sort_key_for(k), Entry::Row(meta_from_put(g, 8192, 1000 + i, clock.now_ns())));

        if (i + 1) % FLUSH_BATCH == 0 {
            let rf = ReplayFrom { volume_id: active_id, offset: volumes[&active_id].offset() };
            let es: Vec<SegEntry> = memtable.iter().map(|(sk, &e)| SegEntry { key: sk.clone(), entry: e }).collect();
            meta.flush(&es, rf, clock.now_ns()).unwrap();
            memtable.clear();
        }
    }
    let work_a = work.snapshot().since(&work_a0);
    let vol_syncs = fs.total_calls(SimOp::Sync, |p| {
        let s = p.to_string_lossy();
        s.ends_with(".dat") || s.ends_with(".idx")
    });
    let all_syncs = fs.total_calls(SimOp::Sync, |_| true);
    assert_eq!(vol_syncs, work_a.disk_syncs, "volume sync count must match WorkCounters");
    let vol_syncs_per_write = vol_syncs as f64 / TOTAL_WRITES as f64;
    let joint_syncs_per_write = all_syncs as f64 / TOTAL_WRITES as f64;
    assert!(
        vol_syncs_per_write <= MAX_VOL_SYNCS_PER_ACK_WRITE,
        "vol syncs/write {:.3} exceeded {}",
        vol_syncs_per_write,
        MAX_VOL_SYNCS_PER_ACK_WRITE
    );
    assert!(
        joint_syncs_per_write <= MAX_JOINT_SYNCS_PER_ACK_WRITE,
        "joint syncs/write {:.3} exceeded {}",
        joint_syncs_per_write,
        MAX_JOINT_SYNCS_PER_ACK_WRITE
    );

    // Phase B: Tail writes after checkpoint, then clean recovery scan reads check.
    let mut tail_expected = 0u64;
    for t in 0..8u64 {
        let k = (40 + t) as u8;
        let payload = payload_bytes(4096, 2000 + t);
        let key_str = key_name(k);
        let loc = match volumes[&active_id].write_needle_with_attrs(
            BUCKET_ID,
            &key_str,
            &[],
            &payload,
            AWAN_FLAG_ACTIVE,
            2000 + t,
            4096,
            None,
        ) {
            Ok(l) => l,
            Err(VolumeError::VolumeFull { .. }) => {
                active_id += 1;
                volumes.insert(
                    active_id,
                    open_sim_volume(&fs, &dir, active_id, max_span, Arc::clone(&clock), &work).unwrap(),
                );
                volumes[&active_id]
                    .write_needle_with_attrs(BUCKET_ID, &key_str, &[], &payload, AWAN_FLAG_ACTIVE, 2000 + t, 4096, None)
                    .unwrap()
            }
            Err(e) => panic!("Phase B tail write failed: {:?}", e),
        };
        tail_expected += loc.total_len;
        volumes[&active_id].sync_now().unwrap();
    }
    let tail_vol_bytes = tail_expected.max(1);
    let snap = Arc::new(fs.crashed(CrashMode::DropUnsynced, &mut SimRng::new(0)));
    let rec_work = Arc::new(WorkCounters::default());
    let rec_meta = MetaStore::open(Arc::clone(&snap), &dir, Arc::clone(&rec_work)).unwrap();
    let meta_open_reads = snap.total_calls(SimOp::Read, |p| {
        let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
        name.starts_with("manifest.") || name.ends_with(".seg")
    });
    let live_segs = rec_meta.manifest().segments.len() as u64;
    assert!(
        meta_open_reads <= 2 + live_segs * MAX_META_OPEN_READS_PER_SEG,
        "meta open reads {} exceeded {}",
        meta_open_reads,
        2 + live_segs * MAX_META_OPEN_READS_PER_SEG
    );

    let vol_ids = volume_ids_in_fs(&snap, &dir);
    let mut rec_vols = BTreeMap::new();
    for id in &vol_ids {
        rec_vols.insert(*id, open_sim_volume(&snap, &dir, *id, max_span, Arc::clone(&clock), &rec_work).unwrap());
    }
    let vol_open_reads = snap.total_calls(SimOp::Read, |p| {
        let s = p.to_string_lossy();
        s.ends_with(".dat") || s.ends_with(".idx")
    });
    assert!(
        vol_open_reads <= (vol_ids.len() as u64) * MAX_OPEN_READS_PER_VOLUME_MIB,
        "volume open reads {} exceeded {} for {} volumes",
        vol_open_reads,
        (vol_ids.len() as u64) * MAX_OPEN_READS_PER_VOLUME_MIB,
        vol_ids.len()
    );

    let rf = rec_meta.manifest().replay_from;
    let tail_work_0 = rec_work.snapshot();
    let mut replayed = 0u64;
    for (&vid, vm) in &rec_vols {
        if vid < rf.volume_id {
            continue;
        }
        vm.scan_needles(|n| {
            if vid > rf.volume_id || n.offset >= rf.offset {
                replayed += 1;
            }
        })
        .unwrap();
    }
    assert_eq!(replayed, 8, "checkpoint + tail replay must recover all 8 post-flush keys");
    let tail_scan_reads = rec_work.snapshot().since(&tail_work_0).disk_reads;
    let tail_mibs = tail_vol_bytes.div_ceil(1 << 20);
    assert!(
        tail_scan_reads <= tail_mibs * MAX_TAIL_SCAN_READS_PER_MIB,
        "tail scan reads {} exceeded {} ({} MiB)",
        tail_scan_reads,
        tail_mibs * MAX_TAIL_SCAN_READS_PER_MIB,
        tail_mibs
    );

    // Phase C1: Volume compaction rewrite amplification (16 x 8 KiB objects, delete 8 -> 50% live).
    let fs_c1 = Arc::new(SimFs::new());
    let work_c1 = Arc::new(WorkCounters::default());
    let dir_c1 = PathBuf::from("sim/io_vol_compact");
    let v1 = open_sim_volume(&fs_c1, &dir_c1, 1, 512 * 1024, Arc::clone(&clock), &work_c1).unwrap();
    let v2 = open_sim_volume(&fs_c1, &dir_c1, 2, 512 * 1024, Arc::clone(&clock), &work_c1).unwrap();
    let mut live_c1: BTreeMap<u8, (u64, u64)> = BTreeMap::new();
    for i in 0..16u8 {
        let p = payload_bytes(8192, 500 + i as u64);
        let loc = v1
            .write_needle_with_attrs(BUCKET_ID, &key_name(i), &[], &p, AWAN_FLAG_ACTIVE, 500 + i as u64, 8192, None)
            .unwrap();
        live_c1.insert(i, (loc.offset, loc.total_len));
    }
    for i in 0..8u8 {
        v1.write_needle_with_attrs(BUCKET_ID, &key_name(i), &[], &[], AWAN_FLAG_TOMBSTONE, 0, 0, None)
            .unwrap();
        live_c1.remove(&i);
    }
    v1.sync_now().unwrap();
    let expected_live_needle_bytes: u64 = live_c1.values().map(|(_, tl)| *tl).sum();
    let expected_live_payload_bytes: u64 = (live_c1.len() as u64) * 8192;

    let work_c1_0 = work_c1.snapshot();
    let v2_written_0 = fs_c1.file(&data_path(&dir_c1, 2)).unwrap().bytes_written();
    v1.seal();
    v1.scan_needles(|n| {
        if n.flags & AWAN_FLAG_TOMBSTONE != 0 {
            return;
        }
        let k = parse_key(&n.key).unwrap();
        if live_c1.get(&k).is_some_and(|&(off, _)| off == n.offset) {
            let bytes = read_needle_payload(&v1, n.offset, n.payload_crc32c).unwrap();
            v2.write_needle_with_attrs(BUCKET_ID, &n.key, &[], &bytes, n.flags, n.etag_hi, n.etag_lo, Some(n.created_at_ns))
                .unwrap();
        }
    })
    .unwrap();
    v2.sync_now().unwrap();
    let vol_rewrite_work = work_c1.snapshot().since(&work_c1_0).disk_write_bytes;
    let vol_rewrite_file = fs_c1.file(&data_path(&dir_c1, 2)).unwrap().bytes_written() - v2_written_0;
    assert_eq!(vol_rewrite_work, vol_rewrite_file);
    let vol_amp_needle = vol_rewrite_file as f64 / expected_live_needle_bytes as f64;
    let vol_amp_payload = vol_rewrite_file as f64 / expected_live_payload_bytes as f64;
    assert!(
        vol_amp_needle <= MAX_VOL_COMPACTION_REWRITE_PER_LIVE_NEEDLE_BYTE,
        "vol compaction needle rewrite {:.3}x exceeded {}",
        vol_amp_needle,
        MAX_VOL_COMPACTION_REWRITE_PER_LIVE_NEEDLE_BYTE
    );
    assert!(
        vol_amp_payload <= MAX_VOL_COMPACTION_REWRITE_PER_LIVE_PAYLOAD_BYTE,
        "vol compaction payload rewrite {:.3}x exceeded {}",
        vol_amp_payload,
        MAX_VOL_COMPACTION_REWRITE_PER_LIVE_PAYLOAD_BYTE
    );

    // Phase C2: Metadata leveled compaction rewrite amplification across 8 flushes into deeper levels.
    let fs_c2 = Arc::new(SimFs::new());
    let work_c2 = Arc::new(WorkCounters::default());
    let dir_c2 = PathBuf::from("sim/io_meta_compact");
    let mut meta_c2 = MetaStore::open(Arc::clone(&fs_c2), &dir_c2, Arc::clone(&work_c2)).unwrap();
    let meta_policy = Policy {
        l0_trigger: 3,
        level1_bytes: 20 * 1024,
        ratio: 3,
        segment_bytes: 16 * 1024,
        max_level: 4,
    };
    let mut compact_written = 0u64;
    let mut flush_seqs: BTreeSet<u64> = BTreeSet::new();
    for round in 0..8u64 {
        let mut batch = BTreeMap::new();
        for idx in 0..64u64 {
            let k_idx = (round * 24 + idx) % 192;
            let sk = sort_key(u32::from(BUCKET_ID), format!("mk/{:06}", k_idx).as_bytes());
            let entry = if idx % 6 == 5 && round > 0 {
                Entry::Tombstone
            } else {
                Entry::Row(meta_from_put(4096 * (round * 64 + idx + 1), 4096, round * 1000 + idx, 10))
            };
            batch.insert(sk, entry);
        }
        let entries: Vec<SegEntry> = batch.into_iter().map(|(key, entry)| SegEntry { key, entry }).collect();
        let seq = meta_c2
            .flush(&entries, ReplayFrom { volume_id: 1, offset: (round + 1) * 4096 }, round + 1)
            .unwrap();
        flush_seqs.insert(seq);
        let prev_next = meta_c2.manifest().next_seq;
        let _ = meta_c2.compact_all(&meta_policy, round + 1).unwrap();
        let cur_next = meta_c2.manifest().next_seq;
        for out_seq in prev_next..cur_next {
            let p = segment_path(&dir_c2, out_seq);
            if let Some(f) = fs_c2.file(&p) {
                compact_written += f.bytes_written();
            }
        }
    }
    let live_meta_bytes: u64 = meta_c2
        .segments()
        .levels()
        .iter()
        .flatten()
        .map(|s| s.bytes)
        .sum::<u64>()
        .max(1);
    let meta_amp = compact_written as f64 / live_meta_bytes as f64;
    assert!(
        meta_amp <= MAX_META_COMPACTION_REWRITE_PER_LIVE_BYTE,
        "meta compaction rewrite {:.3}x ({} / {}) exceeded {}",
        meta_amp,
        compact_written,
        live_meta_bytes,
        MAX_META_COMPACTION_REWRITE_PER_LIVE_BYTE
    );

    println!(
        "io_amplification_bounds: vol_syncs/w={:.3} (<= {}), joint_syncs/w={:.3} (<= {}), tail_reads={} (<= {}), meta_open_reads={}, vol_open_reads={}, vol_rewrite={:.3}x_needle/{:.3}x_payload, meta_rewrite={:.3}x ({}/{} B)",
        vol_syncs_per_write,
        MAX_VOL_SYNCS_PER_ACK_WRITE,
        joint_syncs_per_write,
        MAX_JOINT_SYNCS_PER_ACK_WRITE,
        tail_scan_reads,
        tail_mibs * MAX_TAIL_SCAN_READS_PER_MIB,
        meta_open_reads,
        vol_open_reads,
        vol_amp_needle,
        vol_amp_payload,
        meta_amp,
        compact_written,
        live_meta_bytes,
    );
}

#[test]
fn joint_guided_80_20_determinism_and_novelty_beats_pure_unguided() {
    let budget = 80u64;
    let first = run_joint_campaign(budget, OPS_PER_SEED, 2, false)
        .unwrap_or_else(|e| panic!("first 80/20 joint run failed on seed {}: {}", e.seed, e.err));
    let second = run_joint_campaign(budget, OPS_PER_SEED, 2, false)
        .unwrap_or_else(|e| panic!("second 80/20 joint run failed on seed {}: {}", e.seed, e.err));

    assert_eq!(first.guided_runs, 64);
    assert_eq!(first.unguided_runs, 16);
    assert_eq!(first.trace_hashes, second.trace_hashes);
    assert_eq!(first.novel_features, second.novel_features);
    assert_eq!(first.corpus_len, second.corpus_len);
    assert!(first.corpus_len > 0);
    assert_eq!(first.coverage.snapshot(), second.coverage.snapshot());

    let unguided = run_joint_campaign(budget, OPS_PER_SEED, 2, true)
        .unwrap_or_else(|e| panic!("pure unguided joint run failed on seed {}: {}", e.seed, e.err));
    let guided_fp_count =
        FaultPoint::JOINT_ALL.len() - first.coverage.missing(FaultPoint::JOINT_ALL).len();
    let unguided_fp_count =
        FaultPoint::JOINT_ALL.len() - unguided.coverage.missing(FaultPoint::JOINT_ALL).len();

    println!(
        "sim_joint_storage_test novelty ({} seeds): 80/20 guided_novel={} corpus_len={} fps={}/{} vs pure_unguided_novel={} fps={}/{}",
        budget,
        first.novel_features,
        first.corpus_len,
        guided_fp_count,
        FaultPoint::JOINT_ALL.len(),
        unguided.novel_features,
        unguided_fp_count,
        FaultPoint::JOINT_ALL.len(),
    );

    assert!(
        first.novel_features > unguided.novel_features,
        "80/20 guided joint DST must find more novel (fault, state) features than pure unguided: guided={}, unguided={}",
        first.novel_features,
        unguided.novel_features
    );
    assert!(
        guided_fp_count >= unguided_fp_count,
        "80/20 guided joint DST must cover at least as many fault points as pure unguided: guided={}, unguided={}",
        guided_fp_count,
        unguided_fp_count
    );
}

#[test]
fn regression_issue_604_seeded_prefix_fuzz_crash() {
    // 30-byte unguided reproducer from crash-541aff1d9b6d2bb69a9af6c6a3e2f76c1d11ce83 (#604):
    // hex: ffffffffffcb4f58635cffffcfcfcfcfcfcfcfcfcfcfcfcf2bcbffffff65
    let input: [u8; 30] = [
        0xff, 0xff, 0xff, 0xff, 0xff, 0xcb, 0x4f, 0x58, 0x63, 0x5c,
        0xff, 0xff, 0xcf, 0xcf, 0xcf, 0xcf, 0xcf, 0xcf, 0xcf, 0xcf,
        0xcf, 0xcf, 0xcf, 0xcf, 0x2b, 0xcb, 0xff, 0xff, 0xff, 0x65,
    ];
    s3_server::sim_joint::run_joint_fuzz_input_routed(&input, None)
        .expect("crash-541aff1d9b6d2bb69a9af6c6a3e2f76c1d11ce83 must not diverge");
}

#[test]
fn regression_nightly_seed_882_trailing_gap_replay_from() {
    // Exact 11-op shrunk sequence from nightly seed 882 (run 46923949810, span=65536).
    let ops = [
        JointOp::Put { key: 68, len: 4096, fill: 4597634901059258954 },
        JointOp::Fault { file: JointFileKind::Segment, op: SimOp::SetLen, fault: SimFault::Eio },
        JointOp::Fault { file: JointFileKind::Data, op: SimOp::SetLen, fault: SimFault::Eio },
        JointOp::FlushMeta,
        JointOp::Put { key: 51, len: 1559, fill: 1190536136407870532 },
        JointOp::FlushMeta,
        JointOp::Crash { mode: CrashMode::SeededPrefix },
        JointOp::Fault { file: JointFileKind::Journal, op: SimOp::SetLen, fault: SimFault::NoSpace },
        JointOp::Put { key: 58, len: 2519, fill: 5328766351334908543 },
        JointOp::FlushMeta,
        JointOp::Crash { mode: CrashMode::DropUnsynced },
    ];
    run_joint_ops(882, 65536, &ops, None)
        .expect("shrunk nightly seed 882 must not diverge");
}

#[test]
fn regression_issue_919_compact_volume_unsynced_old_id_fuzz_crash() {
    // Exact 46-byte reproducer from Fuzz sim_joint_storage run 52045161453 / artifact 17950143305 (#919):
    // Base64: XQEAAAAAABoABAAfBykAACoAAwceBx4D//8AAAQAHwcpAAAqAAMHHgf//wMJAQ==
    let input: [u8; 46] = [
        93, 1, 0, 0, 0, 0, 0, 26, 0, 4, 0, 31, 7, 41, 0, 0, 42, 0, 3, 7, 30, 7, 30, 3, 255, 255,
        0, 0, 4, 0, 31, 7, 41, 0, 0, 42, 0, 3, 7, 30, 7, 255, 255, 3, 9, 1,
    ];
    let r1 = s3_server::sim_joint::run_joint_fuzz_input_routed(&input, None)
        .expect("46-byte #919 reproducer must not diverge on SeededPrefix crash");
    let r2 = s3_server::sim_joint::run_joint_fuzz_input_routed(&input, None)
        .expect("46-byte #919 reproducer repeat must not diverge");
    assert_eq!(r1, r2, "46-byte #919 reproducer must remain deterministic");
}

#[test]
fn regression_issue_919_poisoned_old_volume_gap_before_compact() {
    // Twin case (#919): old volume 1 has a durable Put(0), a Data Write gap, an unjournaled
    // post-gap Delete(0), and is then poisoned by a Data Sync failure. CompactVolume must NOT
    // advance MetaStore replay_from past old_id while old_id cannot complete sync_now() (including
    // journal flush), otherwise reopening old_id stops at the gap while MetaStore has the tombstone.
    let ops = [
        JointOp::Put { key: 0, len: 64, fill: 111 },
        JointOp::Sync,
        JointOp::Fault { file: JointFileKind::Data, op: SimOp::Write, fault: SimFault::Eio },
        JointOp::Put { key: 1, len: 64, fill: 222 },
        JointOp::Delete { key: 0 },
        JointOp::Fault { file: JointFileKind::Data, op: SimOp::Sync, fault: SimFault::Eio },
        JointOp::Sync,
        JointOp::Fault { file: JointFileKind::Manifest, op: SimOp::Sync, fault: SimFault::NoSpace },
        JointOp::CompactVolume { seal_if_single: true },
        JointOp::Crash { mode: CrashMode::SeededPrefix },
    ];
    for seed in 0..32u64 {
        run_joint_ops(seed, 32 * 1024, &ops, None)
            .unwrap_or_else(|e| panic!("seed {} poisoned old_id gap compact diverged: {}", seed, e));
    }
}

#[test]
fn sim_fs_levels_trace_matches_committed_tlc_trace_data() {
    // #807: Emit a deterministic transition trace from real VolumeManager<SimFs> +
    // MetaStore<SimFs> execution and verify it matches verification/tla/LevelsTraceData.tla,
    // which TLC replays against Levels.tla (plus a negative control with an illegal step).
    struct TraceStep {
        op: &'static str,
        key: u8,
        level: u8,
        vals: [u64; 3],
        counts: [usize; 3],
    }

    let dir = PathBuf::from("sim/tlc_trace");
    let clock = Arc::new(ManualClock::new(1_800_000_000_000_000_000));
    let work = Arc::new(WorkCounters::default());
    let fs = Arc::new(SimFs::new());
    let vm = open_sim_volume(&fs, &dir, 1, 256 * 1024, Arc::clone(&clock), &work).unwrap();
    let mut meta = MetaStore::open(Arc::clone(&fs), &dir, Arc::clone(&work)).unwrap();
    let policy = Policy {
        l0_trigger: 2,
        level1_bytes: 1,
        ratio: 2,
        segment_bytes: 1024 * 1024,
        max_level: 2,
    };

    let mut memtable: BTreeMap<Vec<u8>, Entry> = BTreeMap::new();
    let mut write_seq = 0u64;
    let mut steps: Vec<TraceStep> = Vec::new();

    let observe = |mem: &BTreeMap<Vec<u8>, Entry>, store: &MetaStore<SimFs>| -> ([u64; 3], [usize; 3]) {
        let mut vals = [0u64; 3];
        for k in 1u8..=3u8 {
            let sk = sort_key_for(k);
            let v = match mem.get(&sk) {
                Some(Entry::Row(m)) => m.etag_hi,
                Some(Entry::Tombstone) => 0,
                None => store
                    .segments()
                    .get(&sk)
                    .unwrap()
                    .map(|m| m.etag_hi)
                    .unwrap_or(0),
            };
            vals[(k - 1) as usize] = v;
        }
        let levels = store.segments().levels();
        let counts = [
            levels.first().map_or(0, Vec::len),
            levels.get(1).map_or(0, Vec::len),
            levels.get(2).map_or(0, Vec::len),
        ];
        (vals, counts)
    };

    let do_put = |k: u8,
                  write_seq: &mut u64,
                  memtable: &mut BTreeMap<Vec<u8>, Entry>,
                  meta: &MetaStore<SimFs>,
                  steps: &mut Vec<TraceStep>| {
        *write_seq += 1;
        let seq = *write_seq;
        let payload = payload_bytes(64, seq);
        let key_str = key_name(k);
        let loc = vm
            .write_needle_with_attrs(BUCKET_ID, &key_str, &[], &payload, AWAN_FLAG_ACTIVE, seq, 64, None)
            .unwrap();
        vm.sync_now().unwrap();
        let g = global_offset(1, loc.offset);
        memtable.insert(sort_key_for(k), Entry::Row(meta_from_put(g, 64, seq, clock.now_ns())));
        let (vals, counts) = observe(memtable, meta);
        steps.push(TraceStep { op: "Put", key: k, level: 0, vals, counts });
    };

    let do_del = |k: u8,
                  write_seq: &mut u64,
                  memtable: &mut BTreeMap<Vec<u8>, Entry>,
                  meta: &MetaStore<SimFs>,
                  steps: &mut Vec<TraceStep>| {
        *write_seq += 1;
        let key_str = key_name(k);
        let _ = vm
            .write_needle_with_attrs(BUCKET_ID, &key_str, &[], &[], AWAN_FLAG_TOMBSTONE, 0, 0, None)
            .unwrap();
        vm.sync_now().unwrap();
        memtable.insert(sort_key_for(k), Entry::Tombstone);
        let (vals, counts) = observe(memtable, meta);
        steps.push(TraceStep { op: "Del", key: k, level: 0, vals, counts });
    };

    let do_flush = |memtable: &mut BTreeMap<Vec<u8>, Entry>,
                    meta: &mut MetaStore<SimFs>,
                    steps: &mut Vec<TraceStep>| {
        let rf = ReplayFrom { volume_id: 1, offset: vm.offset() };
        let entries: Vec<SegEntry> = memtable
            .iter()
            .map(|(sk, &e)| SegEntry { key: sk.clone(), entry: e })
            .collect();
        meta.flush(&entries, rf, clock.now_ns()).unwrap();
        memtable.clear();
        let (vals, counts) = observe(memtable, meta);
        steps.push(TraceStep { op: "Flush", key: 0, level: 0, vals, counts });
    };

    let do_compact = |memtable: &BTreeMap<Vec<u8>, Entry>,
                      meta: &mut MetaStore<SimFs>,
                      steps: &mut Vec<TraceStep>| {
        let job = meta
            .compact(&policy, clock.now_ns())
            .unwrap()
            .expect("expected a scheduled compaction job");
        let (vals, counts) = observe(memtable, meta);
        if job.from == 0 {
            steps.push(TraceStep { op: "CompactL0", key: 0, level: 0, vals, counts });
        } else {
            steps.push(TraceStep { op: "CompactLevel", key: 0, level: job.from, vals, counts });
        }
    };

    // Workload exercising Put (create/overwrite/resurrect), Del (bottom + above L2),
    // Flush, CompactL0, and CompactLevel(1).
    do_put(1, &mut write_seq, &mut memtable, &meta, &mut steps);
    do_put(2, &mut write_seq, &mut memtable, &meta, &mut steps);
    do_flush(&mut memtable, &mut meta, &mut steps);
    do_put(2, &mut write_seq, &mut memtable, &meta, &mut steps);
    do_del(1, &mut write_seq, &mut memtable, &meta, &mut steps);
    do_flush(&mut memtable, &mut meta, &mut steps);
    do_compact(&memtable, &mut meta, &mut steps); // CompactL0 -> L1
    do_compact(&memtable, &mut meta, &mut steps); // CompactLevel(1) -> L2
    do_put(3, &mut write_seq, &mut memtable, &meta, &mut steps);
    do_del(2, &mut write_seq, &mut memtable, &meta, &mut steps);
    do_flush(&mut memtable, &mut meta, &mut steps);
    do_put(1, &mut write_seq, &mut memtable, &meta, &mut steps);
    do_flush(&mut memtable, &mut meta, &mut steps);
    do_compact(&memtable, &mut meta, &mut steps); // CompactL0 -> L1 (must retain key 2 tombstone over L2)
    do_compact(&memtable, &mut meta, &mut steps); // CompactLevel(1) -> L2 (drops key 2 tombstone at bottom)

    assert_eq!(steps.len(), 15);
    assert_eq!(steps.last().unwrap().vals, [7, 0, 5]);
    assert_eq!(steps.last().unwrap().counts, [0, 0, 1]);

    let format_steps = |list: &[TraceStep]| -> String {
        let mut out = String::new();
        for (idx, s) in list.iter().enumerate() {
            let comma = if idx + 1 < list.len() { "," } else { "" };
            out.push_str(&format!(
                "  [op |-> \"{}\", key |-> {}, level |-> {}, vals |-> <<{}, {}, {}>>, counts |-> <<{}, {}, {}>>]{}\n",
                s.op, s.key, s.level, s.vals[0], s.vals[1], s.vals[2], s.counts[0], s.counts[1], s.counts[2], comma
            ));
        }
        out
    };

    // Negative control: corrupt the second CompactL0 step (index 13) so key 2 resurrects its
    // deleted L2 value (3 instead of 0), simulating premature tombstone dropping.
    let mut illegal_steps: Vec<TraceStep> = steps
        .iter()
        .map(|s| TraceStep {
            op: s.op,
            key: s.key,
            level: s.level,
            vals: s.vals,
            counts: s.counts,
        })
        .collect();
    assert_eq!(illegal_steps[13].op, "CompactL0");
    assert_eq!(illegal_steps[13].vals[1], 0);
    illegal_steps[13].vals[1] = 3;

    let rendered = format!(
        "------------------------- MODULE LevelsTraceData -------------------------\n\
         \\* Auto-verified by server/tests/sim_joint_storage_test.rs::sim_fs_levels_trace_matches_committed_tlc_trace_data (#807).\n\
         \\* Do not hand-edit; run with UPDATE_TLC_TRACE=1 if the deterministic SimFs trace changes.\n\
         ValidTrace == <<\n\
         {}>>\n\
         \n\
         IllegalTrace == <<\n\
         {}>>\n\
         =============================================================================\n",
        format_steps(&steps),
        format_steps(&illegal_steps),
    );

    let trace_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("verification")
        .join("tla")
        .join("LevelsTraceData.tla");

    if std::env::var("UPDATE_TLC_TRACE").ok().as_deref() == Some("1") {
        std::fs::write(&trace_path, &rendered).unwrap();
    }

    let committed = std::fs::read_to_string(&trace_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {}", trace_path.display(), e))
        .replace("\r\n", "\n");
    assert_eq!(
        committed, rendered,
        "verification/tla/LevelsTraceData.tla is out of sync with real SimFs DST execution; re-run with UPDATE_TLC_TRACE=1 and re-verify with verification/run_tlc.sh"
    );
}

#[test]
fn sim_fs_group_commit_trace_matches_committed_tlc_trace_data() {
    // #891: Drive real fsm::group_commit_step + fsm::waiter_step + fsm::durability_route
    // alongside real VolumeManager<SimFs> writes/sync and verify exact parity with
    // verification/tla/GroupCommitTraceData.tla (replayed against GroupCommit.tla).
    use s3_server::fsm::{
        durability_route, group_commit_step, waiter_step, DurabilityRoute, PollOutcome, SyncAction,
        SyncEvent, SyncState, WaiterEvent, WaiterSet,
    };
    use s3_server::Durability;

    #[derive(Clone)]
    struct GcStep {
        op: &'static str,
        w: &'static str,
        written: u64,
        synced: u64,
        syncing: bool,
        poisoned: bool,
        elected: &'static str,
    }

    let dir = PathBuf::from("sim/tlc_gc_trace");
    let clock = Arc::new(ManualClock::new(1_800_000_000_000_000_000));
    let work = Arc::new(WorkCounters::default());
    let fs = Arc::new(SimFs::new());
    let vm = open_sim_volume(&fs, &dir, 1, 256 * 1024, Arc::clone(&clock), &work).unwrap();

    let mut state = SyncState::default();
    let mut waiters = WaiterSet::default();
    let mut written = 0u64;
    let mut steps: Vec<GcStep> = Vec::new();

    let elected_name = |w: &WaiterSet| -> &'static str {
        match w.elected {
            Some(1) => "w1",
            Some(2) => "w2",
            Some(3) => "w3",
            _ => "none",
        }
    };

    let mut rec = |op: &'static str, w: &'static str, wr: u64, st: SyncState, ws: &WaiterSet| {
        steps.push(GcStep {
            op,
            w,
            written: wr,
            synced: st.synced,
            syncing: st.syncing,
            poisoned: st.poisoned,
            elected: elected_name(ws),
        });
    };

    // 1. Write(w1): Group durability
    written += 1;
    let _ = vm.write_needle_with_attrs(BUCKET_ID, "gc-1", &[], b"p1", AWAN_FLAG_ACTIVE, 1, 2, None).unwrap();
    rec("Write", "w1", written, state, &waiters);

    // 2. Ask(w1) -> StartSync
    assert_eq!(durability_route(Durability::Group), DurabilityRoute::Shared);
    let (next_state, act1) = group_commit_step(state, SyncEvent::Request { seq: 1 });
    assert_eq!(act1, SyncAction::StartSync);
    state = next_state;
    waiters = waiter_step(&waiters, WaiterEvent::Polled { id: 1, seq: 1, outcome: PollOutcome::StartSync, syncing: state.syncing, poisoned: state.poisoned }).waiters;
    rec("Ask", "w1", written, state, &waiters);

    // 3. Write(w2): Group durability while w1 is syncing
    written += 1;
    let _ = vm.write_needle_with_attrs(BUCKET_ID, "gc-2", &[], b"p2", AWAN_FLAG_ACTIVE, 2, 2, None).unwrap();
    rec("Write", "w2", written, state, &waiters);

    // 4. Ask(w2) -> Wait
    let (next_state, act2) = group_commit_step(state, SyncEvent::Request { seq: 2 });
    assert_eq!(act2, SyncAction::Wait);
    state = next_state;
    waiters = waiter_step(&waiters, WaiterEvent::Polled { id: 2, seq: 2, outcome: PollOutcome::Wait, syncing: state.syncing, poisoned: state.poisoned }).waiters;
    rec("Ask", "w2", written, state, &waiters);

    // 5. Write(w3): Fast durability (#359)
    written += 1;
    let _ = vm.write_needle_with_attrs(BUCKET_ID, "gc-3", &[], b"p3", AWAN_FLAG_ACTIVE, 3, 2, None).unwrap();
    rec("Write", "w3", written, state, &waiters);

    // 6. FastAsk(w3) -> Done without advancing synced
    assert_eq!(durability_route(Durability::Fast), DurabilityRoute::Done);
    rec("FastAsk", "w3", written, state, &waiters);

    // 7. ReadTarget(w1) -> target = 3
    let target = written;
    rec("ReadTarget", "w1", written, state, &waiters);

    // 8. FileSync(w1) -> real SimFs sync_now()
    vm.sync_now().unwrap();
    rec("FileSync", "w1", written, state, &waiters);

    // 9. Mark(w1) -> Synced(target) + SyncerFinished + waiter_step(SyncFinished)
    let (s1, _) = group_commit_step(state, SyncEvent::Synced { target });
    let (s2, act_fin) = group_commit_step(s1, SyncEvent::SyncerFinished);
    assert_eq!(act_fin, SyncAction::WakeWaiters);
    state = s2;
    let plan = waiter_step(&waiters, WaiterEvent::SyncFinished { synced: state.synced, poisoned: state.poisoned });
    assert_eq!(plan.wake, vec![2]);
    waiters = plan.waiters;
    rec("Mark", "w1", written, state, &waiters);

    // 10. Ask(w1) -> Durable
    let (s3, act_d1) = group_commit_step(state, SyncEvent::Request { seq: 1 });
    assert_eq!(act_d1, SyncAction::Durable);
    state = s3;
    waiters = waiter_step(&waiters, WaiterEvent::Polled { id: 1, seq: 1, outcome: PollOutcome::Durable, syncing: state.syncing, poisoned: state.poisoned }).waiters;
    rec("Ask", "w1", written, state, &waiters);

    // 11. Ask(w2) -> Durable
    let (s4, act_d2) = group_commit_step(state, SyncEvent::Request { seq: 2 });
    assert_eq!(act_d2, SyncAction::Durable);
    state = s4;
    waiters = waiter_step(&waiters, WaiterEvent::Polled { id: 2, seq: 2, outcome: PollOutcome::Durable, syncing: state.syncing, poisoned: state.poisoned }).waiters;
    rec("Ask", "w2", written, state, &waiters);

    assert_eq!(steps.len(), 11);

    // Negative control: mutate step 6 (FastAsk w3) so synced advances to 3 without fsync.
    let mut illegal_steps = steps.clone();
    assert_eq!(illegal_steps[5].op, "FastAsk");
    illegal_steps[5].synced = 3;

    let b = |v: bool| if v { "TRUE" } else { "FALSE" };
    let format_steps = |list: &[GcStep]| -> String {
        let mut out = String::new();
        for (idx, s) in list.iter().enumerate() {
            let comma = if idx + 1 < list.len() { "," } else { "" };
            out.push_str(&format!(
                "  [op |-> \"{}\", w |-> \"{}\", written |-> {}, synced |-> {}, syncing |-> {}, poisoned |-> {}, elected |-> \"{}\"]{}\n",
                s.op, s.w, s.written, s.synced, b(s.syncing), b(s.poisoned), s.elected, comma
            ));
        }
        out
    };

    let rendered = format!(
        "----------------------- MODULE GroupCommitTraceData -----------------------\n\
         \\* Auto-verified by server/tests/sim_joint_storage_test.rs::sim_fs_group_commit_trace_matches_committed_tlc_trace_data (#891).\n\
         \\* Do not hand-edit; run with UPDATE_TLC_TRACE=1 if the deterministic GroupCommit DST trace changes.\n\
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
        .join("GroupCommitTraceData.tla");

    if std::env::var("UPDATE_TLC_TRACE").ok().as_deref() == Some("1") {
        std::fs::write(&trace_path, &rendered).unwrap();
    }

    let committed = std::fs::read_to_string(&trace_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {}", trace_path.display(), e))
        .replace("\r\n", "\n");
    assert_eq!(
        committed, rendered,
        "verification/tla/GroupCommitTraceData.tla is out of sync with real GroupCommit DST execution; re-run with UPDATE_TLC_TRACE=1 and re-verify with verification/run_tlc.sh"
    );
}

#[test]
fn sim_fs_manifest_trace_matches_committed_tlc_trace_data() {
    // #891: Drive real VolumeManager<SimFs> + MetaStore<SimFs> across flushes, compaction merge,
    // manifest slot alternation, GC, and SimFs crash recovery; verify exact parity with
    // verification/tla/ManifestTraceData.tla (replayed against Manifest.tla).
    #[derive(Clone)]
    struct ManStep {
        op: &'static str,
        arg: u64,
        view_pos: usize,
        live_segs: usize,
        cur: usize,
        had_manifest: bool,
        visible_rows: usize,
    }

    let dir = PathBuf::from("sim/tlc_manifest_trace");
    let clock = Arc::new(ManualClock::new(1_800_000_000_000_000_000));
    let work = Arc::new(WorkCounters::default());
    let fs = Arc::new(SimFs::new());
    let vm = open_sim_volume(&fs, &dir, 1, 256 * 1024, Arc::clone(&clock), &work).unwrap();
    let mut meta = MetaStore::open(Arc::clone(&fs), &dir, Arc::clone(&work)).unwrap();
    let policy = Policy {
        l0_trigger: 2,
        level1_bytes: 1024 * 1024,
        ratio: 2,
        segment_bytes: 1024 * 1024,
        max_level: 2,
    };

    let mut memtable: BTreeMap<Vec<u8>, Entry> = BTreeMap::new();
    let mut log_len = 0usize;
    let mut view_pos = 0usize;
    let mut cur_slot = 1usize; // Manifest.tla Init: cur = 1 (first switch targets slot 0)
    let mut had_manifest = false;
    let mut steps: Vec<ManStep> = Vec::new();

    let count_visible = |mem: &BTreeMap<Vec<u8>, Entry>, store: &MetaStore<SimFs>| -> usize {
        let mut n = 0usize;
        for k in 1u8..=3u8 {
            let sk = sort_key_for(k);
            let present = match mem.get(&sk) {
                Some(Entry::Row(_)) => true,
                Some(Entry::Tombstone) => false,
                None => store.segments().get(&sk).unwrap().is_some(),
            };
            if present {
                n += 1;
            }
        }
        n
    };

    let live_seg_count = |store: &MetaStore<SimFs>| -> usize {
        store.segments().levels().iter().map(Vec::len).sum()
    };

    let mut push = |op: &'static str, arg: u64, vp: usize, ls: usize, c: usize, hm: bool, vr: usize| {
        steps.push(ManStep {
            op,
            arg,
            view_pos: vp,
            live_segs: ls,
            cur: c,
            had_manifest: hm,
            visible_rows: vr,
        });
    };

    // Write(1)
    let loc1 = vm.write_needle_with_attrs(BUCKET_ID, &key_name(1), &[], &payload_bytes(64, 1), AWAN_FLAG_ACTIVE, 1, 64, None).unwrap();
    vm.sync_now().unwrap();
    memtable.insert(sort_key_for(1), Entry::Row(meta_from_put(global_offset(1, loc1.offset), 64, 1, clock.now_ns())));
    log_len += 1;
    push("Write", 1, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));

    // Flush 1 -> SyncSegment(1) -> WriteManifest -> SyncManifest (real meta.flush)
    push("Flush", 0, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    push("SyncSegment", 1, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    push("WriteManifest", 0, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    let entries1: Vec<SegEntry> = memtable.iter().map(|(sk, &e)| SegEntry { key: sk.clone(), entry: e }).collect();
    meta.flush(&entries1, ReplayFrom { volume_id: 1, offset: vm.offset() }, clock.now_ns()).unwrap();
    memtable.clear();
    view_pos = log_len;
    cur_slot = 1 - cur_slot;
    had_manifest = true;
    push("SyncManifest", 0, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));

    // Write(2)
    let loc2 = vm.write_needle_with_attrs(BUCKET_ID, &key_name(2), &[], &payload_bytes(64, 2), AWAN_FLAG_ACTIVE, 2, 64, None).unwrap();
    vm.sync_now().unwrap();
    memtable.insert(sort_key_for(2), Entry::Row(meta_from_put(global_offset(1, loc2.offset), 64, 2, clock.now_ns())));
    log_len += 1;
    push("Write", 2, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));

    // Flush 2 -> SyncSegment(2) -> WriteManifest -> SyncManifest
    push("Flush", 0, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    push("SyncSegment", 2, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    push("WriteManifest", 0, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    let entries2: Vec<SegEntry> = memtable.iter().map(|(sk, &e)| SegEntry { key: sk.clone(), entry: e }).collect();
    meta.flush(&entries2, ReplayFrom { volume_id: 1, offset: vm.offset() }, clock.now_ns()).unwrap();
    memtable.clear();
    view_pos = log_len;
    cur_slot = 1 - cur_slot;
    push("SyncManifest", 0, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));

    // Merge (real L0->L1 compaction combining segments 1 & 2 into segment 3) -> SyncSegment(3) -> WriteManifest -> SyncManifest -> Gc(1) -> Gc(2)
    push("Merge", 0, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    push("SyncSegment", 3, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    push("WriteManifest", 0, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    let job = meta.compact(&policy, clock.now_ns()).unwrap().expect("expected L0 merge compaction");
    assert_eq!(job.from, 0);
    cur_slot = 1 - cur_slot;
    push("SyncManifest", 0, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    push("Gc", 1, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));
    push("Gc", 2, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));

    // Write(3) (in volume log after manifest checkpoint)
    let loc3 = vm.write_needle_with_attrs(BUCKET_ID, &key_name(3), &[], &payload_bytes(64, 3), AWAN_FLAG_ACTIVE, 3, 64, None).unwrap();
    vm.sync_now().unwrap();
    memtable.insert(sort_key_for(3), Entry::Row(meta_from_put(global_offset(1, loc3.offset), 64, 3, clock.now_ns())));
    push("Write", 3, view_pos, live_seg_count(&meta), cur_slot, had_manifest, count_visible(&memtable, &meta));

    // Crash + reopen MetaStore<SimFs>: manifest survives and segment 3 + tail log preserve all 3 rows.
    let mut crash_rng = SimRng::new(891);
    let crashed_fs = Arc::new(fs.crashed(CrashMode::DropUnsynced, &mut crash_rng));
    let recovered_meta = MetaStore::open(Arc::clone(&crashed_fs), &dir, Arc::clone(&work)).unwrap();
    assert_eq!(live_seg_count(&recovered_meta), 1);
    assert!(recovered_meta.segments().get(&sort_key_for(1)).unwrap().is_some());
    assert!(recovered_meta.segments().get(&sort_key_for(2)).unwrap().is_some());
    push("Crash", 0, view_pos, live_seg_count(&recovered_meta), cur_slot, had_manifest, count_visible(&memtable, &recovered_meta));

    assert_eq!(steps.len(), 18);

    // Negative control: corrupt the second SyncManifest (index 9) so cur stays 0 instead of alternating to 1.
    let mut illegal_steps = steps.clone();
    assert_eq!(illegal_steps[9].op, "SyncManifest");
    assert_eq!(illegal_steps[9].cur, 1);
    illegal_steps[9].cur = 0;

    let b = |v: bool| if v { "TRUE" } else { "FALSE" };
    let format_steps = |list: &[ManStep]| -> String {
        let mut out = String::new();
        for (idx, s) in list.iter().enumerate() {
            let comma = if idx + 1 < list.len() { "," } else { "" };
            out.push_str(&format!(
                "  [op |-> \"{}\", arg |-> {}, viewPos |-> {}, liveSegs |-> {}, cur |-> {}, hadManifest |-> {}, visibleRows |-> {}]{}\n",
                s.op, s.arg, s.view_pos, s.live_segs, s.cur, b(s.had_manifest), s.visible_rows, comma
            ));
        }
        out
    };

    let rendered = format!(
        "------------------------- MODULE ManifestTraceData -------------------------\n\
         \\* Auto-verified by server/tests/sim_joint_storage_test.rs::sim_fs_manifest_trace_matches_committed_tlc_trace_data (#891).\n\
         \\* Do not hand-edit; run with UPDATE_TLC_TRACE=1 if the deterministic Manifest DST trace changes.\n\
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
        .join("ManifestTraceData.tla");

    if std::env::var("UPDATE_TLC_TRACE").ok().as_deref() == Some("1") {
        std::fs::write(&trace_path, &rendered).unwrap();
    }

    let committed = std::fs::read_to_string(&trace_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {}", trace_path.display(), e))
        .replace("\r\n", "\n");
    assert_eq!(
        committed, rendered,
        "verification/tla/ManifestTraceData.tla is out of sync with real Manifest DST execution; re-run with UPDATE_TLC_TRACE=1 and re-verify with verification/run_tlc.sh"
    );
}
