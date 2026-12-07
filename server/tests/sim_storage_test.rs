//! #213: end-to-end deterministic simulation of the AwanFS storage core over `VolumeManager<SimFs>`,
//! `sim_gen`, and `sim_model`.
//!
//! Exercises buffered PUTs, overwrites, DELETE tombstones, CopyObject, streamed PUTs interleaved
//! with concurrent same-key writes (relocation check), multi-chunk >1 MiB streams, abandoned
//! stream gaps, multipart manifests/extents, online compaction, volume rollover, injected EIO/ENOSPC
//! faults on data and journal files, `DropUnsynced` and `SeededPrefix` crashes (with torn 4 KiB
//! blocks), and recovery restarts checked against `SimModel`.

use s3_server::sim::{CrashMode, FaultPoint, FaultTracker, SimFault, SimOp, SimRng};
use s3_server::sim_gen::{
    generate_storage, generate_storage_regime, generate_storage_unguided, mutate_storage_ops,
    shrink_storage, sim_mode_for_index, storage_max_span, unguided_span, GuidedCorpus,
    SimFileKind, SimMode, SimOperation, StorageOp, StorageRegime,
};
use s3_server::sim_harness::{run_ops, run_ops_with_summary};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

const OPS_PER_SEED: usize = 64;
const DEFAULT_CI_SEEDS: u64 = 2_000;
const GUIDED_CORPUS_CAP: usize = 128;

fn seed_budget() -> u64 {
    std::env::var("AWAN_SIM_SEEDS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_CI_SEEDS)
}

struct StorageCampaignResult {
    trace_hashes: Vec<u64>,
    guided_runs: u64,
    unguided_runs: u64,
    novel_features: usize,
    corpus_len: usize,
    coverage: FaultTracker,
}

struct StorageFailure {
    seed: u64,
    max_span: u64,
    ops: Vec<StorageOp>,
    err: String,
}

fn next_guided_storage_case(
    seed: u64,
    guided_step: usize,
    ops_per_seed: usize,
    corpus: &GuidedCorpus<StorageOp>,
    rng: &mut SimRng,
) -> (u64, Vec<StorageOp>) {
    let warmup_limit = StorageRegime::ALL.len() * 2;
    if corpus.is_empty() || guided_step < warmup_limit || rng.below(6) == 0 {
        let regime = StorageRegime::ALL[guided_step % StorageRegime::ALL.len()];
        let span = storage_max_span(seed ^ (guided_step as u64));
        return (span, generate_storage_regime(seed, ops_per_seed, regime));
    }
    let parent = corpus.select_parent(rng).expect("non-empty corpus");
    let mate = (rng.below(2) == 0)
        .then(|| corpus.select_parent(rng).map(|m| m.ops.as_slice()))
        .flatten();
    let target_fp = if rng.below(4) != 0 {
        corpus.rarest_missing_or_low_fp(FaultPoint::ALL, rng)
    } else {
        None
    };
    let max_span = if rng.below(4) == 0 {
        storage_max_span(seed)
    } else {
        parent.max_span
    };
    let ops = mutate_storage_ops(&parent.ops, mate, rng, ops_per_seed, target_fp);
    (max_span, ops)
}

fn run_storage_campaign(
    seeds: u64,
    ops_per_seed: usize,
    workers: usize,
    pure_unguided: bool,
) -> Result<StorageCampaignResult, StorageFailure> {
    let coverage = FaultTracker::new();
    let worker_count = workers.clamp(1, seeds.max(1) as usize);
    let min_fail = AtomicU64::new(u64::MAX);
    let failure: Mutex<Option<StorageFailure>> = Mutex::new(None);
    let chunk = seeds.div_ceil(worker_count as u64);

    type StorageWorkerRow = (u64, Vec<u64>, u64, u64, GuidedCorpus<StorageOp>);
    let per_worker: Vec<StorageWorkerRow> =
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
                    let mut corpus: GuidedCorpus<StorageOp> = GuidedCorpus::new(GUIDED_CORPUS_CAP);
                    let mut rng = SimRng::new(
                        0x5871_2222_3333_4444u64 ^ (w as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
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
                                    unguided_span(seed),
                                    generate_storage_unguided(seed, ops_per_seed),
                                )
                            }
                            SimMode::Guided => {
                                let res = next_guided_storage_case(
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
                        match run_ops_with_summary(seed, max_span, &ops, Some(&local_cov)) {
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
                                    *guard = Some(StorageFailure {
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
    let mut merged_corpus = GuidedCorpus::new(GUIDED_CORPUS_CAP);
    for (_, hashes, g, u, corpus) in ordered {
        trace_hashes.extend(hashes);
        guided_runs += g;
        unguided_runs += u;
        merged_corpus.merge_from(corpus);
    }

    Ok(StorageCampaignResult {
        trace_hashes,
        guided_runs,
        unguided_runs,
        novel_features: merged_corpus.novel_feature_count(),
        corpus_len: merged_corpus.len(),
        coverage,
    })
}

#[test]
fn seeded_storage_simulation_matches_model_and_covers_all_fault_points() {
    let seeds = seed_budget();
    let trace_on = std::env::var("AWAN_SIM_TRACE").ok().as_deref() == Some("1");
    let workers = if trace_on {
        1
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get().clamp(1, 8))
            .unwrap_or(1)
            .min(seeds.max(1) as usize)
    };

    let result = match run_storage_campaign(seeds, OPS_PER_SEED, workers, false) {
        Ok(res) => res,
        Err(fail) => {
            let shrunk = shrink_storage(&fail.ops, |cand| {
                run_ops(fail.seed, fail.max_span, cand, None).is_err()
            });
            let shrunk_err = run_ops(fail.seed, fail.max_span, &shrunk, None).unwrap_err();
            panic!(
                "simulation failed on seed {} (AWAN_SIM_SEEDS={}, span={}):\n  full error: {}\n  shrunk ({} ops): {:?}\n  shrunk error: {}",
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

    if seeds >= 500 {
        let missing = result.coverage.missing(FaultPoint::ALL);
        let snap = result.coverage.snapshot();
        if !missing.is_empty() {
            let names: Vec<&str> = missing.iter().map(|f| f.name()).collect();
            panic!(
                "fault-point coverage missing {} points over {} seeds: {:?}\nsnapshot: {:?}",
                names.len(),
                seeds,
                names,
                snap
            );
        }
        let summary: Vec<String> = FaultPoint::ALL
            .iter()
            .map(|fp| format!("{}={}", fp.name(), snap.get(fp).copied().unwrap_or(0)))
            .collect();
        println!(
            "sim_storage_test: {} seeds passed (guided={}, unguided={}, novel_features={}) across {} worker(s); {}/{} fault points covered: {}",
            seeds,
            result.guided_runs,
            result.unguided_runs,
            result.novel_features,
            workers,
            FaultPoint::ALL.len(),
            FaultPoint::ALL.len(),
            summary.join(", ")
        );
    }
}

#[test]
fn determinism_same_seed_produces_identical_trace_hashes() {
    let mut hashes = Vec::new();
    for seed in [0u64, 1, 7, 42, 213, 1024, 1999] {
        let max_span = storage_max_span(seed);
        let ops = generate_storage(seed, OPS_PER_SEED);
        let (h1, t1) = run_ops(seed, max_span, &ops, None).expect("first run");
        let (h2, t2) = run_ops(seed, max_span, &ops, None).expect("second run");
        assert_eq!(t1, t2, "seed {} must produce byte-for-byte identical traces", seed);
        assert_eq!(h1, h2, "seed {} must produce identical trace hashes", seed);
        hashes.push(h1);
    }
    hashes.sort_unstable();
    hashes.dedup();
    assert!(hashes.len() >= 5, "distinct seeds must produce distinct traces: {:?}", hashes);
}

#[test]
fn scenario_streamed_put_relocates_over_interleaved_late_fail_and_survives_restart() {
    let ops = vec![
        StorageOp::StreamStart { stream_id: 1, key: 0, len: 6000, fill: 101 },
        StorageOp::Basic(SimOperation::Fault {
            file: SimFileKind::Journal,
            op: SimOp::Write,
            fault: SimFault::Eio,
        }),
        StorageOp::Basic(SimOperation::Put { key: 0, len: 1000, fill: 202 }),
        StorageOp::StreamFinish { stream_id: 1 },
        StorageOp::Basic(SimOperation::Sync),
        StorageOp::Basic(SimOperation::Crash { mode: CrashMode::DropUnsynced }),
    ];
    let tracker = FaultTracker::new();
    run_ops(7, 128 * 1024, &ops, Some(&tracker)).expect("relocated stream survives restart");
    assert!(tracker.count(FaultPoint::LateFailJournalAfterRecord) >= 1);
    assert!(tracker.count(FaultPoint::StreamRelocated) >= 1);
}

#[test]
fn scenario_gap_then_late_fail_journal_retry_and_compaction_with_inflight_stream() {
    let ops = vec![
        StorageOp::Basic(SimOperation::Put { key: 1, len: 4096, fill: 11 }),
        StorageOp::Basic(SimOperation::Fault {
            file: SimFileKind::Data,
            op: SimOp::Write,
            fault: SimFault::NoSpace,
        }),
        StorageOp::Basic(SimOperation::Put { key: 2, len: 4096, fill: 22 }),
        StorageOp::Basic(SimOperation::Fault {
            file: SimFileKind::Journal,
            op: SimOp::Write,
            fault: SimFault::Eio,
        }),
        StorageOp::Basic(SimOperation::Put { key: 3, len: 4096, fill: 33 }),
        StorageOp::Basic(SimOperation::Sync),
        // #412: the armed journal write fault fires at the sync above, where B writes the
        // records; this sync retries them and flushes the pending ones.
        StorageOp::Basic(SimOperation::Sync),
        StorageOp::StreamStart { stream_id: 1, key: 4, len: 32768, fill: 44 },
        StorageOp::Basic(SimOperation::Put { key: 5, len: 49152, fill: 55 }),
        StorageOp::Basic(SimOperation::Put { key: 6, len: 49152, fill: 66 }),
        StorageOp::Compact { seal_if_single: false },
        StorageOp::StreamFinish { stream_id: 1 },
        StorageOp::Compact { seal_if_single: false },
        StorageOp::Basic(SimOperation::Sync),
        StorageOp::Basic(SimOperation::Crash { mode: CrashMode::SeededPrefix }),
    ];
    let tracker = FaultTracker::new();
    run_ops(9, 128 * 1024, &ops, Some(&tracker)).expect("gap retry and compaction busy/move");
    assert!(tracker.count(FaultPoint::JournalRetryFlushed) >= 1);
    assert!(tracker.count(FaultPoint::CompactionBusyInFlight) >= 1);
    assert!(tracker.count(FaultPoint::CompactionMovedLive) >= 1);
}

#[test]
fn guided_80_20_determinism_and_novelty_beats_pure_unguided() {
    let budget = 150u64;
    let first = run_storage_campaign(budget, OPS_PER_SEED, 2, false)
        .unwrap_or_else(|e| panic!("first 80/20 run failed on seed {}: {}", e.seed, e.err));
    let second = run_storage_campaign(budget, OPS_PER_SEED, 2, false)
        .unwrap_or_else(|e| panic!("second 80/20 run failed on seed {}: {}", e.seed, e.err));

    assert_eq!(first.guided_runs, 120);
    assert_eq!(first.unguided_runs, 30);
    assert_eq!(first.trace_hashes, second.trace_hashes);
    assert_eq!(first.novel_features, second.novel_features);
    assert_eq!(first.corpus_len, second.corpus_len);
    assert!(first.corpus_len > 0);
    assert_eq!(first.coverage.snapshot(), second.coverage.snapshot());

    let unguided = run_storage_campaign(budget, OPS_PER_SEED, 2, true)
        .unwrap_or_else(|e| panic!("pure unguided run failed on seed {}: {}", e.seed, e.err));
    let guided_fp_count = FaultPoint::ALL.len() - first.coverage.missing(FaultPoint::ALL).len();
    let unguided_fp_count =
        FaultPoint::ALL.len() - unguided.coverage.missing(FaultPoint::ALL).len();

    println!(
        "sim_storage_test novelty ({} seeds): 80/20 guided_novel={} corpus_len={} fps={}/{} vs pure_unguided_novel={} fps={}/{}",
        budget,
        first.novel_features,
        first.corpus_len,
        guided_fp_count,
        FaultPoint::ALL.len(),
        unguided.novel_features,
        unguided_fp_count,
        FaultPoint::ALL.len(),
    );

    assert!(
        first.novel_features > unguided.novel_features,
        "80/20 guided DST must find more novel (fault, state) features than pure unguided: guided={}, unguided={}",
        first.novel_features,
        unguided.novel_features
    );
    assert!(
        guided_fp_count >= unguided_fp_count,
        "80/20 guided DST must cover at least as many fault points as pure unguided: guided={}, unguided={}",
        guided_fp_count,
        unguided_fp_count
    );
}
