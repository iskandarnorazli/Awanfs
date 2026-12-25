//! Phase-0 micro-experiment `EXP-897-RLOG-MICRO` (#897):
//! Proves `PartitionStore` / `ReplicaStore` over `AWN3` volumes + bounded `.rlog`
//! handles `128 x 1 MiB` payloads (`128 MiB` logical data) with bounded RSS delta (`< 64 MiB`),
//! `.rlog` segment pruning (`<= max_segments`), multi-volume rollover (`16 MiB` span),
//! zero `p<id>.json` files, and exact sealed-volume catch-up + restart fidelity.

#![cfg(feature = "cluster")]

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use s3_server::clock::{Clock, SystemClock};
use s3_server::cluster::partition_store::{
    empty_sha256_hex, PartitionStoreConfig, ReplicatedNeedleSpec, SealedFileKind,
};
use s3_server::cluster::replication::{
    InstallSealedCommitRequest, InstallSealedCommitResponse, ReplicaStore, CLUSTER_PROTOCOL_VERSION,
};
use s3_server::cluster::rlog::{ReplRecordKind, RlogConfig};
use s3_server::meta_index::FLAG_ACTIVE;
use s3_server::Durability;

fn current_rss_kib() -> u64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(txt) = std::fs::read_to_string("/proc/self/status") {
            for line in txt.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    if let Some(tok) = rest.split_whitespace().next() {
                        if let Ok(v) = tok.parse::<u64>() {
                            return v;
                        }
                    }
                }
            }
        }
    }
    0
}

fn dir_rlog_bytes(gen_dir: &Path) -> (usize, u64) {
    let mut count = 0usize;
    let mut bytes = 0u64;
    if let Ok(rd) = std::fs::read_dir(gen_dir) {
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            if name.starts_with("repl_") && name.ends_with(".rlog") {
                count += 1;
                bytes += e.metadata().map(|m| m.len()).unwrap_or(0);
            }
        }
    }
    (count, bytes)
}

#[test]
fn exp_897_rlog_micro_128x1mib_bounded_rss_pruning_rollover_and_sealed_catchup() {
    let root = std::env::temp_dir().join(format!(
        "awanfs_exp_897_rlog_micro_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let leader_cluster = root.join("leader").join("cluster");
    let follower_cluster = root.join("follower").join("cluster");
    std::fs::create_dir_all(&leader_cluster).unwrap();
    std::fs::create_dir_all(&follower_cluster).unwrap();

    let cfg = PartitionStoreConfig {
        rlog: RlogConfig {
            max_segment_bytes: 8 * 1024,
            max_records_per_segment: 16,
            max_segments: 2,
        },
        volume_max_span: 16 * 1024 * 1024,
        hot_objects_cap: 1024,
        key_arena_bytes: 64 * 1024,
        spill_cache_bytes: None,
    };
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let leader = ReplicaStore::open_with_config(&leader_cluster, cfg.clone(), Arc::clone(&clock))
        .expect("open leader replica store");

    let rss_before_kib = current_rss_kib();
    let mut rss_peak_kib = rss_before_kib;
    let t0 = Instant::now();

    const NUM_OBJECTS: u64 = 128;
    const OBJ_BYTES: usize = 1024 * 1024;
    let mut payload = vec![0u8; OBJ_BYTES];

    for i in 1..=NUM_OBJECTS {
        // Deterministic unique 1 MiB payload per object (fast fill without retaining in RAM).
        let seed = (i as u8).wrapping_mul(37).wrapping_add(13);
        payload.fill(seed);
        payload[0..8].copy_from_slice(&i.to_le_bytes());
        let crc = crc32c::crc32c(&payload);
        let spec = ReplicatedNeedleSpec::new(
            ReplRecordKind::Put,
            1,
            format!("micro/obj-{i:04}.bin"),
            FLAG_ACTIVE,
            1_700_000_000_000_000_000 + i,
            0,
            i,
            u64::from(crc),
            OBJ_BYTES as u64,
            Vec::new(),
            crc,
        );
        let prep = leader
            .prepare_leader_needle(0, 1, spec, &payload)
            .expect("prepare leader needle");
        leader
            .commit_leader_needle(prep, Durability::Fast)
            .expect("commit leader needle");
        if i % 16 == 0 {
            rss_peak_kib = rss_peak_kib.max(current_rss_kib());
        }
    }
    let write_elapsed = t0.elapsed();
    rss_peak_kib = rss_peak_kib.max(current_rss_kib());
    let rss_delta_mib = (rss_peak_kib.saturating_sub(rss_before_kib)) as f64 / 1024.0;

    let (epoch, applied_seq, min_retained_seq, data_gen, leader_digest) =
        leader.partition_watermark(0);
    assert_eq!(epoch, 1);
    assert_eq!(applied_seq, NUM_OBJECTS);
    assert!(
        min_retained_seq > 1,
        "rlog pruning must advance min_retained_seq past 1, got {min_retained_seq}"
    );
    assert_eq!(data_gen, 1);

    let p0_gen1 = leader_cluster
        .join("partitions")
        .join("p0000")
        .join("gen_00000001");
    let (rlog_segs, rlog_bytes) = dir_rlog_bytes(&p0_gen1);
    assert!(
        rlog_segs <= 2,
        "rlog segments must remain bounded by max_segments=2, got {rlog_segs}"
    );
    assert!(
        rlog_bytes < 64 * 1024,
        "total retained rlog bytes must remain tiny (< 64 KiB), got {rlog_bytes}"
    );
    assert!(
        !leader_cluster.join("replication").join("p0.json").exists(),
        "legacy p0.json must never be written"
    );

    // Prepare sealed volumes manifest (128 MiB across 16 MiB volumes => >= 8 sealed volumes!).
    let t_catchup = Instant::now();
    let (snap_seq, snap_digest, volumes, rb_sha) = leader
        .prepare_sealed_manifest(0, 9001)
        .expect("prepare sealed manifest");
    assert_eq!(snap_seq, NUM_OBJECTS);
    assert_eq!(snap_digest, leader_digest);
    assert!(
        volumes.len() >= 8,
        "128 MiB at 16 MiB span must produce >= 8 sealed AWN3 volumes, got {}",
        volumes.len()
    );

    // Stream all sealed volumes into a fresh follower and verify atomic data_gen 1 -> 2 cutover!
    let follower = ReplicaStore::open_with_config(&follower_cluster, cfg.clone(), Arc::clone(&clock))
        .expect("open follower replica store");
    for desc in &volumes {
        for fk in [SealedFileKind::Dat, SealedFileKind::Idx] {
            let mut offset = 0u64;
            loop {
                let (chunk, _, eof) = leader
                    .read_sealed_chunk(0, 9001, desc.volume_id, fk, offset, 1024 * 1024)
                    .expect("read sealed chunk");
                follower
                    .stage_sealed_chunk(0, 9001, desc.volume_id, fk, offset, &chunk)
                    .expect("stage sealed chunk");
                offset += chunk.len() as u64;
                if eof || chunk.is_empty() {
                    break;
                }
            }
        }
    }
    assert_eq!(rb_sha, empty_sha256_hex());
    leader.release_transfer_pin(0, 9001);

    let commit_resp = follower.commit_install_sealed(&InstallSealedCommitRequest {
        protocol_version: CLUSTER_PROTOCOL_VERSION,
        partition: 0,
        epoch: 1,
        transfer_id: 9001,
        snapshot_seq: snap_seq,
        expected_state_digest: snap_digest,
        volumes: volumes.clone(),
        rolled_back_sha256: rb_sha,
    });
    assert_eq!(
        commit_resp,
        InstallSealedCommitResponse::Installed {
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            data_gen: 2,
            applied_seq: NUM_OBJECTS,
            state_digest: leader_digest,
        }
    );
    let catchup_elapsed = t_catchup.elapsed();
    rss_peak_kib = rss_peak_kib.max(current_rss_kib());
    let peak_delta_mib = (rss_peak_kib.saturating_sub(rss_before_kib)) as f64 / 1024.0;

    // Restart follower from disk and verify exact digest + sample & boundary payload CRCs.
    drop(follower);
    let restarted = ReplicaStore::open_with_config(&follower_cluster, cfg, clock)
        .expect("reopen follower after sealed cutover");
    let (_, r_seq, r_min, r_gen, r_dig) = restarted.partition_watermark(0);
    assert_eq!(r_seq, NUM_OBJECTS);
    assert_eq!(r_min, NUM_OBJECTS + 1);
    assert_eq!(r_gen, 2);
    assert_eq!(r_dig, leader_digest);

    for i in [1u64, 17, 64, 127, 128] {
        let info = restarted
            .read_s3_object_info(0, 1, &format!("micro/obj-{i:04}.bin"), None)
            .expect("read info")
            .expect("object must exist after sealed catch-up & restart");
        let got = restarted
            .read_s3_payload(0, 1, info.vol_offset)
            .expect("read verified payload");
        assert_eq!(got.len(), OBJ_BYTES);
        assert_eq!(&got[0..8], &i.to_le_bytes());
        let expected_seed = (i as u8).wrapping_mul(37).wrapping_add(13);
        assert_eq!(got[OBJ_BYTES - 1], expected_seed);
    }

    eprintln!(
        "EXP-897-RLOG-MICRO: objects={} payload_mib=128 write_ms={} catchup_ms={} sealed_vols={} rlog_segs={} rlog_bytes={} rss_before_mib={:.1} rss_peak_mib={:.1} write_delta_mib={:.1} peak_delta_mib={:.1}",
        NUM_OBJECTS,
        write_elapsed.as_millis(),
        catchup_elapsed.as_millis(),
        volumes.len(),
        rlog_segs,
        rlog_bytes,
        rss_before_kib as f64 / 1024.0,
        rss_peak_kib as f64 / 1024.0,
        rss_delta_mib,
        peak_delta_mib,
    );

    // RSS delta MUST remain bounded well below the 128 MiB logical dataset size (proving payloads
    // live on disk in AWN3 volumes, not in heap RAM).
    #[cfg(target_os = "linux")]
    assert!(
        peak_delta_mib < 64.0,
        "RSS delta ({peak_delta_mib:.1} MiB) must stay < 64 MiB for 128 MiB dataset"
    );

    let _ = std::fs::remove_dir_all(&root);
}
