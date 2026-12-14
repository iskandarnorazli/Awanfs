//! Issue #27: Multi-Drive JBOD Volume Pools & Hybrid SIMD Reed-Solomon Erasure Coding.
//!
//! Covers:
//! 1. 4-drive virtual JBOD pool: 100 small objects (64 KiB) written as whole FORMAT_VERSION=3
//!    needles with balanced least-loaded/round-robin distribution across all 4 drives.
//! 2. Large multipart object (16 MiB) striped with Reed-Solomon (K=3, M=1) across 4 drives:
//!    - Normal GET matches exact SHA-256 and ETag.
//!    - Degraded GET with 1 drive taken offline (M=1) transparently reconstructs exact bytes
//!      (SHA-256 match) and increments `awanfs_erasure_degraded_reads_total` and
//!      `awanfs_erasure_reconstructions_total` on `/_awanfs/metrics`, while
//!      `awanfs_pool_drives_online` reflects 3.
//!    - Range GET under 1-drive failure also reconstructs exact byte range.
//! 3. Negative control: taking M+1 (2) drives offline returns clean HTTP 503/500 S3 error
//!    (never silent corruption or panic).
//! 4. Restart persistence across all 4 drives for both small JBOD needles and large EC objects.

use reqwest::StatusCode;
use s3_server::{start_s3_reactor, S3ServiceState};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_pool_dirs(name: &str, count: usize) -> Vec<PathBuf> {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let base = std::env::temp_dir().join(format!("awanfs_pool_{}_{}_{}", name, std::process::id(), nanos));
    (0..count)
        .map(|i| {
            let d = base.join(format!("drive_{}", i));
            std::fs::create_dir_all(&d).unwrap();
            d
        })
        .collect()
}

async fn start_pool(dirs: &[PathBuf]) -> (Arc<S3ServiceState>, String, s3_server::ServerHandle) {
    let state = Arc::new(S3ServiceState::with_pool_dirs(dirs));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    (state, url, handle)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    format!("{:x}", h.finalize())
}

fn make_payload(len: usize, seed: u8) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    for (i, b) in buf.iter_mut().enumerate() {
        *b = ((i.wrapping_mul(31) ^ (i >> 8) ^ (seed as usize).wrapping_mul(17)) & 0xff) as u8;
    }
    buf
}

fn parse_metric(body: &str, name: &str) -> Option<u64> {
    for line in body.lines() {
        if line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix(name) {
            if let Some(val) = rest.strip_prefix(' ') {
                if let Ok(n) = val.trim().parse::<u64>() {
                    return Some(n);
                }
            }
        }
    }
    None
}

fn extract_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].to_string())
}

#[tokio::test]
async fn jbod_small_objects_balanced_distribution_and_restart() {
    let dirs = temp_pool_dirs("small_100", 4);
    let c = reqwest::Client::new();
    let (state, url, handle) = start_pool(&dirs).await;

    assert_eq!(c.put(format!("{}/pool-small", url)).send().await.unwrap().status(), StatusCode::OK);

    let mut expected_hashes = Vec::with_capacity(100);
    for i in 0..100u8 {
        let payload = make_payload(64 * 1024, i);
        expected_hashes.push(sha256_hex(&payload));
        let resp = c
            .put(format!("{}/pool-small/obj-{:03}.bin", url, i))
            .body(payload)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "PUT obj-{:03} failed", i);
    }

    // Verify balanced distribution across all 4 drives (each drive should receive 25 objects).
    let pool = state.pool.as_ref().expect("pool must be configured");
    let stats = pool.drive_stats();
    assert_eq!(stats.len(), 4);
    for (idx, count, bytes, online) in &stats {
        assert!(*online, "drive {} should be online", idx);
        assert!(
            *count >= 20 && *count <= 30,
            "drive {} got {} objects (expected balanced ~25 across 4 drives)",
            idx,
            count
        );
        assert!(*bytes >= 20 * 64 * 1024, "drive {} wrote too few bytes: {}", idx, bytes);
    }

    // Verify no EC sidecar files were created for small 64 KiB objects (zero chunk-splitting write amp).
    for d in &dirs {
        let ec_dir = d.join("ec");
        if ec_dir.exists() {
            let ec_files: Vec<_> = std::fs::read_dir(&ec_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("ec"))
                .collect();
            assert!(ec_files.is_empty(), "small objects must not create .ec shards");
        }
    }

    // Verify all 100 objects read back accurately before restart.
    for (i, want_hash) in expected_hashes.iter().enumerate() {
        let got = c
            .get(format!("{}/pool-small/obj-{:03}.bin", url, i))
            .send()
            .await
            .unwrap();
        assert_eq!(got.status(), StatusCode::OK);
        let bytes = got.bytes().await.unwrap();
        assert_eq!(sha256_hex(&bytes), *want_hash, "hash mismatch before restart for obj-{:03}", i);
    }

    // Restart server against the same 4 drives and verify persistence of all 100 objects.
    handle.shutdown();
    drop(state);

    let (_state2, url2, handle2) = start_pool(&dirs).await;
    for (i, want_hash) in expected_hashes.iter().enumerate() {
        let got = c
            .get(format!("{}/pool-small/obj-{:03}.bin", url2, i))
            .send()
            .await
            .unwrap();
        assert_eq!(got.status(), StatusCode::OK, "GET after restart failed for obj-{:03}", i);
        let bytes = got.bytes().await.unwrap();
        assert_eq!(sha256_hex(&bytes), *want_hash, "hash mismatch after restart for obj-{:03}", i);
    }
    handle2.shutdown();
}

#[tokio::test]
async fn multipart_large_object_reed_solomon_degraded_read_negative_control_and_restart() {
    let dirs = temp_pool_dirs("ec_multipart", 4);
    let c = reqwest::Client::new();
    let (state, url, handle) = start_pool(&dirs).await;

    assert_eq!(c.put(format!("{}/pool-ec", url)).send().await.unwrap().status(), StatusCode::OK);

    // Build a 16 MiB multipart object (2 parts of 8 MiB each, above the 5 MiB S3 min part size & EC threshold).
    let part1 = make_payload(8 * 1024 * 1024, 11);
    let part2 = make_payload(8 * 1024 * 1024, 22);
    let mut full_expected = Vec::with_capacity(16 * 1024 * 1024);
    full_expected.extend_from_slice(&part1);
    full_expected.extend_from_slice(&part2);
    let expected_sha = sha256_hex(&full_expected);

    // Initiate multipart upload
    let init_resp = c
        .post(format!("{}/pool-ec/big-16m.bin?uploads", url))
        .send()
        .await
        .unwrap();
    assert_eq!(init_resp.status(), StatusCode::OK);
    let init_xml = init_resp.text().await.unwrap();
    let upload_id = extract_tag(&init_xml, "UploadId").expect("UploadId in XML");

    // Upload part 1 and part 2
    let p1_resp = c
        .put(format!("{}/pool-ec/big-16m.bin?partNumber=1&uploadId={}", url, upload_id))
        .body(part1)
        .send()
        .await
        .unwrap();
    assert_eq!(p1_resp.status(), StatusCode::OK);
    let etag1 = p1_resp.headers().get("etag").unwrap().to_str().unwrap().to_string();

    let p2_resp = c
        .put(format!("{}/pool-ec/big-16m.bin?partNumber=2&uploadId={}", url, upload_id))
        .body(part2)
        .send()
        .await
        .unwrap();
    assert_eq!(p2_resp.status(), StatusCode::OK);
    let etag2 = p2_resp.headers().get("etag").unwrap().to_str().unwrap().to_string();

    // Complete multipart upload
    let complete_xml = format!(
        "<CompleteMultipartUpload>\
         <Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part>\
         </CompleteMultipartUpload>",
        etag1, etag2
    );
    let comp_resp = c
        .post(format!("{}/pool-ec/big-16m.bin?uploadId={}", url, upload_id))
        .body(complete_xml)
        .send()
        .await
        .unwrap();
    assert_eq!(comp_resp.status(), StatusCode::OK);
    let composite_etag = comp_resp.headers().get("etag").unwrap().to_str().unwrap().to_string();

    // 1. Healthy GET (all 4 drives online)
    let healthy_resp = c.get(format!("{}/pool-ec/big-16m.bin", url)).send().await.unwrap();
    assert_eq!(healthy_resp.status(), StatusCode::OK);
    assert_eq!(healthy_resp.headers().get("etag").unwrap().to_str().unwrap(), composite_etag);
    let healthy_bytes = healthy_resp.bytes().await.unwrap();
    assert_eq!(healthy_bytes.len(), full_expected.len());
    assert_eq!(sha256_hex(&healthy_bytes), expected_sha);

    let metrics_healthy = c.get(format!("{}/_awanfs/metrics", url)).send().await.unwrap().text().await.unwrap();
    assert_eq!(parse_metric(&metrics_healthy, "awanfs_pool_drives_online"), Some(4));
    assert_eq!(parse_metric(&metrics_healthy, "awanfs_erasure_degraded_reads_total"), Some(0));

    // 2. Take 1 drive offline (M=1 survival): move drive_0's EC shards away on disk AND mark drive_0 offline
    let pool = state.pool.as_ref().expect("pool must be configured");
    let drive0_ec = dirs[0].join("ec");
    let drive0_ec_offline = dirs[0].join("ec_OFFLINE");
    std::fs::rename(&drive0_ec, &drive0_ec_offline).unwrap();
    pool.set_drive_offline(0, true);

    let degraded_resp = c.get(format!("{}/pool-ec/big-16m.bin", url)).send().await.unwrap();
    assert_eq!(degraded_resp.status(), StatusCode::OK, "degraded GET must succeed with 1 drive offline");
    assert_eq!(degraded_resp.headers().get("etag").unwrap().to_str().unwrap(), composite_etag);
    let degraded_bytes = degraded_resp.bytes().await.unwrap();
    assert_eq!(degraded_bytes.len(), full_expected.len());
    assert_eq!(sha256_hex(&degraded_bytes), expected_sha, "reconstructed bytes must match exact SHA-256");

    // Range GET under 1-drive failure
    let range_resp = c
        .get(format!("{}/pool-ec/big-16m.bin", url))
        .header("Range", "bytes=3000000-5000000")
        .send()
        .await
        .unwrap();
    assert_eq!(range_resp.status(), StatusCode::PARTIAL_CONTENT);
    let range_bytes = range_resp.bytes().await.unwrap();
    assert_eq!(&range_bytes[..], &full_expected[3_000_000..=5_000_000]);

    let metrics_degraded = c.get(format!("{}/_awanfs/metrics", url)).send().await.unwrap().text().await.unwrap();
    assert_eq!(parse_metric(&metrics_degraded, "awanfs_pool_drives_online"), Some(3));
    let degraded_reads = parse_metric(&metrics_degraded, "awanfs_erasure_degraded_reads_total").unwrap_or(0);
    let reconstructions = parse_metric(&metrics_degraded, "awanfs_erasure_reconstructions_total").unwrap_or(0);
    assert!(degraded_reads >= 2, "expected >= 2 degraded reads, got {}", degraded_reads);
    assert!(reconstructions > 0, "expected > 0 stripe reconstructions, got {}", reconstructions);

    // 3. Negative control: take a 2nd drive offline (M+1 = 2 failures > M=1)
    let drive1_ec = dirs[1].join("ec");
    let drive1_ec_offline = dirs[1].join("ec_OFFLINE");
    std::fs::rename(&drive1_ec, &drive1_ec_offline).unwrap();
    pool.set_drive_offline(1, true);

    let failed_resp = c.get(format!("{}/pool-ec/big-16m.bin", url)).send().await.unwrap();
    assert!(
        failed_resp.status() == StatusCode::SERVICE_UNAVAILABLE
            || failed_resp.status() == StatusCode::INTERNAL_SERVER_ERROR,
        "M+1 drive failures must return clean 503/500, got {}",
        failed_resp.status()
    );
    let metrics_two_down = c.get(format!("{}/_awanfs/metrics", url)).send().await.unwrap().text().await.unwrap();
    assert_eq!(parse_metric(&metrics_two_down, "awanfs_pool_drives_online"), Some(2));

    // Restore drives and verify restart persistence across all 4 drives
    std::fs::rename(&drive0_ec_offline, &drive0_ec).unwrap();
    std::fs::rename(&drive1_ec_offline, &drive1_ec).unwrap();
    pool.set_drive_offline(0, false);
    pool.set_drive_offline(1, false);
    handle.shutdown();
    drop(state);

    let (_state2, url2, handle2) = start_pool(&dirs).await;
    let after_restart = c.get(format!("{}/pool-ec/big-16m.bin", url2)).send().await.unwrap();
    assert_eq!(after_restart.status(), StatusCode::OK);
    let restarted_bytes = after_restart.bytes().await.unwrap();
    assert_eq!(sha256_hex(&restarted_bytes), expected_sha, "EC object must persist across restart");
    handle2.shutdown();
}

/// Regression test for #838: compaction in multi-drive JBOD pool mode must never seal or delete
/// any drive's currently active volume (`drives[0..N-1]`), and `set_volume_span` must apply to all
/// pool volumes so rollover + compaction works cleanly across every drive.
#[tokio::test]
async fn jbod_pool_compaction_never_seals_active_drive_volumes() {
    let dirs = temp_pool_dirs("compact_active", 4);
    let (state, url, handle) = start_pool(&dirs).await;
    state.set_volume_span(256 * 1024); // 256 KiB per volume so rollover triggers quickly

    let c = reqwest::Client::new();
    assert_eq!(
        c.put(format!("{}/pool-compact", url)).send().await.unwrap().status(),
        StatusCode::OK
    );

    // 1. Write 8 small objects (2 per drive) so all 4 drives have live data in volumes 1..=4.
    let mut expected = std::collections::HashMap::new();
    for i in 0..8usize {
        let key = format!("k-{:02}.bin", i);
        let body = make_payload(16 * 1024, (i + 1) as u8);
        let resp = c
            .put(format!("{}/pool-compact/{}", url, key))
            .body(body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "initial PUT {} failed", key);
        expected.insert(key, sha256_hex(&body));
    }

    // 2. Run compaction while volumes 1..=4 are ALL active on drives 0..=3.
    // Before #838, compact_oldest_volume only skipped drive 3 (vol 4) and sealed/deleted vol 1!
    for _ in 0..4 {
        let report = state.compact_oldest_volume().await.unwrap();
        assert_eq!(
            report.live_needles_copied + report.live_needles_cloned,
            0,
            "must not compact any active pool volume before rollover"
        );
    }

    // 3. Subsequent PUTs across all 4 drives must ALL return 200 OK (never HTTP 500).
    for i in 0..16usize {
        let key = format!("k-{:02}.bin", i % 8);
        let body = make_payload(16 * 1024, (i + 50) as u8);
        let resp = c
            .put(format!("{}/pool-compact/{}", url, key))
            .body(body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "post-compaction PUT {} failed (active pool volume was deleted!)",
            key
        );
        expected.insert(key, sha256_hex(&body));
    }

    // 4. Write enough 64 KiB objects to trigger rollover on at least one drive (256 KiB span),
    // proving set_volume_span applied to pool volumes and compaction safely compacts only sealed ones.
    for i in 0..24usize {
        let key = format!("roll-{:02}.bin", i % 6);
        let body = make_payload(64 * 1024, (i + 100) as u8);
        let resp = c
            .put(format!("{}/pool-compact/{}", url, key))
            .body(body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "rollover PUT {} failed", key);
        expected.insert(key, sha256_hex(&body));
    }

    let vols_before = state.volume_ids();
    assert!(
        vols_before.len() > 4,
        "expected rollover beyond 4 initial pool volumes with 256 KiB span, got {:?}",
        vols_before
    );
    let _ = state.compact_oldest_volume().await.unwrap();

    // Every live object must remain 100% intact and readable, and new writes must still succeed.
    for (key, want_sha) in &expected {
        let resp = c.get(format!("{}/pool-compact/{}", url, key)).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "GET {} failed", key);
        let got = resp.bytes().await.unwrap();
        assert_eq!(&sha256_hex(&got), want_sha, "SHA-256 mismatch on {}", key);
    }
    let final_put = c
        .put(format!("{}/pool-compact/after-compact.bin", url))
        .body(make_payload(8192, 0xAA))
        .send()
        .await
        .unwrap();
    assert_eq!(final_put.status(), StatusCode::OK);

    handle.shutdown();
}

/// Regression test for #840: in multi-drive JBOD pool mode, overwrites and deletes of the same
/// key can land on drives with lower volume IDs than earlier writes. Boot replay must order by
/// `created_at_ns` so newer overwrites never revert to stale versions and deleted keys never
/// resurrect after restart.
#[tokio::test]
async fn jbod_boot_replay_preserves_latest_overwrite_and_delete_across_drives() {
    let dirs = temp_pool_dirs("replay_order", 4);
    let (state, url, handle) = start_pool(&dirs).await;
    let c = reqwest::Client::new();
    assert_eq!(
        c.put(format!("{}/pool-replay", url)).send().await.unwrap().status(),
        StatusCode::OK
    );

    let mut expected = std::collections::HashMap::new();
    // Overwrite 12 keys multiple rounds with alternating sizes (4 KiB vs 16 KiB) so the same key
    // lands on different drives (and thus different volume IDs 1..=4) across rounds.
    for round in 0..5usize {
        for i in 0..12usize {
            let key = format!("obj-{:02}.bin", i);
            let len = if (round + i) % 2 == 0 { 4096 } else { 16384 };
            let body = make_payload(len, ((round * 31 + i) & 0xff) as u8);
            let resp = c
                .put(format!("{}/pool-replay/{}", url, key))
                .body(body.clone())
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            expected.insert(key, (len, sha256_hex(&body)));
        }
    }

    // Delete 4 of the keys after they have versions on multiple drives.
    let deleted_keys = ["obj-00.bin", "obj-03.bin", "obj-07.bin", "obj-11.bin"];
    for k in deleted_keys {
        let resp = c
            .delete(format!("{}/pool-replay/{}", url, k))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        expected.remove(k);
    }

    // Restart the 4-drive pool server and verify boot replay.
    handle.shutdown();
    drop(state);
    let (_state2, url2, handle2) = start_pool(&dirs).await;

    for (key, (want_len, want_sha)) in &expected {
        let resp = c.get(format!("{}/pool-replay/{}", url2, key)).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "GET {} after restart failed", key);
        let got = resp.bytes().await.unwrap();
        assert_eq!(
            (got.len(), sha256_hex(&got)),
            (*want_len, want_sha.clone()),
            "key {} reverted to stale version after JBOD restart!",
            key
        );
    }
    for k in deleted_keys {
        let resp = c.get(format!("{}/pool-replay/{}", url2, k)).send().await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "deleted key {} resurrected after JBOD restart!",
            k
        );
    }

    handle2.shutdown();
}
