//! Issue #862: JBOD / Multi-Drive Erasure Coding Core Correctness (P0-01..P0-04).
//!
//! Covers:
//! 1. EC overwrite deletes superseded `.ec` shard files and `.json` manifests (no disk leak).
//! 2. Versioned bucket EC v1 + EC v2 + small v3 + delete marker + `DELETE ?versionId=v1` + restart.
//! 3. `DeleteObjects` and lifecycle expiration on EC objects survive restart without resurrection.
//! 4. `CopyObject` overwriting an EC object with a small object + `CopyObject` from a degraded
//!    `> 4 MiB` EC source with 1 drive offline.
//! 5. Bucket config mutations (policy, versioning, lifecycle) replicate `buckets.manifest` to all
//!    drives and survive Drive 0 dropout across restart.
//! 6. Mixed streamed (`> 4 MiB`) + small PUTs rolling volumes in a 4-drive pool never collide on
//!    volume IDs and preserve 100% of data across restart.
//! 7. Pool compaction of an unversioned tombstone on drive 0 ahead of an older PUT on drive 3
//!    preserves deletion across restart (zero resurrection).
//! 8. Pool `--reclaim-within` when vol 1 (drive 0, active) has dead bytes and vol 2 (drive 1) is
//!    already sealed rolls and reclaims vol 1 without stalling.

use reqwest::StatusCode;
use s3_server::clock::{Clock, ManualClock};
use s3_server::pool::PoolConfig;
use s3_server::{start_s3_reactor, OpenLimits, S3ServiceState};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn temp_pool_dirs(name: &str, count: usize) -> Vec<PathBuf> {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let base = std::env::temp_dir().join(format!("awanfs_p0_pool_{}_{}_{}", name, std::process::id(), nanos));
    (0..count)
        .map(|i| {
            let d = base.join(format!("drive_{}", i));
            std::fs::create_dir_all(&d).unwrap();
            d
        })
        .collect()
}

async fn start_pool_with_config(
    cfg: PoolConfig,
    clock: Arc<dyn Clock>,
) -> (Arc<S3ServiceState>, String, s3_server::ServerHandle) {
    let state = Arc::new(S3ServiceState::try_with_pool_config(cfg, clock, OpenLimits::default()).unwrap());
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
        *b = ((i.wrapping_mul(37) ^ (i >> 7) ^ (seed as usize).wrapping_mul(29)) & 0xff) as u8;
    }
    buf
}

fn count_files_with_ext(dir: &std::path::Path, ext: &str) -> usize {
    if !dir.exists() {
        return 0;
    }
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some(ext))
        .count()
}

#[tokio::test]
async fn ec_overwrite_cleans_up_old_shards_and_manifests() {
    let dirs = temp_pool_dirs("ec_overwrite_cleanup", 4);
    let cfg = PoolConfig::new(dirs.clone())
        .unwrap()
        .with_erasure_threshold(64 * 1024)
        .with_stripe_data_size(32 * 1024);
    let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let c = reqwest::Client::new();
    let (_state, url, handle) = start_pool_with_config(cfg.clone(), Arc::clone(&clock)).await;

    assert_eq!(c.put(format!("{}/ow-bucket", url)).send().await.unwrap().status(), StatusCode::OK);

    let mut last_hash = String::new();
    for round in 0..5u8 {
        let payload = make_payload(128 * 1024, round + 10);
        last_hash = sha256_hex(&payload);
        let r = c
            .put(format!("{}/ow-bucket/reused-ec.bin", url))
            .body(payload)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK, "PUT round {} failed", round);
    }

    // Only 1 live `.ec` shard and 1 live `.json` manifest should remain per drive (no unbounded leak).
    for (idx, d) in dirs.iter().enumerate() {
        let ec_count = count_files_with_ext(&d.join("ec"), "ec");
        let manifest_count = count_files_with_ext(&d.join("ec").join("manifests"), "json");
        assert_eq!(
            ec_count, 1,
            "drive {} leaked {} .ec shard files after 5 overwrites (expected 1)",
            idx, ec_count
        );
        assert_eq!(
            manifest_count, 1,
            "drive {} leaked {} .json manifests after 5 overwrites (expected 1)",
            idx, manifest_count
        );
    }

    handle.shutdown();

    let (_state2, url2, handle2) = start_pool_with_config(cfg, clock).await;
    let body = c
        .get(format!("{}/ow-bucket/reused-ec.bin", url2))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(sha256_hex(&body), last_hash, "final EC overwrite must survive restart");
    handle2.shutdown();
}

#[tokio::test]
async fn versioned_ec_objects_preserve_versions_delete_markers_and_version_delete_across_restart() {
    let dirs = temp_pool_dirs("versioned_ec", 4);
    let cfg = PoolConfig::new(dirs.clone())
        .unwrap()
        .with_erasure_threshold(64 * 1024)
        .with_stripe_data_size(32 * 1024);
    let clock = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let c = reqwest::Client::new();
    let (state, url, handle) = start_pool_with_config(cfg.clone(), clock.clone()).await;

    assert_eq!(c.put(format!("{}/ver-ec", url)).send().await.unwrap().status(), StatusCode::OK);
    let ver_xml = r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/ver-ec?versioning", url)).body(ver_xml).send().await.unwrap().status(),
        StatusCode::OK
    );

    // Put EC v1 (128 KiB), EC v2 (128 KiB), and small non-EC v3 (4 KiB).
    let p1 = make_payload(128 * 1024, 1);
    let h1 = sha256_hex(&p1);
    clock.advance(1_000_000);
    let r1 = c.put(format!("{}/ver-ec/doc.bin", url)).body(p1).send().await.unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let v1 = r1.headers().get("x-amz-version-id").unwrap().to_str().unwrap().to_string();

    let p2 = make_payload(128 * 1024, 2);
    let h2 = sha256_hex(&p2);
    clock.advance(1_000_000);
    let r2 = c.put(format!("{}/ver-ec/doc.bin", url)).body(p2.clone()).send().await.unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let v2 = r2.headers().get("x-amz-version-id").unwrap().to_str().unwrap().to_string();

    let p3 = make_payload(4 * 1024, 3);
    let h3 = sha256_hex(&p3);
    clock.advance(1_000_000);
    let r3 = c.put(format!("{}/ver-ec/doc.bin", url)).body(p3).send().await.unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    let v3 = r3.headers().get("x-amz-version-id").unwrap().to_str().unwrap().to_string();

    // Unversioned DELETE creates a delete marker and must NOT destroy EC v1 or v2.
    clock.advance(1_000_000);
    let del_r = c.delete(format!("{}/ver-ec/doc.bin", url)).send().await.unwrap();
    assert_eq!(del_r.status(), StatusCode::NO_CONTENT);
    assert_eq!(del_r.headers().get("x-amz-delete-marker").unwrap(), "true");

    // Both EC versions (v1 and v2) must still have their `.ec` shard files on every drive even
    // after writing small v3 and inserting a delete marker!
    for (idx, d) in dirs.iter().enumerate() {
        let ec_count = count_files_with_ext(&d.join("ec"), "ec");
        assert_eq!(
            ec_count, 2,
            "drive {} lost versioned .ec shard files after small v3 / delete marker (found {}, expected 2)",
            idx, ec_count
        );
    }

    // Take Drive 0 offline and verify both EC v1 and EC v2 reconstruct with exact bytes.
    state.pool.as_ref().unwrap().set_drive_offline(0, true);
    let g1 = c
        .get(format!("{}/ver-ec/doc.bin?versionId={}", url, v1))
        .send()
        .await
        .unwrap();
    assert_eq!(g1.status(), StatusCode::OK, "degraded GET of EC v1 failed");
    assert_eq!(sha256_hex(&g1.bytes().await.unwrap()), h1, "EC v1 bytes corrupted");

    let g2 = c
        .get(format!("{}/ver-ec/doc.bin?versionId={}", url, v2))
        .send()
        .await
        .unwrap();
    assert_eq!(g2.status(), StatusCode::OK, "degraded GET of EC v2 failed");
    assert_eq!(sha256_hex(&g2.bytes().await.unwrap()), h2, "EC v2 bytes corrupted");

    // Bring Drive 0 back online and permanently DELETE v1.
    state.pool.as_ref().unwrap().set_drive_offline(0, false);
    clock.advance(1_000_000);
    let del_v1 = c
        .delete(format!("{}/ver-ec/doc.bin?versionId={}", url, v1))
        .send()
        .await
        .unwrap();
    assert_eq!(del_v1.status(), StatusCode::NO_CONTENT);

    // After permanently deleting v1, exactly 1 `.ec` shard (v2) should remain on each drive.
    for (idx, d) in dirs.iter().enumerate() {
        let ec_count = count_files_with_ext(&d.join("ec"), "ec");
        assert_eq!(
            ec_count, 1,
            "drive {} should have exactly 1 .ec shard (v2) after DELETE ?versionId=v1, found {}",
            idx, ec_count
        );
    }

    drop(state);
    handle.shutdown();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Physically hide Drive 0 (where v1/v2 needles may have been written) before restart to prove
    // versioned EC reconstruction works across a genuine drive loss on reboot!
    let d0_backup = dirs[0].with_file_name("drive_0_offline_bak");
    std::fs::rename(&dirs[0], &d0_backup).unwrap();

    // Restart with Drive 0 missing and verify: current is 404 (delete marker), v1 is permanently
    // gone (no EC resurrection), v2 reconstructs from Drives 1..3, and v2 range GET matches.
    let (state2, url2, handle2) = start_pool_with_config(cfg.clone(), clock.clone()).await;
    assert_eq!(
        c.get(format!("{}/ver-ec/doc.bin", url2)).send().await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        c.get(format!("{}/ver-ec/doc.bin?versionId={}", url2, v1)).send().await.unwrap().status(),
        StatusCode::NOT_FOUND,
        "deleted EC version v1 resurrected after restart"
    );

    let g2_after = c
        .get(format!("{}/ver-ec/doc.bin?versionId={}", url2, v2))
        .send()
        .await
        .unwrap();
    assert_eq!(g2_after.status(), StatusCode::OK, "versioned EC v2 failed to reconstruct after Drive 0 loss");
    assert_eq!(sha256_hex(&g2_after.bytes().await.unwrap()), h2);

    let g2_range = c
        .get(format!("{}/ver-ec/doc.bin?versionId={}", url2, v2))
        .header("Range", "bytes=1024-5119")
        .send()
        .await
        .unwrap();
    assert_eq!(g2_range.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(g2_range.bytes().await.unwrap().as_ref(), &p2[1024..5120]);

    drop(state2);
    handle2.shutdown();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Restore Drive 0 and verify v3 (small object) is also intact.
    let _ = std::fs::remove_dir_all(&dirs[0]);
    std::fs::rename(&d0_backup, &dirs[0]).unwrap();
    let (_state3, url3, handle3) = start_pool_with_config(cfg, clock).await;
    let g3_after = c
        .get(format!("{}/ver-ec/doc.bin?versionId={}", url3, v3))
        .send()
        .await
        .unwrap();
    assert_eq!(g3_after.status(), StatusCode::OK);
    assert_eq!(sha256_hex(&g3_after.bytes().await.unwrap()), h3);
    handle3.shutdown();
}

#[tokio::test]
async fn delete_objects_and_lifecycle_expiration_remove_ec_objects_across_restart() {
    let dirs = temp_pool_dirs("ec_batch_and_lc", 4);
    let cfg = PoolConfig::new(dirs.clone())
        .unwrap()
        .with_erasure_threshold(64 * 1024)
        .with_stripe_data_size(32 * 1024);
    let clock = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let c = reqwest::Client::new();
    let (_state, url, handle) = start_pool_with_config(cfg.clone(), clock.clone()).await;

    assert_eq!(c.put(format!("{}/del-ec", url)).send().await.unwrap().status(), StatusCode::OK);

    let p_batch = make_payload(128 * 1024, 11);
    let p_lc = make_payload(128 * 1024, 12);
    assert_eq!(c.put(format!("{}/del-ec/batch-ec.bin", url)).body(p_batch).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/del-ec/expire/lc-ec.bin", url)).body(p_lc).send().await.unwrap().status(), StatusCode::OK);

    // 1. Delete batch-ec.bin via batch DeleteObjects (`POST ?delete`).
    clock.advance(1_000_000);
    let del_xml = r#"<Delete><Object><Key>batch-ec.bin</Key></Object></Delete>"#;
    let del_resp = c
        .post(format!("{}/del-ec?delete", url))
        .header("content-type", "application/xml")
        .body(del_xml)
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::OK);

    // 2. Expire expire/lc-ec.bin via lifecycle rule.
    let lc_xml = r#"<LifecycleConfiguration>
        <Rule>
            <ID>expire-ec</ID>
            <Filter><Prefix>expire/</Prefix></Filter>
            <Status>Enabled</Status>
            <Expiration><Days>1</Days></Expiration>
        </Rule>
    </LifecycleConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/del-ec?lifecycle", url)).body(lc_xml).send().await.unwrap().status(),
        StatusCode::OK
    );
    // Advance clock 2 days in small steps? ManualClock jumps directly; run with fresh clock advance
    // or disable clock jump freeze via 20-step advance of 2.5h each? Wait: ClockGuard compares wall
    // vs monotonic (max 900s per step), so use 10 min steps or advance 2 days with ClockGuard reset
    // Wait: lifecycle checks clock_guard.is_frozen(); let's check by advancing 2 days BEFORE opening
    // OR updating clock in test. Even cleaner: put the object at t=0, set clock to t+2d, restart
    // (fresh boot resets monotonic baseline cleanly without triggering forward-jump freeze!).
    handle.shutdown();

    clock.advance(2 * 86_400 * 1_000_000_000);
    let (state_lc, url_lc, handle_lc) = start_pool_with_config(cfg.clone(), clock.clone()).await;
    // Verify batch-ec.bin did NOT resurrect on this restart.
    assert_eq!(
        c.get(format!("{}/del-ec/batch-ec.bin", url_lc)).send().await.unwrap().status(),
        StatusCode::NOT_FOUND,
        "EC object deleted by DeleteObjects resurrected after restart"
    );

    // Trigger lifecycle expiration pass now that object is 2 days old.
    let _ = s3_server::lifecycle::run_lifecycle_sweep_async(&state_lc, clock.now_ns() / 1_000_000, 1000).await;
    assert!(
        state_lc.lifecycle.objects_expired() >= 1,
        "lifecycle should expire expire/lc-ec.bin"
    );
    assert_eq!(
        c.get(format!("{}/del-ec/expire/lc-ec.bin", url_lc)).send().await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
    handle_lc.shutdown();

    // Restart again and verify NEITHER batch-ec.bin nor expire/lc-ec.bin resurrects!
    let (_state3, url3, handle3) = start_pool_with_config(cfg, clock).await;
    assert_eq!(
        c.get(format!("{}/del-ec/batch-ec.bin", url3)).send().await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        c.get(format!("{}/del-ec/expire/lc-ec.bin", url3)).send().await.unwrap().status(),
        StatusCode::NOT_FOUND,
        "EC object expired by lifecycle resurrected after restart"
    );
    for (idx, d) in dirs.iter().enumerate() {
        assert_eq!(
            count_files_with_ext(&d.join("ec"), "ec"),
            0,
            "drive {} still has .ec shards after all EC objects were deleted/expired",
            idx
        );
    }
    handle3.shutdown();
}

#[tokio::test]
async fn copy_object_overwrites_ec_with_small_and_copies_from_degraded_large_ec_source() {
    let dirs = temp_pool_dirs("ec_copy_object", 4);
    // Use default 5 MiB threshold so we exercise the REAL streamed PutObject (> 4 MiB)
    // and stream_copy_object (> 4 MiB) paths!
    let cfg = PoolConfig::new(dirs.clone()).unwrap();
    let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let c = reqwest::Client::new();
    let (state, url, handle) = start_pool_with_config(cfg.clone(), Arc::clone(&clock)).await;

    assert_eq!(c.put(format!("{}/cp-ec", url)).send().await.unwrap().status(), StatusCode::OK);

    let big_bytes = make_payload(5 * 1024 * 1024 + 512 * 1024, 42); // 5.5 MiB
    let big_hash = sha256_hex(&big_bytes);
    let small_bytes = b"tiny replacement payload after EC".to_vec();

    // Streamed PutObject of 5.5 MiB -> EC striped.
    assert_eq!(
        c.put(format!("{}/cp-ec/overwrite-me.bin", url))
            .body(big_bytes.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/cp-ec/small-src.bin", url))
            .body(small_bytes.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 1. CopyObject small-src -> overwrite-me (must remove stale EC record & serve new small bytes).
    let cp_small = c
        .put(format!("{}/cp-ec/overwrite-me.bin", url))
        .header("x-amz-copy-source", "/cp-ec/small-src.bin")
        .send()
        .await
        .unwrap();
    assert_eq!(cp_small.status(), StatusCode::OK);
    let got_small = c
        .get(format!("{}/cp-ec/overwrite-me.bin", url))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got_small.as_ref(), small_bytes.as_slice(), "CopyObject small-over-EC returned stale EC bytes");

    // 2. PUT a fresh 5.5 MiB EC source, take Drive 0 offline, and CopyObject to a new destination.
    assert_eq!(
        c.put(format!("{}/cp-ec/degraded-src.bin", url))
            .body(big_bytes)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    state.pool.as_ref().unwrap().set_drive_offline(0, true);
    let cp_degraded = c
        .put(format!("{}/cp-ec/degraded-dst.bin", url))
        .header("x-amz-copy-source", "/cp-ec/degraded-src.bin")
        .send()
        .await
        .unwrap();
    assert_eq!(
        cp_degraded.status(),
        StatusCode::OK,
        "CopyObject from degraded >4MiB EC source failed: {}",
        cp_degraded.text().await.unwrap_or_default()
    );
    let got_dst = c
        .get(format!("{}/cp-ec/degraded-dst.bin", url))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(sha256_hex(&got_dst), big_hash, "degraded CopyObject destination bytes mismatch");

    handle.shutdown();

    // Restart and verify both results persist cleanly (including degraded-dst with Drive 0 offline).
    let (state2, url2, handle2) = start_pool_with_config(cfg, clock).await;
    let got_small2 = c
        .get(format!("{}/cp-ec/overwrite-me.bin", url2))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got_small2.as_ref(), small_bytes.as_slice(), "small-over-EC CopyObject regressed on restart");

    state2.pool.as_ref().unwrap().set_drive_offline(0, true);
    let got_dst2 = c
        .get(format!("{}/cp-ec/degraded-dst.bin", url2))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(sha256_hex(&got_dst2), big_hash, "degraded-dst must be EC-striped and survive Drive 0 offline");
    handle2.shutdown();
}

#[tokio::test]
async fn bucket_config_mutations_replicate_across_pool_drives_and_survive_drive0_dropout() {
    let dirs = temp_pool_dirs("bucket_cfg_repl", 4);
    let cfg = PoolConfig::new(dirs.clone()).unwrap();
    let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let c = reqwest::Client::new();
    let (_state, url, handle) = start_pool_with_config(cfg.clone(), Arc::clone(&clock)).await;

    assert_eq!(c.put(format!("{}/cfg-bucket", url)).send().await.unwrap().status(), StatusCode::OK);

    let policy_json = r#"{"Version":"2012-10-17","Statement":[{"Sid":"AllowRead","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::cfg-bucket/*"}]}"#;
    assert_eq!(
        c.put(format!("{}/cfg-bucket?policy", url)).body(policy_json).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    let ver_xml = r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/cfg-bucket?versioning", url)).body(ver_xml).send().await.unwrap().status(),
        StatusCode::OK
    );
    let lc_xml = r#"<LifecycleConfiguration><Rule><ID>r1</ID><Filter><Prefix>tmp/</Prefix></Filter><Status>Enabled</Status><Expiration><Days>7</Days></Expiration></Rule></LifecycleConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/cfg-bucket?lifecycle", url)).body(lc_xml).send().await.unwrap().status(),
        StatusCode::OK
    );

    handle.shutdown();

    // Simulate Drive 0 losing its buckets.manifest before restart (e.g. Drive 0 replaced/dropped).
    let d0_manifest = dirs[0].join("buckets.manifest");
    assert!(d0_manifest.exists());
    std::fs::remove_file(&d0_manifest).unwrap();
    // Verify Drives 1..3 actually received the replicated manifest with all mutations!
    for (idx, d) in dirs.iter().enumerate().skip(1) {
        let m = d.join("buckets.manifest");
        assert!(m.exists(), "drive {} missing replicated buckets.manifest", idx);
        let content = std::fs::read_to_string(&m).unwrap();
        assert!(content.contains("Enabled"), "drive {} manifest missing versioning mutation", idx);
        assert!(content.contains("=1:policy:") || content.contains(":policy:"), "drive {} manifest missing policy mutation", idx);
        assert!(content.contains(":lifecycle:"), "drive {} manifest missing lifecycle mutation", idx);
    }

    // Restart and verify all three bucket configs load seamlessly from Drive 1's replica.
    let (_state2, url2, handle2) = start_pool_with_config(cfg, clock).await;
    let pol_r = c.get(format!("{}/cfg-bucket?policy", url2)).send().await.unwrap();
    assert_eq!(pol_r.status(), StatusCode::OK, "policy lost after Drive 0 manifest dropout");
    assert!(pol_r.text().await.unwrap().contains("AllowRead"));

    let ver_r = c.get(format!("{}/cfg-bucket?versioning", url2)).send().await.unwrap();
    assert_eq!(ver_r.status(), StatusCode::OK);
    assert!(ver_r.text().await.unwrap().contains("<Status>Enabled</Status>"));

    let lc_r = c.get(format!("{}/cfg-bucket?lifecycle", url2)).send().await.unwrap();
    assert_eq!(lc_r.status(), StatusCode::OK);
    assert!(lc_r.text().await.unwrap().contains("<ID>r1</ID>"));

    handle2.shutdown();
}

#[tokio::test]
async fn pool_mixed_streamed_and_small_puts_roll_volumes_without_id_collision() {
    let dirs = temp_pool_dirs("pool_vol_id_alloc", 4);
    // Keep erasure_threshold high (16 MiB) so 4.2 MiB streamed PUTs exercise begin_needle_on_active
    // + roll_volume while 512 KiB PUTs exercise write_to_pool_drive + roll_pool_volume.
    let cfg = PoolConfig::new(dirs.clone())
        .unwrap()
        .with_erasure_threshold(16 * 1024 * 1024);
    let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let c = reqwest::Client::new();
    let (state, url, handle) = start_pool_with_config(cfg.clone(), Arc::clone(&clock)).await;
    // Small volume span (5 MiB) forces frequent rollovers on both streamed and small PUT paths.
    state.set_volume_span(5 * 1024 * 1024);

    assert_eq!(c.put(format!("{}/roll-bucket", url)).send().await.unwrap().status(), StatusCode::OK);

    let mut expected: Vec<(String, String)> = Vec::new();
    for i in 0..4u8 {
        // Streamed PUT (> 4 MiB STREAM_PUT_MIN) rolls active volume via begin_needle_on_active -> roll_volume.
        let big = make_payload(4 * 1024 * 1024 + 128 * 1024, i + 1);
        let k_big = format!("stream-{:02}.bin", i);
        expected.push((k_big.clone(), sha256_hex(&big)));
        assert_eq!(
            c.put(format!("{}/roll-bucket/{}", url, k_big)).body(big).send().await.unwrap().status(),
            StatusCode::OK
        );
        // Write 16 small PUTs of 1 MiB (4 MiB per drive per round -> forces roll_pool_volume on Drive 0..3).
        for j in 0..16u8 {
            let small = make_payload(1024 * 1024, i.wrapping_mul(20).wrapping_add(j).wrapping_add(50));
            let k_small = format!("small-{:02}-{:02}.bin", i, j);
            expected.push((k_small.clone(), sha256_hex(&small)));
            assert_eq!(
                c.put(format!("{}/roll-bucket/{}", url, k_small)).body(small).send().await.unwrap().status(),
                StatusCode::OK
            );
        }
    }

    // Verify no two drives ever share a volume ID on disk.
    let mut seen_ids: HashSet<u32> = HashSet::new();
    for (idx, d) in dirs.iter().enumerate() {
        for entry in std::fs::read_dir(d).unwrap().filter_map(|e| e.ok()) {
            let name = entry.file_name().to_string_lossy().to_string();
            if let Some(rest) = name.strip_prefix("volume_").and_then(|s| s.strip_suffix(".dat")) {
                if let Ok(vid) = rest.parse::<u32>() {
                    assert!(
                        seen_ids.insert(vid),
                        "duplicate volume_id {} found on drive {} (pool volume ID allocator collided!)",
                        vid,
                        idx
                    );
                }
            }
        }
    }
    assert!(seen_ids.len() > 8, "test should have triggered multiple volume rollovers, saw {:?}", seen_ids);

    handle.shutdown();

    // Restart and verify every single object survived with exact bytes.
    let (_state2, url2, handle2) = start_pool_with_config(cfg, clock).await;
    for (key, hash) in &expected {
        let r = c.get(format!("{}/roll-bucket/{}", url2, key)).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK, "key {} missing after restart", key);
        assert_eq!(&sha256_hex(&r.bytes().await.unwrap()), hash, "key {} corrupted after restart", key);
    }
    handle2.shutdown();
}

#[tokio::test]
async fn pool_compaction_preserves_unversioned_tombstone_ahead_of_older_higher_vol_put() {
    let dirs = temp_pool_dirs("pool_tombstone_compact", 4);
    let cfg = PoolConfig::new(dirs.clone()).unwrap();
    let clock = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let c = reqwest::Client::new();
    let (state, url, handle) = start_pool_with_config(cfg.clone(), clock.clone()).await;

    assert_eq!(c.put(format!("{}/tomb-bucket", url)).send().await.unwrap().status(), StatusCode::OK);

    // Load drives 0, 1, 2 first so the 4th object (`victim`) lands on drive 3 (volume 4).
    for i in 0..3u8 {
        clock.advance(1_000_000);
        assert_eq!(
            c.put(format!("{}/tomb-bucket/pad-init-{}.bin", url, i))
                .body(make_payload(64 * 1024, i))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }
    clock.advance(1_000_000);
    assert_eq!(
        c.put(format!("{}/tomb-bucket/victim.bin", url))
            .body(make_payload(32 * 1024, 99))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Confirm `victim.bin` landed on a higher volume (> 1).
    let b_id = state.engine.read().lookup_bucket("tomb-bucket").unwrap();
    let victim_vol = (state.engine.read().get_object(b_id, b"victim.bin").unwrap().vol_offset >> 40) as u32;
    assert!(victim_vol > 1, "expected victim.bin on higher volume (> 1), got vol {}", victim_vol);

    // Put more bytes on drives 1..3 so drive 0 (vol 1) is the least-loaded drive for the DELETE tombstone.
    // Pad whichever non-zero drives have <= drive 0 bytes.
    let pool = state.pool.as_ref().unwrap();
    let d0_bytes = pool.drive_stats()[0].2;
    for extra in 0..8u8 {
        let stats = pool.drive_stats();
        let d0_is_strictly_lowest = stats[1..].iter().all(|s| s.2 > stats[0].2);
        if d0_is_strictly_lowest {
            break;
        }
        // Only write when least-loaded drive is NOT drive 0; if drive 0 is tied, take drive 0
        // briefly offline? Even simpler: keep drive 0 untouched while writing a tiny pad to others
        // by temporarily marking drive 0 offline for the padding writes, then bringing it back!
        pool.set_drive_offline(0, true);
        clock.advance(1_000_000);
        assert_eq!(
            c.put(format!("{}/tomb-bucket/pad-hi-{}.bin", url, extra))
                .body(make_payload((d0_bytes as usize) + 32 * 1024, extra + 20))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        pool.set_drive_offline(0, false);
    }

    // Delete `victim.bin`: least-loaded drive is Drive 0 (vol 1), so tombstone lands in vol 1!
    clock.advance(1_000_000);
    assert_eq!(
        c.delete(format!("{}/tomb-bucket/victim.bin", url)).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );

    // Roll and compact vol 1 (removing vol 1 from disk while vol `victim_vol` still holds the old PUT).
    clock.advance(1_000_000);
    let report = state.perform_online_compaction().await.unwrap();
    assert!(report.volume_removed, "vol 1 should have been compacted and removed");
    assert!(!state.volume_ids().contains(&1), "vol 1 should be removed");
    assert!(state.volume_ids().contains(&victim_vol), "victim's original higher vol {} should still exist", victim_vol);

    handle.shutdown();

    // Restart and assert `victim.bin` does NOT resurrect from vol `victim_vol`!
    let (_state2, url2, handle2) = start_pool_with_config(cfg, clock).await;
    assert_eq!(
        c.get(format!("{}/tomb-bucket/victim.bin", url2)).send().await.unwrap().status(),
        StatusCode::NOT_FOUND,
        "deleted object resurrected after compacting lower-ID pool volume containing its tombstone!"
    );
    handle2.shutdown();
}

#[tokio::test]
async fn pool_reclaim_within_does_not_stall_when_vol1_active_and_vol2_sealed() {
    let dirs = temp_pool_dirs("pool_reclaim_stall", 4);
    let cfg = PoolConfig::new(dirs.clone()).unwrap();
    let clock = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let c = reqwest::Client::new();
    let (state, url, handle) = start_pool_with_config(cfg, clock.clone()).await;
    state.set_reclaim_within(Duration::from_secs(10));
    state.set_volume_span(256 * 1024); // 256 KiB span

    assert_eq!(c.put(format!("{}/reclaim-b", url)).send().await.unwrap().status(), StatusCode::OK);

    // Put a 64 KiB object on Drive 0 (vol 1) and delete it -> vol 1 (active) now has dead bytes.
    assert_eq!(
        c.put(format!("{}/reclaim-b/d0-dead.bin", url))
            .body(make_payload(64 * 1024, 1))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.delete(format!("{}/reclaim-b/d0-dead.bin", url)).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );

    // Force Drive 1 (vol 2) to roll so vol 2 is SEALED while vol 1 remains ACTIVE on Drive 0.
    let pool = state.pool.as_ref().unwrap();
    pool.set_drive_offline(0, true);
    pool.set_drive_offline(2, true);
    pool.set_drive_offline(3, true);
    for i in 0..4u8 {
        assert_eq!(
            c.put(format!("{}/reclaim-b/d1-fill-{}.bin", url, i))
                .body(make_payload(96 * 1024, i + 10))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }
    pool.set_drive_offline(0, false);
    pool.set_drive_offline(2, false);
    pool.set_drive_offline(3, false);

    // Confirm precondition: vol 1 is still active, and vol 2 is sealed (not active).
    assert_eq!(pool.active_volume_id(0), Some(1), "vol 1 should still be active on drive 0");
    assert_ne!(pool.active_volume_id(1), Some(2), "vol 2 should have rolled and been sealed on drive 1");
    assert!(state.volume_ids().contains(&1));
    assert!(state.volume_ids().contains(&2));

    // Advance past --reclaim-within (10s) and run reclaim_once().
    clock.advance(20 * 1_000_000_000);
    let report = state.reclaim_once().await.unwrap().expect("reclaim_once must run when dead bytes are due");
    assert!(!report.busy, "reclaim_once stalled (busy=true) instead of rolling active vol 1!");
    assert!(report.volume_removed, "reclaim_once must reclaim vol 1");
    assert!(!state.volume_ids().contains(&1), "vol 1 must be rolled and removed by reclaim_once");

    handle.shutdown();
}
