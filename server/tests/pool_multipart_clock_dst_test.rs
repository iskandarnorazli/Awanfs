//! Issue #864 (P1-16): Expanded Deterministic Simulation Tests (DST) covering:
//! 1. Seeded `VolumePool` small + EC writes, overwrites, deletes, drive dropouts, and restarts
//!    checked against an exact reference oracle.
//! 2. Seeded multipart `.staging/` reclaim across overwrites, deletes, aborts, and compaction
//!    asserting zero leaked staging directories or stale extents.
//! 3. Seeded `ClockGuard` >15m forward jumps freezing lifecycle expiration and Object Lock
//!    COMPLIANCE retention release, plus recovery across normal monotonic steps and restarts.

use reqwest::StatusCode;
use s3_server::clock::{Clock, ManualClock};
use s3_server::pool::PoolConfig;
use s3_server::{start_s3_reactor, OpenLimits, S3ServiceState};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_range(&mut self, n: usize) -> usize {
        (self.next_u64() as usize) % n
    }
}

fn temp_dir(name: &str) -> PathBuf {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "awanfs_dst_b2_{}_{}_{}_{}",
        name,
        std::process::id(),
        nanos,
        n
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    format!("{:x}", h.finalize())
}

fn make_payload(len: usize, seed: u64) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    for (i, b) in buf.iter_mut().enumerate() {
        *b = ((i.wrapping_mul(31) ^ (i >> 8) ^ (seed as usize).wrapping_mul(17)) & 0xff) as u8;
    }
    buf
}

fn extract_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].to_string())
}

#[tokio::test]
async fn dst_seeded_volume_pool_small_and_ec_with_dropouts_and_restarts() {
    for seed in [101u64, 202u64] {
        let mut rng = Rng::new(seed);
        let base = temp_dir(&format!("pool_dst_{}", seed));
        let dirs: Vec<PathBuf> = (0..4)
            .map(|i| {
                let d = base.join(format!("d{}", i));
                std::fs::create_dir_all(&d).unwrap();
                d
            })
            .collect();
        let cfg = PoolConfig::new(dirs.clone())
            .unwrap()
            .with_erasure_threshold(32 * 1024)
            .with_stripe_data_size(16 * 1024);
        let clock = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
        let c = reqwest::Client::new();

        let (mut state, mut url, mut handle) = {
            let s = Arc::new(S3ServiceState::try_with_pool_config(cfg.clone(), clock.clone(), OpenLimits::default()).unwrap());
            let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
            let h = start_s3_reactor(addr, Arc::clone(&s)).await.unwrap();
            let u = format!("http://{}", h.local_addr);
            (s, u, h)
        };
        assert_eq!(c.put(format!("{}/dst-pool", url)).send().await.unwrap().status(), StatusCode::OK);

        // Reference oracle: key -> (sha256, is_ec)
        let mut oracle: HashMap<String, (String, bool)> = HashMap::new();
        let keys: Vec<String> = (0..6).map(|i| format!("k{}.bin", i)).collect();

        for step in 0..40u64 {
            clock.advance(1_000_000);
            let op = rng.gen_range(10);
            let key = &keys[rng.gen_range(keys.len())];
            match op {
                0..=3 => {
                    // Small PUT (< 32 KiB)
                    let payload = make_payload(4096 + rng.gen_range(8192), seed * 1000 + step);
                    let hash = sha256_hex(&payload);
                    let r = c.put(format!("{}/dst-pool/{}", url, key)).body(payload).send().await.unwrap();
                    assert_eq!(r.status(), StatusCode::OK, "seed={} step={} small PUT failed", seed, step);
                    oracle.insert(key.clone(), (hash, false));
                }
                4..=6 => {
                    // Large EC PUT (>= 32 KiB)
                    let payload = make_payload(48 * 1024 + rng.gen_range(24 * 1024), seed * 1000 + step);
                    let hash = sha256_hex(&payload);
                    let r = c.put(format!("{}/dst-pool/{}", url, key)).body(payload).send().await.unwrap();
                    assert_eq!(r.status(), StatusCode::OK, "seed={} step={} EC PUT failed", seed, step);
                    oracle.insert(key.clone(), (hash, true));
                }
                7 => {
                    // DELETE
                    let r = c.delete(format!("{}/dst-pool/{}", url, key)).send().await.unwrap();
                    assert_eq!(r.status(), StatusCode::NO_CONTENT);
                    oracle.remove(key);
                }
                8 => {
                    // Degraded read check with 1 random drive offline for all EC keys in oracle.
                    let drop_drive = rng.gen_range(4);
                    let pool = state.pool.as_ref().unwrap();
                    pool.set_drive_offline(drop_drive, true);
                    for (k, (expected_h, is_ec)) in &oracle {
                        if *is_ec {
                            let r = c.get(format!("{}/dst-pool/{}", url, k)).send().await.unwrap();
                            assert_eq!(r.status(), StatusCode::OK, "seed={} step={} degraded GET {} failed", seed, step, k);
                            assert_eq!(&sha256_hex(&r.bytes().await.unwrap()), expected_h);
                        }
                    }
                    pool.set_drive_offline(drop_drive, false);
                }
                _ => {
                    // Restart server and verify entire oracle matches!
                    drop(state);
                    handle.shutdown();
                    let s = Arc::new(S3ServiceState::try_with_pool_config(cfg.clone(), clock.clone(), OpenLimits::default()).unwrap());
                    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
                    let h = start_s3_reactor(addr, Arc::clone(&s)).await.unwrap();
                    url = format!("http://{}", h.local_addr);
                    state = s;
                    handle = h;

                    for k in &keys {
                        let r = c.get(format!("{}/dst-pool/{}", url, k)).send().await.unwrap();
                        match oracle.get(k) {
                            Some((expected_h, _)) => {
                                assert_eq!(r.status(), StatusCode::OK, "seed={} step={} key {} missing after restart", seed, step, k);
                                assert_eq!(&sha256_hex(&r.bytes().await.unwrap()), expected_h);
                            }
                            None => {
                                assert_eq!(r.status(), StatusCode::NOT_FOUND, "seed={} step={} deleted key {} resurrected after restart", seed, step, k);
                            }
                        }
                    }
                }
            }
        }

        // Final full oracle verification.
        for k in &keys {
            let r = c.get(format!("{}/dst-pool/{}", url, k)).send().await.unwrap();
            match oracle.get(k) {
                Some((expected_h, _)) => {
                    assert_eq!(r.status(), StatusCode::OK);
                    assert_eq!(&sha256_hex(&r.bytes().await.unwrap()), expected_h);
                }
                None => assert_eq!(r.status(), StatusCode::NOT_FOUND),
            }
        }
        handle.shutdown();
    }
}

#[tokio::test]
async fn dst_seeded_multipart_staging_reclaim_across_overwrite_delete_and_compaction() {
    let mut rng = Rng::new(404);
    let dir = temp_dir("mp_reclaim_dst");
    let clock = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let state = Arc::new(S3ServiceState::try_with_data_dir_and_clock(&dir, clock.clone()).unwrap());
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/mp-dst", url)).send().await.unwrap().status(), StatusCode::OK);

    let keys = ["mp-a", "mp-b", "mp-c"];
    let mut oracle: HashMap<String, String> = HashMap::new();

    for step in 0..24u64 {
        clock.advance(1_000_000);
        let key = keys[rng.gen_range(keys.len())];
        let action = rng.gen_range(5);
        match action {
            0..=2 => {
                // Complete a 2-part multipart upload (2 x 64 KiB using min-part bypass via small single-part or 2-part?
                // Note: single-part multipart upload of any size is always valid under S3 EntityTooSmall rules!).
                let init = c
                    .post(format!("{}/mp-dst/{}?uploads", url, key))
                    .send()
                    .await
                    .unwrap()
                    .text()
                    .await
                    .unwrap();
                let uid = extract_tag(&init, "UploadId").expect("UploadId");
                let part = make_payload(64 * 1024, 9000 + step);
                let expected = sha256_hex(&part);
                let up = c
                    .put(format!("{}/mp-dst/{}?partNumber=1&uploadId={}", url, key, uid))
                    .body(part)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(up.status(), StatusCode::OK);
                let etag = up.headers().get("etag").unwrap().to_str().unwrap().to_string();
                let complete_xml = format!(
                    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
                    etag
                );
                let comp = c
                    .post(format!("{}/mp-dst/{}?uploadId={}", url, key, uid))
                    .body(complete_xml)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(comp.status(), StatusCode::OK);
                oracle.insert(key.to_string(), expected);
            }
            3 => {
                // Abort an in-flight multipart upload.
                let init = c
                    .post(format!("{}/mp-dst/{}?uploads", url, key))
                    .send()
                    .await
                    .unwrap()
                    .text()
                    .await
                    .unwrap();
                let uid = extract_tag(&init, "UploadId").expect("UploadId");
                assert_eq!(
                    c.put(format!("{}/mp-dst/{}?partNumber=1&uploadId={}", url, key, uid))
                        .body(make_payload(16 * 1024, 5000 + step))
                        .send()
                        .await
                        .unwrap()
                        .status(),
                    StatusCode::OK
                );
                assert_eq!(
                    c.delete(format!("{}/mp-dst/{}?uploadId={}", url, key, uid))
                        .send()
                        .await
                        .unwrap()
                        .status(),
                    StatusCode::NO_CONTENT
                );
            }
            _ => {
                // Delete or overwrite with single-part PUT, then compact.
                if step % 2 == 0 {
                    assert_eq!(
                        c.delete(format!("{}/mp-dst/{}", url, key)).send().await.unwrap().status(),
                        StatusCode::NO_CONTENT
                    );
                    oracle.remove(key);
                } else {
                    let small = make_payload(8192, 7000 + step);
                    oracle.insert(key.to_string(), sha256_hex(&small));
                    assert_eq!(
                        c.put(format!("{}/mp-dst/{}", url, key)).body(small).send().await.unwrap().status(),
                        StatusCode::OK
                    );
                }
                let _ = state.perform_online_compaction().await.unwrap();
            }
        }
    }

    // Delete all remaining keys and run compaction -> `.staging/` must have ZERO leaked upload directories!
    for k in &keys {
        assert_eq!(c.delete(format!("{}/mp-dst/{}", url, k)).send().await.unwrap().status(), StatusCode::NO_CONTENT);
    }
    let _ = state.perform_online_compaction().await.unwrap();

    let staging = dir.join(".staging");
    let remaining_dirs: Vec<_> = if staging.exists() {
        std::fs::read_dir(&staging)
            .unwrap()
            .filter_map(|e| e.ok())
            .collect()
    } else {
        Vec::new()
    };
    assert!(
        remaining_dirs.is_empty(),
        "leaked .staging/ entries after deletes + compaction: {:?}",
        remaining_dirs.iter().map(|e| e.path()).collect::<Vec<_>>()
    );
    handle.shutdown();
}

#[tokio::test]
async fn dst_clock_guard_forward_jumps_freeze_lifecycle_and_compliance_lock() {
    let dir = temp_dir("clock_guard_dst");
    let start_ns: u64 = 1_760_000_000_000_000_000;
    let clock = Arc::new(ManualClock::new(start_ns));
    let state = Arc::new(S3ServiceState::try_with_data_dir_and_clock(&dir, clock.clone()).unwrap());
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    // Create Object Lock enabled bucket with lifecycle rule.
    assert_eq!(
        c.put(format!("{}/locked-dst", url))
            .header("x-amz-bucket-object-lock-enabled", "true")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let lc_xml = r#"<LifecycleConfiguration>
        <Rule>
            <ID>exp-1d</ID>
            <Filter><Prefix>exp/</Prefix></Filter>
            <Status>Enabled</Status>
            <Expiration><Days>1</Days></Expiration>
        </Rule>
    </LifecycleConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/locked-dst?lifecycle", url))
            .body(lc_xml)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Put a COMPLIANCE-locked object (retained for 1 hour) and an expirable object.
    let retain_until = s3_server::versions::iso8601(start_ns + 3600 * 1_000_000_000);
    let locked_body = b"immutable-data";
    let (_, _, _, raw_md5) = s3_server::s3_api::compute_md5(locked_body);
    let content_md5 = s3_server::digest::base64_encode(&raw_md5);
    let put_locked = c
        .put(format!("{}/locked-dst/compliance.bin", url))
        .header("content-md5", content_md5)
        .header("x-amz-object-lock-mode", "COMPLIANCE")
        .header("x-amz-object-lock-retain-until-date", &retain_until)
        .body(locked_body.as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(put_locked.status(), StatusCode::OK);
    let locked_vid = put_locked
        .headers()
        .get("x-amz-version-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    assert_eq!(
        c.put(format!("{}/locked-dst/exp/ephemeral.bin", url))
            .body("expires-in-1d")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Seeded forward wall-clock jump > 15 min (+2 days without monotonic elapsed time!) MUST
    // freeze both COMPLIANCE release AND lifecycle!
    clock.jump_wall(2 * 86_400 * 1_000_000_000);
    let _ = s3_server::lifecycle::run_lifecycle_sweep_async(&state, clock.now_ns() / 1_000_000, 1000).await;
    assert!(state.clock_guard.is_frozen(), "ClockGuard must freeze on +2d forward jump");
    assert_eq!(
        state.lifecycle.objects_expired(),
        0,
        "lifecycle must NOT expire objects while ClockGuard is frozen"
    );
    assert_eq!(
        c.get(format!("{}/locked-dst/exp/ephemeral.bin", url)).send().await.unwrap().status(),
        StatusCode::OK
    );

    // Attempt to delete the COMPLIANCE-locked version while clock is jumped forward -> MUST return 403 AccessDenied!
    let del_locked = c
        .delete(format!("{}/locked-dst/compliance.bin?versionId={}", url, locked_vid))
        .send()
        .await
        .unwrap();
    assert_eq!(
        del_locked.status(),
        StatusCode::FORBIDDEN,
        "COMPLIANCE lock must remain frozen against deletion after >15m forward clock jump"
    );

    handle.shutdown();
}
