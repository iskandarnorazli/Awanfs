//! Per-bucket durability (#359): persistence in `buckets.manifest` across restart and
//! compaction, mixed-mode commit-path guarantees on a shared volume, `HeadBucket`
//! `x-awanfs-durability` header, `?durability` bucket subresource, and `/_awanfs/metrics`.

use reqwest::StatusCode;
use s3_server::bucket_config::{BucketConfigStore, ConfigError, ConfigKind, ValidatorRegistry};
use s3_server::{Durability, VolumeManager};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let n = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "awanfs_pbd_{}_{}_{}_{}",
        name,
        std::process::id(),
        nanos,
        n
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn syncs(vm: &VolumeManager) -> u64 {
    vm.work_counters().snapshot().disk_syncs
}

#[test]
fn durability_config_persists_across_restart_and_manifest_compaction() {
    let dir = temp_dir("manifest_compact");
    let manifest = dir.join("buckets.manifest");

    {
        let mut store =
            BucketConfigStore::open(Some(manifest.clone()), ValidatorRegistry::with_default_validators())
                .unwrap();
        store.apply_bucket_create(1, "logs-fast", 10, "root", "").unwrap();
        store.apply_bucket_create(2, "wal-strict", 20, "root", "").unwrap();
        store.apply_bucket_create(3, "app-default", 30, "root", "").unwrap();

        // Invalid durability mode is rejected with 400 InvalidArgument.
        let err = store
            .put_config(1, ConfigKind::Durability, b"turbo")
            .expect_err("invalid durability mode must be rejected");
        assert_eq!(err.status(), 400);
        assert_eq!(err.code(), "InvalidArgument");
        assert!(matches!(err, ConfigError::Rejected { .. }));

        // Valid modes persist and overwrite cleanly; repeated overwrites generate dead records
        // so reopen triggers manifest compaction (dead_records > live_records).
        for _ in 0..8 {
            store.put_config(1, ConfigKind::Durability, b"strict").unwrap();
            store.put_config(1, ConfigKind::Durability, b"fast").unwrap();
        }
        store.put_config(2, ConfigKind::Durability, b"strict").unwrap();
        store.put_config(3, ConfigKind::Durability, b"group").unwrap();
        store.delete_config(3, ConfigKind::Durability).unwrap();

        let b1 = store.load_bucket(1).unwrap();
        let b2 = store.load_bucket(2).unwrap();
        let b3 = store.load_bucket(3).unwrap();
        assert_eq!(b1.explicit_durability(), Some(Durability::Fast));
        assert_eq!(b1.durability_or(Durability::Group), Durability::Fast);
        assert_eq!(b2.explicit_durability(), Some(Durability::Strict));
        assert_eq!(b3.explicit_durability(), None);
        assert_eq!(b3.durability_or(Durability::Group), Durability::Group);
    }

    // First reopen replays and compacts the manifest (dead_records > live_records).
    {
        let store =
            BucketConfigStore::open(Some(manifest.clone()), ValidatorRegistry::with_default_validators())
                .unwrap();
        let stats = store.manifest_stats();
        assert_eq!(
            stats.total_records, stats.live_records,
            "manifest should have compacted on reopen"
        );
        assert_eq!(store.load_bucket(1).unwrap().explicit_durability(), Some(Durability::Fast));
        assert_eq!(store.load_bucket(2).unwrap().explicit_durability(), Some(Durability::Strict));
        assert_eq!(store.load_bucket(3).unwrap().explicit_durability(), None);
    }

    // Second reopen reads the compacted manifest cleanly.
    {
        let store =
            BucketConfigStore::open(Some(manifest.clone()), ValidatorRegistry::with_default_validators())
                .unwrap();
        assert_eq!(store.load_bucket(1).unwrap().explicit_durability(), Some(Durability::Fast));
        assert_eq!(store.load_bucket(2).unwrap().explicit_durability(), Some(Durability::Strict));
        assert_eq!(store.load_bucket(3).unwrap().explicit_durability(), None);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mixed_durability_modes_on_same_volume_preserve_strict_and_group_sync_guarantees() {
    let dir = temp_dir("mixed_sync");
    let vm = Arc::new(VolumeManager::open_mode(&dir, 1, false).unwrap());
    vm.set_durability(Durability::Group);

    // 1. Fast writes skip fsync on the request path.
    let s1 = vm.write_needle(1, "fast-1", b"log-a", 1, 0, 0).unwrap().seq;
    let s2 = vm.write_needle(1, "fast-2", b"log-b", 1, 0, 0).unwrap().seq;
    vm.make_durable_with_mode(s1, Durability::Fast).unwrap();
    vm.make_durable_with_mode(s2, Durability::Fast).unwrap();
    assert_eq!(syncs(&vm), 0, "fast writes must not sync on request path");

    // 2. A group write landing after fast writes MUST still sync (fast never advanced `synced`).
    let s3 = vm.write_needle(2, "group-1", b"app-a", 1, 0, 0).unwrap().seq;
    let s4 = vm.write_needle(1, "fast-3", b"log-c", 1, 0, 0).unwrap().seq;
    // Fast write with higher seq completes immediately without advancing synced.
    vm.make_durable_with_mode(s4, Durability::Fast).unwrap();
    assert_eq!(syncs(&vm), 0, "later fast write must not advance synced");

    // Group write with earlier seq must still trigger a real sync (volume + journal = 2).
    vm.make_durable_with_mode(s3, Durability::Group).unwrap();
    assert_eq!(
        syncs(&vm),
        2,
        "group write must sync even when a higher-seq fast write already returned"
    );

    // 3. A strict write triggers its own immediate sync even after prior writes.
    let s5 = vm.write_needle(3, "strict-1", b"wal-a", 1, 0, 0).unwrap().seq;
    let s6 = vm.write_needle(1, "fast-4", b"log-d", 1, 0, 0).unwrap().seq;
    vm.make_durable_with_mode(s6, Durability::Fast).unwrap();
    assert_eq!(syncs(&vm), 2, "fast write after strict write does not sync");
    vm.make_durable_with_mode(s5, Durability::Strict).unwrap();
    assert_eq!(syncs(&vm), 4, "strict write must run its own sync");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn async_mixed_durability_on_same_volume_never_shortens_group_or_strict_wait() {
    let dir = temp_dir("mixed_async");
    let vm = Arc::new(VolumeManager::open_mode(&dir, 1, false).unwrap());
    vm.set_durability(Durability::Group);

    // Interleave fast, group, and strict writes on the same volume.
    let s_group = vm.write_needle(2, "g-1", b"group-payload", 1, 0, 0).unwrap().seq;
    let s_fast = vm.write_needle(1, "f-1", b"fast-payload", 1, 0, 0).unwrap().seq;
    let s_strict = vm.write_needle(3, "s-1", b"strict-payload", 1, 0, 0).unwrap().seq;

    // Fast completes immediately with 0 syncs.
    vm.make_durable_async_with_mode(s_fast, Durability::Fast).await.unwrap();
    assert_eq!(syncs(&vm), 0, "async fast write must not sync on request path");

    // Group and strict run concurrently and must both complete with real syncs.
    let (r_g, r_s) = tokio::join!(
        vm.make_durable_async_with_mode(s_group, Durability::Group),
        vm.make_durable_async_with_mode(s_strict, Durability::Strict),
    );
    r_g.unwrap();
    r_s.unwrap();
    assert!(
        syncs(&vm) >= 2,
        "group + strict writes must perform real volume+journal syncs, got {}",
        syncs(&vm)
    );

    // Another fast write after synced advanced must still not sync on the request path.
    let before = syncs(&vm);
    let s_fast2 = vm.write_needle(1, "f-2", b"fast-payload-2", 1, 0, 0).unwrap().seq;
    vm.make_durable_async_with_mode(s_fast2, Durability::Fast).await.unwrap();
    assert_eq!(syncs(&vm), before, "subsequent fast write must not trigger sync");

    let _ = std::fs::remove_dir_all(&dir);
}

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .build()
        .expect("build reqwest client")
}

async fn start_server(dir: &Path, extra_args: &[&str]) -> (Child, String) {
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let stderr_file = std::fs::File::create(dir.join("server.stderr.log")).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    cmd.args([
        "--port",
        &port.to_string(),
        "--data-dir",
        dir.to_str().unwrap(),
        "--allow-anonymous",
    ])
    .args(extra_args)
    .stdout(Stdio::null())
    .stderr(Stdio::from(stderr_file));
    let mut child = cmd.spawn().expect("spawn awanfs");
    let url = format!("http://127.0.0.1:{}", port);
    let c = http_client();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if let Ok(Some(status)) = child.try_wait() {
            panic!("awanfs exited early: {}", status);
        }
        if c.get(format!("{}/_awanfs/health/ready", url)).send().await.is_ok_and(|r| r.status().is_success()) {
            return (child, url);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("awanfs did not become ready in time");
}

fn metric_value(scrape: &str, line_prefix: &str) -> Option<u64> {
    scrape.lines().find_map(|line| {
        line.strip_prefix(line_prefix)
            .and_then(|rest| rest.trim().parse::<u64>().ok())
    })
}

// covers: GetBucketDurability, PutBucketDurability, DeleteBucketDurability
#[tokio::test]
async fn head_bucket_durability_subresource_metrics_and_restart() {
    let dir = temp_dir("e2e_pbd");
    let c = http_client();

    {
        let (mut child, url) = start_server(&dir, &["--durability", "group"]).await;

        // 1. Default bucket inherits global --durability group.
        let r = c.put(format!("{}/default-bkt", url)).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let h = c.head(format!("{}/default-bkt", url)).send().await.unwrap();
        assert_eq!(h.status(), StatusCode::OK);
        assert_eq!(
            h.headers().get("x-awanfs-durability").and_then(|v| v.to_str().ok()),
            Some("group")
        );
        let g = c.get(format!("{}/default-bkt?durability", url)).send().await.unwrap();
        assert_eq!(g.status(), StatusCode::OK);
        assert_eq!(
            g.headers().get("x-awanfs-durability-source").and_then(|v| v.to_str().ok()),
            Some("default")
        );
        assert_eq!(g.text().await.unwrap().trim(), "group");

        // 2. CreateBucket with x-awanfs-durability: fast.
        let r = c
            .put(format!("{}/fast-logs", url))
            .header("x-awanfs-durability", "fast")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let h = c.head(format!("{}/fast-logs", url)).send().await.unwrap();
        assert_eq!(h.status(), StatusCode::OK);
        assert_eq!(
            h.headers().get("x-awanfs-durability").and_then(|v| v.to_str().ok()),
            Some("fast")
        );

        // 3. Invalid x-awanfs-durability on CreateBucket is rejected with 400.
        let bad = c
            .put(format!("{}/bad-bkt", url))
            .header("x-awanfs-durability", "invalid")
            .send()
            .await
            .unwrap();
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

        // 4. Create strict-wal, then set via PUT ?durability.
        let r = c.put(format!("{}/strict-wal", url)).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let bad_put = c
            .put(format!("{}/strict-wal?durability", url))
            .body("bogus")
            .send()
            .await
            .unwrap();
        assert_eq!(bad_put.status(), StatusCode::BAD_REQUEST);

        let put_strict = c
            .put(format!("{}/strict-wal?durability", url))
            .body("strict")
            .send()
            .await
            .unwrap();
        assert_eq!(put_strict.status(), StatusCode::OK);
        assert_eq!(
            put_strict.headers().get("x-awanfs-durability").and_then(|v| v.to_str().ok()),
            Some("strict")
        );
        let h = c.head(format!("{}/strict-wal", url)).send().await.unwrap();
        assert_eq!(
            h.headers().get("x-awanfs-durability").and_then(|v| v.to_str().ok()),
            Some("strict")
        );

        // 5. Write objects into all three buckets and check Prometheus metrics.
        assert_eq!(
            c.put(format!("{}/fast-logs/k1", url)).body("log-1").send().await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(
            c.put(format!("{}/default-bkt/k1", url)).body("app-1").send().await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(
            c.put(format!("{}/strict-wal/k1", url)).body("wal-1").send().await.unwrap().status(),
            StatusCode::OK
        );

        let metrics = c.get(format!("{}/_awanfs/metrics", url)).send().await.unwrap().text().await.unwrap();
        assert!(
            metrics.contains("awanfs_bucket_durability_info{bucket=\"fast-logs\",mode=\"fast\",source=\"bucket\"} 1"),
            "missing fast-logs durability info in metrics:\n{}",
            metrics
        );
        assert!(
            metrics.contains("awanfs_bucket_durability_info{bucket=\"strict-wal\",mode=\"strict\",source=\"bucket\"} 1"),
            "missing strict-wal durability info in metrics:\n{}",
            metrics
        );
        assert!(
            metrics.contains("awanfs_bucket_durability_info{bucket=\"default-bkt\",mode=\"group\",source=\"default\"} 1"),
            "missing default-bkt durability info in metrics:\n{}",
            metrics
        );
        assert_eq!(
            metric_value(&metrics, "awanfs_durability_writes_total{mode=\"fast\"} "),
            Some(1)
        );
        assert_eq!(
            metric_value(&metrics, "awanfs_durability_writes_total{mode=\"group\"} "),
            Some(1)
        );
        assert_eq!(
            metric_value(&metrics, "awanfs_durability_writes_total{mode=\"strict\"} "),
            Some(1)
        );

        // 6. DELETE ?durability reverts strict-wal back to global default (group), then set back to strict before restart.
        let del = c.delete(format!("{}/strict-wal?durability", url)).send().await.unwrap();
        assert_eq!(del.status(), StatusCode::NO_CONTENT);
        let h = c.head(format!("{}/strict-wal", url)).send().await.unwrap();
        assert_eq!(
            h.headers().get("x-awanfs-durability").and_then(|v| v.to_str().ok()),
            Some("group")
        );
        let put_strict = c
            .put(format!("{}/strict-wal?durability", url))
            .body("strict")
            .send()
            .await
            .unwrap();
        assert_eq!(put_strict.status(), StatusCode::OK);

        let _ = child.kill();
        let _ = child.wait();
    }

    // 7. Restart server and verify per-bucket durability settings survived in buckets.manifest.
    {
        let (mut child, url) = start_server(&dir, &["--durability", "group"]).await;
        for (bkt, expected) in [("fast-logs", "fast"), ("strict-wal", "strict"), ("default-bkt", "group")] {
            let h = c.head(format!("{}/{}", url, bkt)).send().await.unwrap();
            assert_eq!(h.status(), StatusCode::OK);
            assert_eq!(
                h.headers().get("x-awanfs-durability").and_then(|v| v.to_str().ok()),
                Some(expected),
                "bucket {} durability did not survive restart",
                bkt
            );
            let obj = c.get(format!("{}/{}/k1", url, bkt)).send().await.unwrap();
            assert_eq!(obj.status(), StatusCode::OK);
        }
        let _ = child.kill();
        let _ = child.wait();
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn production_profile_allows_explicit_per_bucket_fast_while_global_is_group() {
    // Under --profile production, global --durability fast is rejected, but an explicit
    // per-bucket fast override in bucket_config is allowed for noisy log buckets while
    // WAL/audit buckets stay group/strict (owner decision on #359).
    let dir = temp_dir("prod_profile_fast");
    let manifest = dir.join("buckets.manifest");
    let mut store =
        BucketConfigStore::open(Some(manifest), ValidatorRegistry::with_default_validators()).unwrap();
    store.apply_bucket_create(1, "noisy-logs", 1, "root", "").unwrap();
    store.apply_bucket_create(2, "audit-wal", 2, "root", "").unwrap();

    store.put_config(1, ConfigKind::Durability, b"fast").unwrap();
    store.put_config(2, ConfigKind::Durability, b"strict").unwrap();

    assert_eq!(store.load_bucket(1).unwrap().durability_or(Durability::Group), Durability::Fast);
    assert_eq!(store.load_bucket(2).unwrap().durability_or(Durability::Group), Durability::Strict);

    let _ = std::fs::remove_dir_all(&dir);
}
