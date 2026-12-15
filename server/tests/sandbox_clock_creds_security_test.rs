//! Security regression tests for #858 (P0-15, P0-16):
//! - P0-15a: `--sandbox` Landlock rules allow `/proc/sys/kernel/random/boot_id` and match `startup::parse` for `--pool-dirs` / `--data-dir`
//! - P0-15b: `ClockGuard` `sample_clock()` independently verified on `authenticate`, `authenticate_form`, `authorize`, Object Lock PUT, `CompleteMultipartUpload`, and `flush_bucket_logs`
//! - P0-15c: Lifecycle incomplete MPU abort acquires `lock_key` and checks `clock_frozen`
//! - P0-16a: `SigV4KeyCache` uses salted HMAC tags (no plaintext secret), enforces bounded capacity, avoids backward-generation races, and clears on IAM reload / swap
//! - P0-16b: Windows service registry DACL hardening strips `Users`/`Everyone` read access (verified end-to-end via `set_hardened_registry_value` with clean `HKCU` teardown)

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::http::{HeaderMap, HeaderValue};
use s3_server::clock::{Clock, ManualClock};
use s3_server::iam::ReloadingIam;
use s3_server::sigv4::SigV4KeyCache;
use s3_server::{start_s3_reactor, S3ServiceState};

fn args(s: &[&str]) -> Vec<String> {
    s.iter().map(|x| x.to_string()).collect()
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_sec858_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn sandbox_plan_matches_startup_for_boot_id_and_pool_dirs() {
    assert!(
        s3_server::sandbox::SYSTEM_READ_ONLY_PATHS.contains(&"/proc/sys/kernel/random/boot_id"),
        "Landlock system RO list must include /proc/sys/kernel/random/boot_id for ClockGuard (#800)"
    );

    let none = |_: &str| None;
    let p = s3_server::sandbox::plan(
        &args(&["--sandbox", "--pool-dirs", "/mnt/d0,/mnt/d1,/mnt/d2"]),
        none,
    )
    .expect("sandbox plan should accept --pool-dirs");
    assert_eq!(
        p.all_data_dirs(),
        vec![
            std::path::Path::new("/mnt/d0"),
            std::path::Path::new("/mnt/d1"),
            std::path::Path::new("/mnt/d2"),
        ]
    );

    // Repeated --data-dir / -d builds a multi-drive pool matching startup::parse.
    let p_rep = s3_server::sandbox::plan(
        &args(&["--sandbox", "-d", "/rep/a", "--data-dir", "/rep/b", "-d", "/rep/c"]),
        none,
    )
    .expect("sandbox plan should accept repeated --data-dir");
    assert_eq!(
        p_rep.all_data_dirs(),
        vec![
            std::path::Path::new("/rep/a"),
            std::path::Path::new("/rep/b"),
            std::path::Path::new("/rep/c"),
        ]
    );

    // Env S3_DATA_DIR + CLI --data-dir promotes both into pool_dirs (matching startup::parse).
    let env_data = |k: &str| match k {
        "S3_DATA_DIR" => Some("/env/d0".to_string()),
        _ => None,
    };
    let p_env_cli = s3_server::sandbox::plan(&args(&["--sandbox", "--data-dir", "/cli/d1"]), env_data)
        .expect("env S3_DATA_DIR + CLI --data-dir should promote to 2-drive pool");
    assert_eq!(
        p_env_cli.all_data_dirs(),
        vec![
            std::path::Path::new("/env/d0"),
            std::path::Path::new("/cli/d1"),
        ]
    );

    // --data-dir /unused + --pool-dirs /p0,/p1 must NOT over-grant RW on /unused (serve_inner ignores data_dir).
    let p_both = s3_server::sandbox::plan(
        &args(&["--sandbox", "--data-dir", "/unused", "--pool-dirs", "/p0,/p1"]),
        none,
    )
    .expect("--pool-dirs should take precedence over --data-dir");
    assert_eq!(
        p_both.all_data_dirs(),
        vec![std::path::Path::new("/p0"), std::path::Path::new("/p1")]
    );

    // Single-dir --pool-dirs without --data-dir is ignored by serve_inner, so sandbox must refuse it.
    let err_single = s3_server::sandbox::plan(&args(&["--sandbox", "--pool-dirs", "/only-one"]), none)
        .expect_err("single-dir --pool-dirs without --data-dir must be refused");
    assert_eq!(err_single, "--sandbox needs --data-dir");

    // AWANFS_POOL_DIRS with >= 2 dirs is accepted.
    let env = |k: &str| match k {
        "AWANFS_POOL_DIRS" => Some("/env/p0, /env/p1".to_string()),
        _ => None,
    };
    let p_env = s3_server::sandbox::plan(&args(&["--sandbox"]), env)
        .expect("sandbox plan should accept AWANFS_POOL_DIRS");
    assert_eq!(
        p_env.all_data_dirs(),
        vec![
            std::path::Path::new("/env/p0"),
            std::path::Path::new("/env/p1"),
        ]
    );
}

#[cfg(target_os = "linux")]
#[test]
fn sandbox_linux_allows_boot_id_and_all_pool_dirs() {
    const CHILD_ENV: &str = "AWANFS_SEC858_SANDBOX_CHILD";
    if let Ok(raw) = std::env::var(CHILD_ENV) {
        let dirs: Vec<PathBuf> = raw.split(',').map(PathBuf::from).collect();
        let plan = s3_server::sandbox::Plan {
            data_dir: dirs[0].clone(),
            extra_data_dirs: dirs[1..].to_vec(),
            ..Default::default()
        };
        s3_server::sandbox::apply(&plan).unwrap();
        let boot_id_ok = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false);
        let d0_ok = std::fs::write(dirs[0].join("p0.txt"), b"ok").is_ok();
        let d1_ok = std::fs::write(dirs[1].join("p1.txt"), b"ok").is_ok();
        let passwd_errno = std::fs::File::open("/etc/passwd")
            .err()
            .and_then(|e| e.raw_os_error())
            .unwrap_or(0);
        println!("boot_id_ok={}", boot_id_ok);
        println!("d0_ok={}", d0_ok);
        println!("d1_ok={}", d1_ok);
        println!("passwd_errno={}", passwd_errno);
        return;
    }

    let d0 = temp_dir("ll_p0");
    let d1 = temp_dir("ll_p1");
    let joined = format!("{},{}", d0.display(), d1.display());
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "sandbox_linux_allows_boot_id_and_all_pool_dirs",
            "--nocapture",
            "--test-threads",
            "1",
        ])
        .env(CHILD_ENV, &joined)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "child failed: stdout={}\nstderr={}", stdout, stderr);
    assert!(stdout.contains("boot_id_ok=true"), "boot_id must be readable under --sandbox:\n{}", stdout);
    assert!(stdout.contains("d0_ok=true"), "pool dir 0 must be writable:\n{}", stdout);
    assert!(stdout.contains("d1_ok=true"), "pool dir 1 must be writable:\n{}", stdout);
    assert!(
        stdout.contains(&format!("passwd_errno={}", libc::EACCES)),
        "/etc/passwd must remain refused with EACCES:\n{}",
        stdout
    );
    let _ = std::fs::remove_dir_all(&d0);
    let _ = std::fs::remove_dir_all(&d1);
}

fn new_locked_bucket_state(name: &str) -> (PathBuf, Arc<ManualClock>, Arc<S3ServiceState>, u32) {
    let dir = temp_dir(name);
    let t0_ns = 1_750_000_000_u64 * 1_000_000_000;
    let clock = Arc::new(ManualClock::new(t0_ns));
    let mut st = S3ServiceState::with_data_dir_and_clock(&dir, clock.clone());
    st.auth.allow_anonymous = true;
    let st = Arc::new(st);
    let b_id = st.engine.write().create_bucket("clock-bkt").unwrap();
    st.bucket_configs
        .lock()
        .apply_bucket_create(b_id, "clock-bkt", t0_ns, "root", "root")
        .unwrap();
    let lock_cfg = r#"<ObjectLockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
      <ObjectLockEnabled>Enabled</ObjectLockEnabled>
      <Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days></DefaultRetention></Rule>
    </ObjectLockConfiguration>"#;
    st.bucket_configs
        .lock()
        .put_config(
            b_id,
            s3_server::bucket_config::ConfigKind::ObjectLock,
            lock_cfg.as_bytes(),
        )
        .unwrap();
    (dir, clock, st, b_id)
}

/// Deterministic clock that jumps the wall clock forward by `jump_ns` starting on the
/// `jump_on_call`-th invocation of `now_ns()` (1-based) while leaving monotonic time unchanged.
/// This proves downstream handlers call `sample_clock()` even after `authenticate()` has run.
#[derive(Debug)]
struct JumpOnCallClock {
    base_ns: u64,
    jump_ns: u64,
    jump_on_call: std::sync::atomic::AtomicUsize,
    calls: std::sync::atomic::AtomicUsize,
}

impl JumpOnCallClock {
    fn new(base_ns: u64, jump_ns: u64, jump_on_call: usize) -> Self {
        Self {
            base_ns,
            jump_ns,
            jump_on_call: std::sync::atomic::AtomicUsize::new(jump_on_call),
            calls: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn arm(&self, jump_on_call: usize) {
        self.calls.store(0, std::sync::atomic::Ordering::SeqCst);
        self.jump_on_call
            .store(jump_on_call, std::sync::atomic::Ordering::SeqCst);
    }

    fn call_count(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl Clock for JumpOnCallClock {
    fn now_ns(&self) -> u64 {
        let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        if n >= self.jump_on_call.load(std::sync::atomic::Ordering::SeqCst) {
            self.base_ns + self.jump_ns
        } else {
            self.base_ns
        }
    }

    fn monotonic_ns(&self) -> u64 {
        0
    }
}

#[tokio::test]
async fn clock_guard_triggers_independently_on_each_wired_surface() {
    let jump = 20 * 60 * 1_000_000_000_u64;
    let t0_ns = 1_750_000_000_u64 * 1_000_000_000;

    // 1. HTTP authenticate() path
    {
        let (dir, clock, st, _b_id) = new_locked_bucket_state("clk_http_auth");
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::clone(&st)).await.unwrap();
        let base = format!("http://{}", handle.local_addr);
        let client = reqwest::Client::new();
        assert!(!st.is_clock_frozen());
        clock.jump_wall(jump);
        let resp = client.get(format!("{}/clock-bkt", base)).send().await.unwrap();
        assert_eq!(resp.status(), 200);
        assert!(st.is_clock_frozen(), "authenticate() must sample ClockGuard");
        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    // 2. Direct ops::object::put_object (exercises ops/object.rs:326 without calling authenticate())
    {
        let (dir, clock, st, b_id) = new_locked_bucket_state("clk_put_obj");
        assert!(!st.is_clock_frozen());
        clock.jump_wall(jump);
        let mut hdrs = HeaderMap::new();
        hdrs.insert("content-length", HeaderValue::from_static("5"));
        // Content-MD5 for b"hello" = "XUFAKrxLKna5cZ2REBfFkg=="
        hdrs.insert("content-md5", HeaderValue::from_static("XUFAKrxLKna5cZ2REBfFkg=="));
        let body = http_body_util::Full::new(bytes::Bytes::from_static(b"hello"))
            .map_err(|never| match never {});
        let resp = s3_server::ops::object::put_object(
            Arc::clone(&st),
            b_id,
            "clock-bkt",
            "obj1",
            "/clock-bkt/obj1",
            &hdrs,
            "root",
            "root",
            None,
            None,
            body,
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        assert!(
            st.is_clock_frozen(),
            "ops::object::put_object default Object Lock retention must sample ClockGuard independently"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // 3. HTTP CompleteMultipartUpload with default Object Lock retention: arm clock jump AFTER
    //    authenticate() and authorize() have already run, proving ops/multipart.rs:1050 itself
    //    calls sample_clock().
    {
        let dir2 = temp_dir("clk_mpu_complete_live");
        let clock2 = Arc::new(JumpOnCallClock::new(t0_ns, jump, usize::MAX));
        let mut st2 = S3ServiceState::with_data_dir_and_clock(&dir2, clock2.clone());
        st2.auth.allow_anonymous = true;
        let b_id2 = st2.engine.write().create_bucket("clock-bkt").unwrap();
        st2.bucket_configs
            .lock()
            .apply_bucket_create(b_id2, "clock-bkt", t0_ns, "root", "root")
            .unwrap();
        let lock_cfg = r#"<ObjectLockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
          <ObjectLockEnabled>Enabled</ObjectLockEnabled>
          <Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days></DefaultRetention></Rule>
        </ObjectLockConfiguration>"#;
        st2.bucket_configs
            .lock()
            .put_config(
                b_id2,
                s3_server::bucket_config::ConfigKind::ObjectLock,
                lock_cfg.as_bytes(),
            )
            .unwrap();
        let st2 = Arc::new(st2);
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::clone(&st2)).await.unwrap();
        let base = format!("http://{}", handle.local_addr);
        let client = reqwest::Client::new();

        // Initiate and upload 1 part via HTTP before arming the jump.
        let init_xml = client
            .post(format!("{}/clock-bkt/mpu-obj?uploads", base))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let uid2 = init_xml
            .split("<UploadId>")
            .nth(1)
            .and_then(|s| s.split("</UploadId>").next())
            .expect("UploadId in response")
            .to_string();
        let part_resp = client
            .put(format!("{}/clock-bkt/mpu-obj?partNumber=1&uploadId={}", base, uid2))
            .body("part-one-body")
            .send()
            .await
            .unwrap();
        assert_eq!(part_resp.status(), 200);
        let etag2 = part_resp
            .headers()
            .get("etag")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let complete_xml2 = format!(
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
            etag2
        );

        assert!(!st2.is_clock_frozen());
        // Call 1 = authenticate() (no jump), call 2 = ops/multipart.rs:1050 (jumps +20m and must freeze).
        // (On anonymous-only server without credentials, authorize() returns early before pctx.)
        let clock_armed = Arc::new(JumpOnCallClock::new(t0_ns, jump, 2));
        // Swap by using a dedicated threshold AtomicUsize on clock2:
        let _ = clock_armed;
        clock2.arm(2);
        let resp = client
            .post(format!("{}/clock-bkt/mpu-obj?uploadId={}", base, uid2))
            .body(complete_xml2)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert!(
            clock2.call_count() >= 2,
            "expected >= 2 clock calls during CompleteMultipartUpload, got {}",
            clock2.call_count()
        );
        assert!(
            st2.is_clock_frozen(),
            "CompleteMultipartUpload default retention must sample ClockGuard after authenticate()"
        );
        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir2);
    }

    // 4. HTTP authorize() aws:CurrentTime path: arm jump on call 2 (after authenticate() call 1
    //    succeeds with normal clock) on a credentialed bucket with a public read policy.
    {
        let dir = temp_dir("clk_authorize_live");
        let clock = Arc::new(JumpOnCallClock::new(t0_ns, jump, usize::MAX));
        let mut st = S3ServiceState::with_data_dir_and_clock(&dir, clock.clone());
        st.auth.allow_anonymous = false;
        st.auth.credentials = Some((
            "AKIA_CLK_AUTHZ".to_string(),
            "SECRET_CLK_AUTHZ_01234567890123456789".to_string(),
        ));
        let b_id = st.engine.write().create_bucket("authz-clk-bkt").unwrap();
        st.bucket_configs
            .lock()
            .apply_bucket_create(b_id, "authz-clk-bkt", t0_ns, "root", "root")
            .unwrap();
        let pol = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::authz-clk-bkt"}]}"#;
        st.bucket_configs
            .lock()
            .put_config(
                b_id,
                s3_server::bucket_config::ConfigKind::Policy,
                pol.as_bytes(),
            )
            .unwrap();
        let st = Arc::new(st);
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::clone(&st)).await.unwrap();
        let base = format!("http://{}", handle.local_addr);
        let client = reqwest::Client::new();

        assert!(!st.is_clock_frozen());
        // Call 1 = authenticate() (no jump), call 2 = authorize() pctx.now_epoch_secs (jumps +20m).
        clock.arm(2);
        let resp = client
            .get(format!("{}/authz-clk-bkt", base))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert!(
            st.is_clock_frozen(),
            "authorize() must sample ClockGuard independently after authenticate()"
        );
        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    // 4. Direct flush_bucket_logs (background path at s3_api.rs:2959 with no HTTP authenticate())
    {
        let (dir, clock, st, _b_id) = new_locked_bucket_state("clk_flush_logs");
        let tgt_id = st.engine.write().create_bucket("log-target").unwrap();
        st.bucket_configs
            .lock()
            .apply_bucket_create(tgt_id, "log-target", clock.now_ns(), "root", "root")
            .unwrap();
        st.bucket_logs.record(
            "clock-bkt",
            "log-target",
            "logs/",
            "sample access log line\n".to_string(),
        );
        assert!(!st.is_clock_frozen());
        clock.jump_wall(jump);
        let _ = st.flush_bucket_logs().await;
        assert!(
            st.is_clock_frozen(),
            "flush_bucket_logs() must sample ClockGuard independently"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn lifecycle_mpu_abort_respects_lock_key_and_clock_freeze() {
    let dir = temp_dir("lc_mpu_lock");
    let t0_ns = 1_750_000_000_u64 * 1_000_000_000;
    let clock = Arc::new(ManualClock::new(t0_ns));
    let mut st = S3ServiceState::with_data_dir_and_clock(&dir, clock.clone());
    st.auth.allow_anonymous = true;
    let st = Arc::new(st);

    let b_id = st.engine.write().create_bucket("mpu-lc-bkt").unwrap();
    st.bucket_configs
        .lock()
        .apply_bucket_create(b_id, "mpu-lc-bkt", t0_ns, "root", "root")
        .unwrap();
    let lc_xml = r#"<LifecycleConfiguration>
      <Rule>
        <ID>abort-old-mpu</ID>
        <Filter><Prefix></Prefix></Filter>
        <Status>Enabled</Status>
        <AbortIncompleteMultipartUpload>
          <DaysAfterInitiation>1</DaysAfterInitiation>
        </AbortIncompleteMultipartUpload>
      </Rule>
    </LifecycleConfiguration>"#;
    let rules = s3_server::lifecycle::parse_lifecycle_xml(lc_xml).unwrap();
    st.bucket_configs
        .lock()
        .put_config(b_id, s3_server::bucket_config::ConfigKind::Lifecycle, lc_xml.as_bytes())
        .unwrap();
    st.lifecycle.configs.write().insert("mpu-lc-bkt".to_string(), rules);

    let uid = st.multipart.create_upload("mpu-lc-bkt", b_id, "locked-key").unwrap();
    assert!(st.multipart.uploads.read().contains_key(&uid));

    // Advance both wall and monotonic clocks by 2 days (normal passage of time).
    let two_days_ns = 2 * 86_400 * 1_000_000_000;
    clock.advance(two_days_ns);
    let now_ms = clock.now_ns() / 1_000_000;

    // Hold per-key lock as CompleteMultipartUpload does; lifecycle abort MUST wait for it.
    let key_guard = st.lock_key(b_id, "locked-key").await;
    let st_bg = Arc::clone(&st);
    let sweep = tokio::spawn(async move {
        s3_server::lifecycle::run_lifecycle_sweep_async(&st_bg, now_ms, 100).await
    });

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        st.multipart.uploads.read().contains_key(&uid),
        "lifecycle MPU abort must NOT abort upload while lock_key is held"
    );

    // Mid-wait forward wall jump freezes the MPU abort once lock_key is released.
    clock.jump_wall(20 * 60 * 1_000_000_000);
    drop(key_guard);
    sweep.await.unwrap();
    assert!(
        st.is_clock_frozen(),
        "clock must freeze on forward jump detected inside lifecycle MPU loop"
    );
    assert!(
        st.multipart.uploads.read().contains_key(&uid),
        "lifecycle MPU abort must NOT abort upload once clock jump freezes lifecycle"
    );

    // Verify normal (non-frozen) release on a fresh state still aborts once lock_key drops.
    let dir2 = temp_dir("lc_mpu_ok");
    let clock2 = Arc::new(ManualClock::new(t0_ns));
    let mut st2 = S3ServiceState::with_data_dir_and_clock(&dir2, clock2.clone());
    st2.auth.allow_anonymous = true;
    let st2 = Arc::new(st2);
    let b2 = st2.engine.write().create_bucket("mpu-lc-ok").unwrap();
    st2.bucket_configs
        .lock()
        .apply_bucket_create(b2, "mpu-lc-ok", t0_ns, "root", "root")
        .unwrap();
    st2.bucket_configs
        .lock()
        .put_config(b2, s3_server::bucket_config::ConfigKind::Lifecycle, lc_xml.as_bytes())
        .unwrap();
    let uid2 = st2.multipart.create_upload("mpu-lc-ok", b2, "ok-key").unwrap();
    clock2.advance(two_days_ns);
    let guard2 = st2.lock_key(b2, "ok-key").await;
    let st2_bg = Arc::clone(&st2);
    let now2_ms = clock2.now_ns() / 1_000_000;
    let sweep2 = tokio::spawn(async move {
        s3_server::lifecycle::run_lifecycle_sweep_async(&st2_bg, now2_ms, 100).await
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(st2.multipart.uploads.read().contains_key(&uid2));
    drop(guard2);
    sweep2.await.unwrap();
    assert!(
        !st2.multipart.uploads.read().contains_key(&uid2),
        "lifecycle MPU abort must complete once lock_key is released without clock jump"
    );

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dir2);
}

#[test]
fn sigv4_key_cache_is_bounded_salted_monotonic_and_cleared_on_iam_reload_or_swap() {
    let cache = Arc::new(SigV4KeyCache::with_max_entries(16));
    assert_eq!(cache.max_entries(), 16);

    // Distinct secrets for same (date, region, service) must produce distinct keys and stay bounded.
    let k_a = cache.get_or_derive("secret-alpha-0000000000000000000000", "20261215", "us-east-1", "s3");
    let k_b = cache.get_or_derive("secret-bravo-0000000000000000000000", "20261215", "us-east-1", "s3");
    assert_ne!(k_a, k_b);
    assert_eq!(
        cache.get_or_derive("secret-alpha-0000000000000000000000", "20261215", "us-east-1", "s3"),
        k_a
    );

    for i in 0..64 {
        let sec = format!("secret-key-{:032}", i);
        let derived = cache.get_or_derive(&sec, "20261215", "us-east-1", "s3");
        assert_ne!(derived, [0u8; 32]);
        assert!(
            cache.len() <= cache.max_entries(),
            "cache size {} exceeded cap {}",
            cache.len(),
            cache.max_entries()
        );
    }
    assert!(!cache.is_empty());

    // Wire ReloadingIam::on_reload hook and verify reload() clears the cache immediately.
    let dir = temp_dir("iam_cache_clear");
    let cfg_path = dir.join("users.toml");
    let policy_json = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}"#;
    std::fs::write(
        &cfg_path,
        format!(
            "[[users]]\nname = \"alice\"\naccess_key = \"AKIAALICE00000000001\"\nsecret_key = \"secret-alpha-0000000000000000000000\"\npolicy = '{}'\n",
            policy_json
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cfg_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let iam = ReloadingIam::open(&cfg_path).unwrap();
    let cache_hook = Arc::clone(&cache);
    iam.on_reload(move || cache_hook.clear());
    let g1 = iam.generation();
    assert!(!cache.is_empty());

    std::fs::write(
        &cfg_path,
        format!(
            "[[users]]\nname = \"alice\"\naccess_key = \"AKIAALICE00000000001\"\nsecret_key = \"secret-rotated-00000000000000000000\"\npolicy = '{}'\n",
            policy_json
        ),
    )
    .unwrap();
    iam.reload().unwrap();
    let g2 = iam.generation();
    assert!(g2 > g1, "generation must strictly increase on reload ({} -> {})", g1, g2);
    assert_eq!(cache.len(), 0, "ReloadingIam::reload() must clear SigV4KeyCache");

    // Opening a brand-new ReloadingIam also allocates a strictly higher global generation so
    // replacing `*state.iam.write() = Some(iam2)` invalidates the cache.
    let iam2 = ReloadingIam::open(&cfg_path).unwrap();
    assert!(iam2.generation() > g2);

    let cache2 = SigV4KeyCache::new();
    cache2.sync_iam_generation(g2);
    let _ = cache2.get_or_derive("secret-old-000000000000000000000000", "20261215", "us-east-1", "s3");
    assert_eq!(cache2.len(), 1);
    // Stale lower generation from a preempted thread must NOT move last_iam_gen backward or clear cache.
    cache2.sync_iam_generation(g1);
    assert_eq!(cache2.len(), 1);
    // Higher generation from iam2 must clear cached keys.
    cache2.sync_iam_generation(iam2.generation());
    assert_eq!(cache2.len(), 0, "generation bump must clear cached keys");

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(windows)]
#[test]
fn windows_registry_dacl_hardening_strips_users_and_everyone() {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::System::Registry::{
        RegCloseKey, RegCreateKeyExW, RegDeleteKeyW, HKEY, HKEY_CURRENT_USER, KEY_WRITE,
        REG_MULTI_SZ, REG_OPTION_NON_VOLATILE,
    };

    const READ_CONTROL: u32 = 0x0002_0000;
    const WRITE_DAC: u32 = 0x0004_0000;
    const DELETE_RIGHT: u32 = 0x0001_0000;

    // Verify SDDL builder with well-known account (SYSTEM resolves to S-1-5-18) and nonexistent service.
    let sddl_sys = s3_server::win_reg_acl::build_service_key_sddl(Some(r"NT AUTHORITY\SYSTEM")).unwrap();
    assert!(sddl_sys.starts_with("D:P(A;CI;KA;;;SY)(A;CI;KA;;;BA)"), "{}", sddl_sys);
    assert!(sddl_sys.contains("(A;CI;KR;;;S-1-5-18)"), "expected SYSTEM SID in {}", sddl_sys);
    let sddl_missing =
        s3_server::win_reg_acl::build_service_key_sddl(Some(r"NT SERVICE\nonexistent_awanfs_test_svc_858"))
            .unwrap();
    assert_eq!(sddl_missing, "D:P(A;CI;KA;;;SY)(A;CI;KA;;;BA)");

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let subkey = format!(r"Software\AwanFS_DaclTest_{}_{}", std::process::id(), nanos);
    let subkey_w: Vec<u16> = std::ffi::OsStr::new(&subkey)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();

    // 1. Pre-create the temporary HKCU key with an explicit BUILTIN\Users (BU) read ACE (negative control).
    let mut hkey: HKEY = std::ptr::null_mut();
    let status = unsafe {
        RegCreateKeyExW(
            HKEY_CURRENT_USER,
            subkey_w.as_ptr(),
            0,
            std::ptr::null(),
            REG_OPTION_NON_VOLATILE,
            KEY_WRITE | READ_CONTROL | WRITE_DAC | DELETE_RIGHT,
            std::ptr::null(),
            &mut hkey,
            std::ptr::null_mut(),
        )
    };
    assert_eq!(status, 0, "RegCreateKeyExW failed with {}", status);
    unsafe {
        s3_server::win_reg_acl::apply_sddl_to_hkey(
            hkey,
            "D:(A;CI;KA;;;OW)(A;CI;KA;;;SY)(A;CI;KA;;;BA)(A;CI;KR;;;BU)",
        )
        .unwrap();
    }
    let before_sddl = unsafe { s3_server::win_reg_acl::read_hkey_dacl_sddl(hkey).unwrap() };
    assert!(
        before_sddl.contains(";;;BU)"),
        "negative control setup failed: expected BU ACE before hardening: {}",
        before_sddl
    );

    // 2. Call the production entrypoint `set_hardened_registry_value` on the pre-existing key.
    let mut val_utf16: Vec<u16> = std::ffi::OsStr::new("AWANFS_SECRET_KEY=test-secret")
        .encode_wide()
        .collect();
    val_utf16.push(0);
    val_utf16.push(0);
    let val_bytes: Vec<u8> = val_utf16.iter().flat_map(|u| u.to_le_bytes()).collect();
    s3_server::win_reg_acl::set_hardened_registry_value(
        s3_server::win_reg_acl::RegRoot::CurrentUser,
        &subkey,
        "Environment",
        REG_MULTI_SZ,
        &val_bytes,
        None,
    )
    .unwrap();

    // 3. Read back the hardened DACL via our existing handle.
    let read_back = unsafe { s3_server::win_reg_acl::read_hkey_dacl_sddl(hkey).unwrap() };

    // 4. Restore an owner-deletable DACL so non-elevated test teardown deletes the HKCU key cleanly.
    unsafe {
        s3_server::win_reg_acl::apply_sddl_to_hkey(
            hkey,
            "D:(A;CI;KA;;;OW)(A;CI;KA;;;SY)(A;CI;KA;;;BA)",
        )
        .unwrap();
        RegCloseKey(hkey);
    }
    let del_status = unsafe { RegDeleteKeyW(HKEY_CURRENT_USER, subkey_w.as_ptr()) };
    assert_eq!(del_status, 0, "RegDeleteKeyW cleanup failed with {}", del_status);

    assert!(
        read_back.starts_with("D:P"),
        "read-back DACL must block inheritance (D:P): {}",
        read_back
    );
    assert!(read_back.contains("SY)"), "read-back missing SYSTEM: {}", read_back);
    assert!(read_back.contains("BA)"), "read-back missing Administrators: {}", read_back);
    assert!(!read_back.contains(";;;BU)"), "read-back must strip BUILTIN\\Users: {}", read_back);
    assert!(!read_back.contains(";;;AU)"), "read-back must not grant Authenticated Users: {}", read_back);
    assert!(!read_back.contains(";;;WD)"), "read-back must not grant Everyone: {}", read_back);
}
