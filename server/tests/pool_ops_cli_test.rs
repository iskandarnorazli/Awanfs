//! Issue #864 (P1-06, P1-13, P1-16):
//! - `.ec` shard background scrubbing & corruption detection via `/_awanfs/scrub` and metrics
//! - Multi-drive `awanfs inspect-volume` (positional multi-dir & `--pool-dirs`, JSON + human + lock refusal)
//! - `decode_extents_manifest` path traversal rejection (`P1-13`)
//! - Black-box `CARGO_BIN_EXE_awanfs` tests for `--pool-dirs` and 6 CLI flags:
//!   `--http-port`, `--verify-payloads-at-boot`, `--scrub-mib-per-sec`,
//!   `--per-bucket-metrics`, `--body-idle-timeout`, `--region`.

use reqwest::StatusCode;
use s3_server::clock::{Clock, ManualClock};
use s3_server::multipart::{decode_extents_manifest, ManifestError};
use s3_server::pool::PoolConfig;
use s3_server::{start_s3_reactor, OpenLimits, S3ServiceState};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "awanfs_b2_{}_{}_{}_{}",
        name,
        std::process::id(),
        nanos,
        n
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn temp_pool_dirs(name: &str, count: usize) -> Vec<PathBuf> {
    let base = temp_dir(name);
    (0..count)
        .map(|i| {
            let d = base.join(format!("drive_{}", i));
            std::fs::create_dir_all(&d).unwrap();
            d
        })
        .collect()
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    format!("{:x}", h.finalize())
}

fn make_payload(len: usize, seed: u8) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    for (i, b) in buf.iter_mut().enumerate() {
        *b = ((i.wrapping_mul(41) ^ (i >> 6) ^ (seed as usize).wrapping_mul(19)) & 0xff) as u8;
    }
    buf
}

struct ChildGuard {
    child: Option<Child>,
    stderr_path: PathBuf,
}

impl ChildGuard {
    fn stop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    fn stderr_contents(&mut self) -> String {
        self.stop();
        std::fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

fn spawn_awanfs(args: &[String], envs: &[(&str, &str)]) -> (ChildGuard, PathBuf) {
    let logs = temp_dir("proc_logs");
    let out_path = logs.join("stdout.log");
    let err_path = logs.join("stderr.log");
    let out_file = std::fs::File::create(&out_path).unwrap();
    let err_file = std::fs::File::create(&err_path).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    cmd.args(args)
        .env("AWANFS_ACCESS_KEY", "testadmin")
        .env("AWANFS_SECRET_KEY", "testsecret1234567890")
        .stdout(Stdio::from(out_file))
        .stderr(Stdio::from(err_file));
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let child = cmd.spawn().expect("spawn awanfs binary");
    (
        ChildGuard {
            child: Some(child),
            stderr_path: err_path.clone(),
        },
        err_path,
    )
}

async fn wait_ready(url: &str, guard: &mut ChildGuard) {
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(resp) = client.get(format!("{}/_awanfs/health/ready", url)).send().await {
            if resp.status() == StatusCode::OK {
                return;
            }
        }
        if Instant::now() >= deadline {
            let stderr = guard.stderr_contents();
            panic!("server at {} did not become ready within 15s; stderr:\n{}", url, stderr);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn run_cli(args: &[&str]) -> (Option<i32>, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_awanfs"))
        .args(args)
        .env("AWANFS_LOG", "off")
        .output()
        .expect("run awanfs cli");
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

#[test]
fn decode_extents_manifest_rejects_path_traversal_and_unsafe_segments() {
    let staging = temp_dir("staging_traversal");
    let md5 = "0123456789abcdef0123456789abcdef";

    // Positive control: a valid relative `<upload_id>/part_00001` path parses cleanly.
    let valid = format!("AWNMPU1\n1024\n1024\t1024\t0\t{}\tupload_abc123/part_00001\n", md5);
    let (total, extents) = decode_extents_manifest(&staging, valid.as_bytes()).expect("valid manifest must decode");
    assert_eq!(total, 1024);
    assert_eq!(extents.len(), 1);
    assert_eq!(
        extents[0].staged_path.as_deref(),
        Some(staging.join("upload_abc123").join("part_00001").as_path())
    );

    // Negative controls: traversal, absolute/drive paths, backslashes, empty segments, dot segments.
    let malicious_paths = [
        "../outside/secret",
        "upload_1/../../etc/passwd",
        "/etc/passwd",
        "upload_1//part_00001",
        "./part_00001",
        "upload_1\\..\\secret",
        "C:/Windows/win.ini",
        "C:relative/file",
        "upload_1/part_00001/",
    ];
    for bad in malicious_paths {
        let raw = format!("AWNMPU1\n1024\n1024\t1024\t0\t{}\t{}\n", md5, bad);
        let err = decode_extents_manifest(&staging, raw.as_bytes())
            .expect_err(&format!("malicious staged path {:?} must be rejected", bad));
        assert_eq!(
            err,
            ManifestError::Malformed,
            "malicious staged path {:?} must return ManifestError::Malformed",
            bad
        );
    }
}

#[tokio::test]
async fn pool_scrub_detects_corrupt_and_missing_ec_shards_via_http_and_metrics() {
    let dirs = temp_pool_dirs("ec_scrub", 4);
    let cfg = PoolConfig::new(dirs.clone())
        .unwrap()
        .with_erasure_threshold(64 * 1024)
        .with_stripe_data_size(32 * 1024);
    let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let state = Arc::new(S3ServiceState::try_with_pool_config(cfg, clock, OpenLimits::default()).unwrap());
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/scrub-ec", url)).send().await.unwrap().status(), StatusCode::OK);
    let payload = make_payload(128 * 1024, 77);
    assert_eq!(
        c.put(format!("{}/scrub-ec/large.bin", url))
            .body(payload)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Clean pass first: all 4 `.ec` shards + needles must verify good with 0 bad.
    let clean = state.scrub_pass();
    assert_eq!(clean.bad, 0, "clean pool scrub must report 0 bad: {:?}", clean);
    assert!(clean.checked >= 5, "scrub must check needles + 4 .ec shards, checked={}", clean.checked);

    // Bit-rot one `.ec` shard payload byte on Drive 1 (past the 30-byte header + 8-byte stripe prefix).
    let ec_dir = dirs[1].join("ec");
    let shard_path = std::fs::read_dir(&ec_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| p.extension().and_then(|s| s.to_str()) == Some("ec"))
        .expect("expected .ec shard on drive 1");
    {
        let mut f = std::fs::OpenOptions::new().read(true).write(true).open(&shard_path).unwrap();
        f.seek(SeekFrom::Start(64)).unwrap();
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xFF;
        f.seek(SeekFrom::Start(64)).unwrap();
        f.write_all(&byte).unwrap();
        f.sync_all().unwrap();
    }

    // Second pass must detect the corrupt `.ec` shard and expose it via /_awanfs/scrub and /_awanfs/metrics.
    let report = state.scrub_pass();
    assert!(
        report.bad >= 1,
        "pool scrub must detect bit-rot in .ec shard, got {:?}",
        report
    );
    assert!(
        report.bad_needles.iter().any(|b| b.key.contains("ec:") && b.key.contains("large.bin")),
        "bad_needles should identify corrupt EC shard for large.bin, got {:?}",
        report.bad_needles
    );
    assert!(state.scrub.corrupt_needles_total() >= 1);

    let scrub_text = c
        .get(format!("{}/_awanfs/scrub", url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let scrub_json: Value = serde_json::from_str(&scrub_text).unwrap();
    assert!(scrub_json["bad"].as_u64().unwrap_or(0) >= 1);

    let metrics = c
        .get(format!("{}/_awanfs/metrics", url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains("awanfs_corrupt_needles_total 1")
            || metrics
                .lines()
                .any(|l| l.starts_with("awanfs_corrupt_needles_total ") && !l.ends_with(" 0")),
        "metrics must report non-zero awanfs_corrupt_needles_total:\n{}",
        metrics
    );

    handle.shutdown();
}

#[tokio::test]
async fn black_box_pool_dirs_server_and_multi_drive_inspect_volume() {
    let dirs = temp_pool_dirs("cli_pool_e2e", 4);
    let pool_arg = dirs
        .iter()
        .map(|d| d.to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join(",");
    let port = free_port();
    let url = format!("http://127.0.0.1:{}", port);

    let (mut guard, _) = spawn_awanfs(
        &[
            "--port".into(),
            port.to_string(),
            "--pool-dirs".into(),
            pool_arg.clone(),
            "--allow-anonymous".into(),
        ],
        &[],
    );
    wait_ready(&url, &mut guard).await;

    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("{}/cli-pool", url)).send().await.unwrap().status(), StatusCode::OK);
    let small = make_payload(16 * 1024, 5);
    let big = make_payload(5 * 1024 * 1024 + 64 * 1024, 9);
    let small_h = sha256_hex(&small);
    let big_h = sha256_hex(&big);
    assert_eq!(c.put(format!("{}/cli-pool/s.bin", url)).body(small).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/cli-pool/b.bin", url)).body(big).send().await.unwrap().status(), StatusCode::OK);

    // While server is running, multi-drive inspect-volume MUST refuse because `.awanfs.lock` is held.
    let (code_locked, _, err_locked) = run_cli(&["inspect-volume", "--pool-dirs", &pool_arg, "--json"]);
    assert_eq!(code_locked, Some(1), "inspect-volume while server holds lock must exit 1");
    assert!(
        err_locked.contains("lock") || err_locked.contains("running") || err_locked.contains("inspect-volume failed"),
        "expected lock refusal stderr, got: {}",
        err_locked
    );

    // Stop server and run multi-drive inspect-volume (--pool-dirs --json AND positional multi-dir human).
    guard.stop();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (code_json, out_json, err_json) = run_cli(&["inspect-volume", "--pool-dirs", &pool_arg, "--json"]);
    assert_eq!(code_json, Some(0), "inspect-volume --pool-dirs --json failed: {}", err_json);
    let parsed: Value = serde_json::from_str(&out_json).expect("valid pool inspect JSON");
    assert_eq!(parsed["drives"].as_array().map(|a| a.len()), Some(4));
    assert!(parsed["ec_shards_total"].as_u64().unwrap_or(0) >= 4, "expected >=4 .ec shards: {}", out_json);
    assert!(parsed["totals"]["volume_count"].as_u64().unwrap_or(0) >= 4);

    let pos_args: Vec<String> = std::iter::once("inspect-volume".to_string())
        .chain(dirs.iter().map(|d| d.to_string_lossy().into_owned()))
        .collect();
    let pos_refs: Vec<&str> = pos_args.iter().map(String::as_str).collect();
    let (code_human, out_human, err_human) = run_cli(&pos_refs);
    assert_eq!(code_human, Some(0), "positional multi-dir inspect-volume failed: {}", err_human);
    assert!(out_human.contains("Pool summary:"), "expected Pool summary in output:\n{}", out_human);

    // Restart black-box binary with Drive 0's `.ec` shard deleted (simulating degraded read on restart).
    let d0_ec = dirs[0].join("ec");
    if d0_ec.exists() {
        for e in std::fs::read_dir(&d0_ec).unwrap().flatten() {
            if e.path().extension().and_then(|s| s.to_str()) == Some("ec") {
                std::fs::remove_file(e.path()).unwrap();
            }
        }
    }
    let port2 = free_port();
    let url2 = format!("http://127.0.0.1:{}", port2);
    let (mut guard2, _) = spawn_awanfs(
        &[
            "--port".into(),
            port2.to_string(),
            "--pool-dirs".into(),
            pool_arg,
            "--allow-anonymous".into(),
        ],
        &[],
    );
    wait_ready(&url2, &mut guard2).await;

    let got_s = c.get(format!("{}/cli-pool/s.bin", url2)).send().await.unwrap().bytes().await.unwrap();
    let got_b = c.get(format!("{}/cli-pool/b.bin", url2)).send().await.unwrap().bytes().await.unwrap();
    assert_eq!(sha256_hex(&got_s), small_h);
    assert_eq!(sha256_hex(&got_b), big_h);
    guard2.stop();
}

#[tokio::test]
async fn black_box_cli_flags_region_metrics_scrub_timeout_verify_and_http_port() {
    // 1. Test --region, --per-bucket-metrics, --scrub-mib-per-sec, --body-idle-timeout in one live binary.
    let dir = temp_dir("cli_flags_1");
    let port = free_port();
    let url = format!("http://127.0.0.1:{}", port);
    let (mut guard, _) = spawn_awanfs(
        &[
            "--port".into(),
            port.to_string(),
            "--data-dir".into(),
            dir.to_string_lossy().into_owned(),
            "--allow-anonymous".into(),
            "--region".into(),
            "ap-southeast-1".into(),
            "--per-bucket-metrics".into(),
            "--scrub-mib-per-sec".into(),
            "0".into(),
            "--body-idle-timeout".into(),
            "300ms".into(),
        ],
        &[],
    );
    wait_ready(&url, &mut guard).await;

    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("{}/flag-bucket", url)).send().await.unwrap().status(), StatusCode::OK);
    let loc = c
        .get(format!("{}/flag-bucket?location", url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        loc.contains("ap-southeast-1"),
        "--region ap-southeast-1 must appear in GetBucketLocation, got: {}",
        loc
    );

    assert_eq!(
        c.put(format!("{}/flag-bucket/k1", url))
            .body(vec![b'x'; 8192])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let metrics = c
        .get(format!("{}/_awanfs/metrics", url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains("awanfs_bucket_objects{bucket=\"flag-bucket\"}"),
        "--per-bucket-metrics must expose per-bucket gauge:\n{}",
        metrics
    );

    // --body-idle-timeout 300ms: send partial PUT body and stall; server must answer 408 quickly.
    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    stream
        .write_all(
            b"PUT /flag-bucket/slow-key HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 65536\r\n\r\nhello",
        )
        .unwrap();
    let mut resp_buf = [0u8; 512];
    let n = stream.read(&mut resp_buf).unwrap_or(0);
    let resp_str = String::from_utf8_lossy(&resp_buf[..n]);
    assert!(
        resp_str.contains("408") || resp_str.contains("RequestTimeout"),
        "--body-idle-timeout 300ms should trigger 408 RequestTimeout, got: {:?}",
        resp_str
    );

    // Stop server and test --verify-payloads-at-boot by flipping a payload byte in volume_0001.dat.
    guard.stop();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let vol_path = dir.join("volume_0001.dat");
    assert!(vol_path.exists());
    {
        let mut f = std::fs::OpenOptions::new().read(true).write(true).open(&vol_path).unwrap();
        let len = f.metadata().unwrap().len();
        assert!(len > 4096 + 128);
        f.seek(SeekFrom::Start(4096 + 128)).unwrap();
        let mut b = [0u8; 1];
        f.read_exact(&mut b).unwrap();
        b[0] ^= 0xFF;
        f.seek(SeekFrom::Start(4096 + 128)).unwrap();
        f.write_all(&b).unwrap();
        f.sync_all().unwrap();
    }
    let port_v = free_port();
    let url_v = format!("http://127.0.0.1:{}", port_v);
    let (mut guard_v, _) = spawn_awanfs(
        &[
            "--port".into(),
            port_v.to_string(),
            "--data-dir".into(),
            dir.to_string_lossy().into_owned(),
            "--allow-anonymous".into(),
            "--verify-payloads-at-boot".into(),
        ],
        &[],
    );
    wait_ready(&url_v, &mut guard_v).await;
    // With --verify-payloads-at-boot, the corrupted journaled needle must be rejected at boot (404).
    let status_after_corrupt = c
        .get(format!("{}/flag-bucket/k1", url_v))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(
        status_after_corrupt,
        StatusCode::NOT_FOUND,
        "--verify-payloads-at-boot must drop corrupted needle during boot scan"
    );
    guard_v.stop();

    // 2. Test --http-port alongside TLS (--cert + --key): both HTTPS and HTTP ports serve requests.
    let tls_dir = temp_dir("cli_http_port");
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tls");
    let cert_path = tls_dir.join("cert.pem");
    let key_path = tls_dir.join("key.pem");
    std::fs::copy(fixtures.join("cert.pem"), &cert_path).unwrap();
    std::fs::copy(fixtures.join("key.pem"), &key_path).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let https_port = free_port();
    let http_port = free_port();
    let (mut guard_tls, _) = spawn_awanfs(
        &[
            "--port".into(),
            https_port.to_string(),
            "--http-port".into(),
            http_port.to_string(),
            "--cert".into(),
            cert_path.to_string_lossy().into_owned(),
            "--key".into(),
            key_path.to_string_lossy().into_owned(),
            "--data-dir".into(),
            tls_dir.join("data").to_string_lossy().into_owned(),
            "--allow-anonymous".into(),
        ],
        &[],
    );
    let http_url = format!("http://127.0.0.1:{}", http_port);
    wait_ready(&http_url, &mut guard_tls).await;

    let cert_pem = std::fs::read(&cert_path).unwrap();
    let https_client = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(&cert_pem).unwrap())
        .build()
        .unwrap();
    assert_eq!(
        https_client
            .get(format!("https://localhost:{}/_awanfs/health/ready", https_port))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/dual-port-b", http_url)).send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        https_client
            .head(format!("https://localhost:{}/dual-port-b", https_port))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    guard_tls.stop();

    // Negative controls on invalid flag values (exact stderr).
    let (code_bad_scrub, _, err_bad_scrub) = run_cli(&["--scrub-mib-per-sec", "not-a-number", "--allow-anonymous"]);
    assert_eq!(code_bad_scrub, Some(2));
    assert!(
        err_bad_scrub.contains("--scrub-mib-per-sec must be a non-negative integer"),
        "unexpected stderr: {}",
        err_bad_scrub
    );

    let (code_bad_http, _, err_bad_http) = run_cli(&["--http-port", "99999", "--allow-anonymous"]);
    assert_eq!(code_bad_http, Some(2));
    assert!(
        err_bad_http.contains("--http-port must be a valid TCP port"),
        "unexpected stderr: {}",
        err_bad_http
    );
}
