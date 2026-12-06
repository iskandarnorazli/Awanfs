//! #660: `awanfs status` and `awanfs inspect-volume`.

use reqwest::StatusCode;
use s3_server::{start_s3_reactor, S3ServiceState};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_admin_cli_{}_{}_{}_{}", name, std::process::id(), nanos, n));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn stop(&mut self) {
        if let Some(mut c) = self.0.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

fn run_cli(args: &[&str]) -> (Option<i32>, String, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_awanfs"))
        .args(args)
        .env("AWANFS_LOG", "off")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn awanfs cli");
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s.code();
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("awanfs {:?} did not exit within 20s", args);
        }
        std::thread::sleep(Duration::from_millis(25));
    };
    let out = child.wait_with_output().unwrap();
    (
        status,
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

async fn spawn_server(dir: &Path) -> (ChildGuard, String, PathBuf) {
    let port = free_port();
    let log_dir = temp_dir("logs");
    let out_file = std::fs::File::create(log_dir.join("server.stdout")).unwrap();
    let err_file = std::fs::File::create(log_dir.join("server.stderr")).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_awanfs"))
        .args([
            "--port",
            &port.to_string(),
            "--data-dir",
            dir.to_str().unwrap(),
            "--allow-anonymous",
        ])
        .env("AWANFS_LOG", "off")
        .stdout(Stdio::from(out_file))
        .stderr(Stdio::from(err_file))
        .spawn()
        .expect("spawn awanfs server");
    let guard = ChildGuard::new(child);
    let url = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if let Ok(r) = client.get(format!("{}/_awanfs/health/ready", url)).send().await {
            if r.status() == StatusCode::OK {
                return (guard, url, log_dir);
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("server did not become ready at {}", url);
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileFingerprint {
    len: u64,
    sha256: Option<[u8; 32]>,
    modified: SystemTime,
}

fn snapshot_dir(root: &Path) -> BTreeMap<PathBuf, FileFingerprint> {
    fn walk(base: &Path, cur: &Path, out: &mut BTreeMap<PathBuf, FileFingerprint>) {
        let mut entries: Vec<_> = std::fs::read_dir(cur).unwrap().map(|e| e.unwrap()).collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let path = entry.path();
            let ft = entry.file_type().unwrap();
            if ft.is_dir() {
                walk(base, &path, out);
            } else if ft.is_file() {
                let meta = std::fs::metadata(&path).unwrap();
                let rel = path.strip_prefix(base).unwrap().to_path_buf();
                // On Windows, a held exclusive File::try_lock() prevents reading `.awanfs.lock` bytes.
                let sha256 = match std::fs::read(&path) {
                    Ok(bytes) => Some(Sha256::digest(&bytes).into()),
                    Err(_) if rel == Path::new(".awanfs.lock") => None,
                    Err(e) => panic!("failed to read {}: {}", path.display(), e),
                };
                out.insert(
                    rel,
                    FileFingerprint {
                        len: meta.len(),
                        sha256,
                        modified: meta.modified().unwrap(),
                    },
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn parse_metric(text: &str, name: &str) -> u64 {
    text.lines()
        .find(|l| l.starts_with(&format!("{} ", name)))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("metric {} missing from:\n{}", name, text))
}

#[test]
fn cli_help_documents_status_and_inspect_volume() {
    let (code, stdout, stderr) = run_cli(&["--help"]);
    assert_eq!(code, Some(0), "stderr: {}", stderr);
    assert!(stdout.contains("status"), "help must document status:\n{}", stdout);
    assert!(stdout.contains("inspect-volume"), "help must document inspect-volume:\n{}", stdout);

    let (code, stdout, stderr) = run_cli(&["status", "--help"]);
    assert_eq!(code, Some(0), "status --help stderr: {}", stderr);
    assert!(stdout.contains("--url") && stdout.contains("--json"), "status --help:\n{}", stdout);

    let (code, stdout, stderr) = run_cli(&["inspect-volume", "--help"]);
    assert_eq!(code, Some(0), "inspect-volume --help stderr: {}", stderr);
    assert!(stdout.contains("--json"), "inspect-volume --help:\n{}", stdout);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_on_ready_server_exits_0_and_matches_endpoints() {
    let dir = temp_dir("status_ready");
    let (mut guard, url, log_dir) = spawn_server(&dir).await;

    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("{}/cli-status-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        c.put(format!("{}/cli-status-bkt/obj1", url)).body(vec![b'a'; 2048]).send().await.unwrap().status(),
        StatusCode::OK
    );

    let (code, stdout, stderr) = run_cli(&["status", "--url", &url]);
    assert_eq!(code, Some(0), "expected exit 0, stderr: {}\nstdout: {}", stderr, stdout);
    let lower = stdout.to_lowercase();
    assert!(lower.contains("ready"), "stdout missing ready:\n{}", stdout);
    assert!(stdout.contains(env!("CARGO_PKG_VERSION")), "stdout missing version:\n{}", stdout);
    assert!(lower.contains("uptime"), "stdout missing uptime:\n{}", stdout);
    assert!(lower.contains("scrub"), "stdout missing scrub:\n{}", stdout);
    assert!(lower.contains("volume"), "stdout missing volume:\n{}", stdout);
    assert!(lower.contains("memory"), "stdout missing memory:\n{}", stdout);

    let live_text = c.get(format!("{}/_awanfs/health/live", url)).send().await.unwrap().text().await.unwrap();
    let ready_text = c.get(format!("{}/_awanfs/health/ready", url)).send().await.unwrap().text().await.unwrap();
    let metrics_text = c.get(format!("{}/_awanfs/metrics", url)).send().await.unwrap().text().await.unwrap();
    let scrub_text = c.get(format!("{}/_awanfs/scrub", url)).send().await.unwrap().text().await.unwrap();
    let scrub_json: Value = serde_json::from_str(&scrub_text).unwrap();

    let (code, json_out, stderr) = run_cli(&["status", "--url", &url, "--json"]);
    assert_eq!(code, Some(0), "status --json stderr: {}\nstdout: {}", stderr, json_out);
    let parsed: Value = serde_json::from_str(&json_out).unwrap_or_else(|e| panic!("invalid json ({}): {}", e, json_out));

    assert_eq!(parsed["live"], Value::Bool(live_text.trim() == "live"));
    assert_eq!(parsed["ready"], Value::Bool(ready_text.trim() == "ready"));
    assert_eq!(parsed["version"], Value::String(env!("CARGO_PKG_VERSION").to_string()));
    assert!(parsed["uptime_seconds"].as_f64().is_some_and(|u| u >= 0.0), "uptime: {}", parsed);
    assert_eq!(parsed["scrub"], scrub_json, "scrub JSON must match /_awanfs/scrub");
    assert_eq!(parsed["volumes"]["count"], Value::from(parse_metric(&metrics_text, "awanfs_volumes_open")));
    assert_eq!(parsed["volumes"]["used_bytes"], Value::from(parse_metric(&metrics_text, "awanfs_volume_used_bytes")));
    assert_eq!(parsed["volumes"]["objects_total"], Value::from(parse_metric(&metrics_text, "awanfs_objects_total")));
    assert_eq!(parsed["volumes"]["live_bytes"], Value::from(parse_metric(&metrics_text, "awanfs_bytes_total")));
    assert_eq!(
        parsed["memory"]["budget_bytes"],
        Value::from(parse_metric(&metrics_text, "awanfs_memory_budget_bytes"))
    );

    guard.stop();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&log_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_on_not_ready_server_exits_1_and_prints_reason() {
    let state = Arc::new(S3ServiceState::new());
    state.set_not_ready(Some("recovering volumes"));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);

    let (code, stdout, stderr) = run_cli(&["status", "--url", &url]);
    assert_eq!(code, Some(1), "expected exit 1, stderr: {}\nstdout: {}", stderr, stdout);
    assert!(stdout.contains("not ready"), "stdout missing 'not ready':\n{}", stdout);
    assert!(stdout.contains("recovering volumes"), "stdout missing reason:\n{}", stdout);

    let (code, json_out, stderr) = run_cli(&["status", "--url", &url, "--json"]);
    assert_eq!(code, Some(1), "expected exit 1 for --json, stderr: {}", stderr);
    let parsed: Value = serde_json::from_str(&json_out).unwrap_or_else(|e| panic!("invalid json ({}): {}", e, json_out));
    assert_eq!(parsed["ready"], Value::Bool(false));
    assert!(
        parsed["reason"].as_str().is_some_and(|r| r.contains("recovering volumes")),
        "reason: {}",
        parsed
    );

    handle.shutdown();
}

#[test]
fn status_on_closed_port_exits_2() {
    let port = free_port();
    let url = format!("http://127.0.0.1:{}", port);
    let (code, _stdout, stderr) = run_cli(&["status", "--url", &url]);
    assert_eq!(code, Some(2), "expected exit 2 on closed port, stderr: {}", stderr);
    let lower = stderr.to_lowercase();
    assert!(
        lower.contains("unreachable") || lower.contains("connect") || stderr.contains(&url),
        "stderr should explain connection failure, got: {}",
        stderr
    );
}

#[tokio::test]
async fn inspect_volume_multi_volume_rolled_journal_and_readonly_invariant() {
    let dir = temp_dir("inspect_multi");
    let c = reqwest::Client::new();

    let (pre_objects, pre_live_payload_bytes, pre_volume_used_bytes, pre_dead_bytes, pre_volumes_open) = {
        let state = Arc::new(S3ServiceState::with_data_dir(&dir));
        // Small span so writes roll over across multiple volume_NNNN.dat / .idx files.
        state.set_volume_span(64 * 1024);
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
        let url = format!("http://{}", handle.local_addr);

        assert_eq!(c.put(format!("{}/inspect-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
        for i in 0..24 {
            let payload = vec![b'a' + (i % 26) as u8; 5000 + i * 17];
            assert_eq!(
                c.put(format!("{}/inspect-bkt/key-{}", url, i)).body(payload).send().await.unwrap().status(),
                StatusCode::OK
            );
        }
        // Overwrite 5 objects.
        for i in 0..5 {
            let payload = vec![b'Z'; 4500 + i * 13];
            assert_eq!(
                c.put(format!("{}/inspect-bkt/key-{}", url, i)).body(payload).send().await.unwrap().status(),
                StatusCode::OK
            );
        }
        // Delete 4 objects.
        for i in 5..9 {
            assert_eq!(
                c.delete(format!("{}/inspect-bkt/key-{}", url, i)).send().await.unwrap().status(),
                StatusCode::NO_CONTENT
            );
        }

        let metrics_text = c.get(format!("{}/_awanfs/metrics", url)).send().await.unwrap().text().await.unwrap();
        let objs = parse_metric(&metrics_text, "awanfs_objects_total");
        let live_payload = parse_metric(&metrics_text, "awanfs_bytes_total");
        let vol_committed: u64 = state.volumes.read().values().map(|v| v.committed_end()).sum();
        let dead = parse_metric(&metrics_text, "awanfs_bytes_pending_reclaim");
        let vols = parse_metric(&metrics_text, "awanfs_volumes_open");

        state.sync_all_volumes().unwrap();
        handle.shutdown();
        (objs, live_payload, vol_committed, dead, vols)
    };

    assert!(pre_volumes_open >= 2, "expected rolled volumes >= 2, got {}", pre_volumes_open);
    assert_eq!(pre_objects, 20);
    assert!(pre_dead_bytes > 0);

    let before = snapshot_dir(&dir);

    let (code, stdout, stderr) = run_cli(&["inspect-volume", dir.to_str().unwrap()]);
    assert_eq!(code, Some(0), "inspect-volume failed: stderr={}\nstdout={}", stderr, stdout);
    assert!(stdout.contains("volume_0001.dat"), "stdout:\n{}", stdout);
    assert!(stdout.contains("volume_0002.dat"), "stdout:\n{}", stdout);
    assert!(stdout.to_lowercase().contains("journal"), "stdout missing journal state:\n{}", stdout);
    assert!(stdout.to_lowercase().contains("format"), "stdout missing format version:\n{}", stdout);

    let (code, json_out, stderr) = run_cli(&["inspect-volume", dir.to_str().unwrap(), "--json"]);
    assert_eq!(code, Some(0), "inspect-volume --json failed: stderr={}\nstdout={}", stderr, json_out);
    let parsed: Value = serde_json::from_str(&json_out).unwrap_or_else(|e| panic!("invalid json ({}): {}", e, json_out));

    let vols = parsed["volumes"].as_array().expect("volumes array");
    assert_eq!(vols.len() as u64, pre_volumes_open);
    for v in vols {
        assert_eq!(v["format_version"], Value::from(s3_server::volume::FORMAT_VERSION));
        assert!(v["size_bytes"].as_u64().unwrap() >= 4096);
        assert!(v["needle_count"].as_u64().unwrap() > 0);
        assert_eq!(v["journal_exists"], Value::Bool(true));
        assert!(v["journal_records"].as_u64().unwrap() > 0);
        assert_eq!(v["journal_state"], Value::String("clean".to_string()));
    }

    assert_eq!(parsed["totals"]["volume_count"], Value::from(pre_volumes_open));
    assert_eq!(parsed["totals"]["used_bytes"], Value::from(pre_volume_used_bytes));
    assert_eq!(parsed["totals"]["dead_bytes"], Value::from(pre_dead_bytes));
    assert_eq!(parsed["totals"]["live_payload_bytes"], Value::from(pre_live_payload_bytes));
    assert_eq!(parsed["totals"]["live_needles"], Value::from(pre_objects));
    assert_eq!(parsed["totals"]["needle_count"], Value::from(24 + 5 + 4));
    let expected_live_on_disk = pre_volume_used_bytes - pre_volumes_open * 4096 - pre_dead_bytes;
    assert_eq!(parsed["totals"]["live_bytes"], Value::from(expected_live_on_disk));

    let after = snapshot_dir(&dir);
    assert_eq!(before, after, "inspect-volume modified the data directory (files, hashes, or mtimes changed)");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn inspect_volume_refuses_while_server_runs() {
    let dir = temp_dir("inspect_locked");
    let (mut guard, url, log_dir) = spawn_server(&dir).await;

    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("{}/lock-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        c.put(format!("{}/lock-bkt/k1", url)).body(b"hello".to_vec()).send().await.unwrap().status(),
        StatusCode::OK
    );

    let before = snapshot_dir(&dir);
    let (code, stdout, stderr) = run_cli(&["inspect-volume", dir.to_str().unwrap()]);
    assert_ne!(code, Some(0), "inspect-volume must refuse while server runs; stdout={}", stdout);
    let combined = format!("{}{}", stdout, stderr).to_lowercase();
    assert!(
        combined.contains("lock") || combined.contains("running"),
        "refusal message must explain lock/running server, got stdout={:?} stderr={:?}",
        stdout,
        stderr
    );
    let after = snapshot_dir(&dir);
    assert_eq!(before, after, "refused inspect-volume must write nothing");

    // Once the server stops (even if killed abruptly leaving .awanfs.lock behind), inspect-volume succeeds read-only.
    guard.stop();
    let before_after_stop = snapshot_dir(&dir);
    let (code, stdout, stderr) = run_cli(&["inspect-volume", dir.to_str().unwrap(), "--json"]);
    assert_eq!(code, Some(0), "inspect-volume after stop failed: stderr={}\nstdout={}", stderr, stdout);
    let after_after_stop = snapshot_dir(&dir);
    assert_eq!(before_after_stop, after_after_stop, "inspect-volume modified data dir after kill");

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&log_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspect_volume_reports_torn_journal_without_truncating() {
    let dir = temp_dir("inspect_torn_idx");
    let c = reqwest::Client::new();
    {
        let state = Arc::new(S3ServiceState::with_data_dir(&dir));
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
        let url = format!("http://{}", handle.local_addr);
        assert_eq!(c.put(format!("{}/torn-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
        assert_eq!(
            c.put(format!("{}/torn-bkt/item", url)).body(b"payload".to_vec()).send().await.unwrap().status(),
            StatusCode::OK
        );
        state.sync_all_volumes().unwrap();
        handle.shutdown();
    }

    // Append 11 torn trailing bytes to volume_0001.idx (records are 42 bytes).
    let idx_path = dir.join("volume_0001.idx");
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().append(true).open(&idx_path).unwrap();
        f.write_all(&[0xAA; 11]).unwrap();
        f.sync_all().unwrap();
    }

    let before = snapshot_dir(&dir);
    let (code, json_out, stderr) = run_cli(&["inspect-volume", dir.to_str().unwrap(), "--json"]);
    assert_eq!(code, Some(0), "inspect-volume failed: stderr={}\nstdout={}", stderr, json_out);
    let parsed: Value = serde_json::from_str(&json_out).unwrap();
    let v = &parsed["volumes"][0];
    assert_eq!(v["journal_torn_bytes"], Value::from(11));
    assert_eq!(v["journal_state"], Value::String("torn".to_string()));
    assert_eq!(v["needle_count"], Value::from(1));
    let after = snapshot_dir(&dir);
    assert_eq!(before, after, "inspect-volume must not truncate or alter torn journal");

    let _ = std::fs::remove_dir_all(&dir);
}
