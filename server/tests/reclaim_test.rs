//! #361: `--reclaim-within`. A deleted needle in a lightly dead volume leaves the volume files
//! once the bound has passed, and not before; the copy still respects `--compaction-rate`; a
//! write in flight holds its volume back; a restart does not reset the bound; the two metrics
//! report what is pending.

use s3_server::clock::ManualClock;
use s3_server::{start_s3_reactor, S3ServiceState};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const SEC: u64 = 1_000_000_000;
const BOUND: Duration = Duration::from_secs(60);
const MARKER: &[u8] = b"#361-erase-me-";

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_reclaim_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A server on `dir` with a test clock and `--reclaim-within 60s`.
async fn start(dir: &Path, clock: Arc<ManualClock>) -> (Arc<S3ServiceState>, String, s3_server::ServerHandle) {
    let state = Arc::new(S3ServiceState::with_data_dir_and_clock(dir, clock));
    state.set_reclaim_within(BOUND);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    (state, url, handle)
}

fn filler(len: usize) -> Vec<u8> {
    (0..len).map(|i| b'a' + (i % 23) as u8).collect()
}

fn secret() -> Vec<u8> {
    MARKER.repeat(64)
}

/// Whether any file under `dir` holds the marker.
fn on_disk(dir: &Path) -> bool {
    fn walk(d: &Path, found: &mut bool) {
        for e in std::fs::read_dir(d).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, found);
            } else if let Ok(bytes) = std::fs::read(&p) {
                if bytes.windows(MARKER.len()).any(|w| w == MARKER) {
                    *found = true;
                }
            }
        }
    }
    let mut found = false;
    walk(dir, &mut found);
    found
}

async fn metric(c: &reqwest::Client, url: &str, name: &str) -> u64 {
    let text = c.get(format!("{}/_awanfs/metrics", url)).send().await.unwrap().text().await.unwrap();
    text.lines()
        .find(|l| l.starts_with(&format!("{} ", name)))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("{} not in the metrics", name))
}

/// A volume about 1 % dead: 100 KiB kept, a 0.9 KiB secret deleted.
async fn one_percent_dead(c: &reqwest::Client, url: &str) {
    assert_eq!(c.put(format!("{}/rbkt", url)).send().await.unwrap().status(), 200);
    assert_eq!(c.put(format!("{}/rbkt/keep", url)).body(filler(100 * 1024)).send().await.unwrap().status(), 200);
    assert_eq!(c.put(format!("{}/rbkt/secret", url)).body(secret()).send().await.unwrap().status(), 200);
}

#[tokio::test]
async fn a_deleted_needle_leaves_the_disk_after_the_bound_and_not_before() {
    let dir = temp_dir("bound");
    let clock = Arc::new(ManualClock::new(1_000 * SEC));
    let (state, url, _h) = start(&dir, Arc::clone(&clock)).await;
    let c = reqwest::Client::new();
    one_percent_dead(&c, &url).await;
    assert!(state.reclaim_once().await.unwrap().is_none(), "nothing is dead yet");
    assert!(on_disk(&dir));
    assert_eq!(c.delete(format!("{}/rbkt/secret", url)).send().await.unwrap().status(), 204);
    let volumes = state.volume_ids();

    // Before the bound: the volume (about 1 % dead, below the 20 % ratio) is left alone.
    clock.advance(30 * SEC);
    assert!(state.reclaim_once().await.unwrap().is_none());
    assert!(state.auto_compact_once(0.20, 0).await.unwrap().is_none(), "below 20 %, nothing changes early");
    assert_eq!(state.volume_ids(), volumes);
    assert!(on_disk(&dir), "the deleted bytes are still in the volume before the bound");
    assert!(metric(&c, &url, "awanfs_bytes_pending_reclaim").await >= secret().len() as u64);
    assert_eq!(metric(&c, &url, "awanfs_oldest_pending_reclaim_seconds").await, 30);

    // After the bound: one pass removes them.
    clock.advance(31 * SEC);
    let r = state.auto_compact_once(0.20, 0).await.unwrap().expect("the bound has passed");
    assert!(!r.busy, "{:?}", r);
    assert!(!on_disk(&dir), "the deleted needle's bytes are gone from every file");
    assert_eq!(c.get(format!("{}/rbkt/keep", url)).send().await.unwrap().bytes().await.unwrap().to_vec(), filler(100 * 1024));
    assert_eq!(c.get(format!("{}/rbkt/secret", url)).send().await.unwrap().status(), 404);
    assert_eq!(metric(&c, &url, "awanfs_bytes_pending_reclaim").await, 0);
    assert_eq!(metric(&c, &url, "awanfs_oldest_pending_reclaim_seconds").await, 0);
    assert!(state.reclaim_once().await.unwrap().is_none(), "nothing left to do");
}

#[tokio::test]
async fn an_overwritten_version_leaves_the_disk_too() {
    let dir = temp_dir("overwrite");
    let clock = Arc::new(ManualClock::new(1_000 * SEC));
    let (state, url, _h) = start(&dir, Arc::clone(&clock)).await;
    let c = reqwest::Client::new();
    one_percent_dead(&c, &url).await;
    assert!(state.reclaim_once().await.unwrap().is_none());
    assert_eq!(c.put(format!("{}/rbkt/secret", url)).body(filler(900)).send().await.unwrap().status(), 200);
    clock.advance(61 * SEC);
    assert!(state.reclaim_once().await.unwrap().is_some());
    assert!(!on_disk(&dir), "the overwritten bytes are gone");
}

#[tokio::test]
async fn the_reclaim_copy_keeps_to_the_compaction_rate() {
    let dir = temp_dir("rate");
    let clock = Arc::new(ManualClock::new(1_000 * SEC));
    let (state, url, _h) = start(&dir, Arc::clone(&clock)).await;
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("{}/rbkt", url)).send().await.unwrap().status(), 200);
    assert_eq!(c.put(format!("{}/rbkt/keep", url)).body(filler(1024 * 1024)).send().await.unwrap().status(), 200);
    assert_eq!(c.put(format!("{}/rbkt/secret", url)).body(secret()).send().await.unwrap().status(), 200);
    assert!(state.reclaim_once().await.unwrap().is_none());
    assert_eq!(c.delete(format!("{}/rbkt/secret", url)).send().await.unwrap().status(), 204);
    let rate: u64 = 256 * 1024;
    state.compaction_rate.store(rate, Ordering::Relaxed);
    clock.advance(61 * SEC);
    let t0 = Instant::now();
    let r = state.reclaim_once().await.unwrap().expect("due");
    let elapsed = t0.elapsed().as_secs_f64();
    assert!(r.bytes_copied > 0, "{:?}", r);
    // The throttle allows one second of burst, then `rate` bytes per second.
    assert!(r.bytes_copied as f64 <= rate as f64 * (elapsed + 1.0), "{} bytes in {:.2} s at {} B/s", r.bytes_copied, elapsed, rate);
    assert!(!on_disk(&dir));
}

#[tokio::test]
async fn a_restart_does_not_reset_the_bound() {
    let dir = temp_dir("restart");
    let clock = Arc::new(ManualClock::new(1_000 * SEC));
    {
        let (state, url, h) = start(&dir, Arc::clone(&clock)).await;
        let c = reqwest::Client::new();
        one_percent_dead(&c, &url).await;
        assert_eq!(c.delete(format!("{}/rbkt/secret", url)).send().await.unwrap().status(), 204);
        clock.advance(59 * SEC);
        h.shutdown();
        drop(state);
    }
    // The age of the deletion is not stored, so after the restart it counts as due: the first
    // pass removes it, whatever the clock says.
    let (state, url, _h) = start(&dir, Arc::clone(&clock)).await;
    assert!(on_disk(&dir));
    let r = state.reclaim_once().await.unwrap().expect("dead bytes found at start are due");
    assert!(!r.busy, "{:?}", r);
    assert!(!on_disk(&dir), "the bound holds across the restart");
    let c = reqwest::Client::new();
    assert_eq!(c.get(format!("{}/rbkt/keep", url)).send().await.unwrap().bytes().await.unwrap().to_vec(), filler(100 * 1024));
}

#[tokio::test]
async fn without_the_flag_nothing_changes() {
    let dir = temp_dir("off");
    let clock = Arc::new(ManualClock::new(1_000 * SEC));
    let state = Arc::new(S3ServiceState::with_data_dir_and_clock(&dir, Arc::clone(&clock) as _));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let h = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", h.local_addr);
    let c = reqwest::Client::new();
    one_percent_dead(&c, &url).await;
    assert_eq!(c.delete(format!("{}/rbkt/secret", url)).send().await.unwrap().status(), 204);
    clock.advance(365 * 86_400 * SEC);
    assert!(state.reclaim_once().await.unwrap().is_none());
    assert!(state.auto_compact_once(0.20, 0).await.unwrap().is_none());
    assert!(on_disk(&dir), "without --reclaim-within, a lightly dead volume keeps its bytes");
    assert_eq!(metric(&c, &url, "awanfs_oldest_pending_reclaim_seconds").await, 0);
}
