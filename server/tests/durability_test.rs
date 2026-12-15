//! Durability modes (#29): how many syncs each mode makes, and that every acknowledged object
//! survives a killed server in each mode. A kill keeps the page cache, so the kill tests show
//! the acknowledgement path is wired; the sync counts show when the data reaches the disk.

use s3_server::{Durability, VolumeManager};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_durable_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn volume(name: &str, mode: Durability) -> Arc<VolumeManager> {
    let vm = VolumeManager::open_mode(&temp_dir(name), 1, false).unwrap();
    vm.set_durability(mode);
    Arc::new(vm)
}

fn syncs(vm: &VolumeManager) -> u64 {
    vm.work_counters().snapshot().disk_syncs
}

#[test]
fn group_mode_covers_a_batch_of_writes_with_one_sync_of_volume_and_journal() {
    let vm = volume("group", Durability::Group);
    let seqs: Vec<u64> = (0..64).map(|i| vm.write_needle(1, &format!("k{}", i), b"payload", 1, 0, 0).unwrap().seq).collect();
    assert_eq!(syncs(&vm), 0, "writing does not sync");
    let waiters: Vec<_> = seqs
        .into_iter()
        .map(|seq| {
            let vm = Arc::clone(&vm);
            std::thread::spawn(move || vm.make_durable(seq).unwrap())
        })
        .collect();
    for w in waiters {
        w.join().unwrap();
    }
    assert_eq!(syncs(&vm), 2, "64 waiting writers: one volume sync and one journal sync");
    vm.make_durable(64).unwrap();
    assert_eq!(syncs(&vm), 2, "an already durable write does not sync again");

    let seq = vm.write_needle(1, "late", b"x", 1, 0, 0).unwrap().seq;
    vm.make_durable(seq).unwrap();
    assert_eq!(syncs(&vm), 4, "a later write gets its own sync");
}

#[test]
fn strict_mode_syncs_every_write() {
    let vm = volume("strict", Durability::Strict);
    for i in 0..3 {
        let seq = vm.write_needle(1, &format!("k{}", i), b"payload", 1, 0, 0).unwrap().seq;
        vm.make_durable(seq).unwrap();
    }
    assert_eq!(syncs(&vm), 6);
}

#[test]
fn fast_mode_answers_without_a_sync_and_the_flusher_syncs_later() {
    let vm = volume("fast", Durability::Fast);
    for i in 0..3 {
        let seq = vm.write_needle(1, &format!("k{}", i), b"payload", 1, 0, 0).unwrap().seq;
        vm.make_durable(seq).unwrap();
    }
    assert_eq!(syncs(&vm), 0, "no sync on the request path");
    assert!(vm.flush_if_dirty().unwrap());
    assert_eq!(syncs(&vm), 2, "the flusher's sync covers all three writes");
    assert!(!vm.flush_if_dirty().unwrap(), "nothing new: no sync");
    assert_eq!(syncs(&vm), 2);
}

mod kill {
    use reqwest::header::ETAG;
    use reqwest::StatusCode;
    use std::net::TcpListener;
    use std::path::Path;
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};

    /// Fresh connection per request (#706): avoids racing a pooled HTTP/1.1 keep-alive
    /// socket against a server-side idle close when sending sequential PUTs with bodies.
    fn http_client() -> reqwest::Client {
        reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .build()
            .expect("build reqwest client")
    }

    async fn start(dir: &Path, mode: &str) -> (Child, String) {
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let mut child = Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args(["--port", &port.to_string(), "--data-dir", dir.to_str().unwrap(), "--allow-anonymous", "--durability", mode])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn awanfs");
        let url = format!("http://127.0.0.1:{}", port);
        let c = http_client();
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if let Ok(Some(status)) = child.try_wait() {
                panic!("awanfs --durability {} exited before ready: {}", mode, status);
            }
            if c.get(format!("{}/", url)).send().await.is_ok() {
                return (child, url);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ = child.kill();
        let _ = child.wait();
        panic!("awanfs --durability {} did not start", mode);
    }

    async fn acknowledged_objects_survive_a_kill(mode: &str) {
        let dir = super::temp_dir(&format!("kill_{}", mode));
        let c = http_client();
        let (mut child, url) = start(&dir, mode).await;
        assert_eq!(c.put(format!("{}/bkt", url)).send().await.unwrap().status(), StatusCode::OK);
        let mut objects = Vec::new();
        for i in 0..20u32 {
            let body: Vec<u8> = (0..(5000 + i as usize * 311)).map(|j| ((j as u32 * 7 + i) % 251) as u8).collect();
            let res = c.put(format!("{}/bkt/o{}", url, i)).body(body.clone()).send().await.unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            objects.push((format!("o{}", i), body, res.headers().get(ETAG).unwrap().to_str().unwrap().to_string()));
        }
        assert_eq!(c.delete(format!("{}/bkt/o0", url)).send().await.unwrap().status(), StatusCode::NO_CONTENT);
        child.kill().unwrap();
        child.wait().unwrap();

        let (mut child, url) = start(&dir, mode).await;
        assert_eq!(c.get(format!("{}/bkt/o0", url)).send().await.unwrap().status(), StatusCode::NOT_FOUND, "{}: the delete survives", mode);
        for (key, body, etag) in objects.iter().skip(1) {
            let res = c.get(format!("{}/bkt/{}", url, key)).send().await.unwrap();
            assert_eq!(res.status(), StatusCode::OK, "{}: GET {}", mode, key);
            assert_eq!(res.headers().get(ETAG).unwrap().to_str().unwrap(), etag);
            assert!(res.bytes().await.unwrap()[..] == body[..], "{}: bytes of {}", mode, key);
        }
        child.kill().ok();
        child.wait().ok();
    }

    #[tokio::test]
    async fn group() {
        acknowledged_objects_survive_a_kill("group").await;
    }

    #[tokio::test]
    async fn fast() {
        acknowledged_objects_survive_a_kill("fast").await;
    }

    #[tokio::test]
    async fn strict() {
        acknowledged_objects_survive_a_kill("strict").await;
    }

    /// #706: `http_client()` uses a fresh TCP connection per request (`.pool_max_idle_per_host(0)`)
    /// so sequential PUTs with request bodies cannot race against a server closing an idle
    /// keep-alive socket and surface `hyper::Error(IncompleteMessage)`.
    #[tokio::test]
    async fn fresh_connection_client_avoids_idle_keep_alive_close_race() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn read_one_request(sock: &mut tokio::net::TcpStream) -> bool {
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let header_end = loop {
                match sock.read(&mut tmp).await {
                    Ok(0) | Err(_) => return false,
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    }
                }
            };
            let headers = String::from_utf8_lossy(&buf[..header_end]);
            let content_len: usize = headers
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    if k.eq_ignore_ascii_case("content-length") {
                        v.trim().parse().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            let mut body_read = buf.len() - header_end;
            while body_read < content_len {
                match sock.read(&mut tmp).await {
                    Ok(0) | Err(_) => return false,
                    Ok(n) => body_read += n,
                }
            }
            true
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);

        let server = tokio::spawn(async move {
            for conn_idx in 0..2 {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                accepts_srv.fetch_add(1, Ordering::SeqCst);
                if !read_one_request(&mut sock).await {
                    break;
                }
                sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await.unwrap();
                sock.flush().await.unwrap();
                if conn_idx == 0 {
                    // Simulate the server closing an idle keep-alive socket right as a
                    // pooling client starts sending a second PUT on it: read the second
                    // request if one arrives on this socket and close cleanly with EOF
                    // (no response), matching hyper::Error(IncompleteMessage).
                    if read_one_request(&mut sock).await {
                        let _ = sock.shutdown().await;
                    }
                    drop(sock);
                }
            }
        });

        let c = http_client();
        let url = format!("http://{}/bkt/o", addr);
        let body = vec![b'a'; 8192];

        let r1 = c.put(format!("{}1", url)).body(body.clone()).send().await.unwrap();
        assert_eq!(r1.status(), StatusCode::OK);
        drop(r1);

        let r2 = c.put(format!("{}2", url)).body(body).send().await.unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        drop(r2);

        server.await.unwrap();
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            2,
            "each PUT must open a fresh connection rather than reusing an idle keep-alive socket"
        );
    }
}

#[test]
fn an_unknown_mode_stops_the_binary() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
        .args(["--port", "0", "--allow-anonymous", "--durability", "sometimes"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
}

/// #538, #542: the writer that ran a failed sync gets the error, and the write is never
/// reported durable afterwards: the volume is poisoned (owner decision on #542).
#[test]
fn a_failed_group_sync_is_reported_and_poisons_the_volume() {
    let vm = volume("failed_sync", Durability::Group);
    let seq = vm.write_needle(1, "k", b"payload", 1, 0, 0).unwrap().seq;
    vm.fail_next_sync();
    assert!(matches!(vm.make_durable(seq), Err(s3_server::VolumeError::Io(_))), "the writer that ran the failed sync gets the error");
    assert_eq!(syncs(&vm), 0, "the failed sync counted no disk sync");
    assert!(matches!(vm.make_durable(seq), Err(s3_server::VolumeError::Io(_))), "asking again is not answered with durable");
    assert_eq!(syncs(&vm), 0, "and runs no new sync");
    assert_eq!(vm.phase(), s3_server::fsm::VolumePhase::Poisoned);
}

mod during_a_sync {
    use s3_server::clock::{Clock, SystemClock};
    use s3_server::fsm::VolumePhase;
    use s3_server::sim::{CrashMode, SimFault, SimFs, SimOp, SimRng};
    use s3_server::{Durability, VolumeError, VolumeManager};
    use std::path::Path;
    use std::sync::{Arc, Mutex};

    fn keys(vm: &VolumeManager<SimFs>) -> Vec<String> {
        let mut out = Vec::new();
        vm.recover_needles(|_, key, _, _, _, _, _, _| out.push(key)).unwrap();
        out.sort();
        out
    }

    /// #538: a sync covers only the writes that finished before it started. A write that lands
    /// after the volume's sync took its snapshot is not marked durable by that sync: it gets
    /// a sync of its own, and both writes survive a crash that drops everything unsynced.
    /// (Reading the last write number after the sync instead of before marks it durable, and
    /// the crash loses it.)
    #[test]
    fn a_write_that_lands_during_a_sync_is_not_marked_durable_by_it() {
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let dir = Path::new("sim/during_sync");
        let fs = SimFs::new();
        let vm = Arc::new(VolumeManager::open_with(&fs, dir, 1, false, Arc::clone(&clock)).unwrap());
        vm.set_durability(Durability::Group);
        let a = vm.write_needle(1, "a", b"first", 1, 0, 0).unwrap().seq;
        let data = fs.file(&dir.join("volume_0001.dat")).unwrap();
        let late = Arc::new(Mutex::new(None));
        {
            let vm = Arc::clone(&vm);
            let late = Arc::clone(&late);
            data.after_next_sync(Box::new(move || {
                *late.lock().unwrap() = Some(vm.write_needle(1, "b", b"second", 1, 0, 0).unwrap().seq);
            }));
        }
        vm.make_durable(a).unwrap();
        let b = late.lock().unwrap().expect("the write ran during the sync");
        let before = data.calls(SimOp::Sync);
        vm.make_durable(b).unwrap();
        assert_eq!(data.calls(SimOp::Sync), before + 1, "b landed after the sync's snapshot, so it needs its own sync");
        let after = fs.crashed(CrashMode::DropUnsynced, &mut SimRng::new(7));
        let reopened = VolumeManager::open_with(&after, dir, 1, false, clock).unwrap();
        assert_eq!(keys(&reopened), vec!["a", "b"], "every acknowledged write survives");
    }

    fn sim_volume(dir: &Path, fs: &SimFs, mode: Durability) -> Arc<VolumeManager<SimFs>> {
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let vm = Arc::new(VolumeManager::open_with(fs, dir, 1, false, clock).unwrap());
        vm.set_durability(mode);
        vm
    }

    fn reopened_keys(fs: &SimFs, dir: &Path) -> Vec<String> {
        let after = fs.crashed(CrashMode::DropUnsynced, &mut SimRng::new(3));
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        keys(&VolumeManager::open_with(&after, dir, 1, false, clock).unwrap())
    }

    /// #542 (owner decision: poison the volume). A sync fails and loses the writes it was
    /// syncing, as a failed `fsync` on Linux may; a later sync then succeeds without them.
    /// No writer may be told such a write is durable: before #542 the second `make_durable`
    /// ran a new sync, it succeeded, and the write was acknowledged and then lost in a crash.
    #[test]
    fn after_a_failed_sync_no_writer_is_told_its_write_is_durable() {
        for mode in [Durability::Group, Durability::Strict] {
            let dir = Path::new("sim/poison");
            let fs = SimFs::new();
            let vm = sim_volume(dir, &fs, mode);
            let durable = vm.write_needle(1, "before", b"synced first", 1, 0, 0).unwrap().seq;
            vm.make_durable(durable).unwrap();
            let lost = vm.write_needle(1, "lost", b"in the failed sync", 1, 0, 0).unwrap().seq;
            let data = fs.file(&dir.join("volume_0001.dat")).unwrap();
            data.lose_writes_on_next_failed_sync();
            data.arm(SimOp::Sync, SimFault::Eio);
            assert!(matches!(vm.make_durable(lost), Err(VolumeError::Io(_))), "{:?}: the writer whose sync failed gets the error", mode);
            assert!(matches!(vm.make_durable(lost), Err(VolumeError::Io(_))), "{:?}: asking again is not answered with durable", mode);
            vm.make_durable(durable).expect("a write durable before the failure stays durable");
            assert_eq!(vm.phase(), VolumePhase::Poisoned, "{:?}", mode);
            assert!(
                matches!(vm.write_needle(1, "after", b"x", 1, 0, 0), Err(VolumeError::VolumeFull { .. })),
                "{:?}: no new write lands in a poisoned volume",
                mode
            );
            assert!(matches!(vm.sync_now(), Err(VolumeError::Io(_))), "{:?}: a sync of a poisoned volume still reports the failure", mode);
            assert_eq!(reopened_keys(&fs, dir), vec!["before"], "{:?}: only the acknowledged write survives", mode);
        }
    }

    /// #542: in `fast` mode the flusher's failed sync poisons the volume too, so no new write
    /// lands where a later flush could not make it durable.
    #[test]
    fn a_failed_flush_in_fast_mode_poisons_the_volume() {
        let dir = Path::new("sim/poison_fast");
        let fs = SimFs::new();
        let vm = sim_volume(dir, &fs, Durability::Fast);
        vm.write_needle(1, "a", b"one", 1, 0, 0).unwrap();
        fs.file(&dir.join("volume_0001.dat")).unwrap().arm(SimOp::Sync, SimFault::Eio);
        assert!(matches!(vm.flush_if_dirty(), Err(VolumeError::Io(_))));
        assert_eq!(vm.phase(), VolumePhase::Poisoned);
        assert!(matches!(vm.write_needle(1, "b", b"two", 1, 0, 0), Err(VolumeError::VolumeFull { .. })));
        assert!(!vm.flush_if_dirty().unwrap(), "the flusher stops syncing a poisoned volume");
    }
}
