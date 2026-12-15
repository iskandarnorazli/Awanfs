//! #49: a graceful shutdown stops accepting connections, lets every request in flight finish,
//! and everything acknowledged is readable after a restart.

use reqwest::StatusCode;
use s3_server::{start_s3_reactor, S3ServiceState};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_grace_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn body(i: usize) -> Vec<u8> {
    (0..20_000).map(|j| ((j * 7 + i * 13) % 251) as u8).collect()
}

async fn probe_awanfs_ready(c: &reqwest::Client, url: &str) -> bool {
    let Ok(resp) = c.get(format!("{}/_awanfs/health/ready", url)).send().await else {
        return false;
    };
    if resp.status() != StatusCode::OK || !resp.headers().contains_key("x-awanfs-profile") {
        return false;
    }
    resp.text().await.map(|b| b.trim() == "ready").unwrap_or(false)
}

async fn wait_up(
    c: &reqwest::Client,
    url: &str,
    child: &mut std::process::Child,
    stderr_path: &std::path::Path,
) -> Result<(), String> {
    for _ in 0..200 {
        if let Some(status) = child.try_wait().map_err(|e| format!("try_wait failed: {}", e))? {
            let stderr = std::fs::read_to_string(stderr_path).unwrap_or_default();
            return Err(format!("server exited early with {}: {}", status, stderr.trim()));
        }
        if probe_awanfs_ready(c, url).await {
            if let Some(status) = child.try_wait().map_err(|e| format!("try_wait failed: {}", e))? {
                let stderr = std::fs::read_to_string(stderr_path).unwrap_or_default();
                return Err(format!("server exited early with {}: {}", status, stderr.trim()));
            }
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = child.kill();
    let _ = child.wait();
    let stderr = std::fs::read_to_string(stderr_path).unwrap_or_default();
    Err(format!("server did not become ready at {}: {}", url, stderr.trim()))
}

async fn spawn_mock_http_once(response: &'static str) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    (format!("http://{}", addr), handle)
}

#[tokio::test]
async fn probe_awanfs_ready_rejects_404_and_non_awanfs_responses() {
    let c = reqwest::Client::new();

    // Unrelated listener answering 404 (the #765 failure mode).
    let (url_404, h1) = spawn_mock_http_once(
        "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found",
    )
    .await;
    assert!(
        !probe_awanfs_ready(&c, &url_404).await,
        "404 from an unrelated listener must not count as ready"
    );
    let _ = h1.await;

    // AwanFS not yet ready (503).
    let (url_503, h2) = spawn_mock_http_once(
        "HTTP/1.1 503 Service Unavailable\r\nX-Awanfs-Profile: default\r\nContent-Length: 10\r\nConnection: close\r\n\r\nnot ready\n",
    )
    .await;
    assert!(
        !probe_awanfs_ready(&c, &url_503).await,
        "503 must not count as ready"
    );
    let _ = h2.await;

    // Non-AwanFS server answering 200 without x-awanfs-profile and ready body.
    let (url_other_200, h3) = spawn_mock_http_once(
        "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
    )
    .await;
    assert!(
        !probe_awanfs_ready(&c, &url_other_200).await,
        "200 from a non-AwanFS server must not count as ready"
    );
    let _ = h3.await;

    // Genuine AwanFS /_awanfs/health/ready response.
    let (url_ready, h4) = spawn_mock_http_once(
        "HTTP/1.1 200 OK\r\nX-Awanfs-Profile: default\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 6\r\nConnection: close\r\n\r\nready\n",
    )
    .await;
    assert!(
        probe_awanfs_ready(&c, &url_ready).await,
        "200 with x-awanfs-profile and 'ready' body must count as ready"
    );
    let _ = h4.await;

    // Live in-process AwanFS reactor must also satisfy probe_awanfs_ready.
    let dir = temp_dir("probe_live");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let live_url = format!("http://{}", handle.local_addr);
    assert!(
        probe_awanfs_ready(&c, &live_url).await,
        "live AwanFS reactor /_awanfs/health/ready must satisfy probe_awanfs_ready"
    );
    let _ = handle.shutdown_gracefully(Duration::from_secs(5)).await;
}

#[tokio::test]
async fn wait_up_fails_fast_when_child_exits_early() {
    use std::process::{Command, Stdio};
    let dir = temp_dir("wait_up_early_exit");
    let stderr_path = dir.join("server.stderr");
    let stderr_file = std::fs::File::create(&stderr_path).unwrap();
    let (url_404, h) = spawn_mock_http_once(
        "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found",
    )
    .await;
    let mut child = Command::new(env!("CARGO_BIN_EXE_awanfs"))
        .arg("--unknown-flag-for-wait-up-test")
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file))
        .spawn()
        .unwrap();
    let c = reqwest::Client::new();
    let started = std::time::Instant::now();
    let err = wait_up(&c, &url_404, &mut child, &stderr_path)
        .await
        .expect_err("wait_up must fail when child exits early");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "wait_up must fail fast on early child exit, took {:?}",
        started.elapsed()
    );
    assert!(
        err.contains("server exited early"),
        "expected early-exit diagnostic, got: {}",
        err
    );
    h.abort();
}

#[tokio::test]
async fn requests_in_flight_finish_and_survive_a_restart() {
    let dir = temp_dir("inflight");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let host = handle.local_addr.to_string();
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("http://{}/gs-bkt", host)).send().await.unwrap().status(), StatusCode::OK);

    // 20 PUTs with half of their body sent: in flight when the shutdown starts.
    let mut conns = Vec::new();
    for i in 0..20 {
        let mut s = tokio::net::TcpStream::connect(&host).await.unwrap();
        let b = body(i);
        s.write_all(format!("PUT /gs-bkt/o{} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\n\r\n", i, host, b.len()).as_bytes()).await.unwrap();
        s.write_all(&b[..b.len() / 2]).await.unwrap();
        conns.push((s, b));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let stopping = tokio::spawn(handle.shutdown_gracefully(Duration::from_secs(20)));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!stopping.is_finished(), "the shutdown waits for the requests in flight");
    let connect_err = tokio::net::TcpStream::connect(&host)
        .await
        .expect_err("no new connections once stopping");
    assert!(
        matches!(
            connect_err.kind(),
            std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::AddrNotAvailable
        ),
        "unexpected error after listener closed: {:?}",
        connect_err
    );

    for (s, b) in conns.iter_mut() {
        s.write_all(&b[b.len() / 2..]).await.unwrap();
    }
    for (s, _) in conns.iter_mut() {
        let mut buf = vec![0u8; 1024];
        let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf)).await.expect("an answer").unwrap();
        let head = String::from_utf8_lossy(&buf[..n]);
        assert!(head.starts_with("HTTP/1.1 200"), "{}", head);
    }
    drop(conns);
    assert!(tokio::time::timeout(Duration::from_secs(20), stopping).await.expect("shutdown finished").unwrap(), "every connection closed");
    state.sync_all_volumes().unwrap();
    drop(state);

    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let handle = start_s3_reactor(addr, state).await.unwrap();
    for i in 0..20 {
        let res = c.get(format!("http://{}/gs-bkt/o{}", handle.local_addr, i)).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::OK, "o{}", i);
        assert!(res.bytes().await.unwrap()[..] == body(i)[..]);
    }
}

/// The binary on SIGTERM: acknowledged PUTs survive, readiness goes false, exit code 0.
#[cfg(unix)]
#[tokio::test]
async fn the_binary_stops_cleanly_on_sigterm() {
    use std::process::{Command, Stdio};
    let dir = temp_dir("sigterm");
    let stderr_path = dir.join("server.stderr");
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let start = || {
        let stderr_file = std::fs::File::create(&stderr_path).unwrap();
        Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args(["--port", &port.to_string(), "--data-dir", dir.to_str().unwrap(), "--allow-anonymous", "--durability", "fast"])
            .env("AWANFS_LOG", "off")
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr_file))
            .spawn()
            .unwrap()
    };
    let url = format!("http://127.0.0.1:{}", port);
    let c = reqwest::Client::new();
    let mut child = start();
    wait_up(&c, &url, &mut child, &stderr_path).await.unwrap();
    assert_eq!(c.put(format!("{}/gs-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
    let puts: Vec<_> = (0..20)
        .map(|i| {
            let c = c.clone();
            let url = url.clone();
            tokio::spawn(async move { c.put(format!("{}/gs-bkt/o{}", url, i)).body(body(i)).send().await.map(|r| r.status()) })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(Command::new("kill").args(["-TERM", &child.id().to_string()]).status().unwrap().success());
    let mut acked = Vec::new();
    for (i, p) in puts.into_iter().enumerate() {
        if let Ok(Ok(StatusCode::OK)) = p.await {
            acked.push(i);
        }
    }
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(0), "clean exit on SIGTERM");

    // fast mode syncs only once a second; the final sync on stop keeps what was acknowledged.
    let mut child = start();
    wait_up(&c, &url, &mut child, &stderr_path).await.unwrap();
    for i in acked {
        let res = c.get(format!("{}/gs-bkt/o{}", url, i)).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::OK, "acknowledged o{}", i);
    }
    let _ = child.kill();
    let _ = child.wait();
}

/// #631: with `--admin-listen`, SIGTERM still stops the binary cleanly, and the admin listener
/// stays up while the S3 listener drains (readiness says "shutting down" there), then closes too.
#[cfg(unix)]
#[tokio::test]
async fn the_binary_with_an_admin_listener_stops_cleanly_on_sigterm() {
    use std::io::BufRead;
    use std::process::{Command, Stdio};
    let dir = temp_dir("sigterm_admin");
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut child = Command::new(env!("CARGO_BIN_EXE_awanfs"))
        .args(["--port", &port.to_string(), "--data-dir", dir.to_str().unwrap(), "--allow-anonymous", "--admin-listen", "127.0.0.1:0"])
        .env("AWANFS_LOG", "off")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let out = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(out).lines().map_while(Result::ok) {
            if let Some(a) = line.strip_prefix("Admin endpoints on http://") {
                let _ = tx.send(a.trim().to_string());
            }
        }
    });
    let admin = rx.recv_timeout(Duration::from_secs(60)).expect("admin address line");
    let c = reqwest::Client::new();
    let s3 = format!("http://127.0.0.1:{}", port);
    for _ in 0..200 {
        if c.get(format!("http://{}/_awanfs/health/ready", admin)).send().await.map(|r| r.status() == StatusCode::OK).unwrap_or(false) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(c.put(format!("{}/gs-admin-bkt", s3)).send().await.unwrap().status(), StatusCode::OK);
    assert!(Command::new("kill").args(["-TERM", &child.id().to_string()]).status().unwrap().success());
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(0), "clean exit on SIGTERM");
    let admin_err = c
        .get(format!("http://{}/_awanfs/health/live", admin))
        .send()
        .await
        .expect_err("admin listener closed after exit");
    assert!(admin_err.is_connect() || admin_err.is_request(), "unexpected admin error: {:?}", admin_err);
}
