//! #499: an idle client connection must not hold a connection slot forever, over HTTP/1.1
//! or HTTP/2, and S3 requests work over HTTP/2 (TLS advertises `h2` first, `tls.rs`).
//! With `--max-connections 1`, a client that makes one request and then idles must not keep a
//! second client waiting past the idle timeout.

use reqwest::StatusCode;
use s3_server::{start_s3_reactor_with_max_connections, S3ServiceState, ServerHandle};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const IDLE: Duration = Duration::from_millis(300);
/// Far above IDLE, far below any keep-alive a client pool uses (reqwest: 90 s).
const SECOND_CLIENT_WAIT: Duration = Duration::from_secs(5);

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_conn_idle_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn start(dir: &std::path::Path, max_connections: usize) -> (Arc<S3ServiceState>, SocketAddr, ServerHandle) {
    let state = Arc::new(S3ServiceState::with_data_dir(dir));
    state.set_header_idle_timeout(IDLE);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor_with_max_connections(addr, Arc::clone(&state), None, max_connections)
        .await
        .unwrap();
    let local = handle.local_addr;
    (state, local, handle)
}

/// A one-shot HTTP/1.1 health request on a fresh connection; its status line.
async fn health_on_new_connection(addr: SocketAddr) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(b"GET /_awanfs/health/live HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).await.unwrap();
    String::from_utf8_lossy(&buf).lines().next().unwrap_or("").to_string()
}

#[tokio::test]
async fn an_idle_http1_keep_alive_connection_does_not_hold_the_only_slot() {
    let dir = temp_dir("h1");
    let (_state, addr, handle) = start(&dir, 1).await;

    let mut c1 = TcpStream::connect(addr).await.unwrap();
    c1.write_all(b"GET /_awanfs/health/live HTTP/1.1\r\nHost: localhost\r\n\r\n").await.unwrap();
    let mut buf = [0u8; 512];
    let n = tokio::time::timeout(Duration::from_secs(2), c1.read(&mut buf)).await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 200"));
    // c1 stays open and sends nothing more.

    let second = tokio::time::timeout(SECOND_CLIENT_WAIT, health_on_new_connection(addr)).await;
    assert!(
        second.is_ok(),
        "an HTTP/1.1 connection idle after its response held the only slot for {:?} (idle timeout {:?})",
        SECOND_CLIENT_WAIT,
        IDLE
    );
    assert!(second.unwrap().starts_with("HTTP/1.1 200"));
    drop(c1);
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn put_and_get_work_over_http2() {
    let dir = temp_dir("h2rt");
    let (_state, addr, handle) = start(&dir, 0).await;
    let base = format!("http://{}", addr);
    let c = reqwest::Client::builder().http2_prior_knowledge().build().unwrap();

    let r = c.put(format!("{}/h2-bucket", base)).send().await.unwrap();
    assert_eq!(r.version(), reqwest::Version::HTTP_2);
    assert_eq!(r.status(), StatusCode::OK);

    let body: Vec<u8> = (0..300_000u32).map(|i| (i * 31 % 251) as u8).collect();
    let r = c.put(format!("{}/h2-bucket/obj", base)).body(body.clone()).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::OK, "{:?}", r.text().await);

    let r = c.get(format!("{}/h2-bucket/obj", base)).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.bytes().await.unwrap().as_ref(), &body[..]);

    let r = c
        .get(format!("{}/h2-bucket/obj", base))
        .header("range", "bytes=100-199")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r.bytes().await.unwrap().as_ref(), &body[100..200]);

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_idle_http2_connection_does_not_hold_the_only_slot() {
    let dir = temp_dir("h2idle");
    let (_state, addr, handle) = start(&dir, 1).await;

    // reqwest keeps the connection in its pool for 90 s after this request.
    let c1 = reqwest::Client::builder().http2_prior_knowledge().build().unwrap();
    let r = c1.get(format!("http://{}/_awanfs/health/live", addr)).send().await.unwrap();
    assert_eq!(r.version(), reqwest::Version::HTTP_2);
    assert_eq!(r.status(), StatusCode::OK);

    let second = tokio::time::timeout(SECOND_CLIENT_WAIT, health_on_new_connection(addr)).await;
    assert!(
        second.is_ok(),
        "an HTTP/2 connection idle after its request held the only slot for {:?} (idle timeout {:?})",
        SECOND_CLIENT_WAIT,
        IDLE
    );
    assert!(second.unwrap().starts_with("HTTP/1.1 200"));
    drop(c1);
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
