//! #631: `--admin-listen` serves `/_awanfs/` on its own plain-HTTP address. With it, the S3
//! listeners answer any `/_awanfs/` path with 404, and the admin listener answers nothing else.
//! Without it, nothing changes (`health_test.rs` and the others pass unchanged).

use reqwest::StatusCode;
use s3_server::reactor::{start_s3_reactor_with_config, ListenerRole, ReactorConfig};
use s3_server::{S3ServiceState, ServerHandle};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

async fn pair(state: Arc<S3ServiceState>) -> (String, ServerHandle, String, ServerHandle) {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let s3 = start_s3_reactor_with_config(any, Arc::clone(&state), ReactorConfig { role: ListenerRole::S3Only, ..Default::default() })
        .await
        .unwrap();
    let admin = start_s3_reactor_with_config(any, state, ReactorConfig { role: ListenerRole::AdminOnly, ..Default::default() })
        .await
        .unwrap();
    (format!("http://{}", s3.local_addr), s3, format!("http://{}", admin.local_addr), admin)
}

fn anonymous_state() -> Arc<S3ServiceState> {
    let mut st = S3ServiceState::new();
    st.auth.allow_anonymous = true;
    Arc::new(st)
}

#[tokio::test]
async fn public_port_hides_admin_paths_when_admin_listen_is_set() {
    let (s3, _a, _admin, _b) = pair(anonymous_state()).await;
    let c = reqwest::Client::new();
    for path in ["/_awanfs/metrics", "/_awanfs/health/live", "/_awanfs/health/ready", "/_awanfs/scrub", "/_awanfs/nothing"] {
        let res = c.get(format!("{}{}", s3, path)).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND, "{}", path);
        let body = res.text().await.unwrap();
        assert!(!body.contains("awanfs_"), "{}: {}", path, body);
    }
    // S3 still works there.
    assert_eq!(c.put(format!("{}/admin-split-bkt", s3)).send().await.unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn admin_port_does_not_serve_s3() {
    let state = anonymous_state();
    let (s3, _a, admin, _b) = pair(Arc::clone(&state)).await;
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("{}/admin-port-bkt", admin)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    assert_eq!(c.get(format!("{}/admin-port-bkt/k", admin)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    assert_eq!(c.get(format!("{}/", admin)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    // No bucket was created: on the S3 port it does not exist.
    assert_eq!(c.get(format!("{}/admin-port-bkt", s3)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn admin_port_answers_every_admin_path() {
    let state = anonymous_state();
    let (_s3, _a, admin, _b) = pair(Arc::clone(&state)).await;
    let c = reqwest::Client::new();
    assert_eq!(c.get(format!("{}/_awanfs/health/live", admin)).send().await.unwrap().status(), StatusCode::OK);
    let ready = c.get(format!("{}/_awanfs/health/ready", admin)).send().await.unwrap().status();
    assert!(ready == StatusCode::OK || ready == StatusCode::SERVICE_UNAVAILABLE, "{}", ready);
    let res = c.get(format!("{}/_awanfs/metrics", admin)).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert!(res.text().await.unwrap().contains("awanfs_profile"));
    let res = c.get(format!("{}/_awanfs/scrub", admin)).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.text().await.unwrap();
    assert!(serde_json::from_str::<serde_json::Value>(&body).is_ok(), "{}", body);
    assert_eq!(c.get(format!("{}/_awanfs/nothing", admin)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    // Readiness follows the shared state on the admin port.
    state.set_not_ready(Some("shutting down"));
    assert_eq!(c.get(format!("{}/_awanfs/health/ready", admin)).send().await.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
}

fn spawn_binary(extra: &[&str]) -> std::process::Child {
    use std::process::{Command, Stdio};
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    Command::new(env!("CARGO_BIN_EXE_awanfs"))
        .args(["--port", &port.to_string(), "--allow-anonymous"])
        .args(extra)
        .env("AWANFS_LOG", "off")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

/// Reads stdout lines until one starts with `prefix` (the binary prints it at startup).
fn read_line_starting(child: &mut std::process::Child, prefix: &str) -> String {
    use std::io::BufRead;
    let out = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let prefix = prefix.to_string();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(out).lines().map_while(Result::ok) {
            if line.starts_with(&prefix) {
                let _ = tx.send(line);
                return;
            }
        }
    });
    rx.recv_timeout(Duration::from_secs(60)).expect("startup line")
}

#[tokio::test]
async fn the_binary_prints_the_admin_address() {
    let mut child = spawn_binary(&["--admin-listen", "127.0.0.1:0"]);
    let line = read_line_starting(&mut child, "Admin endpoints on http://");
    let addr = line.trim_start_matches("Admin endpoints on http://").trim().to_string();
    let port: u16 = addr.rsplit_once(':').unwrap().1.parse().unwrap();
    assert_ne!(port, 0, "the bound port is printed, not 0: {}", line);
    let c = reqwest::Client::new();
    let mut live = None;
    for _ in 0..100 {
        if let Ok(r) = c.get(format!("http://{}/_awanfs/health/live", addr)).send().await {
            live = Some(r.status());
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(live, Some(StatusCode::OK));
}

#[test]
fn a_bad_admin_listen_stops_the_binary() {
    for bad in ["not-an-address", "127.0.0.1", "127.0.0.1:99999"] {
        let child = spawn_binary(&["--admin-listen", bad]);
        let out = child.wait_with_output().unwrap();
        assert_eq!(out.status.code(), Some(2), "{}: {}", bad, String::from_utf8_lossy(&out.stderr));
        assert!(String::from_utf8_lossy(&out.stderr).contains("--admin-listen"), "{}", bad);
    }
}
