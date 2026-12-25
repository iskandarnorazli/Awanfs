//! #870: Black-box binary integration tests (`CARGO_BIN_EXE_awanfs`) for `--event-sink`
//! (`AWANFS_EVENT_SINK`) covering NDJSON file delivery, signed HTTP/HTTPS/mTLS webhook delivery,
//! mTLS RFC 5424 Syslog delivery, slow-consumer backpressure and Prometheus lag/drop/error metrics,
//! fail-closed config validation, and secret redaction.

use hmac::{Hmac, Mac};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use s3_server::tls::{client_cert_of, load_client_verifier_from_pem, ClientCertMode};
use s3_server::{compute_sigv4_signature, sha256_hex, SigV4KeyCache};
use sha2::Sha256;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let id = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "awanfs_870_{}_{}_{}_{}",
        name,
        std::process::id(),
        nanos,
        id
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn mtls_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/mtls")
        .join(name)
}

fn copy_private_key(dir: &Path, src: &Path, dst_name: &str) -> PathBuf {
    let dst = dir.join(dst_name);
    std::fs::copy(src, &dst).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    dst
}

fn file_uri(path: &Path) -> String {
    let s = path.to_string_lossy().replace('\\', "/");
    if s.starts_with('/') {
        format!("file://{}", s)
    } else {
        format!("file:///{}", s)
    }
}

fn clean_awanfs_cmd() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    for (k, _) in std::env::vars() {
        if k.starts_with("AWANFS_")
            || k.starts_with("S3_")
            || k.starts_with("AWAN_S3_")
            || k == "OTEL_EXPORTER_OTLP_ENDPOINT"
        {
            c.env_remove(k);
        }
    }
    c.env("AWANFS_LOG", "off");
    c
}

struct SpawnedServer {
    child: Child,
    addr: SocketAddr,
    stdout_path: PathBuf,
    stderr_path: PathBuf,
}

impl SpawnedServer {
    fn start(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Self {
        let stdout_path = dir.join("server.out");
        let stderr_path = dir.join("server.err");
        let mut cmd = clean_awanfs_cmd();
        cmd.args(["--port", "0"])
            .args(args)
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(&stdout_path).unwrap())
            .stderr(std::fs::File::create(&stderr_path).unwrap());
        for (k, v) in env {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn awanfs binary");
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut addr = None;
        while Instant::now() < deadline {
            let text = std::fs::read_to_string(&stdout_path).unwrap_or_default();
            if let Some(rest) = text.split("listening on ").nth(1) {
                if let Some(url) = rest.split_whitespace().next() {
                    let host_port = url
                        .trim_start_matches("http://")
                        .trim_start_matches("https://");
                    if let Ok(parsed) = host_port.parse::<SocketAddr>() {
                        addr = Some(parsed);
                        break;
                    }
                }
            }
            if let Ok(Some(status)) = child.try_wait() {
                let err = std::fs::read_to_string(&stderr_path).unwrap_or_default();
                let out = std::fs::read_to_string(&stdout_path).unwrap_or_default();
                panic!(
                    "awanfs exited early ({:?}) before listening\nstdout:\n{}\nstderr:\n{}",
                    status, out, err
                );
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let Some(addr) = addr else {
            let _ = child.kill();
            let _ = child.wait();
            let err = std::fs::read_to_string(&stderr_path).unwrap_or_default();
            let out = std::fs::read_to_string(&stdout_path).unwrap_or_default();
            panic!(
                "awanfs did not print listening address in time\nstdout:\n{}\nstderr:\n{}",
                out, err
            );
        };
        Self {
            child,
            addr,
            stdout_path,
            stderr_path,
        }
    }

    fn stop_and_stderr(mut self) -> String {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = &self.stdout_path;
        std::fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }
}

impl Drop for SpawnedServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn raw_http(
    addr: SocketAddr,
    method: &str,
    path_and_query: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, HashMap<String, String>, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.expect("connect to awanfs");
    let mut head = format!(
        "{} {} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\nContent-Length: {}\r\n",
        method,
        path_and_query,
        addr.port(),
        body.len()
    );
    for (k, v) in headers {
        head.push_str(&format!("{}: {}\r\n", k, v));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    if !body.is_empty() {
        stream.write_all(body).await.unwrap();
    }
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let split = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP header separator");
    let hdr_str = std::str::from_utf8(&buf[..split]).unwrap();
    let mut lines = hdr_str.split("\r\n");
    let status: u16 = lines
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut hdrs = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            hdrs.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let body_slice = &buf[split + 4..];
    let decoded = if hdrs
        .get("transfer-encoding")
        .is_some_and(|v| v.eq_ignore_ascii_case("chunked"))
    {
        let mut out = Vec::new();
        let mut pos = 0;
        loop {
            let nl = body_slice[pos..]
                .windows(2)
                .position(|w| w == b"\r\n")
                .unwrap();
            let sz_str = std::str::from_utf8(&body_slice[pos..pos + nl]).unwrap();
            let sz = usize::from_str_radix(sz_str.trim(), 16).unwrap();
            pos += nl + 2;
            if sz == 0 {
                break;
            }
            out.extend_from_slice(&body_slice[pos..pos + sz]);
            pos += sz + 2;
        }
        out
    } else {
        body_slice.to_vec()
    };
    (status, hdrs, decoded)
}

fn parse_metric_value(metrics_text: &str, metric_prefix: &str) -> Option<u64> {
    for line in metrics_text.lines() {
        if let Some(rest) = line.strip_prefix(metric_prefix) {
            let trimmed = rest.trim();
            if let Ok(v) = trimmed.parse::<u64>() {
                return Some(v);
            }
        }
    }
    None
}

fn verify_hmac_sha256(secret: &str, body: &[u8], header: &str) -> bool {
    let Some(hex_sig) = header.strip_prefix("sha256=") else {
        return false;
    };
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(body);
    let expected: String = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{:02x}", b))
        .collect();
    hex_sig == expected
}

type WebhookCapture = Arc<Mutex<Vec<(HashMap<String, String>, Vec<u8>)>>>;
type MtlsWebhookCapture = Arc<Mutex<Vec<(Vec<String>, HashMap<String, String>, Vec<u8>)>>>;
type SyslogCapture = Arc<Mutex<Vec<(Vec<String>, String)>>>;
type InvalidConfigCase<'a> = (Vec<String>, Vec<(&'a str, &'a str)>, &'a str);

async fn start_webhook_receiver(response_status: hyper::StatusCode) -> (String, WebhookCapture) {
    let received: WebhookCapture = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let store = Arc::clone(&received);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    let store = Arc::clone(&store);
                    async move {
                        let mut hdrs = HashMap::new();
                        for (k, v) in req.headers() {
                            if let Ok(s) = v.to_str() {
                                hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_string());
                            }
                        }
                        let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
                        store.lock().unwrap().push((hdrs, body));
                        Ok::<_, std::convert::Infallible>(
                            hyper::Response::builder()
                                .status(response_status)
                                .body(Full::new(Bytes::from_static(b"ok")))
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (format!("http://{}/events", addr), received)
}

async fn run_mutation_sequence(addr: SocketAddr, bucket: &str) -> Vec<String> {
    let mut req_ids = Vec::new();

    let (st, hdrs, _) = raw_http(addr, "PUT", &format!("/{}", bucket), &[], &[]).await;
    assert_eq!(st, 200, "CreateBucket must succeed");
    req_ids.push(hdrs.get("x-amz-request-id").cloned().unwrap_or_default());

    let (st, hdrs, _) = raw_http(
        addr,
        "PUT",
        &format!("/{}/alpha.txt", bucket),
        &[],
        b"hello-alpha",
    )
    .await;
    assert_eq!(st, 200, "PutObject must succeed");
    req_ids.push(hdrs.get("x-amz-request-id").cloned().unwrap_or_default());

    let copy_src = format!("/{}/alpha.txt", bucket);
    let (st, hdrs, _) = raw_http(
        addr,
        "PUT",
        &format!("/{}/beta.txt", bucket),
        &[("x-amz-copy-source", copy_src.as_str())],
        &[],
    )
    .await;
    assert_eq!(st, 200, "CopyObject must succeed");
    req_ids.push(hdrs.get("x-amz-request-id").cloned().unwrap_or_default());

    let tagging = "<Tagging><TagSet><Tag><Key>env</Key><Value>test</Value></Tag></TagSet></Tagging>";
    let (st, hdrs, _) = raw_http(
        addr,
        "PUT",
        &format!("/{}?tagging", bucket),
        &[],
        tagging.as_bytes(),
    )
    .await;
    assert_eq!(st, 204, "PutBucketTagging must succeed");
    req_ids.push(hdrs.get("x-amz-request-id").cloned().unwrap_or_default());

    let (st, hdrs, _) = raw_http(addr, "DELETE", &format!("/{}/alpha.txt", bucket), &[], &[]).await;
    assert_eq!(st, 204, "DeleteObject must succeed");
    req_ids.push(hdrs.get("x-amz-request-id").cloned().unwrap_or_default());

    req_ids
}

fn assert_ordered_commit_events(records: &[serde_json::Value], bucket: &str, req_ids: &[String]) {
    assert_eq!(records.len(), 5, "expected 5 commit events, got {:?}", records);
    let expected_kinds = ["BucketCreate", "Put", "Copy", "BucketConfig", "Delete"];
    let expected_keys = ["", "alpha.txt", "beta.txt", "tagging", "alpha.txt"];
    for (idx, rec) in records.iter().enumerate() {
        assert_eq!(
            rec.get("seq").and_then(|v| v.as_u64()),
            Some((idx + 1) as u64),
            "per-bucket seq must be strictly ordered at index {}: {:?}",
            idx,
            rec
        );
        assert_eq!(
            rec.get("bucket").and_then(|v| v.as_str()),
            Some(bucket),
            "bucket mismatch at index {}: {:?}",
            idx,
            rec
        );
        assert_eq!(
            rec.get("kind").and_then(|v| v.as_str()),
            Some(expected_kinds[idx]),
            "kind mismatch at index {}: {:?}",
            idx,
            rec
        );
        assert_eq!(
            rec.get("key").and_then(|v| v.as_str()),
            Some(expected_keys[idx]),
            "key mismatch at index {}: {:?}",
            idx,
            rec
        );
        assert_eq!(
            rec.get("request_id").and_then(|v| v.as_str()),
            Some(req_ids[idx].as_str()),
            "request_id mismatch at index {}: {:?}",
            idx,
            rec
        );
        assert!(
            rec.get("time").and_then(|v| v.as_u64()).unwrap_or(0) > 0,
            "timestamp must be populated: {:?}",
            rec
        );
    }
    assert_eq!(records[1].get("size").and_then(|v| v.as_u64()), Some(11));
    assert_eq!(records[2].get("size").and_then(|v| v.as_u64()), Some(11));
    assert!(
        !records[1]
            .get("etag")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .is_empty(),
        "Put event must carry etag: {:?}",
        records[1]
    );
    assert!(
        !records[2]
            .get("etag")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .is_empty(),
        "Copy event must carry etag: {:?}",
        records[2]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_event_sink_delivers_ordered_commits_to_ndjson_file_and_webhook() {
    // Part 1: Live NDJSON file sink via CLI flag `--event-sink file:///...`
    {
        let dir = temp_dir("file_sink");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let ndjson_path = dir.join("events.ndjson");
        let sink_uri = file_uri(&ndjson_path);

        let srv = SpawnedServer::start(
            &dir,
            &[
                "--allow-anonymous",
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--event-sink",
                &sink_uri,
            ],
            &[],
        );

        let req_ids = run_mutation_sequence(srv.addr, "sink-file-bkt").await;

        let mut records = Vec::new();
        for _ in 0..100 {
            if let Ok(text) = std::fs::read_to_string(&ndjson_path) {
                let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
                if lines.len() >= 5 {
                    records = lines
                        .iter()
                        .map(|l| serde_json::from_str::<serde_json::Value>(l).expect("valid NDJSON line"))
                        .collect();
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_ordered_commit_events(&records, "sink-file-bkt", &req_ids);

        let mut metrics_text = String::new();
        for _ in 0..100 {
            let (st, _, metrics_body) = raw_http(srv.addr, "GET", "/_awanfs/metrics", &[], &[]).await;
            assert_eq!(st, 200);
            metrics_text = String::from_utf8_lossy(&metrics_body).into_owned();
            if parse_metric_value(&metrics_text, "awanfs_sink_events_delivered_total{sink=\"event\"}")
                == Some(5)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            parse_metric_value(&metrics_text, "awanfs_sink_events_delivered_total{sink=\"event\"}"),
            Some(5),
            "metrics:\n{}",
            metrics_text
        );
        assert_eq!(
            parse_metric_value(&metrics_text, "awanfs_sink_events_dropped_total{sink=\"event\"}"),
            Some(0),
            "metrics:\n{}",
            metrics_text
        );
        assert_eq!(
            parse_metric_value(&metrics_text, "awanfs_sink_delivery_errors_total{sink=\"event\"}"),
            Some(0),
            "metrics:\n{}",
            metrics_text
        );
        let _ = srv.stop_and_stderr();
    }

    // Part 2: Live signed HTTP NDJSON webhook via `AWANFS_EVENT_SINK` + `--event-sink-hmac-secret`
    {
        let dir = temp_dir("webhook_sink");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let (hook_url, received) = start_webhook_receiver(hyper::StatusCode::OK).await;
        let hmac_secret = "event-sink-hmac-test-secret-0123456789";

        let srv = SpawnedServer::start(
            &dir,
            &[
                "--allow-anonymous",
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--event-sink-hmac-secret",
                hmac_secret,
            ],
            &[("AWANFS_EVENT_SINK", &hook_url)],
        );

        let req_ids = run_mutation_sequence(srv.addr, "sink-hook-bkt").await;

        let mut got = Vec::new();
        for _ in 0..100 {
            let snap = received.lock().unwrap().clone();
            if snap.len() >= 5 {
                got = snap;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(got.len(), 5, "expected 5 webhook POSTs, got {}", got.len());

        let mut records = Vec::new();
        for (hdrs, body) in &got {
            assert_eq!(
                hdrs.get("content-type").map(String::as_str),
                Some("application/x-ndjson"),
                "webhook content-type header: {:?}",
                hdrs
            );
            assert_eq!(
                hdrs.get("x-awanfs-sink").map(String::as_str),
                Some("event"),
                "webhook sink header: {:?}",
                hdrs
            );
            let sig = hdrs
                .get("x-awanfs-signature-256")
                .expect("missing X-AwanFS-Signature-256 header");
            assert!(
                verify_hmac_sha256(hmac_secret, body, sig),
                "HMAC signature verification failed: header={}",
                sig
            );
            assert!(body.ends_with(b"\n"), "NDJSON payload must end with newline");
            let val: serde_json::Value =
                serde_json::from_slice(body).expect("valid JSON in webhook body");
            records.push(val);
        }
        assert_ordered_commit_events(&records, "sink-hook-bkt", &req_ids);

        let mut metrics_text = String::new();
        for _ in 0..100 {
            let (st, _, metrics_body) = raw_http(srv.addr, "GET", "/_awanfs/metrics", &[], &[]).await;
            assert_eq!(st, 200);
            metrics_text = String::from_utf8_lossy(&metrics_body).into_owned();
            if parse_metric_value(&metrics_text, "awanfs_sink_events_delivered_total{sink=\"event\"}")
                == Some(5)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            parse_metric_value(&metrics_text, "awanfs_sink_events_delivered_total{sink=\"event\"}"),
            Some(5),
            "metrics:\n{}",
            metrics_text
        );
        let _ = srv.stop_and_stderr();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_event_sink_survives_stalled_consumer_without_blocking_s3_and_counts_lag_and_drops() {
    // Part 1: Deliberately stalled TCP webhook receiver (accepts and never replies).
    let stall_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stall_addr = stall_listener.local_addr().unwrap();
    let held_sockets: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));
    let held_clone = Arc::clone(&held_sockets);
    let stall_task = tokio::spawn(async move {
        while let Ok((stream, _)) = stall_listener.accept().await {
            held_clone.lock().unwrap().push(stream);
        }
    });

    let dir = temp_dir("stalled_consumer");
    let data_dir = dir.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let stall_url = format!("http://{}/stalled", stall_addr);

    let srv = SpawnedServer::start(
        &dir,
        &[
            "--allow-anonymous",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--durability",
            "fast",
            "--event-sink",
            &stall_url,
            "--event-sink-queue-size",
            "8",
        ],
        &[],
    );

    let t0 = Instant::now();
    let (st, _, _) = raw_http(srv.addr, "PUT", "/stall-bkt", &[], &[]).await;
    assert_eq!(st, 200);
    for i in 0..40 {
        let (st, _, _) = raw_http(
            srv.addr,
            "PUT",
            &format!("/stall-bkt/obj-{:03}", i),
            &[],
            b"payload",
        )
        .await;
        assert_eq!(st, 200, "S3 PUT {} must not fail when consumer stalls", i);
    }
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "40 S3 PUTs took {:?}; stalled external sink must never block S3 writes",
        elapsed
    );

    // Poll metrics briefly so the bridge thread finishes pushing all 41 events into the 8-slot sink queue.
    let mut lag = 0u64;
    let mut high_water = 0u64;
    let mut dropped = 0u64;
    let mut last_metrics = String::new();
    for _ in 0..60 {
        let (st, _, metrics_body) = raw_http(srv.addr, "GET", "/_awanfs/metrics", &[], &[]).await;
        assert_eq!(st, 200);
        last_metrics = String::from_utf8_lossy(&metrics_body).into_owned();
        lag = parse_metric_value(&last_metrics, "awanfs_sink_queue_lag{sink=\"event\"}").unwrap_or(0);
        high_water = parse_metric_value(&last_metrics, "awanfs_sink_queue_lag_high_water{sink=\"event\"}").unwrap_or(0);
        dropped = parse_metric_value(&last_metrics, "awanfs_sink_events_dropped_total{sink=\"event\"}").unwrap_or(0);
        if dropped >= 20 && high_water >= 8 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        lag >= 1 || high_water >= 8,
        "expected queue lag while consumer stalled (lag={}, high_water={})\n{}",
        lag,
        high_water,
        last_metrics
    );
    assert!(
        dropped >= 20,
        "expected bounded backpressure drops >= 20, got {}\n{}",
        dropped,
        last_metrics
    );
    let _ = srv.stop_and_stderr();
    stall_task.abort();
    drop(held_sockets);

    // Part 2: Webhook returning HTTP 500 increments delivery error counter without blocking S3.
    let (err_url, _rx) = start_webhook_receiver(hyper::StatusCode::INTERNAL_SERVER_ERROR).await;
    let dir2 = temp_dir("error_consumer");
    let data_dir2 = dir2.join("data");
    std::fs::create_dir_all(&data_dir2).unwrap();
    let srv2 = SpawnedServer::start(
        &dir2,
        &[
            "--allow-anonymous",
            "--data-dir",
            data_dir2.to_str().unwrap(),
            "--event-sink",
            &err_url,
        ],
        &[],
    );
    let (st, _, _) = raw_http(srv2.addr, "PUT", "/err-bkt", &[], &[]).await;
    assert_eq!(st, 200);
    let (st, _, _) = raw_http(srv2.addr, "PUT", "/err-bkt/k1", &[], b"hi").await;
    assert_eq!(st, 200);

    let mut errors = 0u64;
    let mut metrics_snap = String::new();
    for _ in 0..80 {
        let (st, _, body) = raw_http(srv2.addr, "GET", "/_awanfs/metrics", &[], &[]).await;
        assert_eq!(st, 200);
        metrics_snap = String::from_utf8_lossy(&body).into_owned();
        errors = parse_metric_value(
            &metrics_snap,
            "awanfs_sink_delivery_errors_total{sink=\"event\"}",
        )
        .unwrap_or(0);
        if errors >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        errors >= 2,
        "expected delivery errors >= 2 on HTTP 500 webhook, got {}\n{}",
        errors,
        metrics_snap
    );
    let _ = srv2.stop_and_stderr();
}

#[test]
fn binary_event_sink_fails_closed_on_invalid_config() {
    let dir = temp_dir("invalid_cfg");
    let existing_file_uri = file_uri(&dir.join("ok.ndjson"));
    let missing_parent_uri = file_uri(&dir.join("nonexistent-dir-870").join("events.ndjson"));
    let server_cert = mtls_fixture("server.pem");
    let server_key = copy_private_key(&dir, &mtls_fixture("server.key"), "srv.key");

    let cases: Vec<InvalidConfigCase<'_>> = vec![
        (
            vec!["--allow-anonymous".into(), "--event-sink".into(), "ftp://example.com/events".into()],
            vec![],
            "unsupported --event-sink scheme",
        ),
        (
            vec!["--allow-anonymous".into(), "--event-sink".into(), "http://169.254.169.254/latest/meta-data/".into()],
            vec![],
            "blocked",
        ),
        (
            vec!["--allow-anonymous".into(), "--event-sink".into(), "http://[::ffff:169.254.169.254]/meta".into()],
            vec![],
            "blocked",
        ),
        (
            vec!["--allow-anonymous".into(), "--event-sink".into(), "http://metadata.google.internal/computeMetadata".into()],
            vec![],
            "blocked",
        ),
        (
            vec!["--allow-anonymous".into(), "--event-sink".into(), "http://user:pass@127.0.0.1:9999/hook".into()],
            vec![],
            "userinfo",
        ),
        (
            vec!["--allow-anonymous".into(), "--event-sink-hmac-secret".into(), "secret".into()],
            vec![],
            "--event-sink-hmac-secret",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--event-sink".into(),
                existing_file_uri.clone(),
                "--event-sink-hmac-secret".into(),
                "secret".into(),
            ],
            vec![],
            "http:// or https://",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--event-sink".into(),
                existing_file_uri.clone(),
                "--event-sink-queue-size".into(),
                "0".into(),
            ],
            vec![],
            "--event-sink-queue-size",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--event-sink".into(),
                "https://127.0.0.1:9443/hook".into(),
                "--event-sink-cert".into(),
                mtls_fixture("writer.pem").to_str().unwrap().into(),
            ],
            vec![],
            "--event-sink-key",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--event-sink".into(),
                missing_parent_uri,
            ],
            vec![],
            "parent directory",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--event-sink".into(),
                "https://127.0.0.1:9443/hook".into(),
                "--event-sink-ca".into(),
                dir.join("missing-ca.pem").to_str().unwrap().into(),
            ],
            vec![],
            "missing-ca.pem",
        ),
        (
            vec![
                "--profile".into(),
                "production".into(),
                "--data-dir".into(),
                dir.to_str().unwrap().into(),
                "--cert".into(),
                server_cert.to_str().unwrap().into(),
                "--key".into(),
                server_key.to_str().unwrap().into(),
                "--event-sink".into(),
                "http://198.51.100.10:8080/hook".into(),
            ],
            vec![
                ("AWANFS_ACCESS_KEY", "AKPRODTEST0000000001"),
                ("AWANFS_SECRET_KEY", "Zq7v1Xb9Lw2Rk8Ty4Hn6Pm3Jc5Gd0Fs2Ae7Ui9Oo"),
            ],
            "production",
        ),
    ];

    for (args, env, expected_substr) in cases {
        // 1. `awanfs check-config` fails closed with exit 2.
        let mut cc = clean_awanfs_cmd();
        cc.arg("check-config").args(&args);
        for (k, v) in &env {
            cc.env(k, v);
        }
        let cc_out = cc.output().expect("run check-config");
        let cc_stdout = String::from_utf8_lossy(&cc_out.stdout);
        let cc_stderr = String::from_utf8_lossy(&cc_out.stderr);
        assert_eq!(
            cc_out.status.code(),
            Some(2),
            "check-config must exit 2 for {:?}\nstdout:\n{}\nstderr:\n{}",
            args,
            cc_stdout,
            cc_stderr
        );
        assert!(
            cc_stdout.to_ascii_lowercase().contains(&expected_substr.to_ascii_lowercase()),
            "check-config missing {:?} for {:?}\nstdout:\n{}",
            expected_substr,
            args,
            cc_stdout
        );

        // 2. Daemon startup fails closed with exit 2.
        let mut daemon = clean_awanfs_cmd();
        daemon.args(["--port", "0"]).args(&args);
        for (k, v) in &env {
            daemon.env(k, v);
        }
        let d_out = daemon.output().expect("run awanfs");
        let d_stderr = String::from_utf8_lossy(&d_out.stderr);
        assert_eq!(
            d_out.status.code(),
            Some(2),
            "daemon must exit 2 for {:?}\nstderr:\n{}",
            args,
            d_stderr
        );
        assert!(
            d_stderr.to_ascii_lowercase().contains(&expected_substr.to_ascii_lowercase()),
            "daemon stderr missing {:?} for {:?}\nstderr:\n{}",
            expected_substr,
            args,
            d_stderr
        );
    }
}

fn build_mtls_server_config() -> Arc<rustls::ServerConfig> {
    let cert_pem = std::fs::read(mtls_fixture("server.pem")).unwrap();
    let key_pem = std::fs::read(mtls_fixture("server.key")).unwrap();
    let client_ca_pem = std::fs::read(mtls_fixture("ca.pem")).unwrap();
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<Result<_, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(&key_pem).unwrap();
    let verifier = load_client_verifier_from_pem(&client_ca_pem, ClientCertMode::Required).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain, key)
        .unwrap();
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Arc::new(cfg)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_event_sink_https_mtls_and_syslog_tls_delivery_and_redaction() {
    // Part 1: HTTPS + mTLS signed webhook receiver
    {
        let dir = temp_dir("https_mtls");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let client_key = copy_private_key(&dir, &mtls_fixture("writer.key"), "writer.key");
        let tls_acceptor = tokio_rustls::TlsAcceptor::from(build_mtls_server_config());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hook_addr = listener.local_addr().unwrap();

        let received: MtlsWebhookCapture = Arc::new(Mutex::new(Vec::new()));
        let store = Arc::clone(&received);
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let acceptor = tls_acceptor.clone();
                let store = Arc::clone(&store);
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let uris: Vec<String> = client_cert_of(tls.get_ref().1)
                        .map(|c| c.uris.to_vec())
                        .unwrap_or_default();
                    let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                        let store = Arc::clone(&store);
                        let uris = uris.clone();
                        async move {
                            let mut hdrs = HashMap::new();
                            for (k, v) in req.headers() {
                                if let Ok(s) = v.to_str() {
                                    hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_string());
                                }
                            }
                            let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
                            store.lock().unwrap().push((uris, hdrs, body));
                            Ok::<_, std::convert::Infallible>(
                                hyper::Response::new(Full::new(Bytes::from_static(b"ok"))),
                            )
                        }
                    });
                    let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(tls), svc)
                        .await;
                });
            }
        });

        let hook_url = format!("https://127.0.0.1:{}/mtls-events", hook_addr.port());
        let hmac_secret = "mtls-webhook-hmac-secret-999999";
        let srv = SpawnedServer::start(
            &dir,
            &[
                "--allow-anonymous",
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--event-sink",
                &hook_url,
                "--event-sink-ca",
                mtls_fixture("server_ca.pem").to_str().unwrap(),
                "--event-sink-cert",
                mtls_fixture("writer.pem").to_str().unwrap(),
                "--event-sink-key",
                client_key.to_str().unwrap(),
                "--event-sink-hmac-secret",
                hmac_secret,
            ],
            &[],
        );

        let (st, _, _) = raw_http(srv.addr, "PUT", "/mtls-bkt", &[], &[]).await;
        assert_eq!(st, 200);
        let (st, _, _) = raw_http(srv.addr, "PUT", "/mtls-bkt/item.txt", &[], b"mtls-body").await;
        assert_eq!(st, 200);

        let mut got = Vec::new();
        for _ in 0..100 {
            let snap = received.lock().unwrap().clone();
            if snap.len() >= 2 {
                got = snap;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(got.len(), 2, "expected 2 mTLS HTTPS webhook events");
        for (uris, hdrs, body) in &got {
            assert_eq!(
                uris,
                &vec!["spiffe://awanfs.test/ns/app/sa/writer".to_string()],
                "mTLS client certificate URI SAN must be presented and verified"
            );
            let sig = hdrs.get("x-awanfs-signature-256").expect("HMAC header");
            assert!(verify_hmac_sha256(hmac_secret, body, sig));
        }
        let put_json: serde_json::Value = serde_json::from_slice(&got[1].2).unwrap();
        assert_eq!(put_json.get("kind").and_then(|v| v.as_str()), Some("Put"));
        assert_eq!(put_json.get("key").and_then(|v| v.as_str()), Some("item.txt"));
        let _ = srv.stop_and_stderr();
    }

    // Part 2: mTLS RFC 5424 Syslog collector (`syslog+tls://127.0.0.1:<port>`) + secret redaction
    {
        let dir = temp_dir("syslog_mtls");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let client_key = copy_private_key(&dir, &mtls_fixture("writer.key"), "writer.key");
        let tls_acceptor = tokio_rustls::TlsAcceptor::from(build_mtls_server_config());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let syslog_addr = listener.local_addr().unwrap();

        let frames: SyslogCapture = Arc::new(Mutex::new(Vec::new()));
        let store = Arc::clone(&frames);
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let acceptor = tls_acceptor.clone();
                let store = Arc::clone(&store);
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let uris: Vec<String> = client_cert_of(tls.get_ref().1)
                        .map(|c| c.uris.to_vec())
                        .unwrap_or_default();
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    loop {
                        match tls.read(&mut tmp).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                buf.extend_from_slice(&tmp[..n]);
                                // Parse RFC 5425 octet-counted frames: `<len> <msg>`
                                while let Some(sp) = buf.iter().position(|&b| b == b' ') {
                                    let len: usize = std::str::from_utf8(&buf[..sp])
                                        .unwrap()
                                        .parse()
                                        .unwrap();
                                    if buf.len() < sp + 1 + len {
                                        break;
                                    }
                                    let msg = String::from_utf8(buf[sp + 1..sp + 1 + len].to_vec())
                                        .unwrap();
                                    buf.drain(..sp + 1 + len);
                                    store.lock().unwrap().push((uris.clone(), msg));
                                }
                            }
                        }
                    }
                });
            }
        });

        let access_key = "AKREDACT870TEST";
        let secret_key = "super-secret-sigv4-key-never-leak-870";
        let syslog_uri = format!("syslog+tls://127.0.0.1:{}", syslog_addr.port());
        let srv = SpawnedServer::start(
            &dir,
            &[
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--allow-ssec-over-http",
                "--event-sink",
                &syslog_uri,
                "--event-sink-ca",
                mtls_fixture("server_ca.pem").to_str().unwrap(),
                "--event-sink-cert",
                mtls_fixture("writer.pem").to_str().unwrap(),
                "--event-sink-key",
                client_key.to_str().unwrap(),
            ],
            &[
                ("AWANFS_ACCESS_KEY", access_key),
                ("AWANFS_SECRET_KEY", secret_key),
            ],
        );

        // SigV4-signed CreateBucket + SSE-C PutObject with secret key header and query-like key token.
        let now_date = "20261225";
        let now_amz = "20261225T180000Z";
        // Use current UTC date so SigV4 clock-skew check accepts it!
        let secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let (y, mo, d, hh, mm, ss) = unix_to_ymdhms(secs);
        let date_stamp = format!("{:04}{:02}{:02}", y, mo, d);
        let amz_date = format!("{}T{:02}{:02}{:02}Z", date_stamp, hh, mm, ss);
        let _ = (now_date, now_amz);

        let sign_and_send = |method: &'static str,
                             path: String,
                             extra_headers: Vec<(String, String)>,
                             body: Vec<u8>| {
            let addr = srv.addr;
            let date_stamp = date_stamp.clone();
            let amz_date = amz_date.clone();
            async move {
                let host = format!("127.0.0.1:{}", addr.port());
                let payload_hash = sha256_hex(&body);
                let mut hdrs: Vec<(String, String)> = vec![
                    ("host".into(), host),
                    ("x-amz-content-sha256".into(), payload_hash.clone()),
                    ("x-amz-date".into(), amz_date.clone()),
                ];
                hdrs.extend(extra_headers);
                hdrs.sort_by(|a, b| a.0.cmp(&b.0));
                let signed_headers = hdrs
                    .iter()
                    .map(|(k, _)| k.as_str())
                    .collect::<Vec<_>>()
                    .join(";");
                let canonical_headers = hdrs
                    .iter()
                    .map(|(k, v)| format!("{}:{}\n", k, v.trim()))
                    .collect::<String>();
                let canonical_req = format!(
                    "{}\n{}\n\n{}\n{}\n{}",
                    method, path, canonical_headers, signed_headers, payload_hash
                );
                let scope = format!("{}/us-east-1/s3/aws4_request", date_stamp);
                let string_to_sign = format!(
                    "AWS4-HMAC-SHA256\n{}\n{}\n{}",
                    amz_date,
                    scope,
                    sha256_hex(canonical_req.as_bytes())
                );
                let sig_cache = SigV4KeyCache::new();
                let sig = compute_sigv4_signature(
                    &sig_cache,
                    secret_key,
                    &date_stamp,
                    "us-east-1",
                    "s3",
                    &string_to_sign,
                );
                let auth = format!(
                    "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
                    access_key, scope, signed_headers, sig
                );
                let mut req_hdrs: Vec<(String, String)> = hdrs
                    .into_iter()
                    .filter(|(k, _)| k != "host")
                    .collect();
                req_hdrs.push(("authorization".into(), auth));
                let refs: Vec<(&str, &str)> = req_hdrs
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                let (st, _, _) = raw_http(addr, method, &path, &refs, &body).await;
                (st, sig)
            }
        };

        let (st, sig1) = sign_and_send("PUT", "/syslog-bkt".into(), vec![], vec![]).await;
        assert_eq!(st, 200);

        let raw_ssec_key = [0x42u8; 32];
        let ssec_key_b64 = "QkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkI=";
        let ssec_key_md5 = {
            use md5::{Digest, Md5};
            let d = Md5::digest(raw_ssec_key);
            base64_encode(&d)
        };
        let leaked_query_sig = "SECRETPRESIGNEDSIG9876543210";
        let secret_bearing_key = format!("/syslog-bkt/audit/X-Amz-Signature={}", leaked_query_sig);
        let (st, sig2) = sign_and_send(
            "PUT",
            secret_bearing_key,
            vec![
                ("x-amz-server-side-encryption-customer-algorithm".into(), "AES256".into()),
                ("x-amz-server-side-encryption-customer-key".into(), ssec_key_b64.into()),
                ("x-amz-server-side-encryption-customer-key-md5".into(), ssec_key_md5),
            ],
            b"secret-encrypted-object".to_vec(),
        )
        .await;
        assert_eq!(st, 200);

        let mut got = Vec::new();
        for _ in 0..100 {
            let snap = frames.lock().unwrap().clone();
            if snap.len() >= 2 {
                got = snap;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(got.len(), 2, "expected 2 RFC 5424 syslog frames");
        for (uris, frame) in &got {
            assert_eq!(uris, &vec!["spiffe://awanfs.test/ns/app/sa/writer".to_string()]);
            assert!(frame.starts_with("<134>1 "), "RFC 5424 PRI+VERSION: {}", frame);
            assert!(frame.contains(" awanfs "), "RFC 5424 APP-NAME: {}", frame);
            assert!(frame.contains(" commit-event - {"), "RFC 5424 MSGID+SD+JSON: {}", frame);
            assert!(!frame.contains(secret_key), "secret_key leaked: {}", frame);
            assert!(!frame.contains(&sig1), "SigV4 signature 1 leaked: {}", frame);
            assert!(!frame.contains(&sig2), "SigV4 signature 2 leaked: {}", frame);
            assert!(!frame.contains(ssec_key_b64), "SSE-C key leaked: {}", frame);
            assert!(!frame.contains(leaked_query_sig), "X-Amz-Signature token leaked: {}", frame);
            let json_start = frame.find('{').unwrap();
            let val: serde_json::Value =
                serde_json::from_str(&frame[json_start..]).expect("valid JSON in syslog MSG");
            assert_eq!(val.get("bucket").and_then(|v| v.as_str()), Some("syslog-bkt"));
        }
        let put_json_start = got[1].1.find('{').unwrap();
        let put_val: serde_json::Value =
            serde_json::from_str(&got[1].1[put_json_start..]).expect("valid JSON");
        assert_eq!(
            put_val.get("key").and_then(|v| v.as_str()),
            Some("audit/X-Amz-Signature=REDACTED"),
            "runtime redaction must actively scrub X-Amz-Signature in live emitted events"
        );
        let _ = srv.stop_and_stderr();
    }

    // Verify public symbol boundary (`EventBus`, `S3ServiceState::subscribe_events`) and CLI --help.
    {
        let bus: std::sync::Arc<s3_server::events::EventBus> =
            std::sync::Arc::new(s3_server::events::EventBus::new());
        assert!(!bus.has_subscribers());
        let state = s3_server::S3ServiceState::new();
        let sub = state.subscribe_events("api-check");
        assert!(state.events.has_subscribers());
        drop(sub);
        assert!(!state.events.has_subscribers());

        let help = clean_awanfs_cmd().arg("--help").output().expect("run --help");
        assert_eq!(help.status.code(), Some(0));
        let help_txt = String::from_utf8_lossy(&help.stdout);
        for flag in [
            "--event-sink",
            "--event-sink-hmac-secret",
            "--event-sink-ca",
            "--event-sink-cert",
            "--event-sink-key",
            "--event-sink-queue-size",
        ] {
            assert!(help_txt.contains(flag), "--help missing {}", flag);
        }
    }
}

fn unix_to_ymdhms(secs: u64) -> (i64, u32, u32, u64, u64, u64) {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    (y, m, d, rem / 3600, (rem / 60) % 60, rem % 60)
}

fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}
