//! #901: Black-box binary integration tests (`CARGO_BIN_EXE_awanfs`) for `--security-audit-sink`
//! (`AWANFS_SECURITY_AUDIT_SINK`, Owner Decision Option A aligned with `#870`).
//!
//! Verifies all 5 required security & compliance audit categories against live `awanfs`:
//! 1. 401/403 SigV4, presigned-URL, malformed/PickBucket, IAM authz, and mTLS SPIFFE denials.
//! 2. Object Lock (`PutObjectLockConfiguration`, `PutObjectRetention`, `PutObjectLegalHold`,
//!    governance-bypass uses, and refused `COMPLIANCE` delete/overwrite attempts).
//! 3. `ClockGuard` forward wall-clock jump freeze detection (`clock.checkpoint` boot jump).
//! 4. Corrupt-needle integrity detection on simulated on-disk bitrot.
//! 5. `--sse-kms` key reload (`SIGHUP`) and bucket security configuration changes + SSE-C write audit
//!    with zero leaked `Authorization`, `X-Amz-Signature`, `X-Amz-Security-Token`, or SSE-C keys.
//!
//! Also verifies default bounded-drop backpressure (non-blocking S3 + Prometheus drop/lag counters +
//! zero interference with `--event-sink`), `--security-audit-strict` fail-closed `503` + recovery,
//! signed NDJSON webhook + mTLS RFC 5424/5425 Syslog + `ndjson+file://`, and invalid-config rejection.

use hmac::{Hmac, Mac};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use s3_server::clock::{write_checkpoint, Clock, ClockCheckpoint, SystemClock, CLOCK_CHECKPOINT_FILE, CLOCK_CHECKPOINT_VERSION};
use s3_server::tls::{client_cert_of, load_client_verifier_from_pem, ClientCertMode};
use s3_server::{compute_sigv4_signature, sha256_hex, SigV4KeyCache};
use sha2::Sha256;
use std::collections::HashMap;
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let id = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "awanfs_901_{}_{}_{}_{}",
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

fn write_secret_file(dir: &Path, name: &str, content: &str, mode_octal: u32) -> PathBuf {
    let p = dir.join(name);
    std::fs::write(&p, content).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode_octal)).unwrap();
    }
    #[cfg(not(unix))]
    let _ = mode_octal;
    p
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

fn file_uri(scheme: &str, path: &Path) -> String {
    let s = path.to_string_lossy().replace('\\', "/");
    if s.starts_with('/') {
        format!("{}://{}", scheme, s)
    } else {
        format!("{}:///{}", scheme, s)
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
        let stdout_path = dir.join(format!("server_{}.out", SEQ.fetch_add(1, Ordering::Relaxed)));
        let stderr_path = dir.join(format!("server_{}.err", SEQ.fetch_add(1, Ordering::Relaxed)));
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

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn stop_gracefully(mut self) -> String {
        #[cfg(unix)]
        {
            // SAFETY: sending SIGTERM to our own child PID triggers graceful drain & sync.
            unsafe {
                libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                if let Ok(Some(_)) = self.child.try_wait() {
                    return std::fs::read_to_string(&self.stderr_path).unwrap_or_default();
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = &self.stdout_path;
        std::fs::read_to_string(&self.stderr_path).unwrap_or_default()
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

async fn raw_http_over<S>(
    mut stream: S,
    host_header: &str,
    method: &str,
    path_and_query: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, HashMap<String, String>, Vec<u8>)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut head = format!(
        "{} {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Length: {}\r\n",
        method,
        path_and_query,
        host_header,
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
    stream.flush().await.unwrap();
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

async fn raw_http(
    addr: SocketAddr,
    method: &str,
    path_and_query: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, HashMap<String, String>, Vec<u8>) {
    let stream = TcpStream::connect(addr).await.expect("connect to awanfs");
    let host = format!("127.0.0.1:{}", addr.port());
    raw_http_over(stream, &host, method, path_and_query, headers, body).await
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

fn uri_encode(s: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

fn canonical_query_for_sigv4(raw_query: &str) -> String {
    if raw_query.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(String, String)> = raw_query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| match p.split_once('=') {
            Some((k, v)) => (uri_encode(k), uri_encode(v)),
            None => (uri_encode(p), String::new()),
        })
        .collect();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join("&")
}

async fn signed_http(
    addr: SocketAddr,
    access_key: &str,
    secret_key: &str,
    method: &str,
    path_and_query: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, HashMap<String, String>, Vec<u8>, String) {
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let (y, mo, d, hh, mm, ss) = unix_to_ymdhms(secs);
    let date_stamp = format!("{:04}{:02}{:02}", y, mo, d);
    let amz_date = format!("{}T{:02}{:02}{:02}Z", date_stamp, hh, mm, ss);
    let host = format!("127.0.0.1:{}", addr.port());
    let payload_hash = sha256_hex(body);

    let (raw_path, raw_query) = path_and_query.split_once('?').unwrap_or((path_and_query, ""));
    let canon_query = canonical_query_for_sigv4(raw_query);

    let mut hdrs: Vec<(String, String)> = vec![
        ("host".into(), host),
        ("x-amz-content-sha256".into(), payload_hash.clone()),
        ("x-amz-date".into(), amz_date.clone()),
    ];
    for (k, v) in extra_headers {
        hdrs.push((k.to_ascii_lowercase(), (*v).to_string()));
    }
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
        "{}\n{}\n{}\n{}\n{}\n{}",
        method, raw_path, canon_query, canonical_headers, signed_headers, payload_hash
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
    let (st, resp_hdrs, resp_body) = raw_http(addr, method, path_and_query, &refs, body).await;
    (st, resp_hdrs, resp_body, sig)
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

type WebhookCapture = Arc<Mutex<Vec<(HashMap<String, String>, Vec<u8>)>>>;
type SyslogCapture = Arc<Mutex<Vec<(Vec<String>, String)>>>;
type InvalidConfigCase<'a> = (Vec<String>, Vec<(&'a str, &'a str)>, &'a str);

async fn start_controllable_webhook(healthy: Arc<AtomicBool>) -> (String, WebhookCapture) {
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
            let healthy = Arc::clone(&healthy);
            tokio::spawn(async move {
                let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    let store = Arc::clone(&store);
                    let healthy = Arc::clone(&healthy);
                    async move {
                        let mut hdrs = HashMap::new();
                        for (k, v) in req.headers() {
                            if let Ok(s) = v.to_str() {
                                hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_string());
                            }
                        }
                        let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
                        if healthy.load(Ordering::Acquire) {
                            store.lock().unwrap().push((hdrs, body));
                            Ok::<_, std::convert::Infallible>(
                                hyper::Response::builder()
                                    .status(hyper::StatusCode::OK)
                                    .body(Full::new(Bytes::from_static(b"ok")))
                                    .unwrap(),
                            )
                        } else {
                            Ok::<_, std::convert::Infallible>(
                                hyper::Response::builder()
                                    .status(hyper::StatusCode::INTERNAL_SERVER_ERROR)
                                    .body(Full::new(Bytes::from_static(b"siem unavailable")))
                                    .unwrap(),
                            )
                        }
                    }
                });
                let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (format!("http://{}/security-audit", addr), received)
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

fn assert_valid_audit_schema(ev: &serde_json::Value) {
    assert_eq!(
        ev.get("schema_version").and_then(|v| v.as_u64()),
        Some(1),
        "schema_version must be 1: {:?}",
        ev
    );
    assert!(
        ev.get("seq").and_then(|v| v.as_u64()).unwrap_or(0) >= 1,
        "seq must be >= 1: {:?}",
        ev
    );
    assert!(
        ev.get("timestamp_ns").and_then(|v| v.as_u64()).unwrap_or(0) > 0,
        "timestamp_ns must be > 0: {:?}",
        ev
    );
    let ts = ev.get("timestamp").and_then(|v| v.as_str()).unwrap_or("");
    assert!(ts.ends_with('Z') && ts.contains('T'), "RFC 3339 UTC timestamp: {:?}", ev);
    for field in ["category", "event_type", "severity", "outcome"] {
        assert!(
            !ev.get(field)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .is_empty(),
            "missing {}: {:?}",
            field,
            ev
        );
    }
}

fn decode_webhook_events(
    capture: &WebhookCapture,
    hmac_secret: &str,
) -> (Vec<serde_json::Value>, Vec<String>) {
    let snap = capture.lock().unwrap().clone();
    let mut events = Vec::with_capacity(snap.len());
    let mut raws = Vec::with_capacity(snap.len());
    for (hdrs, body) in &snap {
        assert_eq!(
            hdrs.get("content-type").map(String::as_str),
            Some("application/x-ndjson"),
            "unexpected content-type: {:?}",
            hdrs
        );
        assert_eq!(
            hdrs.get("x-awanfs-sink").map(String::as_str),
            Some("security_audit"),
            "unexpected x-awanfs-sink header: {:?}",
            hdrs
        );
        let sig = hdrs
            .get("x-awanfs-signature-256")
            .expect("missing X-AwanFS-Signature-256");
        assert!(
            verify_hmac_sha256(hmac_secret, body, sig),
            "HMAC signature mismatch: {}",
            sig
        );
        assert!(body.ends_with(b"\n"), "NDJSON payload must end with newline");
        let raw = String::from_utf8(body.clone()).expect("UTF-8 NDJSON body");
        let val: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
        assert_valid_audit_schema(&val);
        events.push(val);
        raws.push(raw);
    }
    (events, raws)
}

async fn wait_for_event_type(
    capture: &WebhookCapture,
    hmac_secret: &str,
    event_type: &str,
) -> serde_json::Value {
    for _ in 0..100 {
        let (events, _) = decode_webhook_events(capture, hmac_secret);
        if let Some(ev) = events
            .into_iter()
            .find(|e| e.get("event_type").and_then(|v| v.as_str()) == Some(event_type))
        {
            return ev;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (events, _) = decode_webhook_events(capture, hmac_secret);
    panic!(
        "timed out waiting for event_type={:?}; received: {:?}",
        event_type,
        events
            .iter()
            .map(|e| (
                e.get("category").and_then(|v| v.as_str()),
                e.get("event_type").and_then(|v| v.as_str()),
                e.get("http_status").and_then(|v| v.as_u64()),
            ))
            .collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_security_audit_sink_captures_auth_lock_ssec_corrupt_and_kms_over_signed_webhook() {
    let dir = temp_dir("full_webhook");
    let data_dir = dir.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();

    let root_ak = "AK901ROOTADMIN00001";
    let root_sk = "RootSecretKeyForAudit901NeverLeak99999";
    let ro_ak = "AK901READONLY000002";
    let ro_sk = "ReadOnlySecretKeyForAudit901NeverLeak88";
    let webhook_secret = "audit-webhook-hmac-secret-901-never-leak";
    let kms_key_v1 = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20";
    let kms_key_v2 = "201f1e1d1c1b1a191817161514131211100f0e0d0c0b0a090807060504030201";

    let secret_file = write_secret_file(&dir, "webhook.secret", &format!("{}\n", webhook_secret), 0o600);
    let iam_cfg = write_secret_file(
        &dir,
        "awanfs.toml",
        &format!(
            r#"[[users]]
name = "readonly"
access_key = "{ro_ak}"
secret_key = "{ro_sk}"
policy = '''{{"Statement":[{{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::*"}}]}}'''
"#
        ),
        0o600,
    );
    let kms_file = write_secret_file(
        &dir,
        "kms-keys.toml",
        &format!("[keys]\nalias-audit = \"{}\"\n", kms_key_v1),
        0o600,
    );

    let healthy = Arc::new(AtomicBool::new(true));
    let (hook_url, received) = start_controllable_webhook(Arc::clone(&healthy)).await;

    let env_vars = [
        ("AWANFS_ACCESS_KEY", root_ak),
        ("AWANFS_SECRET_KEY", root_sk),
    ];

    let srv = SpawnedServer::start(
        &dir,
        &[
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--durability",
            "strict",
            "--allow-ssec-over-http",
            "--config",
            iam_cfg.to_str().unwrap(),
            "--sse-kms-keys-file",
            kms_file.to_str().unwrap(),
            "--security-audit-sink",
            &hook_url,
            "--security-audit-webhook-secret-file",
            secret_file.to_str().unwrap(),
        ],
        &env_vars,
    );

    let mut leaked_secret_probes: Vec<String> = vec![
        root_sk.to_string(),
        ro_sk.to_string(),
        webhook_secret.to_string(),
        kms_key_v1.to_string(),
        kms_key_v2.to_string(),
    ];

    // --- 1. Category 1: Invalid SigV4 signature, PickBucket malformed SigV4, presigned denial, IAM authz denial ---
    let bad_sig = "deadbeefcafebabe0123456789abcdef0123456789abcdef0123456789abcdef";
    leaked_secret_probes.push(bad_sig.to_string());
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let (y, mo, d, hh, mm, ss) = unix_to_ymdhms(secs);
    let date_stamp = format!("{:04}{:02}{:02}", y, mo, d);
    let amz_date = format!("{}T{:02}{:02}{:02}Z", date_stamp, hh, mm, ss);
    let empty_hash = sha256_hex(b"");
    let bad_auth_hdr = format!(
        "AWS4-HMAC-SHA256 Credential={}/{}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}",
        root_ak, date_stamp, bad_sig
    );
    let (st, _, _) = raw_http(
        srv.addr,
        "GET",
        "/",
        &[
            ("x-amz-date", &amz_date),
            ("x-amz-content-sha256", &empty_hash),
            ("authorization", &bad_auth_hdr),
        ],
        &[],
    )
    .await;
    assert_eq!(st, 403, "invalid SigV4 must return 403");
    let ev_sigv4 = wait_for_event_type(&received, webhook_secret, "sigv4_auth_denied").await;
    assert_eq!(ev_sigv4["category"], "auth_denial");
    assert_eq!(ev_sigv4["outcome"], "denied");
    assert_eq!(ev_sigv4["http_status"], 403);
    assert_eq!(ev_sigv4["error_code"], "SignatureDoesNotMatch");

    // Presigned URL denial (expired + bogus signature + security token)
    let presigned_sig = "901presignedsignaturesecretabcdef0123456789";
    let session_tok = "901SessionTokenSuperSecretValueXYZ";
    leaked_secret_probes.push(presigned_sig.to_string());
    leaked_secret_probes.push(session_tok.to_string());
    let presigned_path = format!(
        "/audit-bkt/obj?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={}%2F20200101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20200101T000000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host&X-Amz-Security-Token={}&X-Amz-Signature={}",
        root_ak, session_tok, presigned_sig
    );
    let (st, _, _) = raw_http(srv.addr, "GET", &presigned_path, &[], &[]).await;
    assert_eq!(st, 403, "expired presigned URL must return 403");
    let ev_presigned = wait_for_event_type(&received, webhook_secret, "presigned_auth_denied").await;
    assert_eq!(ev_presigned["category"], "auth_denial");
    assert_eq!(ev_presigned["auth_type"], "sigv4_presigned");

    // Create bucket with Object Lock enabled (also Category 2: object_lock_config_updated)
    let (st, _, _, sig_cb) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "PUT",
        "/audit-lock-bkt",
        &[("x-amz-bucket-object-lock-enabled", "true")],
        b"",
    )
    .await;
    assert_eq!(st, 200, "CreateBucket with Object Lock must succeed");
    leaked_secret_probes.push(sig_cb);

    // IAM authz denial: readonly user attempting PutObject
    let (st, _, _, sig_ro) = signed_http(
        srv.addr,
        ro_ak,
        ro_sk,
        "PUT",
        "/audit-lock-bkt/forbidden.txt",
        &[],
        b"nope",
    )
    .await;
    assert_eq!(st, 403, "readonly PutObject must be denied");
    leaked_secret_probes.push(sig_ro);
    let ev_authz = wait_for_event_type(&received, webhook_secret, "authz_denied").await;
    assert_eq!(ev_authz["category"], "auth_denial");
    assert_eq!(ev_authz["http_status"], 403);

    // --- 2. Category 2: Object Lock config, retention, legal hold, COMPLIANCE delete/overwrite refusal, governance bypass ---
    // Upload worm.txt before setting bucket DefaultRetention so PutObjectRetention sets COMPLIANCE directly
    let md5_b64 = |data: &[u8]| -> String {
        use md5::{Digest, Md5};
        base64_encode(&Md5::digest(data))
    };
    let worm_body = b"immutable-compliance-payload";
    let worm_md5 = md5_b64(worm_body);
    let (st, put_hdrs, put_body, sig_put1) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "PUT",
        "/audit-lock-bkt/worm.txt",
        &[("content-md5", &worm_md5)],
        worm_body,
    )
    .await;
    assert_eq!(st, 200, "PutObject worm.txt failed: {}", String::from_utf8_lossy(&put_body));
    leaked_secret_probes.push(sig_put1);
    let worm_vid = put_hdrs
        .get("x-amz-version-id")
        .expect("version id on locked bucket")
        .clone();

    let comp_ret_xml = br#"<Retention xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Mode>COMPLIANCE</Mode><RetainUntilDate>2099-01-01T00:00:00Z</RetainUntilDate></Retention>"#;
    let (st, _, ret_body, sig_ret) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "PUT",
        &format!("/audit-lock-bkt/worm.txt?retention&versionId={}", worm_vid),
        &[],
        comp_ret_xml,
    )
    .await;
    assert_eq!(
        st,
        200,
        "PutObjectRetention COMPLIANCE must succeed: {}",
        String::from_utf8_lossy(&ret_body)
    );
    leaked_secret_probes.push(sig_ret);
    let ev_ret = wait_for_event_type(&received, webhook_secret, "object_retention_updated").await;
    assert_eq!(ev_ret["category"], "object_lock");

    let lh_xml = br#"<LegalHold xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>ON</Status></LegalHold>"#;
    let (st, _, _, sig_lh) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "PUT",
        &format!("/audit-lock-bkt/worm.txt?legal-hold&versionId={}", worm_vid),
        &[],
        lh_xml,
    )
    .await;
    assert_eq!(st, 200, "PutObjectLegalHold ON must succeed");
    leaked_secret_probes.push(sig_lh);
    let ev_lh = wait_for_event_type(&received, webhook_secret, "object_legal_hold_updated").await;
    assert_eq!(ev_lh["category"], "object_lock");

    // Refused COMPLIANCE DeleteObject
    let (st, _, _, sig_del_ref) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "DELETE",
        &format!("/audit-lock-bkt/worm.txt?versionId={}", worm_vid),
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 403, "COMPLIANCE-locked DeleteObject must be refused with 403");
    leaked_secret_probes.push(sig_del_ref);
    let ev_comp_del = wait_for_event_type(&received, webhook_secret, "compliance_delete_refused").await;
    assert_eq!(ev_comp_del["category"], "object_lock");
    assert_eq!(ev_comp_del["outcome"], "denied");
    assert_eq!(ev_comp_del["key"], "worm.txt");

    // Refused COMPLIANCE retention downgrade/overwrite
    let shorter_ret_xml = br#"<Retention xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Mode>GOVERNANCE</Mode><RetainUntilDate>2030-01-01T00:00:00Z</RetainUntilDate></Retention>"#;
    let (st, _, _, sig_ow_ref) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "PUT",
        &format!("/audit-lock-bkt/worm.txt?retention&versionId={}", worm_vid),
        &[("x-amz-bypass-governance-retention", "true")],
        shorter_ret_xml,
    )
    .await;
    assert_eq!(st, 403, "COMPLIANCE retention downgrade must be refused with 403");
    leaked_secret_probes.push(sig_ow_ref);
    let ev_comp_ow = wait_for_event_type(&received, webhook_secret, "compliance_overwrite_refused").await;
    assert_eq!(ev_comp_ow["category"], "object_lock");
    assert_eq!(ev_comp_ow["outcome"], "denied");

    // Apply bucket-level Object Lock configuration with default GOVERNANCE retention
    let lock_cfg_xml = br#"<ObjectLockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>1</Days></DefaultRetention></Rule></ObjectLockConfiguration>"#;
    let (st, _, _, sig_lc) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "PUT",
        "/audit-lock-bkt?object-lock",
        &[],
        lock_cfg_xml,
    )
    .await;
    assert_eq!(st, 200, "PutObjectLockConfiguration must succeed");
    leaked_secret_probes.push(sig_lc);
    let ev_lock_cfg = wait_for_event_type(&received, webhook_secret, "object_lock_config_updated").await;
    assert_eq!(ev_lock_cfg["category"], "object_lock");
    assert_eq!(ev_lock_cfg["bucket"], "audit-lock-bkt");

    // Governance bypass use on a GOVERNANCE-locked object
    let gov_body = b"governance-locked";
    let gov_md5 = md5_b64(gov_body);
    let (st, gov_hdrs, gov_resp, sig_gov_put) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "PUT",
        "/audit-lock-bkt/gov.txt",
        &[("content-md5", &gov_md5)],
        gov_body,
    )
    .await;
    assert_eq!(st, 200, "PutObject gov.txt failed: {}", String::from_utf8_lossy(&gov_resp));
    leaked_secret_probes.push(sig_gov_put);
    let gov_vid = gov_hdrs.get("x-amz-version-id").unwrap().clone();
    let (st, _, _, sig_gov_byp) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "DELETE",
        &format!("/audit-lock-bkt/gov.txt?versionId={}", gov_vid),
        &[("x-amz-bypass-governance-retention", "true")],
        b"",
    )
    .await;
    assert_eq!(st, 204, "DeleteObject with governance bypass must succeed");
    leaked_secret_probes.push(sig_gov_byp);
    let ev_byp = wait_for_event_type(&received, webhook_secret, "governance_bypass_used").await;
    assert_eq!(ev_byp["category"], "object_lock");
    assert_eq!(ev_byp["outcome"], "allowed");

    // --- 3. Category 5: SSE-C write (zero secret leak — even with key bytes adversarially embedded in object key!) ---
    let raw_ssec_key = [0x5Au8; 32];
    let ssec_key_b64 = base64_encode(&raw_ssec_key);
    let ssec_key_md5 = md5_b64(&raw_ssec_key);
    leaked_secret_probes.push(ssec_key_b64.clone());
    leaked_secret_probes.push(ssec_key_md5.clone());
    let ssec_body = b"confidential-ssec-data";
    let ssec_body_md5 = md5_b64(ssec_body);
    let adversarial_ssec_path = format!("/audit-lock-bkt/ssec-probe-{}.bin", uri_encode(&ssec_key_b64));
    let (st, _, ssec_resp, sig_ssec) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "PUT",
        &adversarial_ssec_path,
        &[
            ("content-md5", &ssec_body_md5),
            ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
            ("x-amz-server-side-encryption-customer-key", &ssec_key_b64),
            ("x-amz-server-side-encryption-customer-key-md5", &ssec_key_md5),
        ],
        ssec_body,
    )
    .await;
    assert_eq!(st, 200, "SSE-C PutObject must succeed: {}", String::from_utf8_lossy(&ssec_resp));
    leaked_secret_probes.push(sig_ssec);
    let ev_ssec = wait_for_event_type(&received, webhook_secret, "ssec_object_write").await;
    assert_eq!(ev_ssec["category"], "config_and_key_change");
    assert_eq!(ev_ssec["details"]["encryption"], "SSE-C");

    // Raw-HTTP PickBucket wire-mutation negative control: signed PUT with unsigned x-amz-copy-source
    // injected on the wire must fail closed (400 AuthorizationHeaderMalformed) AND emit an audited denial.
    let pickbucket_sig = "11223344556677889900aabbccddeeff11223344556677889900aabbccddeeff";
    leaked_secret_probes.push(pickbucket_sig.to_string());
    let pb_auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/{}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}",
        root_ak, date_stamp, pickbucket_sig
    );
    let (st_pb, _, body_pb) = raw_http(
        srv.addr,
        "PUT",
        "/audit-lock-bkt/hijack.txt",
        &[
            ("x-amz-date", &amz_date),
            ("x-amz-content-sha256", &empty_hash),
            ("x-amz-copy-source", "/audit-lock-bkt/worm.txt"),
            ("authorization", &pb_auth),
        ],
        &[],
    )
    .await;
    assert_eq!(
        st_pb,
        400,
        "PickBucket unsigned x-amz-copy-source must be refused with 400: {}",
        String::from_utf8_lossy(&body_pb)
    );
    assert!(
        String::from_utf8_lossy(&body_pb).contains("AuthorizationHeaderMalformed"),
        "expected AuthorizationHeaderMalformed: {}",
        String::from_utf8_lossy(&body_pb)
    );
    let mut saw_pb = false;
    for _ in 0..80 {
        let (evs, _) = decode_webhook_events(&received, webhook_secret);
        if evs.iter().any(|e| {
            e["event_type"] == "sigv4_auth_denied"
                && e["error_code"] == "AuthorizationHeaderMalformed"
        }) {
            saw_pb = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_pb, "expected audited sigv4_auth_denied for PickBucket unsigned header injection");

    // Raw-HTTP tampered signed body wire-mutation negative control: header-signed PutBucketPolicy
    // with body mutated on the wire must fail closed (400 XAmzContentSHA256Mismatch) AND emit an
    // audited sigv4_auth_denied event (with zero leaked signature).
    {
        let signed_body = br#"{"Version":"2012-10-17","Statement":[]}"#;
        let tampered_body = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::audit-lock-bkt/*"}]}"#;
        let body_hash = sha256_hex(signed_body);
        let host = format!("127.0.0.1:{}", srv.addr.port());
        let canon_hdrs = format!(
            "host:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n",
            host, body_hash, amz_date
        );
        let signed_hdrs = "host;x-amz-content-sha256;x-amz-date";
        let canon_req = format!(
            "PUT\n/audit-lock-bkt\npolicy=\n{}\n{}\n{}",
            canon_hdrs, signed_hdrs, body_hash
        );
        let scope = format!("{}/us-east-1/s3/aws4_request", date_stamp);
        let sts = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            amz_date,
            scope,
            sha256_hex(canon_req.as_bytes())
        );
        let sig_cache = SigV4KeyCache::new();
        let tamper_sig = compute_sigv4_signature(
            &sig_cache,
            root_sk,
            &date_stamp,
            "us-east-1",
            "s3",
            &sts,
        );
        leaked_secret_probes.push(tamper_sig.clone());
        let auth_hdr = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            root_ak, scope, signed_hdrs, tamper_sig
        );
        let (st_t, _, body_t) = raw_http(
            srv.addr,
            "PUT",
            "/audit-lock-bkt?policy",
            &[
                ("x-amz-date", &amz_date),
                ("x-amz-content-sha256", &body_hash),
                ("authorization", &auth_hdr),
            ],
            tampered_body,
        )
        .await;
        assert_eq!(
            st_t,
            400,
            "tampered signed body must be rejected with 400: {}",
            String::from_utf8_lossy(&body_t)
        );
        assert!(
            String::from_utf8_lossy(&body_t).contains("XAmzContentSHA256Mismatch"),
            "expected XAmzContentSHA256Mismatch: {}",
            String::from_utf8_lossy(&body_t)
        );
        let mut saw_tamper = false;
        for _ in 0..80 {
            let (evs, _) = decode_webhook_events(&received, webhook_secret);
            if evs.iter().any(|e| {
                e["category"] == "auth_denial"
                    && e["event_type"] == "sigv4_auth_denied"
                    && e["http_status"] == 400
                    && e["error_code"] == "XAmzContentSHA256Mismatch"
                    && e["operation"] == "PutBucketPolicy"
            }) {
                saw_tamper = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            saw_tamper,
            "expected audited sigv4_auth_denied for tampered signed PutBucketPolicy body"
        );
    }

    // Bucket security configuration changes (Policy + Public Access Block)
    let policy_json = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::audit-lock-bkt/public/*"}]}"#;
    let (st, _, _, sig_pol) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "PUT",
        "/audit-lock-bkt?policy",
        &[],
        policy_json,
    )
    .await;
    assert_eq!(st, 204, "PutBucketPolicy must succeed");
    leaked_secret_probes.push(sig_pol);
    let ev_cfg = wait_for_event_type(&received, webhook_secret, "bucket_security_config_changed").await;
    assert_eq!(ev_cfg["category"], "config_and_key_change");
    assert_eq!(ev_cfg["operation"], "PutBucketPolicy");

    // Trigger --sse-kms key reload via SIGHUP on Unix
    #[cfg(unix)]
    {
        write_secret_file(
            &dir,
            "kms-keys.toml",
            &format!("[keys]\nalias-audit = [\"{}\", \"{}\"]\n", kms_key_v2, kms_key_v1),
            0o600,
        );
        // SAFETY: send SIGHUP to our own spawned awanfs child process to trigger live key reload.
        unsafe {
            libc::kill(srv.pid() as libc::pid_t, libc::SIGHUP);
        }
        let ev_kms = wait_for_event_type(&received, webhook_secret, "sse_kms_keys_reloaded").await;
        assert_eq!(ev_kms["category"], "config_and_key_change");
        assert_eq!(ev_kms["outcome"], "reloaded");
    }

    // --- 4. Category 4: Simulated corrupt needle on disk -> read detects CRC mismatch ---
    let mut corrupt_payload = vec![0xA5u8; 8192];
    let marker = b"AWANFS_901_CORRUPT_MARKER_0123456789";
    corrupt_payload[512..512 + marker.len()].copy_from_slice(marker);
    let corrupt_md5 = md5_b64(&corrupt_payload);
    let (st, _, corrupt_put_resp, sig_corrupt_put) = signed_http(
        srv.addr,
        root_ak,
        root_sk,
        "PUT",
        "/audit-lock-bkt/corrupt-target.bin",
        &[("content-md5", &corrupt_md5)],
        &corrupt_payload,
    )
    .await;
    assert_eq!(
        st,
        200,
        "PutObject for corrupt-needle test must succeed: {}",
        String::from_utf8_lossy(&corrupt_put_resp)
    );
    leaked_secret_probes.push(sig_corrupt_put);

    // Stop server cleanly, flip a byte inside the needle payload in volume_0001.dat, restart.
    let _ = srv.stop_gracefully();
    let vol_path = data_dir.join("volume_0001.dat");
    let mut vol_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&vol_path)
        .expect("open volume_00001.dat");
    let mut vol_bytes = Vec::new();
    vol_file.read_to_end(&mut vol_bytes).unwrap();
    let marker_pos = vol_bytes
        .windows(marker.len())
        .position(|w| w == marker)
        .expect("locate needle payload marker in volume_00001.dat");
    let flip_pos = marker_pos + marker.len() + 8;
    let flipped = vol_bytes[flip_pos] ^ 0xFF;
    vol_file.seek(SeekFrom::Start(flip_pos as u64)).unwrap();
    vol_file.write_all(&[flipped]).unwrap();
    vol_file.sync_all().unwrap();
    drop(vol_file);

    let srv2 = SpawnedServer::start(
        &dir,
        &[
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--durability",
            "strict",
            "--security-audit-sink",
            &hook_url,
            "--security-audit-webhook-secret-file",
            secret_file.to_str().unwrap(),
        ],
        &env_vars,
    );
    let (st, _, _, sig_corrupt_get) = signed_http(
        srv2.addr,
        root_ak,
        root_sk,
        "GET",
        "/audit-lock-bkt/corrupt-target.bin",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 500, "corrupted needle read must fail with 500");
    leaked_secret_probes.push(sig_corrupt_get);
    let ev_corrupt = wait_for_event_type(&received, webhook_secret, "read_corrupt_needle").await;
    assert_eq!(ev_corrupt["category"], "scrub_integrity");
    assert_eq!(ev_corrupt["severity"], "critical");
    assert_eq!(ev_corrupt["outcome"], "detected");

    // Verify ZERO secret leaks across EVERY emitted audit record!
    let (_events, raws) = decode_webhook_events(&received, webhook_secret);
    assert!(raws.len() >= 8, "expected >= 8 audit records, got {}", raws.len());
    for raw in &raws {
        for probe in &leaked_secret_probes {
            assert!(
                !raw.contains(probe.as_str()),
                "SECRET LEAKED ({:?}) in audit record: {}",
                probe,
                raw
            );
        }
        let lower = raw.to_ascii_lowercase();
        assert!(
            !lower.contains("x-amz-server-side-encryption-customer-key"),
            "SSE-C header leaked in audit record: {}",
            raw
        );
    }

    let _ = srv2.stop_and_stderr();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_security_audit_sink_mtls_syslog_spiffe_denial_and_clock_guard_freeze() {
    // Part 1: mTLS RFC 5424/5425 Syslog + mTLS SPIFFE denial
    {
        let dir = temp_dir("syslog_spiffe");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let server_key = copy_private_key(&dir, &mtls_fixture("server.key"), "server.key");
        let sink_client_key = copy_private_key(&dir, &mtls_fixture("writer.key"), "writer.key");
        let iam_cfg = write_secret_file(
            &dir,
            "awanfs.toml",
            r#"[[users]]
name = "writer"
access_key = "AK901WRITER00000001"
secret_key = "WriterSecretKeyForMtlsAudit901NeverLeak"
client_cert_uri = "spiffe://awanfs.test/ns/app/sa/writer"
policy = '''{"Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::allowed-only/*"}]}'''
"#,
            0o600,
        );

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
                                while let Some(sp) = buf.iter().position(|&b| b == b' ') {
                                    let len: usize = std::str::from_utf8(&buf[..sp])
                                        .unwrap()
                                        .parse()
                                        .unwrap();
                                    if buf.len() < sp + 1 + len {
                                        break;
                                    }
                                    let msg =
                                        String::from_utf8(buf[sp + 1..sp + 1 + len].to_vec())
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

        let syslog_uri = format!("syslog+tls://127.0.0.1:{}", syslog_addr.port());
        let srv = SpawnedServer::start(
            &dir,
            &[
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--cert",
                mtls_fixture("server.pem").to_str().unwrap(),
                "--key",
                server_key.to_str().unwrap(),
                "--client-ca",
                mtls_fixture("ca.pem").to_str().unwrap(),
                "--client-cert",
                "optional",
                "--config",
                iam_cfg.to_str().unwrap(),
                "--security-audit-sink",
                &syslog_uri,
                "--security-audit-tls-ca-file",
                mtls_fixture("server_ca.pem").to_str().unwrap(),
                "--security-audit-tls-cert-file",
                mtls_fixture("writer.pem").to_str().unwrap(),
                "--security-audit-tls-key-file",
                sink_client_key.to_str().unwrap(),
            ],
            &[],
        );

        // Connect with unmapped mTLS client certificate (`reader.pem` has SPIFFE URI not in awanfs.toml)
        let reader_key = copy_private_key(&dir, &mtls_fixture("reader.key"), "reader.key");
        let client_tls = s3_server::tls::client_config(
            Some(&mtls_fixture("server_ca.pem")),
            Some(&mtls_fixture("reader.pem")),
            Some(&reader_key),
            vec![b"http/1.1".to_vec()],
        )
        .unwrap();
        let tcp = TcpStream::connect(srv.addr).await.unwrap();
        let connector = tokio_rustls::TlsConnector::from(client_tls);
        let tls = connector
            .connect(ServerName::try_from("127.0.0.1".to_string()).unwrap(), tcp)
            .await
            .unwrap();
        let host = format!("127.0.0.1:{}", srv.addr.port());
        let (st, _, _) = raw_http_over(tls, &host, "GET", "/", &[], b"").await;
        assert_eq!(st, 403, "unmapped SPIFFE client cert must be denied with 403");

        let mut got = Vec::new();
        for _ in 0..100 {
            let snap = frames.lock().unwrap().clone();
            if !snap.is_empty() {
                got = snap;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(!got.is_empty(), "expected RFC 5424 syslog frame for SPIFFE denial");
        let (uris, frame) = &got[0];
        assert_eq!(
            uris,
            &vec!["spiffe://awanfs.test/ns/app/sa/writer".to_string()],
            "syslog sink must authenticate via mTLS client certificate"
        );
        assert!(frame.starts_with("<84>1 "), "RFC 5424 authpriv.warning PRI <84>1: {}", frame);
        assert!(frame.contains(" awanfs "), "RFC 5424 APP-NAME: {}", frame);
        assert!(
            frame.contains(" security-audit - {"),
            "RFC 5424 MSGID+SD+JSON: {}",
            frame
        );
        let json_start = frame.find('{').unwrap();
        let ev: serde_json::Value = serde_json::from_str(&frame[json_start..]).unwrap();
        assert_valid_audit_schema(&ev);
        assert_eq!(ev["category"], "auth_denial");
        assert_eq!(ev["event_type"], "mtls_spiffe_denied");
        assert_eq!(ev["auth_type"], "mtls_spiffe");
        assert_eq!(ev["http_status"], 403);
        let _ = srv.stop_and_stderr();
    }

    // Part 2: ClockGuard boot-time forward wall-clock jump freeze via `clock.checkpoint` + `ndjson+file://`
    {
        let dir = temp_dir("clock_guard_freeze");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let audit_path = dir.join("audit.ndjson");
        let sink_uri = file_uri("ndjson+file", &audit_path);

        let now_ns = SystemClock.now_ns();
        let jumped_back_wall = now_ns.saturating_sub(3_600 * 1_000_000_000);
        let cp = ClockCheckpoint {
            version: CLOCK_CHECKPOINT_VERSION,
            last_persisted_wall_ns: jumped_back_wall,
            monotonic_uptime_delta: 0,
            anchor_wall_ns: Some(jumped_back_wall),
            anchor_os_monotonic_ns: SystemClock.os_monotonic_ns(),
            os_boot_id: SystemClock.os_boot_id(),
            os_monotonic_ns: SystemClock.os_monotonic_ns(),
            frozen: false,
        };
        write_checkpoint(&data_dir.join(CLOCK_CHECKPOINT_FILE), &cp).unwrap();

        let srv = SpawnedServer::start(
            &dir,
            &[
                "--allow-anonymous",
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--security-audit-sink",
                &sink_uri,
            ],
            &[],
        );

        let (st, hdrs, _) = raw_http(srv.addr, "GET", "/_awanfs/health/ready", &[], b"").await;
        assert_eq!(st, 200);
        assert_eq!(
            hdrs.get("x-awanfs-clock-frozen").map(String::as_str),
            Some("true"),
            "ClockGuard must be frozen after +3600s jump checkpoint"
        );

        let mut freeze_ev = None;
        for _ in 0..100 {
            if let Ok(text) = std::fs::read_to_string(&audit_path) {
                for line in text.lines().filter(|l| !l.trim().is_empty()) {
                    let v: serde_json::Value = serde_json::from_str(line).expect("valid NDJSON");
                    assert_valid_audit_schema(&v);
                    if v.get("event_type").and_then(|x| x.as_str()) == Some("clock_guard_freeze") {
                        freeze_ev = Some(v);
                        break;
                    }
                }
            }
            if freeze_ev.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let ev = freeze_ev.expect("expected clock_guard_freeze audit event in ndjson+file:// sink");
        assert_eq!(ev["category"], "clock_guard");
        assert_eq!(ev["severity"], "critical");
        assert_eq!(ev["outcome"], "frozen");
        let _ = srv.stop_and_stderr();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_security_audit_sink_default_bounded_drop_vs_strict_fail_closed_and_recovery() {
    // Part 1: Default bounded-drop with stalled SIEM never blocks S3, increments drop/lag metrics,
    // and never interferes with an independent `--event-sink`.
    {
        let stall_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stall_addr = stall_listener.local_addr().unwrap();
        let held: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));
        let held_c = Arc::clone(&held);
        let stall_task = tokio::spawn(async move {
            while let Ok((s, _)) = stall_listener.accept().await {
                held_c.lock().unwrap().push(s);
            }
        });

        let dir = temp_dir("stalled_siem");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let ev_file = dir.join("commit-events.ndjson");
        let ev_uri = file_uri("file", &ev_file);
        let stall_url = format!("http://{}/stalled-siem", stall_addr);
        let ak = "AK901STALL00000001";
        let sk = "StallTestSecretKey901NeverLeak000000001";

        let srv = SpawnedServer::start(
            &dir,
            &[
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--durability",
                "fast",
                "--event-sink",
                &ev_uri,
                "--security-audit-sink",
                &stall_url,
                "--security-audit-queue-capacity",
                "4",
            ],
            &[("AWANFS_ACCESS_KEY", ak), ("AWANFS_SECRET_KEY", sk)],
        );

        let (st, _, _, _) = signed_http(srv.addr, ak, sk, "PUT", "/stall-bkt", &[], b"").await;
        assert_eq!(st, 200);

        let t0 = Instant::now();
        for i in 0..30 {
            // Trigger invalid-auth audit events + valid S3 PUTs interleaved while SIEM is stalled
            let (st_bad, _, _) = raw_http(
                srv.addr,
                "GET",
                &format!("/stall-bkt/probe-{}", i),
                &[("authorization", "AWS4-HMAC-SHA256 Credential=BAD/20261225/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00")],
                b"",
            )
            .await;
            assert!(st_bad == 400 || st_bad == 403, "bad auth status {}", st_bad);
        }
        let (st_ok, _, _, _) =
            signed_http(srv.addr, ak, sk, "PUT", "/stall-bkt/ok.txt", &[], b"alive").await;
        assert_eq!(st_ok, 200, "S3 PUT must succeed while SIEM is stalled");
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "30 audited denials + PUT took {:?}; stalled SIEM must never deadlock S3 workers",
            elapsed
        );

        let mut last_metrics = String::new();
        let mut dropped = 0u64;
        let mut high_water = 0u64;
        let mut ev_delivered = 0u64;
        for _ in 0..60 {
            let (st, _, body) = raw_http(srv.addr, "GET", "/_awanfs/metrics", &[], b"").await;
            assert_eq!(st, 200);
            last_metrics = String::from_utf8_lossy(&body).into_owned();
            dropped = parse_metric_value(
                &last_metrics,
                "awanfs_sink_events_dropped_total{sink=\"security_audit\"}",
            )
            .unwrap_or(0);
            high_water = parse_metric_value(
                &last_metrics,
                "awanfs_sink_queue_lag_high_water{sink=\"security_audit\"}",
            )
            .unwrap_or(0);
            ev_delivered = parse_metric_value(
                &last_metrics,
                "awanfs_sink_events_delivered_total{sink=\"event\"}",
            )
            .unwrap_or(0);
            if dropped >= 15 && high_water >= 4 && ev_delivered >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            dropped >= 15,
            "expected security_audit drops >= 15, got {}\n{}",
            dropped,
            last_metrics
        );
        assert!(
            high_water >= 4,
            "expected security_audit high_water >= 4, got {}\n{}",
            high_water,
            last_metrics
        );
        assert_eq!(
            parse_metric_value(&last_metrics, "awanfs_sink_events_dropped_total{sink=\"event\"}"),
            Some(0),
            "event sink must be completely unaffected by stalled security_audit sink\n{}",
            last_metrics
        );
        assert!(ev_delivered >= 2, "event sink must keep delivering commits");

        let _ = srv.stop_and_stderr();
        stall_task.abort();
        drop(held);
    }

    // Part 2: `--security-audit-strict` fails closed with 503 when SIEM is down and recovers automatically
    {
        let dir = temp_dir("strict_recovery");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let healthy = Arc::new(AtomicBool::new(true));
        let (hook_url, received) = start_controllable_webhook(Arc::clone(&healthy)).await;
        let ak = "AK901STRICT0000001";
        let sk = "StrictTestSecretKey901NeverLeak00000001";

        let srv = SpawnedServer::start(
            &dir,
            &[
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--security-audit-sink",
                &hook_url,
                "--security-audit-strict",
                "--security-audit-queue-capacity",
                "4",
            ],
            &[("AWANFS_ACCESS_KEY", ak), ("AWANFS_SECRET_KEY", sk)],
        );

        let (st, _, _, _) = signed_http(srv.addr, ak, sk, "PUT", "/strict-bkt", &[], b"").await;
        assert_eq!(st, 200);
        let initial_policy = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":{"AWS":"*"},"Action":"s3:DeleteObject","Resource":"arn:aws:s3:::strict-bkt/*"}]}"#;
        let (st, _, _, _) = signed_http(
            srv.addr,
            ak,
            sk,
            "PUT",
            "/strict-bkt?policy",
            &[],
            initial_policy,
        )
        .await;
        assert_eq!(st, 204);

        // Wait for initial policy change audit event to deliver while collector is healthy
        for _ in 0..80 {
            if !received.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(received.lock().unwrap().len(), 1);

        // Take SIEM collector down (HTTP 500) and emit one audited event to transition sink to degraded
        healthy.store(false, Ordering::Release);
        let (st, _, _) = raw_http(
            srv.addr,
            "GET",
            "/strict-bkt/trigger-outage",
            &[("authorization", "AWS4-HMAC-SHA256 Credential=BAD/20261225/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00")],
            b"",
        )
        .await;
        assert!(st == 400 || st == 403);

        // Wait until delivery error counter increments (marking strict sink degraded)
        for _ in 0..100 {
            let (st, _, body) = raw_http(srv.addr, "GET", "/_awanfs/metrics", &[], b"").await;
            assert_eq!(st, 200);
            let txt = String::from_utf8_lossy(&body);
            if parse_metric_value(&txt, "awanfs_sink_delivery_errors_total{sink=\"security_audit\"}")
                .unwrap_or(0)
                >= 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // Security-critical mutations MUST now fail closed with 503 ServiceUnavailable!
        let attacker_policy = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:*","Resource":"arn:aws:s3:::strict-bkt/*"}]}"#;
        let (st_pol, _, body_pol, _) = signed_http(
            srv.addr,
            ak,
            sk,
            "PUT",
            "/strict-bkt?policy",
            &[],
            attacker_policy,
        )
        .await;
        assert_eq!(
            st_pol,
            503,
            "strict mode must fail closed with 503 when SIEM is degraded, body: {}",
            String::from_utf8_lossy(&body_pol)
        );
        assert!(
            String::from_utf8_lossy(&body_pol).contains("ServiceUnavailable"),
            "expected ServiceUnavailable XML: {}",
            String::from_utf8_lossy(&body_pol)
        );

        // Verify original bucket policy was NOT modified!
        let (st_get_pol, _, got_pol, _) =
            signed_http(srv.addr, ak, sk, "GET", "/strict-bkt?policy", &[], b"").await;
        assert_eq!(st_get_pol, 200);
        assert_eq!(got_pol, initial_policy, "refused mutation must not alter bucket policy");

        // Verify strict rejection counter incremented, dropped stayed 0, and admin metrics remained reachable
        let (st_m, _, m_body) = raw_http(srv.addr, "GET", "/_awanfs/metrics", &[], b"").await;
        assert_eq!(st_m, 200);
        let m_txt = String::from_utf8_lossy(&m_body);
        assert!(
            parse_metric_value(&m_txt, "awanfs_security_audit_strict_rejections_total").unwrap_or(0) >= 1,
            "expected awanfs_security_audit_strict_rejections_total >= 1\n{}",
            m_txt
        );
        assert_eq!(
            parse_metric_value(&m_txt, "awanfs_sink_events_dropped_total{sink=\"security_audit\"}"),
            Some(0),
            "pre-mutation strict 503 rejections must NOT inflate awanfs_sink_events_dropped_total\n{}",
            m_txt
        );

        // Restore SIEM collector -> worker retries with bounded backoff and recovers automatically!
        healthy.store(true, Ordering::Release);
        let mut recovered = false;
        let pab_xml = br#"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>"#;
        for _ in 0..80 {
            let (st_rec, _, _, _) = signed_http(
                srv.addr,
                ak,
                sk,
                "PUT",
                "/strict-bkt?publicAccessBlock",
                &[],
                pab_xml,
            )
            .await;
            if st_rec == 200 {
                recovered = true;
                break;
            }
            assert_eq!(st_rec, 503, "unexpected status while waiting for recovery: {}", st_rec);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            recovered,
            "strict audit sink must automatically recover once SIEM collector returns"
        );

        // Confirm recovered audit event arrived at SIEM
        let mut saw_pab = false;
        for _ in 0..80 {
            let snap = received.lock().unwrap().clone();
            if snap
                .iter()
                .any(|(_, b)| String::from_utf8_lossy(b).contains("PutPublicAccessBlock"))
            {
                saw_pab = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(saw_pab, "expected PutPublicAccessBlock audit event after SIEM recovery");

        let _ = srv.stop_and_stderr();
    }

    // Part 3: Concurrent strict TOCTOU test (`queue_capacity = 2` + stalled SIEM + 8 concurrent
    // PutBucketPolicy requests) proves OwnedPermit reservation admits at most 2, rejects the rest
    // with 503 ServiceUnavailable, and drops ZERO audit events.
    {
        let stall_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stall_addr = stall_listener.local_addr().unwrap();
        let held: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));
        let held_c = Arc::clone(&held);
        let accepted_notify = Arc::new(tokio::sync::Notify::new());
        let accepted_c = Arc::clone(&accepted_notify);
        let stall_task = tokio::spawn(async move {
            while let Ok((s, _)) = stall_listener.accept().await {
                held_c.lock().unwrap().push(s);
                accepted_c.notify_waiters();
            }
        });

        let dir = temp_dir("strict_toctou");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let stall_url = format!("http://{}/stalled-strict", stall_addr);
        let ak = "AK901TOCTOU0000001";
        let sk = "ToctouTestSecretKey901NeverLeak00000001";

        let srv = SpawnedServer::start(
            &dir,
            &[
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--security-audit-sink",
                &stall_url,
                "--security-audit-strict",
                "--security-audit-queue-capacity",
                "2",
            ],
            &[("AWANFS_ACCESS_KEY", ak), ("AWANFS_SECRET_KEY", sk)],
        );

        let (st, _, _, _) = signed_http(srv.addr, ak, sk, "PUT", "/toctou-bkt", &[], b"").await;
        assert_eq!(st, 200);

        // Pin the sink worker onto a stalled TCP connection so the bounded queue (cap=2) cannot drain.
        let (st_pin, _, _) = raw_http(
            srv.addr,
            "GET",
            "/toctou-bkt/pin-worker",
            &[("authorization", "AWS4-HMAC-SHA256 Credential=BAD/20261225/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00")],
            b"",
        )
        .await;
        assert!(st_pin == 400 || st_pin == 403);
        let _ = tokio::time::timeout(Duration::from_secs(3), accepted_notify.notified()).await;
        // Brief pause to ensure the worker has already dequeued the pin event and is blocked on I/O.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let mut tasks = Vec::new();
        for i in 0..8 {
            let addr = srv.addr;
            tasks.push(tokio::spawn(async move {
                let pol = format!(
                    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Deny","Principal":{{"AWS":"*"}},"Action":"s3:DeleteObject","Resource":"arn:aws:s3:::toctou-bkt/p{}/*"}}]}}"#,
                    i
                );
                let (st, _, _, _) = signed_http(
                    addr,
                    ak,
                    sk,
                    "PUT",
                    "/toctou-bkt?policy",
                    &[],
                    pol.as_bytes(),
                )
                .await;
                st
            }));
        }
        let mut ok_count = 0usize;
        let mut rej_count = 0usize;
        for t in tasks {
            let st = t.await.unwrap();
            if st == 204 {
                ok_count += 1;
            } else {
                assert_eq!(st, 503, "unexpected non-204 status in strict TOCTOU burst: {}", st);
                rej_count += 1;
            }
        }
        assert!(
            ok_count <= 2,
            "strict mode with queue_capacity=2 must admit at most 2 concurrent PutBucketPolicy mutations (admitted {}, rejected {})",
            ok_count,
            rej_count
        );
        assert_eq!(ok_count + rej_count, 8);
        assert!(rej_count >= 6, "expected >= 6 strict 503 rejections, got {}", rej_count);

        let (st_m, _, m_body) = raw_http(srv.addr, "GET", "/_awanfs/metrics", &[], b"").await;
        assert_eq!(st_m, 200);
        let m_txt = String::from_utf8_lossy(&m_body);
        assert_eq!(
            parse_metric_value(&m_txt, "awanfs_sink_events_dropped_total{sink=\"security_audit\"}"),
            Some(0),
            "strict OwnedPermit reservation must drop ZERO audit events under concurrent burst\n{}",
            m_txt
        );
        assert!(
            parse_metric_value(&m_txt, "awanfs_security_audit_strict_rejections_total").unwrap_or(0)
                >= rej_count as u64,
            "expected strict rejection counter >= {}\n{}",
            rej_count,
            m_txt
        );

        let _ = srv.stop_and_stderr();
        stall_task.abort();
        drop(held);
    }
}

#[test]
fn binary_security_audit_sink_fails_closed_on_invalid_config_and_documents_help() {
    let dir = temp_dir("invalid_cfg");
    let existing_file_uri = file_uri("file", &dir.join("audit.ndjson"));
    let secret_ok = write_secret_file(&dir, "ok.secret", "valid-hmac-secret\n", 0o600);
    let server_cert = mtls_fixture("server.pem");
    let server_key = copy_private_key(&dir, &mtls_fixture("server.key"), "srv.key");

    let mut cases: Vec<InvalidConfigCase<'_>> = vec![
        (
            vec!["--allow-anonymous".into(), "--security-audit-strict".into()],
            vec![],
            "--security-audit-strict",
        ),
        (
            vec!["--allow-anonymous".into(), "--security-audit-queue-capacity".into(), "16".into()],
            vec![],
            "--security-audit-queue-capacity",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--security-audit-sink".into(),
                existing_file_uri.clone(),
                "--security-audit-queue-capacity".into(),
                "0".into(),
            ],
            vec![],
            "--security-audit-queue-capacity",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--security-audit-webhook-secret-file".into(),
                secret_ok.to_str().unwrap().into(),
            ],
            vec![],
            "--security-audit-webhook-secret-file",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--security-audit-sink".into(),
                existing_file_uri.clone(),
                "--security-audit-webhook-secret-file".into(),
                secret_ok.to_str().unwrap().into(),
            ],
            vec![],
            "http:// or https://",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--security-audit-sink".into(),
                "http://169.254.169.254/latest/meta-data/".into(),
            ],
            vec![],
            "blocked",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--security-audit-sink".into(),
                "http://metadata.google.internal/audit".into(),
            ],
            vec![],
            "blocked",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--security-audit-sink".into(),
                "https://127.0.0.1:9443/audit".into(),
                "--security-audit-tls-cert-file".into(),
                mtls_fixture("writer.pem").to_str().unwrap().into(),
            ],
            vec![],
            "--security-audit-tls-key-file",
        ),
        (
            vec![
                "--allow-anonymous".into(),
                "--security-audit-sink".into(),
                "http://127.0.0.1:9000/audit".into(),
                "--security-audit-tls-ca-file".into(),
                mtls_fixture("server_ca.pem").to_str().unwrap().into(),
            ],
            vec![],
            "https:// or syslog+tls://",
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
                "--security-audit-sink".into(),
                "http://198.51.100.10:8080/audit".into(),
            ],
            vec![
                ("AWANFS_ACCESS_KEY", "AKPRODTEST0000000001"),
                ("AWANFS_SECRET_KEY", "Zq7v1Xb9Lw2Rk8Ty4Hn6Pm3Jc5Gd0Fs2Ae7Ui9Oo"),
            ],
            "production",
        ),
        (
            vec!["--allow-anonymous".into()],
            vec![("AWANFS_SECURITY_AUDIT_STRICT", "notabool")],
            "AWANFS_SECURITY_AUDIT_STRICT",
        ),
    ];

    #[cfg(unix)]
    {
        let bad_perms = write_secret_file(&dir, "world.secret", "too-open-secret\n", 0o644);
        cases.push((
            vec![
                "--allow-anonymous".into(),
                "--security-audit-sink".into(),
                "http://127.0.0.1:9999/audit".into(),
                "--security-audit-webhook-secret-file".into(),
                bad_perms.to_str().unwrap().into(),
            ],
            vec![],
            "chmod 600",
        ));
    }

    for (args, env, expected_substr) in cases {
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
            cc_stdout
                .to_ascii_lowercase()
                .contains(&expected_substr.to_ascii_lowercase()),
            "check-config missing {:?} for {:?}\nstdout:\n{}",
            expected_substr,
            args,
            cc_stdout
        );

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
            d_stderr
                .to_ascii_lowercase()
                .contains(&expected_substr.to_ascii_lowercase()),
            "daemon stderr missing {:?} for {:?}\nstderr:\n{}",
            expected_substr,
            args,
            d_stderr
        );
    }

    let help = clean_awanfs_cmd().arg("--help").output().expect("run --help");
    assert_eq!(help.status.code(), Some(0));
    let help_txt = String::from_utf8_lossy(&help.stdout);
    for flag in [
        "--security-audit-sink",
        "--security-audit-strict",
        "--security-audit-queue-capacity",
        "--security-audit-webhook-secret-file",
        "--security-audit-tls-ca-file",
        "--security-audit-tls-cert-file",
        "--security-audit-tls-key-file",
    ] {
        assert!(help_txt.contains(flag), "--help missing {}", flag);
    }
}

#[tokio::test]
async fn runtime_clock_guard_freeze_recovery_and_background_scrub_emit_audit_events() {
    use s3_server::clock::ManualClock;
    use s3_server::metrics::SinkMetrics;
    use s3_server::profile::Profile;
    use s3_server::security_audit::{SecurityAuditCategory, SecurityAuditEvent, SecurityAuditSink};
    use s3_server::sink::{SecretRegistry, SinkConfig, SinkTarget};
    use s3_server::S3ServiceState;

    let dir = temp_dir("runtime_clock_scrub");
    let data_dir = dir.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let audit_path = dir.join("runtime-audit.ndjson");

    let clock = Arc::new(ManualClock::new(1_735_149_600_000_000_000));
    let state = Arc::new(
        S3ServiceState::try_with_data_dir_and_clock(&data_dir, clock.clone()).unwrap(),
    );
    let target = SinkTarget::NdjsonFile {
        path: audit_path.clone(),
    };
    let validated = SinkConfig::new("security_audit", "--security-audit-sink", target)
        .validate(Profile::Default)
        .unwrap();
    let audit_sink = SecurityAuditSink::start(
        validated,
        Arc::new(SinkMetrics::new()),
        clock.clone(),
        Arc::new(SecretRegistry::new()),
    )
    .unwrap();
    state.attach_security_audit_sink(Arc::clone(&audit_sink));

    // 1. Runtime forward wall-clock jump (+1800s > 900s) -> clock_guard_freeze
    assert!(!state.sample_clock().1);
    clock.jump_wall(1_800 * 1_000_000_000);
    assert!(state.sample_clock().1, "expected ClockGuard freeze after +1800s jump");

    // 2. Runtime wall clock returns inside threshold -> clock_guard_recovered
    clock.set_wall_only(1_735_149_600_000_000_000);
    assert!(!state.sample_clock().1, "expected ClockGuard recovery");

    // 3. Background scrub pass detects a simulated corrupt needle on disk
    let b_id = state.engine.write().create_bucket("scrub-bkt").unwrap();
    let mut payload = vec![0x77u8; 4096];
    let marker = b"BG_SCRUB_CORRUPT_901_MARKER";
    payload[128..128 + marker.len()].copy_from_slice(marker);
    let (_vm, loc, _g) = state
        .write_to_active_at(b_id, "bg-corrupt.bin", &payload, 0, 0, 0, None)
        .unwrap();
    state.sync_all_volumes().unwrap();
    let vol_path = data_dir.join(format!("volume_{:04}.dat", loc.volume_id));
    let mut vf = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&vol_path)
        .unwrap();
    let mut bytes = Vec::new();
    vf.read_to_end(&mut bytes).unwrap();
    let pos = bytes
        .windows(marker.len())
        .position(|w| w == marker)
        .expect("find marker in volume");
    vf.seek(SeekFrom::Start((pos + marker.len() + 4) as u64)).unwrap();
    vf.write_all(&[bytes[pos + marker.len() + 4] ^ 0xFF]).unwrap();
    vf.sync_all().unwrap();
    drop(vf);

    let report = state.scrub_pass();
    assert_eq!(report.bad, 1, "background scrub must detect 1 corrupt needle");

    assert!(audit_sink.shutdown(Duration::from_secs(3)).await);
    let text = std::fs::read_to_string(&audit_path).unwrap();
    let events: Vec<SecurityAuditEvent> = text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        events
            .iter()
            .any(|e| e.category == SecurityAuditCategory::ClockGuard && e.event_type == "clock_guard_freeze"),
        "missing runtime clock_guard_freeze: {:?}",
        events
    );
    assert!(
        events
            .iter()
            .any(|e| e.category == SecurityAuditCategory::ClockGuard && e.event_type == "clock_guard_recovered"),
        "missing runtime clock_guard_recovered: {:?}",
        events
    );
    assert!(
        events
            .iter()
            .any(|e| e.category == SecurityAuditCategory::ScrubIntegrity && e.event_type == "scrub_corrupt_needle"),
        "missing background scrub_corrupt_needle: {:?}",
        events
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_security_audit_sink_audits_cleartext_ssec_and_website_403_without_leaks() {
    let dir = temp_dir("cleartext_ssec_website");
    let data_dir = dir.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let audit_path = dir.join("twin-audit.ndjson");
    let sink_uri = file_uri("ndjson+file", &audit_path);
    let ak = "AK901TWIN000000001";
    let sk = "TwinSurfaceSecretKey901NeverLeak00000001";

    // Start awanfs WITHOUT --allow-ssec-over-http AND WITH --website-listen 127.0.0.1:0
    let srv = SpawnedServer::start(
        &dir,
        &[
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--website-listen",
            "127.0.0.1:0",
            "--security-audit-sink",
            &sink_uri,
        ],
        &[("AWANFS_ACCESS_KEY", ak), ("AWANFS_SECRET_KEY", sk)],
    );

    let mut web_addr = None;
    for _ in 0..80 {
        let out = std::fs::read_to_string(&srv.stdout_path).unwrap_or_default();
        if let Some(rest) = out.split("Website endpoints on http://").nth(1) {
            if let Some(tok) = rest.split_whitespace().next() {
                if let Ok(parsed) = tok.parse::<SocketAddr>() {
                    web_addr = Some(parsed);
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let web_addr = web_addr.expect("parse --website-listen address from stdout");

    // Create bucket and enable static website hosting (kept private — no public bucket policy!)
    let (st, _, _, _) = signed_http(srv.addr, ak, sk, "PUT", "/private-web-bkt", &[], b"").await;
    assert_eq!(st, 200);
    let web_xml = br#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>"#;
    let (st, _, _, _) = signed_http(
        srv.addr,
        ak,
        sk,
        "PUT",
        "/private-web-bkt?website",
        &[],
        web_xml,
    )
    .await;
    assert_eq!(st, 200);

    // 1. Cleartext SSE-C PutObject over plain HTTP (WITHOUT --allow-ssec-over-http) -> 400 InvalidRequest
    //    Embed lowercase percent-encoded SSE-C key inside the URI path to prove lowercase scrubbing!
    let raw_key: [u8; 32] = [
        0xFB, 0xFF, 0xFE, 0x3E, 0x3F, 0x7E, 0x7F, 0xBE, 0xBF, 0xAA, 0x55, 0x11, 0x22, 0x33, 0x44,
        0x55, 0x66, 0x77, 0x88, 0x99, 0xAB, 0xCD, 0xEF, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
        0x08, 0xFF,
    ];
    let key_b64 = base64_encode(&raw_key);
    assert!(
        key_b64.contains('+') || key_b64.contains('/') || key_b64.contains('='),
        "test SSE-C key must exercise percent-encoding: {}",
        key_b64
    );
    let key_lower_enc = key_b64
        .replace('+', "%2b")
        .replace('/', "%2f")
        .replace('=', "%3d");
    let key_md5 = {
        use md5::{Digest, Md5};
        base64_encode(&Md5::digest(raw_key))
    };
    let ssec_path = format!("/private-web-bkt/cleartext-{}.bin", key_lower_enc);
    let (st_ssec, _, body_ssec, sig_ssec) = signed_http(
        srv.addr,
        ak,
        sk,
        "PUT",
        &ssec_path,
        &[
            ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
            ("x-amz-server-side-encryption-customer-key", &key_b64),
            ("x-amz-server-side-encryption-customer-key-md5", &key_md5),
        ],
        b"cleartext-refused",
    )
    .await;
    assert_eq!(
        st_ssec,
        400,
        "cleartext SSE-C must fail closed with 400: {}",
        String::from_utf8_lossy(&body_ssec)
    );

    // 2. Request private website bucket on --website-listen -> 403 Forbidden -> website_authz_denied
    let web_stream = TcpStream::connect(web_addr).await.unwrap();
    let (st_web, _, _) = raw_http_over(
        web_stream,
        &format!("private-web-bkt.localhost:{}", web_addr.port()),
        "GET",
        "/secret.html",
        &[],
        b"",
    )
    .await;
    assert_eq!(st_web, 403, "private website bucket request must return 403");

    let mut saw_ssec_refused = false;
    let mut saw_website_denied = false;
    let mut final_text = String::new();
    for _ in 0..100 {
        if let Ok(text) = std::fs::read_to_string(&audit_path) {
            final_text = text;
            saw_ssec_refused = false;
            saw_website_denied = false;
            for line in final_text.lines().filter(|l| !l.trim().is_empty()) {
                let ev: serde_json::Value = serde_json::from_str(line).expect("valid audit JSON");
                assert_valid_audit_schema(&ev);
                if ev["category"] == "auth_denial"
                    && ev["event_type"] == "ssec_cleartext_refused"
                    && ev["http_status"] == 400
                {
                    saw_ssec_refused = true;
                }
                if ev["category"] == "auth_denial"
                    && ev["event_type"] == "website_authz_denied"
                    && ev["http_status"] == 403
                    && ev["bucket"] == "private-web-bkt"
                {
                    saw_website_denied = true;
                }
            }
            if saw_ssec_refused && saw_website_denied {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_ssec_refused,
        "expected ssec_cleartext_refused audit event in:\n{}",
        final_text
    );
    assert!(
        saw_website_denied,
        "expected website_authz_denied audit event in:\n{}",
        final_text
    );

    // Zero secret leakage across raw, uppercase, and lowercase percent-encoded variants!
    let key_upper_enc = uri_encode(&key_b64);
    for forbidden in [
        sk,
        key_b64.as_str(),
        key_lower_enc.as_str(),
        key_upper_enc.as_str(),
        key_md5.as_str(),
        sig_ssec.as_str(),
    ] {
        assert!(
            !final_text.contains(forbidden),
            "secret {:?} leaked into audit file:\n{}",
            forbidden,
            final_text
        );
    }

    let _ = srv.stop_and_stderr();
}


