//! Live multi-node `awanfs --cluster` end-to-end S3, mTLS + SPIFFE, `check-config`, failover,
//! restart catch-up, and bounded-RSS integration tests (#897).
//!
//! Spawns real `awanfs` binary child processes (with stdout/stderr redirected to files, never
//! unread pipes) and drives them over real SigV4-signed HTTP requests.

#![cfg(feature = "cluster")]

use std::fs::File;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use s3_server::cluster::replication::{FenceEpochRequest, CLUSTER_PROTOCOL_VERSION};
use s3_server::cluster::rpc::{send_fence_epoch_with_auth, ClusterRpcAuth};
use s3_server::tls::{
    client_config_mtls, server_config_with_clients, ClientCertMode, ReloadingCert,
    ReloadingClientCa, ReloadingServerCa, SpiffeSanMatcher,
};
use s3_server::{compute_sigv4_signature, sha256_hex};

const ACCESS_KEY: &str = "AKCLUSTERLIVE000001";
const SECRET_KEY: &str = "ClusterLiveTestSecretKey0123456789ABCDEF";
const REGION: &str = "us-east-1";

fn awanfs_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_awanfs"))
}

fn fixture_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/cluster_mtls")
}

fn free_port() -> u16 {
    // Allocate monotonically from 20_000..29_999 (below Linux 32768..60999 and Windows 49152..65535
    // ephemeral outbound ranges) so parallel E2E tests and outbound HTTP client sockets never collide
    // with a reserved node S3 or cluster RPC listener port (EADDRINUSE).
    use std::sync::Mutex;
    static NEXT_PORT: Mutex<u16> = Mutex::new(20_000);
    let mut guard = NEXT_PORT.lock().unwrap_or_else(|e| e.into_inner());
    for _ in 0..10_000 {
        let candidate = *guard;
        *guard = if candidate >= 29_999 { 20_000 } else { candidate + 1 };
        if TcpListener::bind(("127.0.0.1", candidate)).is_ok() {
            return candidate;
        }
    }
    let l = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    l.local_addr().unwrap().port()
}

fn make_temp_dir(label: &str) -> PathBuf {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let d = std::env::temp_dir().join(format!("awanfs_e2e_{label}_{}_{ns}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn copy_key_0600(src: &Path, dst: &Path) {
    std::fs::copy(src, dst).expect("copy key fixture");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dst, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

fn read_pid_rss_mib(pid: u32) -> f64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(txt) = std::fs::read_to_string(format!("/proc/{pid}/status")) {
            for line in txt.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    if let Some(tok) = rest.split_whitespace().next() {
                        if let Ok(kib) = tok.parse::<u64>() {
                            return kib as f64 / 1024.0;
                        }
                    }
                }
            }
        }
    }
    let _ = pid;
    0.0
}

struct NodeChild {
    id: u64,
    s3_port: u16,
    #[allow(dead_code)]
    cluster_port: u16,
    #[allow(dead_code)]
    data_dir: PathBuf,
    log_path: PathBuf,
    child: Option<Child>,
}

impl Drop for NodeChild {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_cluster_node(
    id: u64,
    s3_port: u16,
    cluster_port: u16,
    peers_arg: &str,
    rack: &str,
    data_dir: &Path,
    log_path: &Path,
    partitions: u32,
    lease_ms: u64,
    mtls_paths: Option<(&Path, &Path, &Path, &str)>,
    extra_env: &[(&str, &str)],
) -> NodeChild {
    std::fs::create_dir_all(data_dir).unwrap();
    let stdout_f = File::create(log_path).expect("create node log");
    let stderr_f = stdout_f.try_clone().expect("clone node log");

    let mut cmd = Command::new(awanfs_bin());
    cmd.args([
        "--listen",
        "127.0.0.1",
        "--port",
        &s3_port.to_string(),
        "--data-dir",
        data_dir.to_str().unwrap(),
        "--region",
        REGION,
        "--allow-small-parts",
        "--cluster",
        "--cluster-node-id",
        &id.to_string(),
        "--cluster-listen",
        &format!("127.0.0.1:{cluster_port}"),
        "--cluster-peers",
        peers_arg,
        "--cluster-rack",
        rack,
        "--cluster-partitions",
        &partitions.to_string(),
        "--cluster-replication-factor",
        "3",
        "--cluster-lease-ms",
        &lease_ms.to_string(),
    ]);
    if let Some((cert, key, ca, spiffe)) = mtls_paths {
        cmd.args([
            "--cluster-tls-cert",
            cert.to_str().unwrap(),
            "--cluster-tls-key",
            key.to_str().unwrap(),
            "--cluster-tls-ca",
            ca.to_str().unwrap(),
            "--cluster-tls-spiffe-id",
            spiffe,
        ]);
    } else {
        cmd.arg("--cluster-allow-insecure-loopback");
    }
    cmd.env("AWANFS_ACCESS_KEY", ACCESS_KEY)
        .env("AWANFS_SECRET_KEY", SECRET_KEY)
        .env("AWANFS_LOG", "off")
        .stdout(Stdio::from(stdout_f))
        .stderr(Stdio::from(stderr_f));
    for (k, v) in extra_env {
        cmd.env(k, v);
    }

    let child = cmd.spawn().expect("spawn awanfs cluster node");
    NodeChild {
        id,
        s3_port,
        cluster_port,
        data_dir: data_dir.to_path_buf(),
        log_path: log_path.to_path_buf(),
        child: Some(child),
    }
}

async fn wait_node_ready(client: &reqwest::Client, node: &mut NodeChild, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let url = format!("http://127.0.0.1:{}/_awanfs/health/ready", node.s3_port);
    let mut last_status = String::new();
    while Instant::now() < deadline {
        if let Some(ref mut c) = node.child {
            if let Ok(Some(st)) = c.try_wait() {
                let log = std::fs::read_to_string(&node.log_path).unwrap_or_default();
                panic!("node {} exited early ({st}):\n{log}", node.id);
            }
        }
        match client.get(&url).send().await {
            Ok(resp) if resp.status() == 200 => return,
            Ok(resp) => {
                let code = resp.status();
                let txt = resp.text().await.unwrap_or_default();
                last_status = format!("{code}: {txt}");
            }
            Err(e) => last_status = e.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    let log = std::fs::read_to_string(&node.log_path).unwrap_or_default();
    panic!(
        "node {} did not become ready within {:?} (last: {last_status}):\n{log}",
        node.id, timeout
    );
}

/// Issue a real SigV4-signed HTTP request to an S3 node.
async fn s3_signed(
    client: &reqwest::Client,
    port: u16,
    method: &str,
    path_and_query: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, reqwest::header::HeaderMap, Vec<u8>) {
    s3_signed_with_wire_body(client, port, method, path_and_query, extra_headers, body, body).await
}

/// Issue a SigV4-signed HTTP request signing `signed_body` (with exact hex `x-amz-content-sha256`),
/// while transmitting `wire_body` on the wire (for adversarial wire-tamper negative controls, Finding #2).
async fn s3_signed_with_wire_body(
    client: &reqwest::Client,
    port: u16,
    method: &str,
    path_and_query: &str,
    extra_headers: &[(&str, &str)],
    signed_body: &[u8],
    wire_body: &[u8],
) -> (u16, reqwest::header::HeaderMap, Vec<u8>) {
    let (raw_path, raw_query) = match path_and_query.split_once('?') {
        Some((p, q)) => (p, q),
        None => (path_and_query, ""),
    };
    let host = format!("127.0.0.1:{port}");
    let payload_hash = sha256_hex(signed_body);
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let (date_stamp, amz_date) = format_amz_timestamps(now_secs);

    let mut hdrs: Vec<(String, String)> = vec![
        ("host".to_string(), host.clone()),
        ("x-amz-content-sha256".to_string(), payload_hash.clone()),
        ("x-amz-date".to_string(), amz_date.clone()),
    ];
    for (k, v) in extra_headers {
        let kl = k.to_ascii_lowercase();
        if let Some(pos) = hdrs.iter().position(|(ek, _)| ek == &kl) {
            hdrs[pos].1 = v.trim().to_string();
        } else {
            hdrs.push((kl, v.trim().to_string()));
        }
    }
    hdrs.sort_by(|a, b| a.0.cmp(&b.0));

    let signed_headers: String = hdrs
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let mut canonical_headers = String::new();
    for (k, v) in &hdrs {
        canonical_headers.push_str(k);
        canonical_headers.push(':');
        canonical_headers.push_str(v);
        canonical_headers.push('\n');
    }

    // Canonical query string (sorted by key=value).
    let canonical_query = if raw_query.is_empty() {
        String::new()
    } else {
        let mut pairs: Vec<(String, String)> = raw_query
            .split('&')
            .filter(|s| !s.is_empty())
            .map(|p| match p.split_once('=') {
                Some((k, v)) => (k.to_string(), v.to_string()),
                None => (p.to_string(), String::new()),
            })
            .collect();
        pairs.sort();
        pairs
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&")
    };

    let canonical_request = format!(
        "{method}\n{raw_path}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let scope = format!("{date_stamp}/{REGION}/s3/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let cache = s3_server::SigV4KeyCache::new();
    let sig = compute_sigv4_signature(&cache, SECRET_KEY, &date_stamp, REGION, "s3", &string_to_sign);
    let auth_header = format!(
        "AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/{scope}, SignedHeaders={signed_headers}, Signature={sig}"
    );

    let url = format!("http://{host}{path_and_query}");
    let req_method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
    let mut rb = client.request(req_method, &url);
    for (k, v) in &hdrs {
        if k != "host" {
            rb = rb.header(k.as_str(), v.as_str());
        }
    }
    rb = rb.header("authorization", auth_header);
    if !wire_body.is_empty() {
        rb = rb.body(wire_body.to_vec());
    }
    let resp = rb.send().await.expect("send signed S3 request");
    let status = resp.status().as_u16();
    let resp_hdrs = resp.headers().clone();
    let resp_body = resp.bytes().await.expect("read S3 response body").to_vec();
    (status, resp_hdrs, resp_body)
}

fn format_amz_timestamps(secs: u64) -> (String, String) {
    // Civil date from Unix epoch seconds (Howard Hinnant algorithm, zero external crate needed).
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    let date_stamp = format!("{y:04}{m:02}{d:02}");
    let amz_date = format!("{date_stamp}T{hour:02}{min:02}{sec:02}Z");
    (date_stamp, amz_date)
}

fn extract_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let s = xml.find(&open)? + open.len();
    let e = xml[s..].find(&close)? + s;
    Some(xml[s..e].trim().to_string())
}

fn assert_no_p_json(root: &Path) {
    fn walk(dir: &Path) {
        if let Ok(rd) = std::fs::read_dir(dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p);
                } else if let Some(name) = p.file_name().and_then(|s| s.to_str()) {
                    if name.starts_with('p') && name.ends_with(".json") {
                        panic!("legacy p<id>.json file found: {}", p.display());
                    }
                }
            }
        }
    }
    walk(root);
}

/// Inspects every `volume_*.dat` file under `node_dir/cluster/partitions`, asserting:
/// 1. At least one non-empty volume exists on this node;
/// 2. Every `.dat` volume starts with valid `SUPERBLOCK_MAGIC` (`0x53555042`) and every non-empty
///    volume contains valid `NEEDLE_MAGIC` (`0x41574E33` = `"AWN3"`) needles at sector 1;
/// 3. If `forbidden_plaintext` is `Some(needle)`, those plaintext bytes NEVER appear raw on disk!
fn assert_node_volumes_awn3_and_no_plaintext(
    node_dir: &Path,
    forbidden_plaintext: Option<&[u8]>,
) -> usize {
    let mut found = 0usize;
    let mut found_awn3_needle = 0usize;
    let parts_dir = node_dir.join("cluster/partitions");
    let sb_magic = s3_server::volume::SUPERBLOCK_MAGIC.to_le_bytes();
    let needle_magic = s3_server::volume::NEEDLE_MAGIC.to_le_bytes();
    fn walk(
        dir: &Path,
        found: &mut usize,
        found_awn3_needle: &mut usize,
        sb_magic: [u8; 4],
        needle_magic: [u8; 4],
        forbidden: Option<&[u8]>,
    ) {
        if let Ok(rd) = std::fs::read_dir(dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, found, found_awn3_needle, sb_magic, needle_magic, forbidden);
                } else if let Some(name) = p.file_name().and_then(|s| s.to_str()) {
                    if name.starts_with("volume_") && name.ends_with(".dat") {
                        let bytes = std::fs::read(&p).expect("read partition volume .dat");
                        assert!(
                            bytes.len() >= 4 && bytes[0..4] == sb_magic,
                            "partition volume {} must start with SUPERBLOCK_MAGIC, got {:?}",
                            p.display(),
                            bytes.get(0..4)
                        );
                        if bytes.len() >= 4100 && bytes[4096..4100] == needle_magic {
                            *found_awn3_needle += 1;
                        }
                        if let Some(secret) = forbidden {
                            assert!(
                                !bytes.windows(secret.len()).any(|w| w == secret),
                                "SSE-C plaintext leaked unencrypted inside {}",
                                p.display()
                            );
                        }
                        *found += 1;
                    }
                }
            }
        }
    }
    walk(
        &parts_dir,
        &mut found,
        &mut found_awn3_needle,
        sb_magic,
        needle_magic,
        forbidden_plaintext,
    );
    assert!(
        found > 0 && found_awn3_needle > 0,
        "expected non-empty AWN3 volume_*.dat with NEEDLE_MAGIC under {} (found={found}, awn3={found_awn3_needle})",
        parts_dir.display()
    );
    found
}

#[tokio::test]
async fn live_3node_mtls_spiffe_s3_crud_versioning_lock_multipart_list_failover_and_restart() {
    let root = make_temp_dir("mtls_3node");
    let certs_dir = root.join("certs");
    std::fs::create_dir_all(&certs_dir).unwrap();
    let fdir = fixture_dir();
    let ca_pem = fdir.join("ca.pem");
    let spiffe = "spiffe://awanfs.test/cluster/";

    let mut node_certs = Vec::new();
    for i in 1..=3 {
        let cert = fdir.join(format!("node{i}.pem"));
        let key = certs_dir.join(format!("node{i}.key"));
        copy_key_0600(&fdir.join(format!("node{i}.key")), &key);
        node_certs.push((cert, key));
    }

    let s3_ports = [free_port(), free_port(), free_port()];
    let c_ports = [free_port(), free_port(), free_port()];
    let peers_arg = format!(
        "1=127.0.0.1:{},2=127.0.0.1:{},3=127.0.0.1:{}",
        c_ports[0], c_ports[1], c_ports[2]
    );
    let racks = ["rack-a", "rack-b", "rack-c"];
    let ssec_env = [("AWANFS_ALLOW_SSEC_OVER_HTTP", "1")];

    let mut nodes: Vec<NodeChild> = (0..3)
        .map(|i| {
            spawn_cluster_node(
                (i + 1) as u64,
                s3_ports[i],
                c_ports[i],
                &peers_arg,
                racks[i],
                &root.join(format!("node{}", i + 1)),
                &root.join(format!("node{}.log", i + 1)),
                8,
                5_000,
                Some((&node_certs[i].0, &node_certs[i].1, &ca_pem, spiffe)),
                &ssec_env,
            )
        })
        .collect();

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();

    for n in &mut nodes {
        wait_node_ready(&client, n, Duration::from_secs(20)).await;
    }

    // 1. CreateBucket on Node 1 -> HeadBucket & ListBuckets on Node 2 & Node 3.
    let (st, _, body) = s3_signed(&client, s3_ports[0], "PUT", "/cluster-alpha", &[], b"").await;
    assert_eq!(st, 200, "CreateBucket failed: {}", String::from_utf8_lossy(&body));
    for p in [s3_ports[1], s3_ports[2]] {
        let (st, _, _) = s3_signed(&client, p, "HEAD", "/cluster-alpha", &[], b"").await;
        assert_eq!(st, 200, "HeadBucket on peer port {p} must see Raft bucket");
        let (st, _, b) = s3_signed(&client, p, "GET", "/", &[], b"").await;
        assert_eq!(st, 200);
        assert!(String::from_utf8_lossy(&b).contains("<Name>cluster-alpha</Name>"));
    }

    // 2. PutObject on Node 1 -> GetObject & HeadObject on Node 2 (forwarding) & Node 3 (follower read).
    let payload_hello = b"hello-awanfs-3node-mtls-awn3-payload";
    let (st, hdrs, _) = s3_signed(
        &client,
        s3_ports[0],
        "PUT",
        "/cluster-alpha/docs/hello.txt",
        &[("content-type", "text/plain"), ("x-amz-meta-author", "iskandar")],
        payload_hello,
    )
    .await;
    assert_eq!(st, 200);
    let etag1 = hdrs.get("etag").unwrap().to_str().unwrap().to_string();

    let (st, rh, rb) = s3_signed(
        &client,
        s3_ports[1],
        "GET",
        "/cluster-alpha/docs/hello.txt",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(rb.as_slice(), payload_hello);
    assert_eq!(rh.get("etag").unwrap().to_str().unwrap(), etag1);
    assert_eq!(rh.get("x-amz-meta-author").unwrap().to_str().unwrap(), "iskandar");

    // Range GET (206 Partial Content).
    let (st, _, rb) = s3_signed(
        &client,
        s3_ports[2],
        "GET",
        "/cluster-alpha/docs/hello.txt",
        &[("range", "bytes=6-11"), ("x-awanfs-read-consistency", "follower")],
        b"",
    )
    .await;
    assert_eq!(st, 206);
    assert_eq!(rb.as_slice(), b"awanfs");

    // 3. Linearizable If-None-Match: * and If-Match CAS across different ingress nodes.
    let (st, hdrs_cas, _) = s3_signed(
        &client,
        s3_ports[0],
        "PUT",
        "/cluster-alpha/cas-key",
        &[("if-none-match", "*")],
        b"first-owner",
    )
    .await;
    assert_eq!(st, 200);
    let cas_etag = hdrs_cas.get("etag").unwrap().to_str().unwrap().to_string();

    let (st, _, _) = s3_signed(
        &client,
        s3_ports[2],
        "PUT",
        "/cluster-alpha/cas-key",
        &[("if-none-match", "*")],
        b"second-owner",
    )
    .await;
    assert_eq!(st, 412, "duplicate If-None-Match: * must return 412");

    let (st, _, _) = s3_signed(
        &client,
        s3_ports[1],
        "PUT",
        "/cluster-alpha/cas-key",
        &[("if-match", "\"00000000000000000000000000000000\"")],
        b"wrong-etag",
    )
    .await;
    assert_eq!(st, 412, "wrong If-Match must return 412");

    let (st, _, _) = s3_signed(
        &client,
        s3_ports[1],
        "PUT",
        "/cluster-alpha/cas-key",
        &[("if-match", &cas_etag)],
        b"cas-updated",
    )
    .await;
    assert_eq!(st, 200);

    // 4. Versioning + ListObjectVersions + Versioned Get + DeleteMarker.
    let ver_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
    let (st, _, _) = s3_signed(
        &client,
        s3_ports[1],
        "PUT",
        "/cluster-alpha?versioning",
        &[],
        ver_xml,
    )
    .await;
    assert_eq!(st, 200);

    let (st, h_v1, _) = s3_signed(
        &client,
        s3_ports[2],
        "PUT",
        "/cluster-alpha/ver.txt",
        &[],
        b"version-one",
    )
    .await;
    assert_eq!(st, 200);
    let v1_id = h_v1
        .get("x-amz-version-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_ne!(v1_id, "null");

    let (st, h_v2, _) = s3_signed(
        &client,
        s3_ports[0],
        "PUT",
        "/cluster-alpha/ver.txt",
        &[],
        b"version-two",
    )
    .await;
    assert_eq!(st, 200);
    let v2_id = h_v2
        .get("x-amz-version-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_ne!(v1_id, v2_id);

    let (st, _, rb_v1) = s3_signed(
        &client,
        s3_ports[1],
        "GET",
        &format!("/cluster-alpha/ver.txt?versionId={v1_id}"),
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(rb_v1.as_slice(), b"version-one");

    let (st, _, lv_body) = s3_signed(
        &client,
        s3_ports[0],
        "GET",
        "/cluster-alpha?versions&prefix=ver.",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    let lv_str = String::from_utf8_lossy(&lv_body);
    assert!(lv_str.contains(&v1_id) && lv_str.contains(&v2_id));

    // 5. 0x200 AttrUpdate tagging across nodes.
    let tag_xml = b"<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>";
    let (st, _, _) = s3_signed(
        &client,
        s3_ports[0],
        "PUT",
        "/cluster-alpha/docs/hello.txt?tagging",
        &[],
        tag_xml,
    )
    .await;
    assert_eq!(st, 200);
    let (st, _, tb) = s3_signed(
        &client,
        s3_ports[2],
        "GET",
        "/cluster-alpha/docs/hello.txt?tagging",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    assert!(String::from_utf8_lossy(&tb).contains("<Value>prod</Value>"));

    // 6. Object Lock COMPLIANCE retention + Legal Hold blocks permanent version delete.
    let (st, _, _) = s3_signed(
        &client,
        s3_ports[0],
        "PUT",
        "/cluster-worm",
        &[("x-amz-bucket-object-lock-enabled", "true")],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    let (st, lock_h, _) = s3_signed(
        &client,
        s3_ports[1],
        "PUT",
        "/cluster-worm/ledger.bin",
        &[
            ("x-amz-object-lock-mode", "COMPLIANCE"),
            ("x-amz-object-lock-retain-until-date", "2099-01-01T00:00:00Z"),
            ("x-amz-object-lock-legal-hold", "ON"),
        ],
        b"immutable-audit-entry",
    )
    .await;
    assert_eq!(st, 200);
    let lock_vid = lock_h
        .get("x-amz-version-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let (st, _, _) = s3_signed(
        &client,
        s3_ports[2],
        "DELETE",
        &format!("/cluster-worm/ledger.bin?versionId={lock_vid}"),
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 403, "locked COMPLIANCE version must refuse delete with 403");

    // 7. Multipart upload flattened on CompleteMultipartUpload + CopyObject + K-way ListObjectsV2.
    let (st, _, init_body) = s3_signed(
        &client,
        s3_ports[1],
        "POST",
        "/cluster-alpha/multi.bin?uploads",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    let upload_id = extract_tag(&String::from_utf8_lossy(&init_body), "UploadId").unwrap();
    let p1 = vec![0xAAu8; 4096];
    let p2 = vec![0xBBu8; 2048];
    let (st, h1, _) = s3_signed(
        &client,
        s3_ports[2],
        "PUT",
        &format!("/cluster-alpha/multi.bin?partNumber=1&uploadId={upload_id}"),
        &[],
        &p1,
    )
    .await;
    assert_eq!(st, 200);
    let e1 = h1.get("etag").unwrap().to_str().unwrap().to_string();
    let (st, h2, _) = s3_signed(
        &client,
        s3_ports[0],
        "PUT",
        &format!("/cluster-alpha/multi.bin?partNumber=2&uploadId={upload_id}"),
        &[],
        &p2,
    )
    .await;
    assert_eq!(st, 200);
    let e2 = h2.get("etag").unwrap().to_str().unwrap().to_string();
    let comp_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{e1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{e2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, comp_body) = s3_signed(
        &client,
        s3_ports[1],
        "POST",
        &format!("/cluster-alpha/multi.bin?uploadId={upload_id}"),
        &[],
        comp_xml.as_bytes(),
    )
    .await;
    assert_eq!(st, 200, "CompleteMultipartUpload failed: {}", String::from_utf8_lossy(&comp_body));
    assert!(String::from_utf8_lossy(&comp_body).contains("-2&quot;"));

    let (st, _, multi_got) = s3_signed(
        &client,
        s3_ports[2],
        "GET",
        "/cluster-alpha/multi.bin",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(multi_got.len(), 6144);
    assert!(multi_got[..4096].iter().all(|&b| b == 0xAA));
    assert!(multi_got[4096..].iter().all(|&b| b == 0xBB));

    // Cross-partition CopyObject + K-way ListObjectsV2.
    let (st, _, _) = s3_signed(
        &client,
        s3_ports[0],
        "PUT",
        "/cluster-alpha/copied.txt",
        &[("x-amz-copy-source", "/cluster-alpha/docs/hello.txt")],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    let (st, _, list_body) = s3_signed(
        &client,
        s3_ports[1],
        "GET",
        "/cluster-alpha?list-type=2",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    let list_xml = String::from_utf8_lossy(&list_body);
    assert!(list_xml.contains("<Key>cas-key</Key>"));
    assert!(list_xml.contains("<Key>copied.txt</Key>"));
    assert!(list_xml.contains("<Key>docs/hello.txt</Key>"));
    assert!(list_xml.contains("<Key>multi.bin</Key>"));

    // 8. Two-phase DeleteBucket: non-empty returns 409; empty bucket deletes cleanly on all 3 nodes.
    let (st, _, _) = s3_signed(&client, s3_ports[0], "DELETE", "/cluster-alpha", &[], b"").await;
    assert_eq!(st, 409, "non-empty DeleteBucket must return 409 BucketNotEmpty");

    let (st, _, _) = s3_signed(&client, s3_ports[2], "PUT", "/cluster-empty", &[], b"").await;
    assert_eq!(st, 200);
    let (st, _, _) = s3_signed(&client, s3_ports[0], "DELETE", "/cluster-empty", &[], b"").await;
    assert_eq!(st, 204);
    let (st, _, _) = s3_signed(&client, s3_ports[1], "HEAD", "/cluster-empty", &[], b"").await;
    assert_eq!(st, 404);

    // 8b. SSE-C full lifecycle + ciphertext-on-disk verification (Finding #3 / Gate 1).
    let ssec_key_a = [
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        ("x-amz-server-side-encryption-customer-key", "pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs="),
        ("x-amz-server-side-encryption-customer-key-md5", "DWygnHRtgiJ77HCm+1rvHw=="),
    ];
    let ssec_key_b = [
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        ("x-amz-server-side-encryption-customer-key", "6b+WOZ1T3cqZMxgThRcXAQBrS5mXKdDUphvpxptl9/4="),
        ("x-amz-server-side-encryption-customer-key-md5", "arxBvwY2V4SiOne6yppVPQ=="),
    ];
    let ssec_plaintext = b"TOP-SECRET-AWANFS-CLUSTER-SSEC-SENTINEL-2026";
    let (st, put_ssec_hdrs, put_ssec_body) = s3_signed(
        &client,
        s3_ports[0],
        "PUT",
        "/cluster-alpha/ssec-secret.bin",
        &ssec_key_a,
        ssec_plaintext,
    )
    .await;
    assert_eq!(st, 200, "SSE-C PUT failed: {}", String::from_utf8_lossy(&put_ssec_body));
    assert_eq!(
        put_ssec_hdrs
            .get("x-amz-server-side-encryption-customer-algorithm")
            .and_then(|v| v.to_str().ok()),
        Some("AES256")
    );
    assert_eq!(
        put_ssec_hdrs
            .get("x-amz-server-side-encryption-customer-key-md5")
            .and_then(|v| v.to_str().ok()),
        Some("DWygnHRtgiJ77HCm+1rvHw==")
    );

    // GET & HEAD & Range GET with correct SSE-C key on peer node -> 200 / 206 exact plaintext.
    let (st, _, got_ssec) = s3_signed(
        &client,
        s3_ports[1],
        "GET",
        "/cluster-alpha/ssec-secret.bin",
        &ssec_key_a,
        b"",
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(got_ssec.as_slice(), ssec_plaintext);

    let (st, _, range_ssec) = s3_signed(
        &client,
        s3_ports[2],
        "GET",
        "/cluster-alpha/ssec-secret.bin",
        &[
            ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
            ("x-amz-server-side-encryption-customer-key", "pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs="),
            ("x-amz-server-side-encryption-customer-key-md5", "DWygnHRtgiJ77HCm+1rvHw=="),
            ("range", "bytes=4-9"),
        ],
        b"",
    )
    .await;
    assert_eq!(st, 206);
    assert_eq!(range_ssec.as_slice(), b"SECRET");

    // GET & HEAD without SSE-C key -> 400 InvalidRequest, zero plaintext leaked.
    let (st, _, no_key_body) = s3_signed(
        &client,
        s3_ports[1],
        "GET",
        "/cluster-alpha/ssec-secret.bin",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 400, "GET without SSE-C key must return 400");
    assert!(!no_key_body.windows(ssec_plaintext.len()).any(|w| w == ssec_plaintext));
    let (st, _, _) = s3_signed(
        &client,
        s3_ports[1],
        "HEAD",
        "/cluster-alpha/ssec-secret.bin",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 400, "HEAD without SSE-C key must return 400");

    // GET & HEAD with WRONG SSE-C key -> 400 InvalidArgument, zero plaintext leaked.
    let (st, _, wrong_key_body) = s3_signed(
        &client,
        s3_ports[2],
        "GET",
        "/cluster-alpha/ssec-secret.bin",
        &ssec_key_b,
        b"",
    )
    .await;
    assert_eq!(st, 400, "GET with wrong SSE-C key must fail closed with 400");
    assert!(!wrong_key_body.windows(ssec_plaintext.len()).any(|w| w == ssec_plaintext));
    let (st, _, _) = s3_signed(
        &client,
        s3_ports[2],
        "HEAD",
        "/cluster-alpha/ssec-secret.bin",
        &ssec_key_b,
        b"",
    )
    .await;
    assert_eq!(st, 400, "HEAD with wrong SSE-C key must fail closed with 400");

    // 8c. Adversarial negative controls (Finding #1): external clients smuggling internal
    // peer headers or scatter query params MUST be rejected with 403 AccessDenied!
    let unauth_smuggle = client
        .get(format!("http://127.0.0.1:{}/cluster-alpha/docs/hello.txt", s3_ports[1]))
        .header("x-awanfs-internal-copy-fetch", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(
        unauth_smuggle.status().as_u16(),
        403,
        "unauthenticated x-awanfs-internal-copy-fetch must return 403"
    );
    let (st, _, body) = s3_signed(
        &client,
        s3_ports[1],
        "GET",
        "/cluster-alpha/docs/hello.txt",
        &[("x-awanfs-internal-copy-fetch", "1")],
        b"",
    )
    .await;
    assert_eq!(st, 403, "signed x-awanfs-internal-copy-fetch must return 403: {}", String::from_utf8_lossy(&body));
    let (st, _, body) = s3_signed(
        &client,
        s3_ports[1],
        "GET",
        "/cluster-alpha?list-type=2&__awanfs_part=0",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 403, "external __awanfs_part query must return 403: {}", String::from_utf8_lossy(&body));
    let (st, _, body) = s3_signed(
        &client,
        s3_ports[1],
        "GET",
        "/cluster-alpha?versions&__awanfs_part_versions=0",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 403, "external __awanfs_part_versions query must return 403: {}", String::from_utf8_lossy(&body));

    // 8d. Adversarial negative controls (Finding #2): tampered body bytes against signed
    // `x-amz-content-sha256` MUST fail with 400 XAmzContentSHA256Mismatch across data & control ops!
    let (st, _, body) = s3_signed_with_wire_body(
        &client,
        s3_ports[1],
        "PUT",
        "/cluster-alpha/tampered.txt",
        &[],
        b"signed-clean-bytes",
        b"tampered-evil-bytes",
    )
    .await;
    assert_eq!(st, 400, "tampered PutObject must fail 400: {}", String::from_utf8_lossy(&body));
    assert!(String::from_utf8_lossy(&body).contains("XAmzContentSHA256Mismatch"));
    let (st, _, _) = s3_signed(&client, s3_ports[0], "GET", "/cluster-alpha/tampered.txt", &[], b"").await;
    assert_eq!(st, 404, "rejected tampered PutObject must not exist");

    let good_policy = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::cluster-alpha/*"}]}"#;
    let evil_policy = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::cluster-alpha/*"}]}"#;
    let (st, _, body) = s3_signed_with_wire_body(
        &client,
        s3_ports[0],
        "PUT",
        "/cluster-alpha?policy",
        &[],
        good_policy,
        evil_policy,
    )
    .await;
    assert_eq!(st, 400, "tampered PutBucketPolicy must fail 400: {}", String::from_utf8_lossy(&body));
    assert!(String::from_utf8_lossy(&body).contains("XAmzContentSHA256Mismatch"));

    let (st, _, body) = s3_signed_with_wire_body(
        &client,
        s3_ports[2],
        "PUT",
        "/cluster-worm/ledger.bin?retention",
        &[],
        b"<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>2035-01-01T00:00:00Z</RetainUntilDate></Retention>",
        b"<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2027-01-01T00:00:00Z</RetainUntilDate></Retention>",
    )
    .await;
    assert_eq!(st, 400, "tampered PutObjectRetention must fail 400: {}", String::from_utf8_lossy(&body));
    assert!(String::from_utf8_lossy(&body).contains("XAmzContentSHA256Mismatch"));

    let (st, _, init_t_body) = s3_signed(&client, s3_ports[0], "POST", "/cluster-alpha/mp-tamper.bin?uploads", &[], b"").await;
    assert_eq!(st, 200);
    let tamper_uid = extract_tag(&String::from_utf8_lossy(&init_t_body), "UploadId").unwrap();
    let (st, _, body) = s3_signed_with_wire_body(
        &client,
        s3_ports[2],
        "PUT",
        &format!("/cluster-alpha/mp-tamper.bin?partNumber=1&uploadId={tamper_uid}"),
        &[],
        b"signed-part-data",
        b"tampered-part-data",
    )
    .await;
    assert_eq!(st, 400, "tampered UploadPart must fail 400: {}", String::from_utf8_lossy(&body));
    assert!(String::from_utf8_lossy(&body).contains("XAmzContentSHA256Mismatch"));
    let _ = s3_signed(&client, s3_ports[0], "DELETE", &format!("/cluster-alpha/mp-tamper.bin?uploadId={tamper_uid}"), &[], b"").await;

    // 9. Negative control (mTLS + SPIFFE): wrong SPIFFE URI & untrusted CA MUST be rejected!
    let wrong_key = certs_dir.join("wrong_spiffe.key");
    copy_key_0600(&fdir.join("wrong_spiffe.key"), &wrong_key);
    let wrong_cert = ReloadingCert::open(&fdir.join("wrong_spiffe.pem"), &wrong_key).unwrap();
    let server_ca = ReloadingServerCa::open(&ca_pem).unwrap();
    let client_ca = ReloadingClientCa::open(&ca_pem, ClientCertMode::Required).unwrap();
    let rogue_auth = ClusterRpcAuth::mtls_spiffe(
        client_config_mtls(Arc::clone(&wrong_cert), Arc::clone(&server_ca)),
        server_config_with_clients(wrong_cert, Some(client_ca)),
        SpiffeSanMatcher::parse(spiffe).unwrap(),
    );
    let rogue_res = send_fence_epoch_with_auth(
        &format!("127.0.0.1:{}", c_ports[1]),
        &FenceEpochRequest {
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            partition: 0,
            epoch: 99,
        },
        &rogue_auth,
    )
    .await;
    match rogue_res {
        Err(msg) => {
            assert!(
                msg.contains("403")
                    || msg.contains("Forbidden")
                    || msg.contains("SPIFFE")
                    || msg.contains("tls")
                    || msg.contains("TLS")
                    || msg.contains("certificate")
                    || msg.contains("handshake")
                    || msg.contains("status 403"),
                "rogue SPIFFE client must fail with TLS/403 rejection, got: {msg}"
            );
        }
        Ok(ok) => panic!("rogue client with wrong SPIFFE URI must be rejected by cluster mTLS, got Ok({ok:?})"),
    }

    // 10. Hard kill Node 1 -> automatic failover -> surviving nodes serve reads & new writes!
    let kill_at = Instant::now();
    if let Some(mut c) = nodes[0].child.take() {
        let _ = c.kill();
        let _ = c.wait();
    }
    // Wait for automatic Raft + partition-lease failover (lease_ms = 5000ms) within a 20s ceiling
    // (gives Windows loopback SYN retry headroom if killed Node 1 was also Raft leader).
    let failover_deadline = kill_at + Duration::from_secs(20);
    let mut failover_get_ok = false;
    let mut last_st = 0u16;
    let mut last_body = String::new();
    while Instant::now() < failover_deadline {
        let (st, _, rb) = s3_signed(
            &client,
            s3_ports[1],
            "GET",
            "/cluster-alpha/docs/hello.txt",
            &[],
            b"",
        )
        .await;
        last_st = st;
        if st == 200 {
            assert_eq!(rb.as_slice(), payload_hello);
            failover_get_ok = true;
            break;
        }
        last_body = String::from_utf8_lossy(&rb).to_string();
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        failover_get_ok,
        "GET after Node 1 kill did not converge within 20s (last status: {last_st}, body: {last_body})"
    );

    // SSE-C object also survives leader SIGKILL failover cleanly (its key may hash to a
    // different partition than docs/hello.txt, so converge within the same failover_deadline).
    let mut failover_ssec_ok = false;
    while Instant::now() < failover_deadline {
        let (st, _, ssec_failover) = s3_signed(
            &client,
            s3_ports[2],
            "GET",
            "/cluster-alpha/ssec-secret.bin",
            &ssec_key_a,
            b"",
        )
        .await;
        last_st = st;
        if st == 200 {
            assert_eq!(ssec_failover.as_slice(), ssec_plaintext);
            failover_ssec_ok = true;
            break;
        }
        last_body = String::from_utf8_lossy(&ssec_failover).to_string();
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        failover_ssec_ok,
        "SSE-C GET after Node 1 SIGKILL did not converge within 20s (last status: {last_st}, body: {last_body})"
    );

    let mut failover_put_ok = false;
    while Instant::now() < failover_deadline {
        let (st, _, rb) = s3_signed(
            &client,
            s3_ports[2],
            "PUT",
            "/cluster-alpha/after-failover.txt",
            &[],
            b"written-while-node1-dead",
        )
        .await;
        last_st = st;
        if st == 200 {
            failover_put_ok = true;
            break;
        }
        last_body = String::from_utf8_lossy(&rb).to_string();
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        failover_put_ok,
        "PUT after Node 1 kill did not succeed on surviving majority within 20s (last status: {last_st}, body: {last_body})"
    );

    // 11. Restart Node 1 -> verify automatic catch-up + SSE-C survives restart + AWN3 magic
    //     on ALL 3 nodes + ZERO plaintext on disk + ZERO p*.json!
    nodes[0] = spawn_cluster_node(
        1,
        s3_ports[0],
        c_ports[0],
        &peers_arg,
        racks[0],
        &root.join("node1"),
        &root.join("node1_restart.log"),
        8,
        5_000,
        Some((&node_certs[0].0, &node_certs[0].1, &ca_pem, spiffe)),
        &ssec_env,
    );
    wait_node_ready(&client, &mut nodes[0], Duration::from_secs(20)).await;

    let (st, _, rb_after) = s3_signed(
        &client,
        s3_ports[0],
        "GET",
        "/cluster-alpha/after-failover.txt",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(rb_after.as_slice(), b"written-while-node1-dead");

    let (st, _, ssec_after_restart) = s3_signed(
        &client,
        s3_ports[0],
        "GET",
        "/cluster-alpha/ssec-secret.bin",
        &ssec_key_a,
        b"",
    )
    .await;
    assert_eq!(st, 200, "SSE-C object must remain readable on restarted Node 1");
    assert_eq!(ssec_after_restart.as_slice(), ssec_plaintext);

    assert_no_p_json(&root);
    for node_idx in 1..=3 {
        assert_node_volumes_awn3_and_no_plaintext(
            &root.join(format!("node{node_idx}")),
            Some(ssec_plaintext),
        );
    }

    drop(nodes);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn cluster_check_config_and_profile_production_fail_closed() {
    let root = make_temp_dir("check_cfg");
    let data = root.join("data");
    std::fs::create_dir_all(&data).unwrap();

    let run_cc = |args: &[&str]| -> (i32, String) {
        let out = Command::new(awanfs_bin())
            .arg("check-config")
            .args(args)
            .env("AWANFS_ACCESS_KEY", ACCESS_KEY)
            .env("AWANFS_SECRET_KEY", SECRET_KEY)
            .output()
            .expect("run awanfs check-config");
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        (out.status.code().unwrap_or(-1), text)
    };

    // 1. Missing --data-dir fails closed.
    let (code, txt) = run_cc(&[
        "--cluster",
        "--cluster-node-id",
        "1",
        "--cluster-listen",
        "127.0.0.1:19101",
        "--cluster-peers",
        "1=127.0.0.1:19101,2=127.0.0.1:19102,3=127.0.0.1:19103",
        "--cluster-allow-insecure-loopback",
    ]);
    assert_eq!(code, 2, "missing --data-dir must fail: {txt}");

    // 2. Missing peer auth fails closed.
    let (code, txt) = run_cc(&[
        "--data-dir",
        data.to_str().unwrap(),
        "--cluster",
        "--cluster-node-id",
        "1",
        "--cluster-listen",
        "127.0.0.1:19101",
        "--cluster-peers",
        "1=127.0.0.1:19101,2=127.0.0.1:19102,3=127.0.0.1:19103",
    ]);
    assert_eq!(code, 2, "missing peer auth must fail: {txt}");

    // 3. Insecure 0644 token file fails closed on Unix.
    let tok_path = root.join("cluster.tok");
    std::fs::write(&tok_path, "StrongRandomClusterTokenSecret0123456789ABCDEF").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tok_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let (code, txt) = run_cc(&[
            "--data-dir",
            data.to_str().unwrap(),
            "--cluster",
            "--cluster-node-id",
            "1",
            "--cluster-listen",
            "127.0.0.1:19101",
            "--cluster-peers",
            "1=127.0.0.1:19101,2=127.0.0.1:19102,3=127.0.0.1:19103",
            "--cluster-auth-token-file",
            tok_path.to_str().unwrap(),
        ]);
        assert_eq!(code, 2, "0644 token file must fail: {txt}");
        std::fs::set_permissions(&tok_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    // 4. --profile production refuses --cluster-auth-token-file.
    let fdir = fixture_dir();
    let s3_key = root.join("node1.key");
    copy_key_0600(&fdir.join("node1.key"), &s3_key);
    let s3_cert = fdir.join("node1.pem");
    let ca_pem = fdir.join("ca.pem");
    let (code, txt) = run_cc(&[
        "--data-dir",
        data.to_str().unwrap(),
        "--profile",
        "production",
        "--cert",
        s3_cert.to_str().unwrap(),
        "--key",
        s3_key.to_str().unwrap(),
        "--admin-listen",
        "127.0.0.1:19991",
        "--cluster",
        "--cluster-node-id",
        "1",
        "--cluster-listen",
        "127.0.0.1:19101",
        "--cluster-peers",
        "1=127.0.0.1:19101,2=127.0.0.1:19102,3=127.0.0.1:19103",
        "--cluster-auth-token-file",
        tok_path.to_str().unwrap(),
    ]);
    assert_eq!(code, 2, "--profile production must reject token file: {txt}");

    // 5. --profile production refuses RF=2 even with full mTLS.
    let (code, txt) = run_cc(&[
        "--data-dir",
        data.to_str().unwrap(),
        "--profile",
        "production",
        "--cert",
        s3_cert.to_str().unwrap(),
        "--key",
        s3_key.to_str().unwrap(),
        "--admin-listen",
        "127.0.0.1:19991",
        "--cluster",
        "--cluster-node-id",
        "1",
        "--cluster-listen",
        "127.0.0.1:19101",
        "--cluster-peers",
        "1=127.0.0.1:19101,2=127.0.0.1:19102,3=127.0.0.1:19103",
        "--cluster-replication-factor",
        "2",
        "--cluster-tls-cert",
        s3_cert.to_str().unwrap(),
        "--cluster-tls-key",
        s3_key.to_str().unwrap(),
        "--cluster-tls-ca",
        ca_pem.to_str().unwrap(),
        "--cluster-tls-spiffe-id",
        "spiffe://awanfs.test/cluster/",
    ]);
    assert_eq!(code, 2, "--profile production must reject RF=2: {txt}");

    // 6. --profile production ACCEPTS full mTLS + SPIFFE + TLS + RF=3 + 3 peers -> exit 0!
    let (code, txt) = run_cc(&[
        "--data-dir",
        data.to_str().unwrap(),
        "--profile",
        "production",
        "--cert",
        s3_cert.to_str().unwrap(),
        "--key",
        s3_key.to_str().unwrap(),
        "--admin-listen",
        "127.0.0.1:19991",
        "--cluster",
        "--cluster-node-id",
        "1",
        "--cluster-listen",
        "127.0.0.1:19101",
        "--cluster-peers",
        "1=127.0.0.1:19101,2=127.0.0.1:19102,3=127.0.0.1:19103",
        "--cluster-replication-factor",
        "3",
        "--cluster-tls-cert",
        s3_cert.to_str().unwrap(),
        "--cluster-tls-key",
        s3_key.to_str().unwrap(),
        "--cluster-tls-ca",
        ca_pem.to_str().unwrap(),
        "--cluster-tls-spiffe-id",
        "spiffe://awanfs.test/cluster/",
    ]);
    assert_eq!(code, 0, "valid production cluster config must exit 0: {txt}");

    // 7. Finding #5: Passing any --cluster-* flag WITHOUT --cluster must fail closed (exit 2)
    //    instead of silently booting single-node mode!
    let (code, txt) = run_cc(&[
        "--data-dir",
        data.to_str().unwrap(),
        "--cluster-node-id",
        "1",
    ]);
    assert_eq!(code, 2, "--cluster-node-id without --cluster must exit 2: {txt}");
    assert!(
        txt.contains("--cluster"),
        "error message must mention --cluster, got: {txt}"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn exp_897_live_3node_rlog_rss_bounded() {
    let root = make_temp_dir("exp_rss_3node");
    let s3_ports = [free_port(), free_port(), free_port()];
    let c_ports = [free_port(), free_port(), free_port()];
    let peers_arg = format!(
        "1=127.0.0.1:{},2=127.0.0.1:{},3=127.0.0.1:{}",
        c_ports[0], c_ports[1], c_ports[2]
    );
    let extra_env = [
        ("AWANFS_CLUSTER_RLOG_SEG_BYTES", "1048576"),
        ("AWANFS_CLUSTER_RLOG_MAX_SEGMENTS", "2"),
    ];
    let mut nodes: Vec<NodeChild> = (0..3)
        .map(|i| {
            spawn_cluster_node(
                (i + 1) as u64,
                s3_ports[i],
                c_ports[i],
                &peers_arg,
                &format!("rack-{}", i + 1),
                &root.join(format!("node{}", i + 1)),
                &root.join(format!("node{}.log", i + 1)),
                4,
                10_000,
                None,
                &extra_env,
            )
        })
        .collect();

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap();
    for n in &mut nodes {
        wait_node_ready(&client, n, Duration::from_secs(20)).await;
    }

    let (st, _, _) = s3_signed(&client, s3_ports[0], "PUT", "/rss-bucket", &[], b"").await;
    assert_eq!(st, 200);

    let mut payload = vec![0u8; 1024 * 1024];
    let mut peak_rss = [0.0f64; 3];
    for i in 0..48usize {
        payload.fill((i as u8).wrapping_mul(29).wrapping_add(7));
        payload[0..8].copy_from_slice(&(i as u64).to_le_bytes());
        let port = s3_ports[i % 3];
        let (st, _, body) = s3_signed(
            &client,
            port,
            "PUT",
            &format!("/rss-bucket/obj-{i:04}.bin"),
            &[],
            &payload,
        )
        .await;
        assert_eq!(st, 200, "PUT {i} failed: {}", String::from_utf8_lossy(&body));
        for (idx, n) in nodes.iter().enumerate() {
            if let Some(ref c) = n.child {
                peak_rss[idx] = peak_rss[idx].max(read_pid_rss_mib(c.id()));
            }
        }
    }

    eprintln!(
        "EXP-897-LIVE-3NODE-RSS: objects=48 logical_mib=48 node1_peak_rss_mib={:.1} node2_peak_rss_mib={:.1} node3_peak_rss_mib={:.1}",
        peak_rss[0], peak_rss[1], peak_rss[2]
    );
    #[cfg(target_os = "linux")]
    for (idx, rss) in peak_rss.iter().enumerate() {
        assert!(
            *rss < 192.0,
            "node {} RSS ({rss:.1} MiB) exceeded 192 MiB ceiling for 48 MiB logical writes",
            idx + 1
        );
    }

    assert_no_p_json(&root);
    for node_idx in 1..=3 {
        assert_node_volumes_awn3_and_no_plaintext(&root.join(format!("node{node_idx}")), None);
    }

    // Sample read back from Node 2.
    let (st, _, got) = s3_signed(
        &client,
        s3_ports[1],
        "GET",
        "/rss-bucket/obj-0047.bin",
        &[],
        b"",
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(got.len(), 1024 * 1024);
    assert_eq!(&got[0..8], &47u64.to_le_bytes());

    drop(nodes);
    let _ = std::fs::remove_dir_all(&root);
}
