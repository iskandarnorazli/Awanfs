//! #714: `awanfs update` self-update command for standalone binaries.
//!
//! Tests run the compiled `awanfs` binary (copied into a temporary directory so
//! self-replacement never mutates the Cargo target binary) against a local HTTPS
//! mock release server built with `hyper` + `tokio-rustls`.

use bytes::Bytes;
use http::{Response, StatusCode};
use http_body_util::Full;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as ConnBuilder;
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_rustls::TlsAcceptor;

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(name: &str) -> Self {
        static N: AtomicUsize = AtomicUsize::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let path = std::env::temp_dir().join(format!(
            "awanfs_update_test_{}_{}_{}_{}",
            name,
            std::process::id(),
            nanos,
            n
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + 4 + content.len());
    out.push(tag);
    let len = content.len();
    if len < 128 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.push(0x81);
        out.push(len as u8);
    } else {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push(len as u8);
    }
    out.extend_from_slice(content);
    out
}

fn der_seq(items: &[&[u8]]) -> Vec<u8> {
    let body: Vec<u8> = items.iter().flat_map(|s| s.iter().copied()).collect();
    der_tlv(0x30, &body)
}

fn der_bit_string(unused_bits: u8, bytes: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(1 + bytes.len());
    body.push(unused_bits);
    body.extend_from_slice(bytes);
    der_tlv(0x03, &body)
}

fn der_cn(name: &str) -> Vec<u8> {
    let oid = [0x06, 0x03, 0x55, 0x04, 0x03];
    let val = der_tlv(0x0c, name.as_bytes());
    let atv = der_seq(&[&oid, &val]);
    let rdn = der_tlv(0x31, &atv);
    der_seq(&[&rdn])
}

fn der_ext(oid: &[u8], critical: bool, value: &[u8]) -> Vec<u8> {
    let oct = der_tlv(0x04, value);
    if critical {
        let crit = [0x01, 0x01, 0xff];
        der_seq(&[oid, &crit, &oct])
    } else {
        der_seq(&[oid, &oct])
    }
}

fn sign_x509_ed25519(
    serial: u8,
    issuer_cn: &str,
    subject_cn: &str,
    subject_pub: &[u8],
    is_ca: bool,
    issuer_key: &Ed25519KeyPair,
) -> Vec<u8> {
    let ed25519_alg = der_seq(&[&[0x06, 0x03, 0x2b, 0x65, 0x70]]);
    let version = der_tlv(0xa0, &[0x02, 0x01, 0x02]);
    let serial_der = [0x02, 0x01, serial];
    let issuer = der_cn(issuer_cn);
    let not_before = der_tlv(0x17, b"250101000000Z");
    let not_after = der_tlv(0x17, b"491231235959Z");
    let validity = der_seq(&[&not_before, &not_after]);
    let subject = der_cn(subject_cn);
    let spki_bits = der_bit_string(0, subject_pub);
    let spki = der_seq(&[&ed25519_alg, &spki_bits]);

    let mut exts = Vec::new();
    if is_ca {
        let bc = der_seq(&[&[0x01, 0x01, 0xff]]);
        exts.push(der_ext(&[0x06, 0x03, 0x55, 0x1d, 0x13], true, &bc));
        exts.push(der_ext(&[0x06, 0x03, 0x55, 0x1d, 0x0f], true, &[0x03, 0x02, 0x02, 0x04]));
    } else {
        let bc = der_seq(&[]);
        exts.push(der_ext(&[0x06, 0x03, 0x55, 0x1d, 0x13], true, &bc));
        exts.push(der_ext(&[0x06, 0x03, 0x55, 0x1d, 0x0f], true, &[0x03, 0x02, 0x07, 0x80]));
        let san_dns = der_tlv(0x82, b"localhost");
        let san_ip = der_tlv(0x87, &[127, 0, 0, 1]);
        let san = der_seq(&[&san_dns, &san_ip]);
        exts.push(der_ext(&[0x06, 0x03, 0x55, 0x1d, 0x11], false, &san));
    }
    let exts_ref: Vec<&[u8]> = exts.iter().map(Vec::as_slice).collect();
    let ext_seq = der_seq(&exts_ref);
    let ext_explicit = der_tlv(0xa3, &ext_seq);

    let tbs = der_seq(&[
        &version,
        &serial_der,
        &ed25519_alg,
        &issuer,
        &validity,
        &subject,
        &spki,
        &ext_explicit,
    ]);
    let sig = issuer_key.sign(&tbs);
    let sig_bits = der_bit_string(0, sig.as_ref());
    der_seq(&[&tbs, &ed25519_alg, &sig_bits])
}

fn pem_encode_cert(der: &[u8]) -> String {
    const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut b64 = String::new();
    for chunk in der.chunks(3) {
        let b0 = chunk[0] as usize;
        let b1 = chunk.get(1).copied().unwrap_or(0) as usize;
        let b2 = chunk.get(2).copied().unwrap_or(0) as usize;
        b64.push(TABLE[b0 >> 2] as char);
        b64.push(TABLE[((b0 & 0x03) << 4) | (b1 >> 4)] as char);
        b64.push(if chunk.len() > 1 { TABLE[((b1 & 0x0f) << 2) | (b2 >> 6)] as char } else { '=' });
        b64.push(if chunk.len() > 2 { TABLE[b2 & 0x3f] as char } else { '=' });
    }
    let mut pem = String::from("-----BEGIN CERTIFICATE-----\n");
    for line in b64.as_bytes().chunks(64) {
        pem.push_str(std::str::from_utf8(line).unwrap());
        pem.push('\n');
    }
    pem.push_str("-----END CERTIFICATE-----\n");
    pem
}

struct TestTlsPki {
    ca_pem: String,
    untrusted_ca_pem: String,
    server_config: Arc<rustls::ServerConfig>,
}

fn generate_test_pki() -> TestTlsPki {
    let rng = SystemRandom::new();
    let ca_pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let ca_key = Ed25519KeyPair::from_pkcs8(ca_pkcs8.as_ref()).unwrap();
    let ca_der = sign_x509_ed25519(1, "AwanFS Test CA", "AwanFS Test CA", ca_key.public_key().as_ref(), true, &ca_key);

    let leaf_pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let leaf_key = Ed25519KeyPair::from_pkcs8(leaf_pkcs8.as_ref()).unwrap();
    let leaf_der = sign_x509_ed25519(2, "AwanFS Test CA", "localhost", leaf_key.public_key().as_ref(), false, &ca_key);

    let other_pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let other_key = Ed25519KeyPair::from_pkcs8(other_pkcs8.as_ref()).unwrap();
    let other_ca_der = sign_x509_ed25519(3, "Untrusted Test CA", "Untrusted Test CA", other_key.public_key().as_ref(), true, &other_key);

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(leaf_der), CertificateDer::from(ca_der.clone())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_pkcs8.as_ref().to_vec())),
        )
        .unwrap();
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];

    TestTlsPki {
        ca_pem: pem_encode_cert(&ca_der),
        untrusted_ca_pem: pem_encode_cert(&other_ca_der),
        server_config: Arc::new(cfg),
    }
}

fn write_ca_pem(dir: &Path, name: &str, pem: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, pem).unwrap();
    path
}

fn expected_asset_name() -> String {
    let target = s3_server::build_info::target();
    if target.contains("windows") {
        format!("awanfs-{}.exe", target)
    } else {
        format!("awanfs-{}", target)
    }
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().iter().map(|b| format!("{:02x}", b)).collect()
}

fn assert_file_bytes_eq(path: &Path, expected: &[u8], context: &str) {
    let actual = std::fs::read(path).unwrap();
    if actual != expected {
        panic!(
            "{}: {} bytes mismatch (actual len={} sha256={}, expected len={} sha256={})",
            context,
            path.display(),
            actual.len(),
            sha256_hex(&actual),
            expected.len(),
            sha256_hex(expected)
        );
    }
}

fn assert_file_bytes_ne(path: &Path, unexpected: &[u8], context: &str) {
    let actual = std::fs::read(path).unwrap();
    if actual == unexpected {
        panic!(
            "{}: {} unexpectedly matched bytes (len={} sha256={})",
            context,
            path.display(),
            actual.len(),
            sha256_hex(&actual)
        );
    }
}

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

/// Builds a valid executable payload distinct from the current binary by appending an
/// inert overlay trailer so SHA-256 differs while `<bin> --version` still runs cleanly.
fn make_valid_release_bytes(tag_marker: &[u8]) -> Vec<u8> {
    let mut bytes = std::fs::read(env!("CARGO_BIN_EXE_awanfs")).unwrap();
    bytes.extend_from_slice(b"\nAWANFS_RELEASE_TEST_MARKER:");
    bytes.extend_from_slice(tag_marker);
    bytes
}

fn copy_awanfs_to(dir: &Path) -> PathBuf {
    let name = if cfg!(windows) { "awanfs.exe" } else { "awanfs" };
    let dest = dir.join(name);
    std::fs::copy(env!("CARGO_BIN_EXE_awanfs"), &dest).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    dest
}

#[derive(Clone)]
struct ReleaseAsset {
    bytes: Vec<u8>,
    sha256_body: String,
    sig_bytes: Option<Vec<u8>>,
    redirect_via_cdn: bool,
}

struct MockReleaseState {
    latest_tag: Option<String>,
    /// Keyed by `(tag, asset_name)`.
    assets: HashMap<(String, String), ReleaseAsset>,
    download_hits: AtomicUsize,
}

struct MockReleaseServer {
    base_url: String,
    ca_pem: String,
    untrusted_ca_pem: String,
    state: Arc<MockReleaseState>,
    shutdown_tx: Option<oneshot::Sender<()>>,
}

impl MockReleaseServer {
    async fn start(state: MockReleaseState) -> Self {
        let pki = generate_test_pki();
        let acceptor = TlsAcceptor::from(pki.server_config);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base_url = format!("https://127.0.0.1:{}/releases", port);
        let state = Arc::new(state);
        let state_srv = Arc::clone(&state);
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break; };
                        let acceptor = acceptor.clone();
                        let st = Arc::clone(&state_srv);
                        tokio::spawn(async move {
                            let Ok(tls) = acceptor.accept(stream).await else { return; };
                            let io = TokioIo::new(tls);
                            let svc = service_fn(move |req| {
                                let st = Arc::clone(&st);
                                async move { Ok::<_, std::convert::Infallible>(handle_mock_req(req, &st)) }
                            });
                            let _ = ConnBuilder::new(TokioExecutor::new()).serve_connection(io, svc).await;
                        });
                    }
                }
            }
        });

        Self {
            base_url,
            ca_pem: pki.ca_pem,
            untrusted_ca_pem: pki.untrusted_ca_pem,
            state,
            shutdown_tx: Some(shutdown_tx),
        }
    }
}

impl Drop for MockReleaseServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

fn handle_mock_req(
    req: hyper::Request<hyper::body::Incoming>,
    state: &MockReleaseState,
) -> Response<Full<Bytes>> {
    let path = req.uri().path();
    if path == "/releases/latest" {
        return match &state.latest_tag {
            Some(tag) => Response::builder()
                .status(StatusCode::FOUND)
                .header("location", format!("/releases/tag/{}", tag))
                .body(Full::new(Bytes::new()))
                .unwrap(),
            None => Response::builder()
                .status(StatusCode::FOUND)
                .header("location", "/releases")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        };
    }

    if let Some(rest) = path.strip_prefix("/releases/download/") {
        if let Some((tag, file)) = rest.split_once('/') {
            if let Some(asset_name) = file.strip_suffix(".sha256") {
                if let Some(asset) = state.assets.get(&(tag.to_string(), asset_name.to_string())) {
                    return Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from(asset.sha256_body.clone())))
                        .unwrap();
                }
            } else if let Some(asset_name) = file.strip_suffix(".sig") {
                if let Some(asset) = state.assets.get(&(tag.to_string(), asset_name.to_string())) {
                    if let Some(sig) = &asset.sig_bytes {
                        return Response::builder()
                            .status(StatusCode::OK)
                            .body(Full::new(Bytes::from(sig.clone())))
                            .unwrap();
                    }
                }
            } else if let Some(asset) = state.assets.get(&(tag.to_string(), file.to_string())) {
                state.download_hits.fetch_add(1, Ordering::Relaxed);
                if asset.redirect_via_cdn {
                    return Response::builder()
                        .status(StatusCode::FOUND)
                        .header("location", format!("/cdn/{}/{}", tag, file))
                        .body(Full::new(Bytes::new()))
                        .unwrap();
                }
                return Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(asset.bytes.clone())))
                    .unwrap();
            }
        }
    }

    if let Some(rest) = path.strip_prefix("/cdn/") {
        if let Some((tag, file)) = rest.split_once('/') {
            if let Some(asset) = state.assets.get(&(tag.to_string(), file.to_string())) {
                return Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::from(asset.bytes.clone())))
                    .unwrap();
            }
        }
    }

    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .body(Full::new(Bytes::from_static(b"not found")))
        .unwrap()
}

fn run_bin(bin: &Path, args: &[&str], envs: &[(&str, &str)]) -> (Option<i32>, String, String) {
    let mut cmd = Command::new(bin);
    cmd.args(args)
        .env_remove("AWANFS_ACCESS_KEY")
        .env_remove("AWANFS_SECRET_KEY")
        .env_remove("AWANFS_UPDATE_PUBKEY")
        .env_remove("container")
        .env("AWANFS_LOG", "off")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().expect("spawn awanfs");
    let deadline = Instant::now() + Duration::from_secs(20);
    let _status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{} {:?} timed out after 20s", bin.display(), args);
        }
        std::thread::sleep(Duration::from_millis(25));
    };
    let out = child.wait_with_output().unwrap();
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

async fn run_bin_async(
    bin: &Path,
    args: &[&str],
    envs: &[(&str, &str)],
) -> (Option<i32>, String, String) {
    let bin = bin.to_path_buf();
    let args: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
    let envs: Vec<(String, String)> = envs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    tokio::task::spawn_blocking(move || {
        let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let env_refs: Vec<(&str, &str)> = envs.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        run_bin(&bin, &arg_refs, &env_refs)
    })
    .await
    .unwrap()
}

/// Returns a semver release tag strictly newer than `CARGO_PKG_VERSION` so
/// self-update tests stay valid across future minor/major release bumps.
fn next_minor_tag() -> String {
    let base = env!("CARGO_PKG_VERSION").split('-').next().unwrap();
    let mut parts = base.split('.');
    let major: u64 = parts.next().unwrap().parse().unwrap();
    let minor: u64 = parts.next().unwrap().parse().unwrap();
    format!("v{}.{}.0", major, minor + 1)
}

/// Returns a second strictly newer semver tag above `next_minor_tag()` for
/// explicit `--version` selection tests.
fn next_explicit_tag() -> String {
    let base = env!("CARGO_PKG_VERSION").split('-').next().unwrap();
    let mut parts = base.split('.');
    let major: u64 = parts.next().unwrap().parse().unwrap();
    let minor: u64 = parts.next().unwrap().parse().unwrap();
    format!("v{}.{}.1", major, minor + 2)
}

#[test]
fn update_help_prints_usage_and_flags() {
    let dir = TempDir::new("help");
    let bin = copy_awanfs_to(dir.path());
    let (code, stdout, stderr) = run_bin(&bin, &["update", "--help"], &[]);
    assert_eq!(code, Some(0), "stderr: {}", stderr);
    assert!(stdout.contains("awanfs update"), "stdout: {}", stdout);
    assert!(stdout.contains("--check"), "stdout: {}", stdout);
    assert!(stdout.contains("--version"), "stdout: {}", stdout);
    assert!(stdout.contains("--force"), "stdout: {}", stdout);
}

#[tokio::test]
async fn update_check_reports_available_and_does_not_modify_binary() {
    let dir = TempDir::new("check_avail");
    let bin = copy_awanfs_to(dir.path());
    let orig_bytes = std::fs::read(&bin).unwrap();
    let asset_name = expected_asset_name();
    let next_tag = next_minor_tag();
    let new_bytes = make_valid_release_bytes(next_tag.as_bytes());

    let mut assets = HashMap::new();
    assets.insert(
        (next_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            sha256_body: format!("{}  {}\n", sha256_hex(&new_bytes), asset_name),
            bytes: new_bytes,
            sig_bytes: None,
            redirect_via_cdn: false,
        },
    );

    let srv = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(next_tag.clone()),
        assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;

    let ca_dir = TempDir::new("tampered_ca");
    let ca_file = write_ca_pem(ca_dir.path(), "ca.pem", &srv.ca_pem);
    let (code, stdout, stderr) = run_bin_async(
        &bin,
        &["update", "--check"],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
        ],
    )
    .await;
    assert_eq!(code, Some(0), "stdout: {}\nstderr: {}", stdout, stderr);
    assert!(stdout.contains(&next_tag), "expected {} in stdout: {}", next_tag, stdout);
    assert_eq!(srv.state.download_hits.load(Ordering::Relaxed), 0, "--check must not download binary");
    assert_file_bytes_eq(&bin, &orig_bytes, "--check must leave binary unchanged");
}

#[tokio::test]
async fn update_already_up_to_date_is_noop() {
    let dir = TempDir::new("up_to_date");
    let bin = copy_awanfs_to(dir.path());
    let orig_bytes = std::fs::read(&bin).unwrap();
    let current_tag = format!("v{}", env!("CARGO_PKG_VERSION"));
    let asset_name = expected_asset_name();
    let new_bytes = make_valid_release_bytes(b"reinstall");

    let mut assets = HashMap::new();
    assets.insert(
        (current_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            sha256_body: format!("{}  {}\n", sha256_hex(&new_bytes), asset_name),
            bytes: new_bytes.clone(),
            sig_bytes: None,
            redirect_via_cdn: false,
        },
    );

    let srv = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(current_tag.clone()),
        assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;

    let ca_dir = TempDir::new("tampered_ca");
    let ca_file = write_ca_pem(ca_dir.path(), "ca.pem", &srv.ca_pem);
    let (code, stdout, stderr) = run_bin_async(
        &bin,
        &["update"],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
        ],
    )
    .await;
    assert_eq!(code, Some(0), "stdout: {}\nstderr: {}", stdout, stderr);
    assert!(
        stdout.to_ascii_lowercase().contains("up to date"),
        "expected up-to-date message, got: {}",
        stdout
    );
    assert_eq!(srv.state.download_hits.load(Ordering::Relaxed), 0);
    assert_file_bytes_eq(&bin, &orig_bytes, "latest up-to-date must leave binary unchanged");

    // Explicit --version matching current version is also a no-op without --force.
    let (code2, stdout2, stderr2) = run_bin_async(
        &bin,
        &["update", "--version", &current_tag],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
        ],
    )
    .await;
    assert_eq!(code2, Some(0), "stdout: {}\nstderr: {}", stdout2, stderr2);
    assert_eq!(srv.state.download_hits.load(Ordering::Relaxed), 0);
    assert_file_bytes_eq(&bin, &orig_bytes, "explicit up-to-date must leave binary unchanged");

    // With --force, it downloads and replaces even when already on current version.
    let (code3, stdout3, stderr3) = run_bin_async(
        &bin,
        &["update", "--version", &current_tag, "--force"],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
        ],
    )
    .await;
    assert_eq!(code3, Some(0), "stdout: {}\nstderr: {}", stdout3, stderr3);
    assert_eq!(srv.state.download_hits.load(Ordering::Relaxed), 1);
    assert_file_bytes_eq(&bin, &new_bytes, "--force reinstall");
}

#[tokio::test]
async fn valid_update_latest_with_redirect_and_windows_old_swap() {
    let dir = TempDir::new("valid_latest");
    let bin = copy_awanfs_to(dir.path());
    let orig_bytes = std::fs::read(&bin).unwrap();
    let asset_name = expected_asset_name();
    let next_tag = next_minor_tag();
    let new_bytes = make_valid_release_bytes(format!("{}-redirect", next_tag).as_bytes());

    let mut assets = HashMap::new();
    assets.insert(
        (next_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            sha256_body: format!("{}  {}\n", sha256_hex(&new_bytes), asset_name),
            bytes: new_bytes.clone(),
            sig_bytes: None,
            redirect_via_cdn: true,
        },
    );

    let srv = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(next_tag.clone()),
        assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;

    let ca_dir = TempDir::new("tampered_ca");
    let ca_file = write_ca_pem(ca_dir.path(), "ca.pem", &srv.ca_pem);
    let (code, stdout, stderr) = run_bin_async(
        &bin,
        &["update"],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
        ],
    )
    .await;
    assert_eq!(code, Some(0), "stdout: {}\nstderr: {}", stdout, stderr);
    assert_file_bytes_eq(&bin, &new_bytes, "installed binary must match release bytes");
    assert_file_bytes_ne(&bin, &orig_bytes, "installed binary must differ from original");
    assert!(
        stdout.to_ascii_lowercase().contains("restart"),
        "expected daemon restart instruction in stdout: {}",
        stdout
    );

    // Smoke-check the newly installed binary runs cleanly.
    let (vcode, vout, verr) = run_bin_async(&bin, &["--version"], &[]).await;
    assert_eq!(vcode, Some(0), "verr: {}", verr);
    assert!(vout.starts_with("awanfs "), "vout: {}", vout);

    // On Windows, running binary is swapped via `<exe>.old`. A subsequent update cleans/replaces `.old`.
    #[cfg(windows)]
    {
        let old_path = bin.with_file_name("awanfs.exe.old");
        // Either .old remains locked until process exit (and exists) or was cleaned best-effort;
        // verify if present it contains the previous binary bytes, and a second update succeeds cleanly.
        if old_path.exists() {
            assert_file_bytes_eq(&old_path, &orig_bytes, ".old must hold previous binary");
        }
        let (code2, stdout2, stderr2) = run_bin_async(
            &bin,
            &["update", "--version", &next_tag, "--force"],
            &[
                ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
                ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
            ],
        )
        .await;
        assert_eq!(code2, Some(0), "second Windows swap failed: stdout={}\nstderr={}", stdout2, stderr2);
        assert_file_bytes_eq(&bin, &new_bytes, "second Windows swap");
    }
}

#[tokio::test]
async fn valid_update_explicit_version_flag() {
    let dir = TempDir::new("explicit_ver");
    let bin = copy_awanfs_to(dir.path());
    let asset_name = expected_asset_name();
    let next_tag = next_minor_tag();
    let explicit_tag = next_explicit_tag();
    let new_bytes = make_valid_release_bytes(explicit_tag.as_bytes());

    let mut assets = HashMap::new();
    assets.insert(
        (explicit_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            sha256_body: format!("{}  {}\n", sha256_hex(&new_bytes), asset_name),
            bytes: new_bytes.clone(),
            sig_bytes: None,
            redirect_via_cdn: false,
        },
    );

    let srv = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(next_tag),
        assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;

    let ca_dir = TempDir::new("tampered_ca");
    let ca_file = write_ca_pem(ca_dir.path(), "ca.pem", &srv.ca_pem);
    let (code, stdout, stderr) = run_bin_async(
        &bin,
        &["update", "--version", &explicit_tag],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
        ],
    )
    .await;
    assert_eq!(code, Some(0), "stdout: {}\nstderr: {}", stdout, stderr);
    assert_file_bytes_eq(&bin, &new_bytes, "explicit --version update");
}

#[tokio::test]
async fn tampered_binary_or_mismatched_sha256_is_refused_and_original_intact() {
    let dir = TempDir::new("tampered");
    let bin = copy_awanfs_to(dir.path());
    let orig_bytes = std::fs::read(&bin).unwrap();
    let asset_name = expected_asset_name();
    let next_tag = next_minor_tag();
    let legitimate_bytes = make_valid_release_bytes(format!("{}-legit", next_tag).as_bytes());
    let mut tampered_bytes = legitimate_bytes.clone();
    let last = tampered_bytes.len() - 1;
    tampered_bytes[last] ^= 0xff;

    let mut assets = HashMap::new();
    assets.insert(
        (next_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            // .sha256 has the legitimate digest, while served binary is tampered.
            sha256_body: format!("{}  {}\n", sha256_hex(&legitimate_bytes), asset_name),
            bytes: tampered_bytes,
            sig_bytes: None,
            redirect_via_cdn: false,
        },
    );

    let srv = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(next_tag.clone()),
        assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;

    let ca_dir = TempDir::new("tampered_ca");
    let ca_file = write_ca_pem(ca_dir.path(), "ca.pem", &srv.ca_pem);
    let (code, stdout, stderr) = run_bin_async(
        &bin,
        &["update", "--version", &next_tag],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
        ],
    )
    .await;
    assert_ne!(code, Some(0), "tampered binary must be refused; stdout: {}", stdout);
    let combined = format!("{}\n{}", stdout, stderr).to_ascii_lowercase();
    assert!(
        combined.contains("checksum") || combined.contains("sha256") || combined.contains("mismatch"),
        "expected checksum error, got: {}",
        combined
    );
    assert_file_bytes_eq(&bin, &orig_bytes, "original binary must remain completely intact");
    // No leftover temp staging files in directory.
    let entries: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    assert_eq!(entries.len(), 1, "unexpected leftover files: {:?}", entries);
}

#[tokio::test]
async fn untrusted_tls_certificate_is_refused() {
    let dir = TempDir::new("bad_tls");
    let bin = copy_awanfs_to(dir.path());
    let orig_bytes = std::fs::read(&bin).unwrap();
    let asset_name = expected_asset_name();
    let next_tag = next_minor_tag();
    let new_bytes = make_valid_release_bytes(next_tag.as_bytes());

    let mut assets = HashMap::new();
    assets.insert(
        (next_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            sha256_body: format!("{}  {}\n", sha256_hex(&new_bytes), asset_name),
            bytes: new_bytes,
            sig_bytes: None,
            redirect_via_cdn: false,
        },
    );

    let srv = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(next_tag),
        assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;

    // Trust an unrelated CA while server presents its test CA chain.
    let wrong_ca = write_ca_pem(dir.path(), "wrong-ca.pem", &srv.untrusted_ca_pem);
    let (code, stdout, stderr) = run_bin_async(
        &bin,
        &["update", "--check"],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", wrong_ca.to_str().unwrap()),
        ],
    )
    .await;
    assert_ne!(code, Some(0), "untrusted cert must fail; stdout={}\nstderr={}", stdout, stderr);
    let combined = format!("{}\n{}", stdout, stderr).to_ascii_lowercase();
    assert!(
        combined.contains("tls") || combined.contains("cert") || combined.contains("handshake"),
        "expected TLS error, got: {}",
        combined
    );
    assert_file_bytes_eq(&bin, &orig_bytes, "untrusted TLS must leave original intact");
}

#[tokio::test]
async fn ed25519_signature_verification_when_pubkey_configured() {
    let dir = TempDir::new("ed25519");
    let bin = copy_awanfs_to(dir.path());
    let orig_bytes = std::fs::read(&bin).unwrap();
    let asset_name = expected_asset_name();
    let next_tag = next_minor_tag();
    let new_bytes = make_valid_release_bytes(format!("{}-signed", next_tag).as_bytes());

    let rng = SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let key_pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    let pubkey_hex = to_hex(key_pair.public_key().as_ref());
    let valid_sig = key_pair.sign(&new_bytes).as_ref().to_vec();
    let mut bad_sig = valid_sig.clone();
    bad_sig[0] ^= 0xff;

    // 1. Invalid signature must be refused even when SHA-256 matches.
    let mut bad_assets = HashMap::new();
    bad_assets.insert(
        (next_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            sha256_body: format!("{}  {}\n", sha256_hex(&new_bytes), asset_name),
            bytes: new_bytes.clone(),
            sig_bytes: Some(bad_sig),
            redirect_via_cdn: false,
        },
    );
    let srv_bad = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(next_tag.clone()),
        assets: bad_assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;
    let ca_file_bad = write_ca_pem(dir.path(), "ca_bad.pem", &srv_bad.ca_pem);

    let (code, stdout, stderr) = run_bin_async(
        &bin,
        &["update", "--version", &next_tag],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv_bad.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file_bad.to_str().unwrap()),
            ("AWANFS_UPDATE_PUBKEY", &pubkey_hex),
        ],
    )
    .await;
    assert_ne!(code, Some(0), "bad signature must be refused; stdout={}", stdout);
    assert!(
        format!("{}\n{}", stdout, stderr).to_ascii_lowercase().contains("signature"),
        "stderr: {}",
        stderr
    );
    assert_file_bytes_eq(&bin, &orig_bytes, "bad signature must leave original intact");

    // 2. Valid signature succeeds.
    let mut good_assets = HashMap::new();
    good_assets.insert(
        (next_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            sha256_body: format!("{}  {}\n", sha256_hex(&new_bytes), asset_name),
            bytes: new_bytes.clone(),
            sig_bytes: Some(valid_sig),
            redirect_via_cdn: false,
        },
    );
    let srv_good = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(next_tag.clone()),
        assets: good_assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;
    let ca_file_good = write_ca_pem(dir.path(), "ca_good.pem", &srv_good.ca_pem);

    let (code2, stdout2, stderr2) = run_bin_async(
        &bin,
        &["update", "--version", &next_tag],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv_good.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file_good.to_str().unwrap()),
            ("AWANFS_UPDATE_PUBKEY", &pubkey_hex),
        ],
    )
    .await;
    assert_eq!(code2, Some(0), "stdout={}\nstderr={}", stdout2, stderr2);
    assert_file_bytes_eq(&bin, &new_bytes, "valid signature update");
}

#[tokio::test]
async fn failed_smoke_check_binary_is_refused_and_original_intact() {
    let dir = TempDir::new("smoke_fail");
    let bin = copy_awanfs_to(dir.path());
    let orig_bytes = std::fs::read(&bin).unwrap();
    let asset_name = expected_asset_name();
    let next_tag = next_minor_tag();
    let broken_bytes = b"not a valid runnable binary for any OS\n".to_vec();

    let mut assets = HashMap::new();
    assets.insert(
        (next_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            sha256_body: format!("{}  {}\n", sha256_hex(&broken_bytes), asset_name),
            bytes: broken_bytes,
            sig_bytes: None,
            redirect_via_cdn: false,
        },
    );

    let srv = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(next_tag.clone()),
        assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;

    let ca_dir = TempDir::new("tampered_ca");
    let ca_file = write_ca_pem(ca_dir.path(), "ca.pem", &srv.ca_pem);
    let (code, stdout, stderr) = run_bin_async(
        &bin,
        &["update", "--version", &next_tag],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
        ],
    )
    .await;
    assert_ne!(code, Some(0), "non-runnable binary must be refused; stdout={}", stdout);
    assert!(
        format!("{}\n{}", stdout, stderr).to_ascii_lowercase().contains("smoke"),
        "expected smoke-check error, got stdout={}\nstderr={}",
        stdout,
        stderr
    );
    assert_file_bytes_eq(&bin, &orig_bytes, "failed smoke check must leave original intact");
}

#[tokio::test]
async fn container_guard_refuses_without_force_and_succeeds_with_force() {
    let dir = TempDir::new("container_guard");
    let bin = copy_awanfs_to(dir.path());
    let orig_bytes = std::fs::read(&bin).unwrap();
    let asset_name = expected_asset_name();
    let next_tag = next_minor_tag();
    let new_bytes = make_valid_release_bytes(format!("{}-force", next_tag).as_bytes());

    let mut assets = HashMap::new();
    assets.insert(
        (next_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            sha256_body: format!("{}  {}\n", sha256_hex(&new_bytes), asset_name),
            bytes: new_bytes.clone(),
            sig_bytes: None,
            redirect_via_cdn: false,
        },
    );

    let srv = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(next_tag.clone()),
        assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;

    let ca_dir = TempDir::new("tampered_ca");
    let ca_file = write_ca_pem(ca_dir.path(), "ca.pem", &srv.ca_pem);
    // Without --force inside a container (`container=docker`), refuse and print `docker pull`.
    let (code, stdout, stderr) = run_bin_async(
        &bin,
        &["update", "--version", &next_tag],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
            ("container", "docker"),
        ],
    )
    .await;
    assert_ne!(code, Some(0), "container update without --force must refuse");
    let combined = format!("{}\n{}", stdout, stderr);
    assert!(combined.contains("docker pull"), "expected docker pull hint: {}", combined);
    assert_eq!(srv.state.download_hits.load(Ordering::Relaxed), 0);
    assert_file_bytes_eq(&bin, &orig_bytes, "container guard must leave original intact");

    // With --force, proceed with verified update.
    let (code2, stdout2, stderr2) = run_bin_async(
        &bin,
        &["update", "--version", &next_tag, "--force"],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
            ("container", "docker"),
        ],
    )
    .await;
    assert_eq!(code2, Some(0), "stdout={}\nstderr={}", stdout2, stderr2);
    assert_file_bytes_eq(&bin, &new_bytes, "container guard --force update");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_package_manager_guard_refuses_without_force_and_succeeds_with_force() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new("pkg_guard");
    let bin = copy_awanfs_to(dir.path());
    let orig_bytes = std::fs::read(&bin).unwrap();
    let asset_name = expected_asset_name();
    let next_tag = next_minor_tag();
    let new_bytes = make_valid_release_bytes(format!("{}-pkg-force", next_tag).as_bytes());

    let mut assets = HashMap::new();
    assets.insert(
        (next_tag.clone(), asset_name.clone()),
        ReleaseAsset {
            sha256_body: format!("{}  {}\n", sha256_hex(&new_bytes), asset_name),
            bytes: new_bytes.clone(),
            sig_bytes: None,
            redirect_via_cdn: false,
        },
    );

    let srv = MockReleaseServer::start(MockReleaseState {
        latest_tag: Some(next_tag.clone()),
        assets,
        download_hits: AtomicUsize::new(0),
    })
    .await;

    let ca_dir = TempDir::new("tampered_ca");
    let ca_file = write_ca_pem(ca_dir.path(), "ca.pem", &srv.ca_pem);

    // 1. Stub `dpkg` returning 0 -> .deb package guard triggers and prints `apt`.
    let fake_bin_deb = TempDir::new("fake_deb_bin");
    let dpkg_stub = fake_bin_deb.path().join("dpkg");
    std::fs::write(&dpkg_stub, "#!/bin/sh\necho \"awanfs: $2\"\nexit 0\n").unwrap();
    std::fs::set_permissions(&dpkg_stub, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path_deb = format!("{}:/usr/bin:/bin", fake_bin_deb.path().display());

    let (code, stdout, stderr) = run_bin_async(
        &bin,
        &["update", "--version", &next_tag],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
            ("PATH", &path_deb),
        ],
    )
    .await;
    assert_ne!(code, Some(0));
    let combined = format!("{}\n{}", stdout, stderr);
    assert!(combined.contains("apt"), "expected apt command hint: {}", combined);
    assert_file_bytes_eq(&bin, &orig_bytes, "dpkg guard must leave original intact");

    // 2. Stub `rpm` returning 0 (and `dpkg` failing) -> .rpm package guard triggers and prints `dnf`.
    let fake_bin_rpm = TempDir::new("fake_rpm_bin");
    let dpkg_fail = fake_bin_rpm.path().join("dpkg");
    std::fs::write(&dpkg_fail, "#!/bin/sh\nexit 1\n").unwrap();
    std::fs::set_permissions(&dpkg_fail, std::fs::Permissions::from_mode(0o755)).unwrap();
    let rpm_stub = fake_bin_rpm.path().join("rpm");
    std::fs::write(&rpm_stub, "#!/bin/sh\necho \"awanfs-0.1.0-1.x86_64\"\nexit 0\n").unwrap();
    std::fs::set_permissions(&rpm_stub, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path_rpm = format!("{}:/usr/bin:/bin", fake_bin_rpm.path().display());

    let (code_rpm, stdout_rpm, stderr_rpm) = run_bin_async(
        &bin,
        &["update", "--version", &next_tag],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
            ("PATH", &path_rpm),
        ],
    )
    .await;
    assert_ne!(code_rpm, Some(0));
    let combined_rpm = format!("{}\n{}", stdout_rpm, stderr_rpm);
    assert!(combined_rpm.contains("dnf"), "expected dnf command hint: {}", combined_rpm);
    assert_file_bytes_eq(&bin, &orig_bytes, "rpm guard must leave original intact");

    // 3. With --force, bypasses package guard and updates.
    let (code_force, stdout_force, stderr_force) = run_bin_async(
        &bin,
        &["update", "--version", &next_tag, "--force"],
        &[
            ("AWANFS_UPDATE_BASE_URL", &srv.base_url),
            ("AWANFS_UPDATE_CA_FILE", ca_file.to_str().unwrap()),
            ("PATH", &path_deb),
        ],
    )
    .await;
    assert_eq!(code_force, Some(0), "stdout={}\nstderr={}", stdout_force, stderr_force);
    assert_file_bytes_eq(&bin, &new_bytes, "package guard --force update");
}
