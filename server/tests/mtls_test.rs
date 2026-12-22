//! #360: client certificates mapped to IAM users. A certificate from `--client-ca` whose URI
//! SAN equals a user's `client_cert_uri` authenticates as that user without SigV4; a bad
//! certificate fails the handshake; no certificate keeps today's behaviour unless
//! `--client-cert required`; a certificate and a signature must name the same user.

use s3_server::iam::ReloadingIam;
use s3_server::tls::{server_config_with_clients, ClientCertMode, Reloadable, ReloadingCert, ReloadingClientCa};
use s3_server::{compute_sigv4_signature, sha256_hex, start_s3_reactor_with, AuthConfig, S3ServiceState, SigV4KeyCache};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const WRITER: &str = "spiffe://awanfs.test/ns/app/sa/writer";
const READER: &str = "spiffe://awanfs.test/ns/app/sa/reader";

fn tls_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tls").join(name)
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mtls").join(name)
}

fn config() -> String {
    format!(
        r#"
[[users]]
name = "writer"
account = "app"
access_key = "AKWRITER"
secret_key = "writer-secret"
client_cert_uri = "{}"
policy = '{{"Statement": {{"Effect": "Allow", "Action": "s3:*", "Resource": "*"}}}}'

[[users]]
name = "reader"
account = "app"
access_key = "AKREADER"
secret_key = "reader-secret"
client_cert_uri = "{}"
policy = '''{{"Statement": [{{"Effect": "Allow", "Action": ["s3:GetObject", "s3:ListBucket"], "Resource": "*"}}]}}'''

[[users]]
name = "plain"
account = "app"
access_key = "AKPLAIN"
secret_key = "plain-secret"
policy = '{{"Statement": {{"Effect": "Allow", "Action": "s3:*", "Resource": "*"}}}}'
"#,
        WRITER, READER
    )
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_mtls_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn write_config(dir: &Path, text: &str) -> PathBuf {
    let p = dir.join("awanfs.toml");
    std::fs::write(&p, text).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    p
}

struct Server {
    port: u16,
    ca: Arc<ReloadingClientCa>,
    _handle: s3_server::ServerHandle,
}

/// An HTTPS server with `--client-ca <ca_file>`, the users above, and anonymous access off.
async fn server(ca_file: &Path, mode: ClientCertMode) -> Server {
    let dir = temp_dir("srv");
    let iam = ReloadingIam::open(&write_config(&dir, &config())).unwrap();
    let mut st = S3ServiceState::new();
    st.auth = AuthConfig { credentials: None, allow_anonymous: false };
    *st.iam.write() = Some(iam);
    let server_key = dir.join("server.key");
    std::fs::copy(fixture("server.key"), &server_key).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&server_key, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let rc = ReloadingCert::open(&fixture("server.pem"), &server_key).unwrap();
    let ca = ReloadingClientCa::open(ca_file, mode).unwrap();
    let cfg = server_config_with_clients(rc, Some(Arc::clone(&ca)));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor_with(addr, Arc::new(st), Some(cfg)).await.unwrap();
    Server { port: handle.local_addr.port(), ca, _handle: handle }
}

fn client_config(identity: Option<&str>) -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from_pem_file(fixture("server_ca.pem")).unwrap()).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let b = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let cfg = match identity {
        Some(name) => {
            let chain: Vec<CertificateDer<'static>> =
                CertificateDer::pem_file_iter(fixture(&format!("{}.pem", name))).unwrap().collect::<Result<_, _>>().unwrap();
            let key = PrivateKeyDer::from_pem_file(fixture(&format!("{}.key", name))).unwrap();
            b.with_client_auth_cert(chain, key).unwrap()
        }
        None => b.with_no_client_auth(),
    };
    Arc::new(cfg)
}

fn amz_date(secs: u64) -> String {
    let t = s3_server::request_log::clf_time(secs);
    let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let m = months.iter().position(|x| *x == &t[3..6]).unwrap() + 1;
    format!("{}{:02}{}T{}{}{}Z", &t[7..11], m, &t[0..2], &t[12..14], &t[15..17], &t[18..20])
}

/// SigV4 headers (header form) for `method path` with `body`, as `AKID`/`secret`.
fn sigv4_headers(ak: &str, sk: &str, method: &str, host: &str, path: &str, body: &[u8]) -> String {
    let date = amz_date(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs());
    let hash = sha256_hex(body);
    let canonical = format!(
        "{}\n{}\n\nhost:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n\nhost;x-amz-content-sha256;x-amz-date\n{}",
        method, path, host, hash, date, hash
    );
    let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
    let sts = format!("AWS4-HMAC-SHA256\n{}\n{}\n{}", date, scope, sha256_hex(canonical.as_bytes()));
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), sk, &date[..8], "us-east-1", "s3", &sts);
    format!(
        "x-amz-date: {}\r\nx-amz-content-sha256: {}\r\nauthorization: AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders=host;x-amz-content-sha256;x-amz-date,Signature={}\r\n",
        date, hash, ak, scope, sig
    )
}

/// One HTTP/1.1 request over TLS, presenting the client certificate `identity` (a fixture
/// name) when given and signing as `signer` when given. `Ok(status)` when the server answered,
/// `Err` when the handshake or connection failed before an answer.
async fn request(port: u16, identity: Option<&str>, signer: Option<(&str, &str)>, method: &str, path: &str, body: &[u8]) -> Result<u16, String> {
    let host = format!("localhost:{}", port);
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.map_err(|e| e.to_string())?;
    let connector = tokio_rustls::TlsConnector::from(client_config(identity));
    let mut tls = connector.connect(ServerName::try_from("localhost").unwrap(), tcp).await.map_err(|e| format!("handshake: {}", e))?;
    let auth = signer.map(|(ak, sk)| sigv4_headers(ak, sk, method, &host, path, body)).unwrap_or_default();
    let head = format!("{} {} HTTP/1.1\r\nhost: {}\r\ncontent-length: {}\r\nconnection: close\r\n{}\r\n", method, path, host, body.len(), auth);
    tls.write_all(head.as_bytes()).await.map_err(|e| format!("write: {}", e))?;
    tls.write_all(body).await.map_err(|e| format!("write: {}", e))?;
    let mut buf = Vec::new();
    // In TLS 1.3 the server refuses a client certificate after the client's handshake ends,
    // so a refusal shows up here, as an error or an empty answer.
    let read = tokio::time::timeout(std::time::Duration::from_secs(10), tls.read_to_end(&mut buf)).await.map_err(|_| "timeout".to_string())?;
    if let Err(e) = read {
        if buf.is_empty() {
            return Err(format!("read: {}", e));
        }
    }
    let text = String::from_utf8_lossy(&buf);
    let status = text
        .strip_prefix("HTTP/1.1 ")
        .and_then(|r| r.get(..3))
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("no HTTP answer: {:?}", text.chars().take(80).collect::<String>()))?;
    Ok(status)
}

#[tokio::test]
async fn a_mapped_certificate_is_its_user_and_never_more() {
    let s = server(&fixture("ca.pem"), ClientCertMode::Optional).await;
    // writer: s3:* by certificate alone, no signature.
    assert_eq!(request(s.port, Some("writer"), None, "PUT", "/mtls-bkt", b"").await, Ok(200));
    assert_eq!(request(s.port, Some("writer"), None, "PUT", "/mtls-bkt/k", b"by certificate").await, Ok(200));
    assert_eq!(request(s.port, Some("writer"), None, "GET", "/mtls-bkt/k", b"").await, Ok(200));
    // reader: GetObject only; the certificate grants no more than the user's policy.
    assert_eq!(request(s.port, Some("reader"), None, "GET", "/mtls-bkt/k", b"").await, Ok(200));
    assert_eq!(request(s.port, Some("reader"), None, "PUT", "/mtls-bkt/r", b"no").await, Ok(403), "read-only user writes");
    assert_eq!(request(s.port, Some("reader"), None, "DELETE", "/mtls-bkt/k", b"").await, Ok(403), "read-only user deletes");
}

#[tokio::test]
async fn an_unmapped_certificate_authenticates_nobody() {
    let s = server(&fixture("ca.pem"), ClientCertMode::Optional).await;
    assert_eq!(request(s.port, Some("writer"), None, "PUT", "/unmapped-bkt", b"").await, Ok(200));
    assert_eq!(request(s.port, Some("nobody"), None, "GET", "/unmapped-bkt", b"").await, Ok(403));
    assert_eq!(request(s.port, Some("nobody"), None, "PUT", "/unmapped-bkt/x", b"x").await, Ok(403));
    // Signing does not rescue a certificate that names nobody: they must name the same user.
    assert_eq!(request(s.port, Some("nobody"), Some(("AKPLAIN", "plain-secret")), "GET", "/unmapped-bkt", b"").await, Ok(403));
}

#[tokio::test]
async fn bad_certificates_fail_the_handshake() {
    let s = server(&fixture("ca.pem"), ClientCertMode::Optional).await;
    for bad in ["expired", "writer_ca2", "server_usage"] {
        let err = request(s.port, Some(bad), None, "GET", "/", b"")
            .await
            .expect_err(&format!("{} got an HTTP answer", bad));
        assert!(!err.is_empty(), "{}: expected TLS handshake/transport error message", bad);
    }
    assert_eq!(request(s.port, Some("writer"), None, "GET", "/", b"").await, Ok(200), "a good one still works");
}

#[tokio::test]
async fn without_a_certificate_optional_keeps_sigv4_and_anonymous_as_today() {
    let s = server(&fixture("ca.pem"), ClientCertMode::Optional).await;
    assert_eq!(request(s.port, None, Some(("AKPLAIN", "plain-secret")), "PUT", "/nocert-bkt", b"").await, Ok(200));
    assert_eq!(request(s.port, None, Some(("AKPLAIN", "plain-secret")), "GET", "/nocert-bkt", b"").await, Ok(200));
    // Anonymous is off on this server, as without mTLS: 403.
    assert_eq!(request(s.port, None, None, "GET", "/nocert-bkt", b"").await, Ok(403));
}

#[tokio::test]
async fn required_refuses_a_connection_without_a_certificate() {
    let s = server(&fixture("ca.pem"), ClientCertMode::Required).await;
    let err = request(s.port, None, Some(("AKPLAIN", "plain-secret")), "GET", "/", b"")
        .await
        .expect_err("no certificate got an HTTP answer");
    assert!(!err.is_empty());
    assert_eq!(request(s.port, Some("writer"), None, "GET", "/", b"").await, Ok(200));
}

#[tokio::test]
async fn a_certificate_and_a_signature_must_name_the_same_user() {
    let s = server(&fixture("ca.pem"), ClientCertMode::Optional).await;
    assert_eq!(request(s.port, Some("writer"), Some(("AKWRITER", "writer-secret")), "PUT", "/both-bkt", b"").await, Ok(200));
    assert_eq!(request(s.port, Some("writer"), Some(("AKPLAIN", "plain-secret")), "GET", "/both-bkt", b"").await, Ok(403), "writer's certificate, plain's key");
    assert_eq!(request(s.port, Some("reader"), Some(("AKWRITER", "writer-secret")), "PUT", "/both-bkt/x", b"x").await, Ok(403), "reader's certificate, writer's key");
}

#[tokio::test]
async fn a_replaced_client_ca_is_used_after_reload_and_a_broken_one_is_not() {
    let dir = temp_dir("reload");
    let ca_file = dir.join("ca.pem");
    std::fs::copy(fixture("ca.pem"), &ca_file).unwrap();
    let s = server(&ca_file, ClientCertMode::Optional).await;
    assert_eq!(request(s.port, Some("writer"), None, "GET", "/", b"").await, Ok(200));
    let err_ca2 = request(s.port, Some("writer_ca2"), None, "GET", "/", b"")
        .await
        .expect_err("untrusted ca2 cert must fail handshake");
    assert!(!err_ca2.is_empty());

    std::fs::copy(fixture("ca2.pem"), &ca_file).unwrap();
    assert!(s.ca.reload().unwrap());
    assert_eq!(request(s.port, Some("writer_ca2"), None, "GET", "/", b"").await, Ok(200), "the new CA's certificate");
    let err_old = request(s.port, Some("writer"), None, "GET", "/", b"")
        .await
        .expect_err("the old CA's certificate must fail handshake");
    assert!(!err_old.is_empty());

    std::fs::write(&ca_file, b"not a certificate").unwrap();
    let reload_err = s.ca.reload().expect_err("broken CA file must fail reload");
    assert!(!reload_err.is_empty());
    assert_eq!(request(s.port, Some("writer_ca2"), None, "GET", "/", b"").await, Ok(200), "a broken file keeps the loaded CA");
}

#[test]
fn a_client_cert_uri_names_one_user() {
    let dup = format!("{}\n[[users]]\nname = \"twin\"\naccess_key = \"AKTWIN\"\nsecret_key = \"t\"\nclient_cert_uri = \"{}\"\npolicy = '{{\"Statement\": {{\"Effect\": \"Allow\", \"Action\": \"s3:*\", \"Resource\": \"*\"}}}}'\n", config(), WRITER);
    let err = s3_server::iam::Iam::parse(&dup).unwrap_err();
    assert!(err.contains("used by two users"), "{}", err);
    let iam = s3_server::iam::Iam::parse(&config()).unwrap();
    assert_eq!(iam.user_by_cert_uris(&[WRITER.to_string()]).map(|u| u.name.as_str()), Some("writer"));
    assert_eq!(iam.user_by_cert_uris(&["spiffe://other".to_string(), READER.to_string()]).map(|u| u.name.as_str()), Some("reader"));
    assert!(iam.user_by_cert_uris(&[WRITER.to_string(), READER.to_string()]).is_none(), "two users at once name nobody");
    assert!(iam.user_by_cert_uris(&["spiffe://awanfs.test/ns/app/sa/writer/".to_string()]).is_none(), "matched exactly");
}

#[test]
fn the_uri_san_is_read_from_the_certificate() {
    let der = CertificateDer::from_pem_file(fixture("writer.pem")).unwrap();
    assert_eq!(s3_server::tls::cert_uris(der.as_ref()), vec![WRITER.to_string()]);
    let server_der = CertificateDer::from_pem_file(fixture("server.pem")).unwrap();
    assert!(s3_server::tls::cert_uris(server_der.as_ref()).is_empty(), "DNS and IP SANs are not URIs");
    assert!(s3_server::tls::cert_uris(b"not der").is_empty());
}

fn awanfs(args: &[&str]) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
        .args(args)
        .env_remove("AWANFS_TLS_CERT")
        .env_remove("AWANFS_TLS_KEY")
        .env_remove("AWANFS_CLIENT_CA")
        .env_remove("AWANFS_CLIENT_CERT")
        .output()
        .unwrap()
}

#[test]
fn client_cert_flags_without_tls_or_ca_stop_the_binary() {
    let ca = fixture("ca.pem");
    let ca = ca.to_str().unwrap();
    let out = awanfs(&["--port", "0", "--allow-anonymous", "--client-ca", ca]);
    assert_eq!(out.status.code(), Some(2), "--client-ca without TLS");
    assert!(String::from_utf8_lossy(&out.stderr).contains("--client-ca needs TLS"));
    let out = awanfs(&["--port", "0", "--allow-anonymous", "--client-cert", "required"]);
    assert_eq!(out.status.code(), Some(2), "--client-cert without --client-ca");
    let flag_dir = temp_dir("flags");
    let k = flag_dir.join("key.pem");
    std::fs::copy(tls_fixture("key.pem"), &k).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&k, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let c = tls_fixture("cert.pem");
    let out = awanfs(&["--port", "0", "--allow-anonymous", "--cert", c.to_str().unwrap(), "--key", k.to_str().unwrap(), "--client-ca", ca, "--client-cert", "sometimes"]);
    assert_eq!(out.status.code(), Some(2), "a bad --client-cert");
}
