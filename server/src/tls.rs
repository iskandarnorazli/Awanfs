//! Native TLS with rustls (#30, owner decision 18): `--cert` and `--key` (PEM), ALPN h2 and
//! http/1.1, and the certificate reloaded without a restart when its files change (checked
//! every 60 s) or on SIGHUP (Unix). A reload that fails keeps the old certificate.
//!
//! Client certificates (#360): `--client-ca` names a PEM bundle of CAs that sign client
//! certificates, reloaded the same way. A verified client certificate's URI SANs ride on each
//! request of its connection as a [`ClientCert`]; `ops::authenticate` maps them to an IAM user.

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{ResolvesClientCert, WebPkiServerVerifier};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::{DigitallySignedStruct, DistinguishedName, RootCertStore, SignatureScheme};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use crate::sse::FileStamp;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

/// Loads a certificate chain and its private key from in-memory PEM bytes.
pub fn load_certified_key_from_pem(cert_pem: &[u8], key_pem: &[u8]) -> Result<CertifiedKey, String> {
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<Result<_, _>>()
        .map_err(|e| format!("cert PEM: {}", e))?;
    if chain.is_empty() {
        return Err("cert PEM: no certificate in input".to_string());
    }
    let key_der = PrivateKeyDer::from_pem_slice(key_pem).map_err(|e| format!("key PEM: {}", e))?;
    let signing = rustls::crypto::ring::sign::any_supported_type(&key_der)
        .map_err(|e| format!("key PEM: {}", e))?;
    Ok(CertifiedKey::new(chain, signing))
}

/// Enforces Unix private-key file permission checks via `fstat` (`File::metadata`):
/// rejects any group/world permissions (`mode & 0o077 != 0`) except root-owned read-only
/// `0440` mounts whose group matches the process primary `egid` (F51 + F-01, #884, #900).
#[cfg(unix)]
pub fn check_private_key_mode(path: &Path, meta: &std::fs::Metadata, what: &str) -> Result<(), String> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let mode = meta.permissions().mode();
    // SAFETY: libc::getegid() is thread-safe and has no preconditions.
    let egid = unsafe { libc::getegid() };
    let is_root_readonly_group_mount =
        meta.uid() == 0 && meta.gid() == egid && (mode & 0o777) == 0o440;
    if mode & 0o077 != 0 && !is_root_readonly_group_mount {
        return Err(format!(
            "{} holds {} and is readable by others (mode {:o}); chmod 600 it",
            path.display(),
            what,
            mode & 0o777
        ));
    }
    Ok(())
}

/// No-op on non-Unix platforms (Windows ACLs enforce file access).
#[cfg(not(unix))]
pub fn check_private_key_mode(_path: &Path, _meta: &std::fs::Metadata, _what: &str) -> Result<(), String> {
    Ok(())
}

/// Loads a certificate chain and its private key from PEM files, enforcing Unix `0o077`
/// permission checks on the private key via `fstat` (`File::metadata`) and zeroizing the
/// in-memory key PEM buffer after parsing (#884).
fn load_certified_key_with_stamps(
    cert: &Path,
    key: &Path,
) -> Result<(CertifiedKey, FileStamp, FileStamp), String> {
    let mut cert_file = std::fs::File::open(cert).map_err(|e| format!("{}: {}", cert.display(), e))?;
    let cert_meta = cert_file.metadata().map_err(|e| format!("{}: {}", cert.display(), e))?;
    let cert_stamp = FileStamp::from_metadata(&cert_meta);
    let mut cert_bytes = Vec::new();
    cert_file
        .read_to_end(&mut cert_bytes)
        .map_err(|e| format!("{}: {}", cert.display(), e))?;
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_bytes)
        .collect::<Result<_, _>>()
        .map_err(|e| format!("{}: {}", cert.display(), e))?;
    if chain.is_empty() {
        return Err(format!("{}: no certificate in the file", cert.display()));
    }

    let mut key_file = std::fs::File::open(key).map_err(|e| format!("{}: {}", key.display(), e))?;
    let key_meta = key_file.metadata().map_err(|e| format!("{}: {}", key.display(), e))?;
    check_private_key_mode(key, &key_meta, "the TLS private key")?;
    let key_stamp = FileStamp::from_metadata(&key_meta);
    let mut key_bytes = crate::sse::ZeroizeBytes(Vec::new());
    key_file
        .read_to_end(&mut key_bytes.0)
        .map_err(|e| format!("{}: {}", key.display(), e))?;

    let signing = PrivateKeyDer::from_pem_slice(&key_bytes.0)
        .map_err(|e| format!("{}: {}", key.display(), e))
        .and_then(|key_der| {
            rustls::crypto::ring::sign::any_supported_type(&key_der)
                .map_err(|e| format!("{}: {}", key.display(), e))
        })?;
    Ok((CertifiedKey::new(chain, signing), cert_stamp, key_stamp))
}

/// Loads a certificate chain and its private key from PEM files.
pub fn load_certified_key(cert: &Path, key: &Path) -> Result<CertifiedKey, String> {
    load_certified_key_with_stamps(cert, key).map(|(ck, _, _)| ck)
}

/// The certificate the server presents; `reload` swaps it for new handshakes.
#[derive(Debug)]
pub struct ReloadingCert {
    cert_path: PathBuf,
    key_path: PathBuf,
    current: RwLock<Arc<CertifiedKey>>,
    stamp: RwLock<Option<(FileStamp, FileStamp)>>,
    generation: std::sync::atomic::AtomicU64,
}

impl ReloadingCert {
    pub fn open(cert: &Path, key: &Path) -> Result<Arc<Self>, String> {
        let (ck, cert_stamp, key_stamp) = load_certified_key_with_stamps(cert, key)?;
        Ok(Arc::new(ReloadingCert {
            cert_path: cert.to_path_buf(),
            key_path: key.to_path_buf(),
            current: RwLock::new(Arc::new(ck)),
            stamp: RwLock::new(Some((cert_stamp, key_stamp))),
            generation: std::sync::atomic::AtomicU64::new(0),
        }))
    }

    /// Monotonically incremented each time `reload()` installs a new certificate/key pair.
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Loads the files again. `Ok(true)` when the new certificate is in use.
    pub fn reload(&self) -> Result<bool, String> {
        let (ck, cert_stamp, key_stamp) = load_certified_key_with_stamps(&self.cert_path, &self.key_path)?;
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(ck);
        *self.stamp.write().unwrap_or_else(|e| e.into_inner()) = Some((cert_stamp, key_stamp));
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        Ok(true)
    }

    /// Reloads when either file's metadata fingerprint changed since the last load.
    pub fn reload_if_changed(&self) -> Result<bool, String> {
        let now = FileStamp::for_path(&self.cert_path).zip(FileStamp::for_path(&self.key_path));
        if now.is_some() && now == *self.stamp.read().unwrap_or_else(|e| e.into_inner()) {
            return Ok(false);
        }
        self.reload()
    }

    /// Checks the files every `every` and reloads on change; on Unix also on SIGHUP.
    pub fn watch(self: &Arc<Self>, every: std::time::Duration) {
        watch_reloadable(Arc::clone(self), every);
    }
}

/// Something loaded from files that a watcher reloads (#30, #360).
pub trait Reloadable: Send + Sync + 'static {
    fn reload(&self) -> Result<bool, String>;
    fn reload_if_changed(&self) -> Result<bool, String>;
    /// What the log lines call it ("TLS certificate", "client CA").
    fn what(&self) -> &'static str;
}

impl Reloadable for ReloadingCert {
    fn reload(&self) -> Result<bool, String> {
        ReloadingCert::reload(self)
    }
    fn reload_if_changed(&self) -> Result<bool, String> {
        ReloadingCert::reload_if_changed(self)
    }
    fn what(&self) -> &'static str {
        "TLS certificate"
    }
}

/// Checks `me`'s files every `every` and reloads on change; on Unix also on SIGHUP.
pub fn watch_reloadable<R: Reloadable>(me: Arc<R>, every: std::time::Duration) {
    tokio::spawn(async move {
        #[cfg(unix)]
        let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();
        loop {
            #[cfg(unix)]
            {
                let forced = match hup.as_mut() {
                    Some(h) => tokio::select! {
                        _ = tokio::time::sleep(every) => false,
                        _ = h.recv() => true,
                    },
                    None => {
                        tokio::time::sleep(every).await;
                        false
                    }
                };
                let r = if forced { me.reload() } else { me.reload_if_changed() };
                report(me.what(), r);
            }
            #[cfg(not(unix))]
            {
                tokio::time::sleep(every).await;
                report(me.what(), me.reload_if_changed());
            }
        }
    });
}

fn report(what: &str, r: Result<bool, String>) {
    match r {
        Ok(true) => eprintln!("{} reloaded", what),
        Ok(false) => {}
        Err(e) => eprintln!("{} reload failed, keeping the old one: {}", what, e),
    }
}

impl ResolvesServerCert for ReloadingCert {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner())))
    }
}

/// Hybrid post-quantum TLS 1.3 key-exchange policy (`--pq-tls` / `--require-pq-tls`, #900).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PqTlsMode {
    /// Classical ring groups only (default when neither `--pq-tls` nor `--require-pq-tls` is set).
    #[default]
    Disabled,
    /// Prefer `X25519MLKEM768` first, falling back to classical `X25519`/`P-256`/`P-384` (`--pq-tls`).
    Prefer,
    /// TLS 1.3 only with `X25519MLKEM768` only and PSK-only resumption disabled (`--require-pq-tls`).
    Required,
}

/// Prometheus `kx_group` label for a negotiated TLS key-exchange group (#900).
pub fn kx_group_label(group: Option<rustls::NamedGroup>) -> &'static str {
    match group {
        Some(rustls::NamedGroup::X25519MLKEM768) => "X25519MLKEM768",
        Some(rustls::NamedGroup::X25519) => "X25519",
        Some(rustls::NamedGroup::secp256r1) => "secp256r1",
        Some(rustls::NamedGroup::secp384r1) => "secp384r1",
        None => "none",
        Some(_) => "other",
    }
}

/// A rustls server config presenting `cert`, with ALPN h2 and http/1.1.
pub fn server_config(cert: Arc<ReloadingCert>) -> Arc<rustls::ServerConfig> {
    server_config_with_clients(cert, None)
}

/// [`server_config`], verifying client certificates against `client_ca` when it is given
/// (#360). Without it the config is exactly the one `server_config` built before #360.
pub fn server_config_with_clients(cert: Arc<ReloadingCert>, client_ca: Option<Arc<ReloadingClientCa>>) -> Arc<rustls::ServerConfig> {
    server_config_with_options(cert, client_ca, PqTlsMode::Disabled)
        .expect("ring supports the default TLS versions")
}

/// Builds a rustls `ServerConfig` with optional client CA verification and [`PqTlsMode`] (#900).
pub fn server_config_with_options(
    cert: Arc<ReloadingCert>,
    client_ca: Option<Arc<ReloadingClientCa>>,
    pq_mode: PqTlsMode,
) -> Result<Arc<rustls::ServerConfig>, String> {
    let builder = match pq_mode {
        PqTlsMode::Disabled => {
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            rustls::ServerConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| format!("TLS protocol versions: {}", e))?
        }
        PqTlsMode::Prefer => {
            #[cfg(feature = "pq-tls")]
            {
                let provider = Arc::new(crate::tls_pq::ring_with_x25519mlkem768());
                rustls::ServerConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .map_err(|e| format!("TLS protocol versions: {}", e))?
            }
            #[cfg(not(feature = "pq-tls"))]
            {
                return Err(
                    "--pq-tls requires building awanfs with --features pq-tls".to_string(),
                );
            }
        }
        PqTlsMode::Required => {
            #[cfg(feature = "pq-tls")]
            {
                let provider = Arc::new(crate::tls_pq::ring_only_x25519mlkem768());
                rustls::ServerConfig::builder_with_provider(provider)
                    .with_protocol_versions(&[&rustls::version::TLS13])
                    .map_err(|e| format!("TLS 1.3 protocol version: {}", e))?
            }
            #[cfg(not(feature = "pq-tls"))]
            {
                return Err(
                    "--require-pq-tls requires building awanfs with --features pq-tls".to_string(),
                );
            }
        }
    };
    let mut cfg = match client_ca {
        Some(ca) => builder.with_client_cert_verifier(ca).with_cert_resolver(cert),
        None => builder.with_no_client_auth().with_cert_resolver(cert),
    };
    if pq_mode == PqTlsMode::Required {
        // Disable TLS 1.3 session tickets and server-side PSK resumption so every handshake
        // must execute a fresh X25519MLKEM768 key exchange (#900).
        cfg.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        cfg.send_tls13_tickets = 0;
    }
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(cfg))
}

/// Whether a connection must present a client certificate (`--client-cert`, #360).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ClientCertMode {
    /// A presented certificate is verified; none means SigV4 or anonymous as without mTLS.
    #[default]
    Optional,
    /// A connection without a verified certificate fails its handshake.
    Required,
}

impl std::str::FromStr for ClientCertMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "optional" => Ok(ClientCertMode::Optional),
            "required" => Ok(ClientCertMode::Required),
            other => Err(format!("--client-cert must be optional or required, not {:?}", other)),
        }
    }
}

/// Builds a verifier for client certificates signed by a CA in in-memory PEM bytes.
pub fn load_client_verifier_from_pem(
    ca_pem: &[u8],
    mode: ClientCertMode,
) -> Result<Arc<dyn ClientCertVerifier>, String> {
    let mut roots = RootCertStore::empty();
    let mut n = 0usize;
    for c in CertificateDer::pem_slice_iter(ca_pem) {
        let c = c.map_err(|e| format!("client CA PEM: {}", e))?;
        roots.add(c).map_err(|e| format!("client CA PEM: {}", e))?;
        n += 1;
    }
    if n == 0 {
        return Err("client CA PEM: no certificate in input".to_string());
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let b = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
    let b = match mode {
        ClientCertMode::Optional => b.allow_unauthenticated(),
        ClientCertMode::Required => b,
    };
    b.build().map_err(|e| format!("client CA PEM: {}", e))
}

/// Builds a verifier for client certificates signed by a CA in the PEM file `path`,
/// returning the verifier and the opened file's [`FileStamp`].
fn load_client_verifier_with_stamp(
    path: &Path,
    mode: ClientCertMode,
) -> Result<(Arc<dyn ClientCertVerifier>, FileStamp), String> {
    let mut file = std::fs::File::open(path).map_err(|e| format!("{}: {}", path.display(), e))?;
    let meta = file.metadata().map_err(|e| format!("{}: {}", path.display(), e))?;
    let stamp = FileStamp::from_metadata(&meta);
    let mut pem = Vec::new();
    file.read_to_end(&mut pem)
        .map_err(|e| format!("{}: {}", path.display(), e))?;
    let mut roots = RootCertStore::empty();
    let mut n = 0usize;
    for c in CertificateDer::pem_slice_iter(&pem) {
        let c = c.map_err(|e| format!("{}: {}", path.display(), e))?;
        roots.add(c).map_err(|e| format!("{}: {}", path.display(), e))?;
        n += 1;
    }
    if n == 0 {
        return Err(format!("{}: no certificate in the file", path.display()));
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let b = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
    let b = match mode {
        ClientCertMode::Optional => b.allow_unauthenticated(),
        ClientCertMode::Required => b,
    };
    let verifier = b.build().map_err(|e| format!("{}: {}", path.display(), e))?;
    Ok((verifier, stamp))
}

/// The client CA bundle (`--client-ca`); `reload` swaps it for new handshakes (#360).
pub struct ReloadingClientCa {
    path: PathBuf,
    mode: ClientCertMode,
    current: RwLock<Arc<dyn ClientCertVerifier>>,
    stamp: RwLock<Option<FileStamp>>,
}

impl std::fmt::Debug for ReloadingClientCa {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReloadingClientCa").field("path", &self.path).field("mode", &self.mode).finish()
    }
}

impl ReloadingClientCa {
    pub fn open(path: &Path, mode: ClientCertMode) -> Result<Arc<Self>, String> {
        let (v, stamp) = load_client_verifier_with_stamp(path, mode)?;
        Ok(Arc::new(ReloadingClientCa {
            path: path.to_path_buf(),
            mode,
            current: RwLock::new(v),
            stamp: RwLock::new(Some(stamp)),
        }))
    }

    fn verifier(&self) -> Arc<dyn ClientCertVerifier> {
        Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner()))
    }
}

impl Reloadable for ReloadingClientCa {
    fn reload(&self) -> Result<bool, String> {
        let (v, stamp) = load_client_verifier_with_stamp(&self.path, self.mode)?;
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = v;
        *self.stamp.write().unwrap_or_else(|e| e.into_inner()) = Some(stamp);
        Ok(true)
    }
    fn reload_if_changed(&self) -> Result<bool, String> {
        let now = FileStamp::for_path(&self.path);
        if now.is_some() && now == *self.stamp.read().unwrap_or_else(|e| e.into_inner()) {
            return Ok(false);
        }
        self.reload()
    }
    fn what(&self) -> &'static str {
        "client CA"
    }
}

impl ClientCertVerifier for ReloadingClientCa {
    fn offer_client_auth(&self) -> bool {
        true
    }
    fn client_auth_mandatory(&self) -> bool {
        self.mode == ClientCertMode::Required
    }
    // No CA names are sent: they would have to outlive a reload. Clients send their
    // certificate without them.
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }
    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.verifier().verify_client_cert(end_entity, intermediates, now)
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.verifier().verify_tls12_signature(message, cert, dss)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.verifier().verify_tls13_signature(message, cert, dss)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.verifier().supported_verify_schemes()
    }
}

/// The verified client certificate of a connection: its URI SANs (#360).
#[derive(Debug, Clone)]
pub struct ClientCert {
    pub uris: Arc<[String]>,
}

/// The URI SANs of a DER certificate; none when it does not parse or has none.
pub fn cert_uris(der: &[u8]) -> Vec<String> {
    use x509_parser::extensions::GeneralName;
    let Ok((_, cert)) = x509_parser::parse_x509_certificate(der) else { return Vec::new() };
    let Ok(Some(san)) = cert.subject_alternative_name() else { return Vec::new() };
    san.value
        .general_names
        .iter()
        .filter_map(|g| match g {
            GeneralName::URI(u) => Some((*u).to_string()),
            _ => None,
        })
        .collect()
}

/// The client certificate rustls verified during the handshake, if the client sent one.
pub fn client_cert_of(conn: &rustls::ServerConnection) -> Option<ClientCert> {
    let leaf = conn.peer_certificates()?.first()?;
    Some(ClientCert { uris: cert_uris(leaf.as_ref()).into() })
}

/// SPIFFE URI SAN identity matcher for mTLS peer authentication (#360, #897).
///
/// Prefix-confusion guard:
/// - If `pattern` ends with `'/'`, requires a URI SAN with `uri.starts_with(pattern)` AND
///   `uri.len() > pattern.len()` (matches any workload directly or deeper under that prefix).
/// - If `pattern` does NOT end with `'/'`, requires exact equality `uri == pattern` (preventing
///   `spiffe://trust/ns/prod/sa/node` from matching `spiffe://trust/ns/prod/sa/node-evil`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpiffeSanMatcher {
    pattern: String,
    is_prefix: bool,
}

impl SpiffeSanMatcher {
    pub fn parse(pattern: impl Into<String>) -> Result<Self, String> {
        let pattern = pattern.into();
        if !pattern.starts_with("spiffe://") {
            return Err(format!(
                "SPIFFE matcher must start with \"spiffe://\", got {:?}",
                pattern
            ));
        }
        if pattern.len() <= "spiffe://".len()
            || pattern.bytes().any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
        {
            return Err(format!("invalid SPIFFE URI pattern {:?}", pattern));
        }
        let is_prefix = pattern.ends_with('/');
        Ok(Self { pattern, is_prefix })
    }

    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    pub fn matches_uri(&self, uri: &str) -> bool {
        if self.is_prefix {
            uri.starts_with(&self.pattern) && uri.len() > self.pattern.len()
        } else {
            uri == self.pattern
        }
    }

    pub fn matches_uris(&self, uris: &[String]) -> bool {
        uris.iter().any(|u| self.matches_uri(u))
    }
}

impl ResolvesClientCert for ReloadingCert {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[SignatureScheme],
    ) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner())))
    }

    fn has_certs(&self) -> bool {
        true
    }
}

fn load_roots_with_stamp(path: &Path) -> Result<(Arc<RootCertStore>, FileStamp), String> {
    let mut file = std::fs::File::open(path).map_err(|e| format!("{}: {}", path.display(), e))?;
    let meta = file.metadata().map_err(|e| format!("{}: {}", path.display(), e))?;
    let stamp = FileStamp::from_metadata(&meta);
    let mut pem = Vec::new();
    file.read_to_end(&mut pem)
        .map_err(|e| format!("{}: {}", path.display(), e))?;
    let mut roots = RootCertStore::empty();
    let mut n = 0usize;
    for c in CertificateDer::pem_slice_iter(&pem) {
        let c = c.map_err(|e| format!("{}: {}", path.display(), e))?;
        roots.add(c).map_err(|e| format!("{}: {}", path.display(), e))?;
        n += 1;
    }
    if n == 0 {
        return Err(format!("{}: no certificate in the file", path.display()));
    }
    Ok((Arc::new(roots), stamp))
}

/// Hot-reloading outbound server CA verifier shared by `#897` cluster mTLS and `#899` external KMS.
///
/// Verifies the peer's X.509 certificate chain against the reloaded CA bundle AND (when
/// `spiffe_matcher` is set) enforces `SpiffeSanMatcher` on the peer's URI SANs without requiring
/// DNS/IP SANs — enabling SPIFFE-only peer certs over numeric-IP addresses inside `--sandbox`.
pub struct ReloadingServerCa {
    path: PathBuf,
    spiffe_matcher: Option<SpiffeSanMatcher>,
    roots: RwLock<Arc<RootCertStore>>,
    standard_verifier: RwLock<Arc<dyn ServerCertVerifier>>,
    stamp: RwLock<Option<FileStamp>>,
    generation: std::sync::atomic::AtomicU64,
    supported: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl std::fmt::Debug for ReloadingServerCa {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReloadingServerCa")
            .field("path", &self.path)
            .field("spiffe_matcher", &self.spiffe_matcher)
            .finish()
    }
}

impl ReloadingServerCa {
    pub fn open(path: &Path) -> Result<Arc<Self>, String> {
        Self::open_with_spiffe(path, None)
    }

    pub fn open_with_spiffe(
        path: &Path,
        spiffe_matcher: Option<SpiffeSanMatcher>,
    ) -> Result<Arc<Self>, String> {
        let (roots, stamp) = load_roots_with_stamp(path)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let supported = provider.signature_verification_algorithms;
        let standard_verifier = WebPkiServerVerifier::builder_with_provider(
            Arc::clone(&roots),
            provider,
        )
        .build()
        .map_err(|e| format!("{}: {}", path.display(), e))?;
        Ok(Arc::new(Self {
            path: path.to_path_buf(),
            spiffe_matcher,
            roots: RwLock::new(roots),
            standard_verifier: RwLock::new(standard_verifier),
            stamp: RwLock::new(Some(stamp)),
            generation: std::sync::atomic::AtomicU64::new(0),
            supported,
        }))
    }

    pub fn from_pem(
        ca_pem: &[u8],
        spiffe_matcher: Option<SpiffeSanMatcher>,
    ) -> Result<Arc<Self>, String> {
        let mut roots = RootCertStore::empty();
        let mut n = 0usize;
        for c in CertificateDer::pem_slice_iter(ca_pem) {
            let c = c.map_err(|e| format!("server CA PEM: {}", e))?;
            roots.add(c).map_err(|e| format!("server CA PEM: {}", e))?;
            n += 1;
        }
        if n == 0 {
            return Err("server CA PEM: no certificate in input".to_string());
        }
        let roots = Arc::new(roots);
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let supported = provider.signature_verification_algorithms;
        let standard_verifier = WebPkiServerVerifier::builder_with_provider(
            Arc::clone(&roots),
            provider,
        )
        .build()
        .map_err(|e| format!("server CA PEM: {}", e))?;
        Ok(Arc::new(Self {
            path: PathBuf::new(),
            spiffe_matcher,
            roots: RwLock::new(roots),
            standard_verifier: RwLock::new(standard_verifier),
            stamp: RwLock::new(None),
            generation: std::sync::atomic::AtomicU64::new(0),
            supported,
        }))
    }

    /// Monotonically incremented each time `reload()` installs a new server CA bundle.
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::Acquire)
    }

    fn verifier(&self) -> Arc<dyn ServerCertVerifier> {
        Arc::clone(
            &self
                .standard_verifier
                .read()
                .unwrap_or_else(|e| e.into_inner()),
        )
    }
}

impl Reloadable for ReloadingServerCa {
    fn reload(&self) -> Result<bool, String> {
        if self.path.as_os_str().is_empty() {
            return Ok(false);
        }
        let (roots, stamp) = load_roots_with_stamp(&self.path)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let standard_verifier = WebPkiServerVerifier::builder_with_provider(
            Arc::clone(&roots),
            provider,
        )
        .build()
        .map_err(|e| format!("{}: {}", self.path.display(), e))?;
        *self.roots.write().unwrap_or_else(|e| e.into_inner()) = roots;
        *self
            .standard_verifier
            .write()
            .unwrap_or_else(|e| e.into_inner()) = standard_verifier;
        *self.stamp.write().unwrap_or_else(|e| e.into_inner()) = Some(stamp);
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        Ok(true)
    }

    fn reload_if_changed(&self) -> Result<bool, String> {
        if self.path.as_os_str().is_empty() {
            return Ok(false);
        }
        let now = FileStamp::for_path(&self.path);
        if now.is_some() && now == *self.stamp.read().unwrap_or_else(|e| e.into_inner()) {
            return Ok(false);
        }
        self.reload()
    }

    fn what(&self) -> &'static str {
        if self.spiffe_matcher.is_some() {
            "cluster server CA"
        } else {
            "outbound server CA"
        }
    }
}

impl ServerCertVerifier for ReloadingServerCa {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if let Some(ref matcher) = self.spiffe_matcher {
            let parsed = rustls::server::ParsedCertificate::try_from(end_entity)?;
            let roots = Arc::clone(&self.roots.read().unwrap_or_else(|e| e.into_inner()));
            rustls::client::verify_server_cert_signed_by_trust_anchor(
                &parsed,
                &roots,
                intermediates,
                now,
                self.supported.all,
            )?;
            let uris = cert_uris(end_entity.as_ref());
            if !matcher.matches_uris(&uris) {
                return Err(rustls::Error::InvalidCertificate(
                    rustls::CertificateError::ApplicationVerificationFailure,
                ));
            }
            Ok(ServerCertVerified::assertion())
        } else {
            self.verifier().verify_server_cert(
                end_entity,
                intermediates,
                server_name,
                ocsp_response,
                now,
            )
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        if self.spiffe_matcher.is_some() {
            rustls::crypto::verify_tls12_signature(message, cert, dss, &self.supported)
        } else {
            self.verifier().verify_tls12_signature(message, cert, dss)
        }
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        if self.spiffe_matcher.is_some() {
            rustls::crypto::verify_tls13_signature(message, cert, dss, &self.supported)
        } else {
            self.verifier().verify_tls13_signature(message, cert, dss)
        }
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        if self.spiffe_matcher.is_some() {
            self.supported.supported_schemes()
        } else {
            self.verifier().supported_verify_schemes()
        }
    }
}

/// Builds a hot-reloading outbound mTLS [`rustls::ClientConfig`] presenting `cert` and verifying
/// peer server certificates against `server_ca` (`#897` cluster RPC).
pub fn client_config_mtls(
    cert: Arc<ReloadingCert>,
    server_ca: Arc<ReloadingServerCa>,
) -> Arc<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("ring supports default TLS versions")
        .dangerous()
        .with_custom_certificate_verifier(server_ca)
        .with_client_cert_resolver(cert);
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Arc::new(cfg)
}

/// Builds a strict TLS 1.3-only outbound mTLS `ClientConfig` backed by reloadable client cert
/// and server CA files (`--sse-kms-tls-{ca,cert,key}`, #899).
pub fn outbound_mtls_tls13_config(
    cert: Arc<ReloadingCert>,
    server_ca: Arc<ReloadingServerCa>,
) -> Result<Arc<rustls::ClientConfig>, String> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| format!("TLS 1.3 outbound config: {}", e))?
        .dangerous()
        .with_custom_certificate_verifier(server_ca)
        .with_client_cert_resolver(cert);
    Ok(Arc::new(cfg))
}

/// Starts background polling + Unix `SIGHUP` hot-reloading for an outbound mTLS client cert
/// and server CA pair (#899).
pub fn watch_mtls_client(
    cert: &Arc<ReloadingCert>,
    server_ca: &Arc<ReloadingServerCa>,
    every: std::time::Duration,
) {
    watch_reloadable(Arc::clone(cert), every);
    watch_reloadable(Arc::clone(server_ca), every);
}

/// Returns `(effective_uid, effective_gid)` on Unix (centralized here so `kms/` stays
/// `#![forbid(unsafe_code)]`, #899).
#[cfg(unix)]
pub fn effective_uid_gid() -> (u32, u32) {
    // SAFETY: `libc::geteuid` and `libc::getegid` are thread-safe and have no preconditions.
    unsafe { (libc::geteuid(), libc::getegid()) }
}

/// Verifies that `path` is a non-symlink Unix domain socket owned by the current effective UID
/// (or `root`) with no world bits (`mode & 0o007 == 0`) and, unless `allow_group` is set with a
/// matching effective GID, no group bits (`mode & 0o077 == 0`, #899).
#[cfg(unix)]
pub fn check_unix_socket_mode(path: &Path, allow_group: bool) -> Result<(), String> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
    let meta = std::fs::symlink_metadata(path)
        .map_err(|e| format!("KMS Unix socket {}: {}", path.display(), e))?;
    if meta.file_type().is_symlink() {
        return Err(format!(
            "KMS Unix socket {} must not be a symlink",
            path.display()
        ));
    }
    if !meta.file_type().is_socket() {
        return Err(format!(
            "KMS Unix socket {} is not a Unix domain socket",
            path.display()
        ));
    }
    let (euid, egid) = effective_uid_gid();
    if meta.uid() != euid && meta.uid() != 0 {
        return Err(format!(
            "KMS Unix socket {} is owned by uid {} (expected {} or root)",
            path.display(),
            meta.uid(),
            euid
        ));
    }
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o007 != 0 {
        return Err(format!(
            "KMS Unix socket {} is world-accessible (mode {:04o}); chmod 0600 it",
            path.display(),
            mode
        ));
    }
    if mode & 0o070 != 0 {
        if !allow_group {
            return Err(format!(
                "KMS Unix socket {} is group-accessible (mode {:04o}); chmod 0600 it or pass --sse-kms-unix-allow-group",
                path.display(),
                mode
            ));
        }
        if meta.gid() != egid {
            return Err(format!(
                "KMS Unix socket {} group gid {} does not match process egid {}",
                path.display(),
                meta.gid(),
                egid
            ));
        }
    }
    Ok(())
}

/// Loads a client certificate chain and private key from PEM files for outbound mTLS,
/// enforcing Unix `0o077` permissions on the private key and zeroizing the raw key PEM buffer.
pub fn load_client_identity(
    cert: &Path,
    key: &Path,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
    let mut cert_file = std::fs::File::open(cert).map_err(|e| format!("{}: {}", cert.display(), e))?;
    let mut cert_bytes = Vec::new();
    cert_file
        .read_to_end(&mut cert_bytes)
        .map_err(|e| format!("{}: {}", cert.display(), e))?;
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_bytes)
        .collect::<Result<_, _>>()
        .map_err(|e| format!("{}: {}", cert.display(), e))?;
    if chain.is_empty() {
        return Err(format!("{}: no certificate in the file", cert.display()));
    }

    let mut key_file = std::fs::File::open(key).map_err(|e| format!("{}: {}", key.display(), e))?;
    let key_meta = key_file.metadata().map_err(|e| format!("{}: {}", key.display(), e))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let mode = key_meta.permissions().mode();
        // SAFETY: libc::getegid() is thread-safe and has no preconditions.
        let egid = unsafe { libc::getegid() };
        let is_root_readonly_group_mount =
            key_meta.uid() == 0 && key_meta.gid() == egid && (mode & 0o777) == 0o440;
        if mode & 0o077 != 0 && !is_root_readonly_group_mount {
            return Err(format!(
                "{} holds a TLS private key and is readable by others (mode {:o}); chmod 600 it",
                key.display(),
                mode & 0o777
            ));
        }
    }
    let _ = key_meta;
    let mut key_bytes = crate::sse::ZeroizeBytes(Vec::new());
    key_file
        .read_to_end(&mut key_bytes.0)
        .map_err(|e| format!("{}: {}", key.display(), e))?;
    let key_der = PrivateKeyDer::from_pem_slice(&key_bytes.0)
        .map_err(|e| format!("{}: {}", key.display(), e))?;
    // Validate that the private key parses into a supported signing key before returning.
    rustls::crypto::ring::sign::any_supported_type(&key_der)
        .map_err(|e| format!("{}: {}", key.display(), e))?;
    Ok((chain, key_der))
}

/// Builds a rustls `ClientConfig` trusting `ca_file` (or OS native root CAs when `None`)
/// and optionally authenticating with a client certificate/key pair for outbound mTLS (#870).
pub fn client_config(
    ca_file: Option<&Path>,
    client_cert: Option<&Path>,
    client_key: Option<&Path>,
    alpn: Vec<Vec<u8>>,
) -> Result<Arc<rustls::ClientConfig>, String> {
    let mut roots = RootCertStore::empty();
    if let Some(path) = ca_file {
        let mut count = 0usize;
        let iter = CertificateDer::pem_file_iter(path)
            .map_err(|e| format!("failed to read CA file {}: {}", path.display(), e))?;
        for item in iter {
            let cert = item.map_err(|e| format!("invalid PEM in {}: {}", path.display(), e))?;
            roots
                .add(cert)
                .map_err(|e| format!("failed to trust cert in {}: {}", path.display(), e))?;
            count += 1;
        }
        if count == 0 {
            return Err(format!("no certificates found in {}", path.display()));
        }
    } else {
        let native = rustls_native_certs::load_native_certs();
        let mut added = 0usize;
        for cert in native.certs {
            if roots.add(cert).is_ok() {
                added += 1;
            }
        }
        if added == 0 {
            let detail = native
                .errors
                .into_iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join("; ");
            return Err(format!(
                "could not load any system root CA certificates{}",
                if detail.is_empty() {
                    String::new()
                } else {
                    format!(": {}", detail)
                }
            ));
        }
    }

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS protocol configuration failed: {}", e))?
        .with_root_certificates(roots);
    let mut cfg = match (client_cert, client_key) {
        (Some(cert), Some(key)) => {
            let (chain, key_der) = load_client_identity(cert, key)?;
            builder
                .with_client_auth_cert(chain, key_der)
                .map_err(|e| format!("mTLS client identity rejected: {}", e))?
        }
        (None, None) => builder.with_no_client_auth(),
        _ => return Err("TLS client certificate and private key must be provided together".to_string()),
    };
    cfg.alpn_protocols = alpn;
    Ok(Arc::new(cfg))
}

#[cfg(test)]
mod spiffe_tests {
    use super::*;

    #[test]
    fn spiffe_matcher_enforces_exact_vs_prefix_boundary() {
        let exact = SpiffeSanMatcher::parse("spiffe://cluster.local/ns/prod/sa/node").unwrap();
        assert!(exact.matches_uri("spiffe://cluster.local/ns/prod/sa/node"));
        assert!(!exact.matches_uri("spiffe://cluster.local/ns/prod/sa/node-evil"));
        assert!(!exact.matches_uri("spiffe://cluster.local/ns/prod/sa/node/sub"));

        let prefix = SpiffeSanMatcher::parse("spiffe://cluster.local/ns/prod/sa/").unwrap();
        assert!(prefix.matches_uri("spiffe://cluster.local/ns/prod/sa/node-1"));
        assert!(prefix.matches_uri("spiffe://cluster.local/ns/prod/sa/node-2"));
        assert!(!prefix.matches_uri("spiffe://cluster.local/ns/prod/sa/"));
        assert!(!prefix.matches_uri("spiffe://cluster.local/ns/evil/sa/node-1"));

        let err = SpiffeSanMatcher::parse("https://not-spiffe.example").expect_err("must require spiffe://");
        assert!(err.contains("spiffe://"), "got: {err}");
    }
}
