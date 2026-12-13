//! Native TLS with rustls (#30, owner decision 18): `--cert` and `--key` (PEM), ALPN h2 and
//! http/1.1, and the certificate reloaded without a restart when its files change (checked
//! every 60 s) or on SIGHUP (Unix). A reload that fails keeps the old certificate.
//!
//! Client certificates (#360): `--client-ca` names a PEM bundle of CAs that sign client
//! certificates, reloaded the same way. A verified client certificate's URI SANs ride on each
//! request of its connection as a [`ClientCert`]; `ops::authenticate` maps them to an IAM user.

use rustls::client::danger::HandshakeSignatureValid;
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::{DigitallySignedStruct, DistinguishedName, RootCertStore, SignatureScheme};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::SystemTime;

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

/// Loads a certificate chain and its private key from PEM files.
pub fn load_certified_key(cert: &Path, key: &Path) -> Result<CertifiedKey, String> {
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert)
        .map_err(|e| format!("{}: {}", cert.display(), e))?
        .collect::<Result<_, _>>()
        .map_err(|e| format!("{}: {}", cert.display(), e))?;
    if chain.is_empty() {
        return Err(format!("{}: no certificate in the file", cert.display()));
    }
    let key_der = PrivateKeyDer::from_pem_file(key).map_err(|e| format!("{}: {}", key.display(), e))?;
    let signing = rustls::crypto::ring::sign::any_supported_type(&key_der).map_err(|e| format!("{}: {}", key.display(), e))?;
    Ok(CertifiedKey::new(chain, signing))
}

/// The certificate the server presents; `reload` swaps it for new handshakes.
#[derive(Debug)]
pub struct ReloadingCert {
    cert_path: PathBuf,
    key_path: PathBuf,
    current: RwLock<Arc<CertifiedKey>>,
    stamp: RwLock<Option<(SystemTime, SystemTime)>>,
}

fn mtime(p: &Path) -> Option<SystemTime> {
    std::fs::metadata(p).and_then(|m| m.modified()).ok()
}

impl ReloadingCert {
    pub fn open(cert: &Path, key: &Path) -> Result<Arc<Self>, String> {
        let ck = load_certified_key(cert, key)?;
        Ok(Arc::new(ReloadingCert {
            cert_path: cert.to_path_buf(),
            key_path: key.to_path_buf(),
            current: RwLock::new(Arc::new(ck)),
            stamp: RwLock::new(mtime(cert).zip(mtime(key))),
        }))
    }

    /// Loads the files again. `Ok(true)` when the new certificate is in use.
    pub fn reload(&self) -> Result<bool, String> {
        let ck = load_certified_key(&self.cert_path, &self.key_path)?;
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(ck);
        *self.stamp.write().unwrap_or_else(|e| e.into_inner()) = mtime(&self.cert_path).zip(mtime(&self.key_path));
        Ok(true)
    }

    /// Reloads when either file's modification time changed since the last load.
    pub fn reload_if_changed(&self) -> Result<bool, String> {
        let now = mtime(&self.cert_path).zip(mtime(&self.key_path));
        if now == *self.stamp.read().unwrap_or_else(|e| e.into_inner()) {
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

/// A rustls server config presenting `cert`, with ALPN h2 and http/1.1.
pub fn server_config(cert: Arc<ReloadingCert>) -> Arc<rustls::ServerConfig> {
    server_config_with_clients(cert, None)
}

/// [`server_config`], verifying client certificates against `client_ca` when it is given
/// (#360). Without it the config is exactly the one `server_config` built before #360.
pub fn server_config_with_clients(cert: Arc<ReloadingCert>, client_ca: Option<Arc<ReloadingClientCa>>) -> Arc<rustls::ServerConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS versions");
    let mut cfg = match client_ca {
        Some(ca) => builder.with_client_cert_verifier(ca).with_cert_resolver(cert),
        None => builder.with_no_client_auth().with_cert_resolver(cert),
    };
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Arc::new(cfg)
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

/// Builds a verifier for client certificates signed by a CA in the PEM file `path`.
fn load_client_verifier(path: &Path, mode: ClientCertMode) -> Result<Arc<dyn ClientCertVerifier>, String> {
    let mut roots = RootCertStore::empty();
    let mut n = 0usize;
    for c in CertificateDer::pem_file_iter(path).map_err(|e| format!("{}: {}", path.display(), e))? {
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
    b.build().map_err(|e| format!("{}: {}", path.display(), e))
}

/// The client CA bundle (`--client-ca`); `reload` swaps it for new handshakes (#360).
pub struct ReloadingClientCa {
    path: PathBuf,
    mode: ClientCertMode,
    current: RwLock<Arc<dyn ClientCertVerifier>>,
    stamp: RwLock<Option<SystemTime>>,
}

impl std::fmt::Debug for ReloadingClientCa {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReloadingClientCa").field("path", &self.path).field("mode", &self.mode).finish()
    }
}

impl ReloadingClientCa {
    pub fn open(path: &Path, mode: ClientCertMode) -> Result<Arc<Self>, String> {
        let v = load_client_verifier(path, mode)?;
        Ok(Arc::new(ReloadingClientCa {
            path: path.to_path_buf(),
            mode,
            current: RwLock::new(v),
            stamp: RwLock::new(mtime(path)),
        }))
    }

    fn verifier(&self) -> Arc<dyn ClientCertVerifier> {
        Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner()))
    }
}

impl Reloadable for ReloadingClientCa {
    fn reload(&self) -> Result<bool, String> {
        let v = load_client_verifier(&self.path, self.mode)?;
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = v;
        *self.stamp.write().unwrap_or_else(|e| e.into_inner()) = mtime(&self.path);
        Ok(true)
    }
    fn reload_if_changed(&self) -> Result<bool, String> {
        if mtime(&self.path) == *self.stamp.read().unwrap_or_else(|e| e.into_inner()) {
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
