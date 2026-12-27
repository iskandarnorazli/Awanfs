//! Self-update subcommand (`awanfs update`) for standalone release binaries (#714).
//!
//! Downloads the target platform's release binary and `.sha256` from GitHub Releases
//! (or `AWANFS_UPDATE_BASE_URL`) over HTTPS using `hyper` + `tokio-rustls` + `rustls` +
//! `rustls-native-certs`, verifies SHA-256 (and optional Ed25519 signature when
//! `AWANFS_UPDATE_PUBKEY` is configured), smoke-tests `<new-bin> --version`, and swaps
//! the executable atomically on Unix or via `<exe>.old` on Windows.

use bytes::Bytes;
use hyper::{HeaderMap, StatusCode};
use http_body_util::{BodyExt, Empty};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use ring::digest::{Context as Sha256Context, SHA256};
use ring::signature::{UnparsedPublicKey, ED25519};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::RootCertStore;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

const DEFAULT_BASE_URL: &str = "https://github.com/iskandarnorazli/Awanfs/releases";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const METADATA_TIMEOUT: Duration = Duration::from_secs(30);
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(300);
const SMOKE_CHECK_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_REDIRECTS: usize = 5;
const MAX_METADATA_BYTES: usize = 64 * 1024;
const MAX_BINARY_BYTES: usize = 256 * 1024 * 1024;

pub fn print_help() {
    println!(
        "\
Usage: awanfs update [OPTIONS]

Check for or install a standalone AwanFS release binary from GitHub Releases over HTTPS,
verifying its SHA-256 checksum (and Ed25519 signature when configured) and running
`<new-bin> --version` before replacing the current executable.

Options:
      --check              Check whether a newer release is available without installing
      --version <vX.Y.Z>   Install a specific release version instead of the latest
      --force              Bypass up-to-date, downgrade, package-manager, and container guards
  -h, --help               Print this help message and exit

Environment:
  AWANFS_UPDATE_BASE_URL   Override release base URL (default: https://github.com/iskandarnorazli/Awanfs/releases)
  AWANFS_UPDATE_CA_FILE    PEM root CA file for TLS verification (for private mirrors/tests)
  AWANFS_UPDATE_PUBKEY     Optional Ed25519 public key (64-hex, base64, or file path) to require `.sig` verification"
    );
}

#[derive(Debug, PartialEq, Eq)]
pub struct UpdateArgs {
    pub check: bool,
    pub version: Option<String>,
    pub force: bool,
    pub help: bool,
}

pub fn parse_args(args: &[String]) -> Result<UpdateArgs, String> {
    let mut out = UpdateArgs {
        check: false,
        version: None,
        force: false,
        help: false,
    };
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                out.help = true;
                return Ok(out);
            }
            "--check" => out.check = true,
            "--force" => out.force = true,
            "--version" => {
                let Some(v) = it.next() else {
                    return Err("--version requires a release tag such as v0.2.0".to_string());
                };
                out.version = Some(normalize_version_tag(v)?);
            }
            other if other.starts_with("--version=") => {
                let v = &other["--version=".len()..];
                out.version = Some(normalize_version_tag(v)?);
            }
            other if other.starts_with('-') => {
                return Err(format!("unknown option for update: {}", other));
            }
            pos => {
                return Err(format!("unexpected positional argument for update: {}", pos));
            }
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SemVer {
    pub major: u64,
    pub minor: u64,
    pub patch: u64,
    pub pre: Option<String>,
}

impl SemVer {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        let no_v = trimmed
            .strip_prefix('v')
            .or_else(|| trimmed.strip_prefix('V'))
            .unwrap_or(trimmed);
        let no_build = no_v.split('+').next().unwrap_or(no_v);
        let (core, pre) = match no_build.split_once('-') {
            Some((c, p)) if !p.is_empty() => {
                if !p.split('.').all(|id| {
                    !id.is_empty()
                        && id
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                }) {
                    return Err(format!("invalid version {:?}: invalid pre-release", raw));
                }
                (c, Some(p.to_string()))
            }
            Some(_) => return Err(format!("invalid version {:?}: empty pre-release", raw)),
            None => (no_build, None),
        };
        let parts: Vec<&str> = core.split('.').collect();
        if parts.len() != 3 {
            return Err(format!("invalid version {:?}: expected MAJOR.MINOR.PATCH", raw));
        }
        let parse_num = |s: &str| -> Result<u64, String> {
            if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
                return Err(format!("invalid version {:?}", raw));
            }
            s.parse::<u64>()
                .map_err(|_| format!("invalid version {:?}", raw))
        };
        Ok(Self {
            major: parse_num(parts[0])?,
            minor: parse_num(parts[1])?,
            patch: parse_num(parts[2])?,
            pre,
        })
    }

    pub fn tag(&self) -> String {
        match &self.pre {
            Some(p) => format!("v{}.{}.{}-{}", self.major, self.minor, self.patch, p),
            None => format!("v{}.{}.{}", self.major, self.minor, self.patch),
        }
    }
}

impl Ord for SemVer {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.major, self.minor, self.patch)
            .cmp(&(other.major, other.minor, other.patch))
            .then_with(|| match (&self.pre, &other.pre) {
                (None, None) => std::cmp::Ordering::Equal,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some(_), None) => std::cmp::Ordering::Less,
                (Some(a), Some(b)) => compare_prerelease(a, b),
            })
    }
}

impl PartialOrd for SemVer {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

fn compare_prerelease(a: &str, b: &str) -> std::cmp::Ordering {
    for (pa, pb) in a.split('.').zip(b.split('.')) {
        let ord = match (pa.parse::<u64>(), pb.parse::<u64>()) {
            (Ok(na), Ok(nb)) => na.cmp(&nb),
            (Ok(_), Err(_)) => std::cmp::Ordering::Less,
            (Err(_), Ok(_)) => std::cmp::Ordering::Greater,
            (Err(_), Err(_)) => pa.cmp(pb),
        };
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    a.split('.').count().cmp(&b.split('.').count())
}

pub fn normalize_version_tag(raw: &str) -> Result<String, String> {
    let parsed = SemVer::parse(raw)?;
    Ok(parsed.tag())
}

pub fn release_asset_name(target: &str) -> Result<String, String> {
    let normalized = match target {
        "x86_64-pc-windows-msvc"
        | "x86_64-unknown-linux-gnu"
        | "x86_64-unknown-linux-musl"
        | "aarch64-apple-darwin"
        | "aarch64-unknown-linux-gnu"
        | "aarch64-unknown-linux-musl" => target,
        "x86_64-windows" => "x86_64-pc-windows-msvc",
        "aarch64-macos" => "aarch64-apple-darwin",
        "x86_64-linux" => {
            if cfg!(target_env = "musl") {
                "x86_64-unknown-linux-musl"
            } else {
                "x86_64-unknown-linux-gnu"
            }
        }
        "aarch64-linux" => {
            if cfg!(target_env = "musl") {
                "aarch64-unknown-linux-musl"
            } else {
                "aarch64-unknown-linux-gnu"
            }
        }
        other => {
            return Err(format!(
                "no prebuilt release binary for target '{}'; build from source (docs/quickstart.md)",
                other
            ));
        }
    };
    if normalized.contains("windows") {
        Ok(format!("awanfs-{}.exe", normalized))
    } else {
        Ok(format!("awanfs-{}", normalized))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
enum InstallGuard {
    Allowed,
    Container,
    DebPackage,
    RpmPackage,
    UsrBinPackage,
}

fn is_container_env() -> bool {
    if Path::new("/.dockerenv").exists() || Path::new("/run/.containerenv").exists() {
        return true;
    }
    if std::env::var_os("container").is_some_and(|v| !v.is_empty()) {
        return true;
    }
    #[cfg(target_os = "linux")]
    if let Ok(cgroup) = std::fs::read_to_string("/proc/1/cgroup") {
        if cgroup_mentions_container(&cgroup) {
            return true;
        }
    }
    false
}

#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub fn cgroup_mentions_container(cgroup: &str) -> bool {
    let lower = cgroup.to_ascii_lowercase();
    ["docker", "containerd", "kubepods", "podman", "lxc"]
        .iter()
        .any(|marker| lower.contains(marker))
}

#[cfg(target_os = "linux")]
fn command_owns_path(cmd: &str, args: &[&str], exe_path: &Path) -> bool {
    let candidates = match std::fs::canonicalize(exe_path) {
        Ok(canon) if canon != exe_path => vec![exe_path.to_path_buf(), canon],
        _ => vec![exe_path.to_path_buf()],
    };
    for cand in candidates {
        if let Ok(out) = Command::new(cmd)
            .args(args)
            .arg(&cand)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
        {
            if out.success() {
                return true;
            }
        }
    }
    false
}

fn detect_install_guard(exe_path: &Path) -> InstallGuard {
    if is_container_env() {
        return InstallGuard::Container;
    }
    #[cfg(target_os = "linux")]
    {
        if command_owns_path("dpkg", &["-S"], exe_path) {
            return InstallGuard::DebPackage;
        }
        if command_owns_path("rpm", &["-qf"], exe_path) {
            return InstallGuard::RpmPackage;
        }
    }
    if is_usr_bin_awanfs(exe_path) {
        return InstallGuard::UsrBinPackage;
    }
    InstallGuard::Allowed
}

fn is_usr_bin_awanfs(exe_path: &Path) -> bool {
    if exe_path == Path::new("/usr/bin/awanfs") {
        return true;
    }
    std::fs::canonicalize(exe_path).is_ok_and(|c| c == Path::new("/usr/bin/awanfs"))
}

fn guard_refusal_message(guard: &InstallGuard, exe_path: &Path) -> Option<String> {
    match guard {
        InstallGuard::Allowed => None,
        InstallGuard::Container => Some(
            "refusing to self-update inside a container; update the container image instead \
             (`docker pull ghcr.io/iskandarnorazli/awanfs:latest`). Pass --force to override."
                .to_string(),
        ),
        InstallGuard::DebPackage => Some(format!(
            "refusing to overwrite .deb package-managed binary at {}; upgrade via apt instead: \
             `sudo apt-get update && sudo apt-get install --only-upgrade awanfs`. Pass --force to override.",
            exe_path.display()
        )),
        InstallGuard::RpmPackage => Some(format!(
            "refusing to overwrite .rpm package-managed binary at {}; upgrade via dnf instead: \
             `sudo dnf upgrade awanfs`. Pass --force to override.",
            exe_path.display()
        )),
        InstallGuard::UsrBinPackage => Some(format!(
            "refusing to overwrite package-managed binary at {}; upgrade via your system package manager \
             (`sudo apt-get update && sudo apt-get install --only-upgrade awanfs` or `sudo dnf upgrade awanfs`). \
             Pass --force to override.",
            exe_path.display()
        )),
    }
}

fn build_tls_config(ca_file: Option<&Path>) -> Result<Arc<rustls::ClientConfig>, String> {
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
    let mut cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS protocol configuration failed: {}", e))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(cfg))
}

pub struct ParsedHttpsUrl {
    pub host: String,
    pub port: u16,
    pub authority: String,
    pub path_and_query: String,
}

pub fn parse_https_url(url: &str) -> Result<ParsedHttpsUrl, String> {
    if !url.starts_with("https://") {
        return Err(format!("refusing non-HTTPS URL: {}", url));
    }
    let uri: hyper::Uri = url
        .parse()
        .map_err(|e| format!("invalid HTTPS URL {}: {}", url, e))?;
    if uri.scheme_str() != Some("https") {
        return Err(format!("refusing non-HTTPS URL: {}", url));
    }
    let authority = uri
        .authority()
        .ok_or_else(|| format!("URL missing host: {}", url))?;
    if authority.as_str().contains('@') {
        return Err(format!("refusing URL with userinfo: {}", url));
    }
    let host_raw = authority.host();
    let host = host_raw
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host_raw)
        .to_string();
    let port = authority.port_u16().unwrap_or(443);
    let path_and_query = uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());
    Ok(ParsedHttpsUrl {
        host,
        port,
        authority: authority.as_str().to_string(),
        path_and_query,
    })
}

/// Official GitHub release download CDN hosts trusted when redirecting from `github.com` (#860).
const GITHUB_RELEASE_CDN_HOSTS: &[&str] = &[
    "github.com",
    "objects.githubusercontent.com",
    "release-assets.githubusercontent.com",
    "github-releases.githubusercontent.com",
];

/// Returns `true` when redirecting from `(origin_host, origin_port)` to `(target_host, target_port)`
/// stays within the pinned trust boundary: either the exact same `(host, port)`, or an official
/// GitHub release CDN host on HTTPS port 443 when `origin` is itself on GitHub's allowlist (#860).
pub fn is_allowed_redirect_target(
    origin_host: &str,
    origin_port: u16,
    target_host: &str,
    target_port: u16,
) -> bool {
    let origin = origin_host.trim().to_ascii_lowercase();
    let target = target_host.trim().to_ascii_lowercase();
    if origin.is_empty() || target.is_empty() {
        return false;
    }
    if origin == target && origin_port == target_port {
        return true;
    }
    origin_port == 443
        && target_port == 443
        && GITHUB_RELEASE_CDN_HOSTS.contains(&origin.as_str())
        && GITHUB_RELEASE_CDN_HOSTS.contains(&target.as_str())
}

pub fn resolve_redirect_url(current_url: &str, location: &str) -> Result<String, String> {
    let parsed_current = parse_https_url(current_url)?;
    resolve_redirect_url_for_origin(&parsed_current.host, parsed_current.port, current_url, location)
}

pub fn resolve_redirect_url_for_origin(
    origin_host: &str,
    origin_port: u16,
    current_url: &str,
    location: &str,
) -> Result<String, String> {
    let loc = location.trim();
    if loc.starts_with("//") {
        return Err(format!("refusing scheme-relative redirect target: {}", loc));
    }
    if loc.starts_with("https://") {
        let parsed_target = parse_https_url(loc)?;
        if !is_allowed_redirect_target(origin_host, origin_port, &parsed_target.host, parsed_target.port) {
            return Err(format!(
                "refusing redirect to untrusted target '{}:{}' from origin '{}:{}'",
                parsed_target.host, parsed_target.port, origin_host, origin_port
            ));
        }
        return Ok(loc.to_string());
    }
    if loc.starts_with("http://") || loc.contains("://") {
        return Err(format!("refusing insecure or unsupported redirect target: {}", loc));
    }
    let parsed = parse_https_url(current_url)?;
    if !is_allowed_redirect_target(origin_host, origin_port, &parsed.host, parsed.port) {
        return Err(format!(
            "refusing relative redirect on untrusted target '{}:{}' from origin '{}:{}'",
            parsed.host, parsed.port, origin_host, origin_port
        ));
    }
    if loc.starts_with('/') {
        Ok(format!("https://{}{}", parsed.authority, loc))
    } else {
        Ok(format!("https://{}/{}", parsed.authority, loc))
    }
}

struct HttpsClient {
    tls_config: Arc<rustls::ClientConfig>,
}

impl HttpsClient {
    fn new(ca_file: Option<&Path>) -> Result<Self, String> {
        Ok(Self {
            tls_config: build_tls_config(ca_file)?,
        })
    }

    async fn send_get(
        &self,
        url: &str,
        timeout: Duration,
    ) -> Result<(StatusCode, HeaderMap, hyper::body::Incoming), String> {
        let parsed = parse_https_url(url)?;
        let tcp = tokio::time::timeout(
            CONNECT_TIMEOUT,
            TcpStream::connect((parsed.host.as_str(), parsed.port)),
        )
        .await
        .map_err(|_| format!("timed out connecting to {}:{}", parsed.host, parsed.port))?
        .map_err(|e| format!("failed to connect to {}:{}: {}", parsed.host, parsed.port, e))?;

        let server_name = ServerName::try_from(parsed.host.clone())
            .map_err(|e| format!("invalid TLS server name {:?}: {}", parsed.host, e))?;
        let connector = TlsConnector::from(Arc::clone(&self.tls_config));
        let tls = tokio::time::timeout(CONNECT_TIMEOUT, connector.connect(server_name, tcp))
            .await
            .map_err(|_| format!("TLS handshake timed out with {}", parsed.host))?
            .map_err(|e| format!("TLS handshake failed with {}: {}", parsed.host, e))?;

        let (mut sender, conn) =
            tokio::time::timeout(timeout, http1::handshake(TokioIo::new(tls)))
                .await
                .map_err(|_| format!("HTTP handshake timed out for {}", url))?
                .map_err(|e| format!("HTTP handshake failed for {}: {}", url, e))?;

        tokio::spawn(async move {
            let _ = conn.await;
        });

        let req = hyper::Request::builder()
            .method(hyper::Method::GET)
            .uri(&parsed.path_and_query)
            .header("Host", &parsed.authority)
            .header(
                "User-Agent",
                format!("awanfs/{}", crate::build_info::VERSION),
            )
            .header("Connection", "close")
            .body(Empty::<Bytes>::new())
            .map_err(|e| format!("failed to construct GET {}: {}", url, e))?;

        let resp = tokio::time::timeout(timeout, sender.send_request(req))
            .await
            .map_err(|_| format!("request timed out for {}", url))?
            .map_err(|e| format!("HTTP request failed for {}: {}", url, e))?;

        let (parts, body) = resp.into_parts();
        Ok((parts.status, parts.headers, body))
    }

    async fn resolve_latest_tag(&self, base_url: &str) -> Result<String, String> {
        let latest_url = format!("{}/latest", base_url.trim_end_matches('/'));
        let (status, headers, _body) = self.send_get(&latest_url, METADATA_TIMEOUT).await?;
        if matches!(
            status,
            StatusCode::MOVED_PERMANENTLY
                | StatusCode::FOUND
                | StatusCode::SEE_OTHER
                | StatusCode::TEMPORARY_REDIRECT
                | StatusCode::PERMANENT_REDIRECT
        ) {
            let loc = headers
                .get("location")
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| format!("redirect from {} missing Location header", latest_url))?;
            let validated = resolve_redirect_url(&latest_url, loc)?;
            return extract_tag_from_location(&validated)
                .ok_or_else(|| format!("no release tag found at {} (redirected to {})", latest_url, validated));
        }
        Err(format!(
            "unexpected HTTP {} from {} (expected redirect to release tag)",
            status, latest_url
        ))
    }

    async fn get_bytes(&self, url: &str, max_bytes: usize, timeout: Duration) -> Result<Vec<u8>, String> {
        let origin = parse_https_url(url)?;
        let mut current = url.to_string();
        for _ in 0..=MAX_REDIRECTS {
            let (status, headers, mut body) = self.send_get(&current, timeout).await?;
            if matches!(
                status,
                StatusCode::MOVED_PERMANENTLY
                    | StatusCode::FOUND
                    | StatusCode::SEE_OTHER
                    | StatusCode::TEMPORARY_REDIRECT
                    | StatusCode::PERMANENT_REDIRECT
            ) {
                let loc = headers
                    .get("location")
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| format!("redirect from {} missing Location header", current))?;
                current = resolve_redirect_url_for_origin(&origin.host, origin.port, &current, loc)?;
                continue;
            }
            if !status.is_success() {
                return Err(format!("HTTP {} downloading {}", status, current));
            }
            let mut buf = Vec::new();
            let deadline = tokio::time::Instant::now() + timeout;
            while let Some(frame_res) = tokio::time::timeout_at(deadline, body.frame())
                .await
                .map_err(|_| format!("timed out reading response body from {}", current))?
            {
                let frame = frame_res
                    .map_err(|e| format!("error reading response body from {}: {}", current, e))?;
                if let Some(chunk) = frame.data_ref() {
                    if buf.len().saturating_add(chunk.len()) > max_bytes {
                        return Err(format!(
                            "response from {} exceeds maximum allowed size ({} bytes)",
                            current, max_bytes
                        ));
                    }
                    buf.extend_from_slice(chunk);
                }
            }
            return Ok(buf);
        }
        Err(format!("too many redirects downloading {}", url))
    }

    async fn download_to_file_and_sha256(
        &self,
        url: &str,
        dest: &Path,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<[u8; 32], String> {
        let origin = parse_https_url(url)?;
        let mut current = url.to_string();
        for _ in 0..=MAX_REDIRECTS {
            let (status, headers, mut body) = self.send_get(&current, timeout).await?;
            if matches!(
                status,
                StatusCode::MOVED_PERMANENTLY
                    | StatusCode::FOUND
                    | StatusCode::SEE_OTHER
                    | StatusCode::TEMPORARY_REDIRECT
                    | StatusCode::PERMANENT_REDIRECT
            ) {
                let loc = headers
                    .get("location")
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| format!("redirect from {} missing Location header", current))?;
                current = resolve_redirect_url_for_origin(&origin.host, origin.port, &current, loc)?;
                continue;
            }
            if !status.is_success() {
                return Err(format!("HTTP {} downloading {}", status, current));
            }

            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(dest)
                .map_err(|e| format!("failed to create staging file {}: {}", dest.display(), e))?;
            let mut hasher = Sha256Context::new(&SHA256);
            let mut total = 0usize;
            let deadline = tokio::time::Instant::now() + timeout;

            while let Some(frame_res) = tokio::time::timeout_at(deadline, body.frame())
                .await
                .map_err(|_| format!("timed out downloading {}", current))?
            {
                let frame = frame_res
                    .map_err(|e| format!("error reading download from {}: {}", current, e))?;
                if let Some(chunk) = frame.data_ref() {
                    total = total.saturating_add(chunk.len());
                    if total > max_bytes {
                        return Err(format!(
                            "download from {} exceeds maximum binary size ({} bytes)",
                            current, max_bytes
                        ));
                    }
                    hasher.update(chunk);
                    file.write_all(chunk).map_err(|e| {
                        format!("failed writing staging file {}: {}", dest.display(), e)
                    })?;
                }
            }
            file.flush()
                .and_then(|()| file.sync_all())
                .map_err(|e| format!("failed flushing staging file {}: {}", dest.display(), e))?;
            drop(file);
            let mut digest = [0u8; 32];
            digest.copy_from_slice(hasher.finish().as_ref());
            return Ok(digest);
        }
        Err(format!("too many redirects downloading {}", url))
    }
}

pub fn extract_tag_from_location(location: &str) -> Option<String> {
    let no_query = location.split(['?', '#']).next().unwrap_or(location);
    let trimmed = no_query.trim_end_matches('/');
    if let Some((_, tag)) = trimmed.rsplit_once("/tag/") {
        if let Ok(ver) = SemVer::parse(tag) {
            return Some(ver.tag());
        }
    }
    None
}

pub fn parse_sha256_file(raw: &[u8]) -> Result<String, String> {
    let text = std::str::from_utf8(raw)
        .map_err(|_| "invalid UTF-8 in .sha256 checksum file".to_string())?;
    let token = text
        .split_whitespace()
        .next()
        .ok_or_else(|| "empty .sha256 checksum file".to_string())?;
    if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("invalid SHA-256 digest in .sha256 file: {:?}", token));
    }
    Ok(token.to_ascii_lowercase())
}

/// Parses a `.sha256` checksum file and requires a matching filename column for `expected_asset` (#860).
/// - Standard `sha256sum`/`shasum` lines (`<64-hex>  <name>` or `<64-hex> *<name>`) must match
///   `expected_asset` after stripping an optional leading `*` or `./`; path separators and bare
///   filename-less digests are refused so a checksum from another asset cannot be substituted.
/// - Multi-line checksum files must contain exactly one matching entry for `expected_asset`.
pub fn parse_sha256_file_for_asset(raw: &[u8], expected_asset: &str) -> Result<String, String> {
    let text = std::str::from_utf8(raw)
        .map_err(|_| "invalid UTF-8 in .sha256 checksum file".to_string())?;
    let non_empty: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    if non_empty.is_empty() {
        return Err("empty .sha256 checksum file".to_string());
    }
    if non_empty.len() == 1 {
        let mut parts = non_empty[0].split_whitespace();
        let digest = parts
            .next()
            .ok_or_else(|| "empty .sha256 checksum file".to_string())?;
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("invalid SHA-256 digest in .sha256 file: {:?}", digest));
        }
        let Some(fname) = parts.next() else {
            return Err(format!(
                ".sha256 file missing filename column (expected {:?})",
                expected_asset
            ));
        };
        if parts.next().is_some() {
            return Err(format!("unexpected extra tokens in .sha256 file: {:?}", non_empty[0]));
        }
        let normalized = fname.strip_prefix('*').unwrap_or(fname);
        let normalized = normalized.strip_prefix("./").unwrap_or(normalized);
        if normalized.contains('/') || normalized.contains('\\') || normalized != expected_asset {
            return Err(format!(
                ".sha256 filename mismatch: file names {:?}, expected {:?}",
                fname, expected_asset
            ));
        }
        return Ok(digest.to_ascii_lowercase());
    }

    let mut matched: Option<String> = None;
    for line in non_empty {
        let mut parts = line.split_whitespace();
        let digest = match parts.next() {
            Some(d) if d.len() == 64 && d.bytes().all(|b| b.is_ascii_hexdigit()) => d,
            other => {
                return Err(format!("invalid SHA-256 digest in .sha256 file: {:?}", other));
            }
        };
        let Some(fname) = parts.next() else {
            return Err("multi-line .sha256 file missing filename column".to_string());
        };
        if parts.next().is_some() {
            return Err(format!("unexpected extra tokens in .sha256 file: {:?}", line));
        }
        let normalized = fname.strip_prefix('*').unwrap_or(fname);
        let normalized = normalized.strip_prefix("./").unwrap_or(normalized);
        if !normalized.contains('/') && !normalized.contains('\\') && normalized == expected_asset {
            if matched.is_some() {
                return Err(format!("duplicate .sha256 entries for {:?}", expected_asset));
            }
            matched = Some(digest.to_ascii_lowercase());
        }
    }
    matched.ok_or_else(|| {
        format!(
            ".sha256 file does not contain a checksum entry for {:?}",
            expected_asset
        )
    })
}

pub fn to_lower_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

pub fn decode_hex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for i in (0..s.len()).step_by(2) {
        let byte = u8::from_str_radix(&s[i..i + 2], 16).ok()?;
        out.push(byte);
    }
    Some(out)
}

fn parse_ed25519_pubkey(spec: &str) -> Result<[u8; 32], String> {
    let trimmed = spec.trim();
    let path = Path::new(trimmed);
    if path.is_file() {
        let bytes = std::fs::read(path)
            .map_err(|e| format!("failed to read AWANFS_UPDATE_PUBKEY file {}: {}", path.display(), e))?;
        if bytes.len() == 32 {
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&bytes);
            return Ok(arr);
        }
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| format!("invalid Ed25519 public key in {}", path.display()))?;
        return parse_ed25519_pubkey_text(text.trim());
    }
    parse_ed25519_pubkey_text(trimmed)
}

pub fn parse_ed25519_pubkey_text(text: &str) -> Result<[u8; 32], String> {
    if text.len() == 64 {
        if let Some(bytes) = decode_hex(text) {
            if bytes.len() == 32 {
                let mut arr = [0u8; 32];
                arr.copy_from_slice(&bytes);
                return Ok(arr);
            }
        }
    }
    if let Some(bytes) = crate::checksum::base64_decode(text) {
        if bytes.len() == 32 {
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&bytes);
            return Ok(arr);
        }
    }
    Err("AWANFS_UPDATE_PUBKEY must be a 32-byte Ed25519 public key (64 hex chars, base64, or file path)".to_string())
}

pub fn parse_ed25519_sig(raw: &[u8]) -> Result<[u8; 64], String> {
    if raw.len() == 64 {
        let mut arr = [0u8; 64];
        arr.copy_from_slice(raw);
        return Ok(arr);
    }
    if let Ok(text) = std::str::from_utf8(raw) {
        let trimmed = text.trim();
        if trimmed.len() == 128 {
            if let Some(bytes) = decode_hex(trimmed) {
                if bytes.len() == 64 {
                    let mut arr = [0u8; 64];
                    arr.copy_from_slice(&bytes);
                    return Ok(arr);
                }
            }
        }
        if let Some(bytes) = crate::checksum::base64_decode(trimmed) {
            if bytes.len() == 64 {
                let mut arr = [0u8; 64];
                arr.copy_from_slice(&bytes);
                return Ok(arr);
            }
        }
    }
    Err("invalid Ed25519 signature format in .sig file".to_string())
}

fn verify_ed25519_file(path: &Path, pubkey: &[u8; 32], sig: &[u8; 64]) -> Result<(), String> {
    let data = std::fs::read(path)
        .map_err(|e| format!("failed reading {} for signature verification: {}", path.display(), e))?;
    UnparsedPublicKey::new(&ED25519, pubkey)
        .verify(&data, sig)
        .map_err(|_| "Ed25519 signature verification failed for downloaded binary".to_string())
}

struct StagingGuard {
    path: PathBuf,
    armed: bool,
}

impl StagingGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StagingGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

fn make_staging_path(target_exe: &Path) -> Result<PathBuf, String> {
    static STAGING_SEQ: AtomicU64 = AtomicU64::new(0);
    let parent = target_exe
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| format!("executable path has no parent directory: {}", target_exe.display()))?;
    let seq = STAGING_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let name = if cfg!(windows) {
        format!(".awanfs-update-{}-{}.exe", pid, seq)
    } else {
        format!(".awanfs-update-{}-{}.tmp", pid, seq)
    };
    Ok(parent.join(name))
}

fn smoke_check_binary(bin_path: &Path, expected_ver: Option<&SemVer>) -> Result<String, String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(bin_path, std::fs::Permissions::from_mode(0o755)).map_err(|e| {
            format!(
                "smoke check failed: cannot chmod 0755 {}: {}",
                bin_path.display(),
                e
            )
        })?;
    }

    let mut child = Command::new(bin_path)
        .arg("--version")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            format!(
                "smoke check failed: cannot execute {} --version: {}",
                bin_path.display(),
                e
            )
        })?;

    let deadline = Instant::now() + SMOKE_CHECK_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!(
                        "smoke check failed: {} --version timed out after {}s",
                        bin_path.display(),
                        SMOKE_CHECK_TIMEOUT.as_secs()
                    ));
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("smoke check failed waiting for child: {}", e));
            }
        }
    }

    let output = child
        .wait_with_output()
        .map_err(|e| format!("smoke check failed reading child output: {}", e))?;
    if !output.status.success() {
        return Err(format!(
            "smoke check failed: {} --version exited with {} ({})",
            bin_path.display(),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let first_line = stdout.lines().next().unwrap_or("").trim();
    let Some(rest) = first_line.strip_prefix("awanfs ") else {
        return Err(format!(
            "smoke check failed: unexpected --version output {:?}",
            first_line
        ));
    };
    let ver_token = rest.split_whitespace().next().unwrap_or("");
    let reported = SemVer::parse(ver_token).map_err(|_| {
        format!(
            "smoke check failed: invalid version in --version output {:?}",
            first_line
        )
    })?;
    if let Some(min_ver) = expected_ver {
        if &reported < min_ver {
            return Err(format!(
                "smoke check failed: downloaded binary reports version {:?}, older than current {:?} (rollback blocked)",
                reported, min_ver
            ));
        }
    }
    Ok(first_line.to_string())
}

fn replace_executable(staging_path: &Path, target_exe: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        std::fs::rename(staging_path, target_exe).map_err(|e| {
            format!(
                "failed to replace {} with {}: {}",
                target_exe.display(),
                staging_path.display(),
                e
            )
        })
    }
    #[cfg(windows)]
    {
        replace_executable_windows_swap(staging_path, target_exe)
    }
}

#[cfg(any(windows, test))]
const WINDOWS_SHARING_VIOLATION_ERROR: i32 = 32;
#[cfg(any(windows, test))]
const WINDOWS_SWAP_MAX_ATTEMPTS: usize = 10;
#[cfg(any(windows, test))]
const WINDOWS_SWAP_RETRY_DELAY: Duration = Duration::from_millis(50);

#[cfg(any(windows, test))]
fn is_sharing_violation(err: &std::io::Error) -> bool {
    err.raw_os_error() == Some(WINDOWS_SHARING_VIOLATION_ERROR)
}

#[cfg(any(windows, test))]
fn retry_on_sharing_violation<F>(
    mut op: F,
    max_attempts: usize,
    delay: Duration,
) -> std::io::Result<()>
where
    F: FnMut() -> std::io::Result<()>,
{
    let attempts = max_attempts.max(1);
    for attempt in 1..=attempts {
        match op() {
            Ok(()) => return Ok(()),
            Err(e) if is_sharing_violation(&e) && attempt < attempts => {
                if !delay.is_zero() {
                    std::thread::sleep(delay);
                }
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!("loop always returns on the final attempt")
}

#[cfg(any(windows, test))]
fn remove_file_if_present_with_retry(path: &Path) -> std::io::Result<()> {
    retry_on_sharing_violation(
        || match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        },
        WINDOWS_SWAP_MAX_ATTEMPTS,
        WINDOWS_SWAP_RETRY_DELAY,
    )
}

#[cfg(any(windows, test))]
fn replace_executable_windows_swap(staging_path: &Path, target_exe: &Path) -> Result<(), String> {
    let mut old_name = target_exe
        .file_name()
        .ok_or_else(|| format!("target path has no file name: {}", target_exe.display()))?
        .to_os_string();
    old_name.push(".old");
    let old_path = target_exe.with_file_name(old_name);

    let _ = remove_file_if_present_with_retry(&old_path);
    retry_on_sharing_violation(
        || std::fs::rename(target_exe, &old_path),
        WINDOWS_SWAP_MAX_ATTEMPTS,
        WINDOWS_SWAP_RETRY_DELAY,
    )
    .map_err(|e| {
        format!(
            "failed to move current binary {} to {}: {}",
            target_exe.display(),
            old_path.display(),
            e
        )
    })?;
    if let Err(e) = retry_on_sharing_violation(
        || std::fs::rename(staging_path, target_exe),
        WINDOWS_SWAP_MAX_ATTEMPTS,
        WINDOWS_SWAP_RETRY_DELAY,
    ) {
        let _ = retry_on_sharing_violation(
            || std::fs::rename(&old_path, target_exe),
            WINDOWS_SWAP_MAX_ATTEMPTS,
            WINDOWS_SWAP_RETRY_DELAY,
        );
        return Err(format!(
            "failed to move new binary {} into {}: {}",
            staging_path.display(),
            target_exe.display(),
            e
        ));
    }
    let _ = remove_file_if_present_with_retry(&old_path);
    Ok(())
}

/// Parses `AWANFS_UPDATE_REQUIRE_SIG` fail-closed: accepts case-insensitive trimmed booleans
/// (`""`, `"0"`, `"false"`, `"no"` -> `false`; `"1"`, `"true"`, `"yes"` -> `true`) and rejects
/// unrecognized values so typos never silently disable signature enforcement (#860).
pub fn parse_require_sig_env(raw: Option<&str>) -> Result<bool, String> {
    let Some(v) = raw else {
        return Ok(false);
    };
    match v.trim().to_ascii_lowercase().as_str() {
        "" | "0" | "false" | "no" => Ok(false),
        "1" | "true" | "yes" => Ok(true),
        other => Err(format!(
            "invalid AWANFS_UPDATE_REQUIRE_SIG value {:?}: expected 1/true/yes or 0/false/no",
            other
        )),
    }
}

async fn execute_update(opts: UpdateArgs) -> Result<(), String> {
    let current_ver = SemVer::parse(crate::build_info::VERSION)?;
    let current_tag = current_ver.tag();
    let target = crate::build_info::target();
    let asset_name = release_asset_name(&target)?;

    let exe_path = std::env::current_exe()
        .map_err(|e| format!("cannot determine current executable path: {}", e))?;

    if !opts.check && !opts.force {
        let guard = detect_install_guard(&exe_path);
        if let Some(msg) = guard_refusal_message(&guard, &exe_path) {
            return Err(msg);
        }
    }

    let base_url = std::env::var("AWANFS_UPDATE_BASE_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_BASE_URL.to_string());
    let base_url = base_url.trim().trim_end_matches('/').to_string();
    parse_https_url(&base_url)?;

    let ca_file = std::env::var("AWANFS_UPDATE_CA_FILE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    let pubkey_spec = std::env::var("AWANFS_UPDATE_PUBKEY")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            option_env!("AWANFS_RELEASE_ED25519_PUBKEY")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });
    let require_sig = parse_require_sig_env(std::env::var("AWANFS_UPDATE_REQUIRE_SIG").ok().as_deref())?;
    let pubkey = match pubkey_spec {
        Some(spec) => Some(parse_ed25519_pubkey(&spec)?),
        None if require_sig => {
            return Err(
                "AWANFS_UPDATE_REQUIRE_SIG=1 requires AWANFS_UPDATE_PUBKEY (or a release binary built with AWANFS_RELEASE_ED25519_PUBKEY)".to_string(),
            );
        }
        None => None,
    };

    let client = HttpsClient::new(ca_file.as_deref())?;

    let target_tag = match opts.version {
        Some(tag) => tag,
        None => client.resolve_latest_tag(&base_url).await?,
    };
    let target_ver = SemVer::parse(&target_tag)?;

    if opts.check {
        if target_ver > current_ver {
            println!(
                "update available: {} -> {} (asset: {})",
                current_tag, target_tag, asset_name
            );
        } else if target_ver == current_ver {
            println!("awanfs is already up to date ({})", current_tag);
        } else {
            println!(
                "installed version {} is newer than {}",
                current_tag, target_tag
            );
        }
        return Ok(());
    }

    if !opts.force {
        if target_ver == current_ver {
            println!("awanfs is already up to date ({})", current_tag);
            return Ok(());
        }
        if target_ver < current_ver {
            return Err(format!(
                "installed version ({}) is newer than {}; pass --force to downgrade",
                current_tag, target_tag
            ));
        }
    }

    let download_url = format!("{}/download/{}/{}", base_url, target_tag, asset_name);
    let sha256_url = format!("{}.sha256", download_url);
    let sig_url = format!("{}.sig", download_url);

    let sha_bytes = client
        .get_bytes(&sha256_url, MAX_METADATA_BYTES, METADATA_TIMEOUT)
        .await?;
    let expected_sha256 = parse_sha256_file_for_asset(&sha_bytes, &asset_name)?;

    let sig_opt = match pubkey {
        Some(_) => {
            let raw_sig = client
                .get_bytes(&sig_url, MAX_METADATA_BYTES, METADATA_TIMEOUT)
                .await?;
            Some(parse_ed25519_sig(&raw_sig)?)
        }
        None => None,
    };

    let staging_path = make_staging_path(&exe_path)?;
    let mut staging_guard = StagingGuard::new(staging_path.clone());

    let actual_digest = client
        .download_to_file_and_sha256(&download_url, &staging_path, MAX_BINARY_BYTES, DOWNLOAD_TIMEOUT)
        .await?;
    let actual_sha256 = to_lower_hex(&actual_digest);
    if actual_sha256 != expected_sha256 {
        return Err(format!(
            "SHA-256 checksum mismatch for {}: got {}, expected {}. Original binary left intact.",
            asset_name, actual_sha256, expected_sha256
        ));
    }

    if let (Some(pk), Some(sig)) = (pubkey.as_ref(), sig_opt.as_ref()) {
        verify_ed25519_file(&staging_path, pk, sig)?;
    }

    let current_ver = SemVer::parse(env!("CARGO_PKG_VERSION")).ok();
    let version_line = smoke_check_binary(&staging_path, current_ver.as_ref())?;
    replace_executable(&staging_path, &exe_path)?;
    staging_guard.disarm();

    println!(
        "updated {} from {} to {} ({})",
        exe_path.display(),
        current_tag,
        target_tag,
        version_line
    );
    if cfg!(windows) {
        println!(
            "Note: running services are not restarted automatically. Restart with: awanfs service stop && awanfs service start"
        );
    } else {
        println!(
            "Note: running services are not restarted automatically. Restart your service (for example: sudo systemctl restart awanfs)."
        );
    }
    Ok(())
}

pub fn run(args: &[String]) -> i32 {
    let opts = match parse_args(args) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("{}", e);
            return 2;
        }
    };
    if opts.help {
        print_help();
        return 0;
    }

    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("update failed: cannot initialize async runtime: {}", e);
            return 1;
        }
    };

    match runtime.block_on(execute_update(opts)) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("update failed: {}", e);
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semver_ordering_and_normalization() {
        assert_eq!(normalize_version_tag("0.2.0").unwrap(), "v0.2.0");
        assert_eq!(normalize_version_tag("V1.2.3").unwrap(), "v1.2.3");
        assert!(SemVer::parse("v0.2.0").unwrap() > SemVer::parse("0.1.0").unwrap());
        assert!(SemVer::parse("v0.1.0-rc.1").unwrap() < SemVer::parse("v0.1.0").unwrap());
        for bad in ["bad", "v1.2", "v0.2.0-rc/..", "v0.2.0-", "v0.2.0-rc..1"] {
            assert!(!SemVer::parse(bad).expect_err(bad).is_empty());
        }
    }

    #[test]
    fn native_certs_tls_config_loads() {
        assert!(build_tls_config(None).is_ok());
    }

    #[test]
    fn asset_names_match_release_workflow() {
        assert_eq!(
            release_asset_name("x86_64-pc-windows-msvc").unwrap(),
            "awanfs-x86_64-pc-windows-msvc.exe"
        );
        assert_eq!(
            release_asset_name("x86_64-unknown-linux-gnu").unwrap(),
            "awanfs-x86_64-unknown-linux-gnu"
        );
        assert_eq!(
            release_asset_name("x86_64-unknown-linux-musl").unwrap(),
            "awanfs-x86_64-unknown-linux-musl"
        );
        assert_eq!(
            release_asset_name("aarch64-unknown-linux-gnu").unwrap(),
            "awanfs-aarch64-unknown-linux-gnu"
        );
        assert_eq!(
            release_asset_name("aarch64-unknown-linux-musl").unwrap(),
            "awanfs-aarch64-unknown-linux-musl"
        );
        assert_eq!(
            release_asset_name("aarch64-apple-darwin").unwrap(),
            "awanfs-aarch64-apple-darwin"
        );
        assert!(release_asset_name("riscv64-unknown-linux-gnu").unwrap_err().contains("riscv64"));
    }

    #[test]
    fn sha256_file_parsing() {
        let digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let line = format!("{}  awanfs-x86_64-unknown-linux-musl\n", digest.to_ascii_uppercase());
        assert_eq!(parse_sha256_file(line.as_bytes()).unwrap(), digest);
        assert!(!parse_sha256_file(b"short  awanfs\n").unwrap_err().is_empty());
        assert!(!parse_sha256_file(b"").unwrap_err().is_empty());
    }

    #[test]
    fn guard_messages_and_cgroup_detection() {
        assert!(cgroup_mentions_container("0::/docker/1234abcd"));
        assert!(cgroup_mentions_container("12:pids:/kubepods/pod123"));
        assert!(!cgroup_mentions_container("0::/system.slice/awanfs.service"));

        assert!(is_usr_bin_awanfs(Path::new("/usr/bin/awanfs")));
        assert!(!is_usr_bin_awanfs(Path::new("/usr/local/bin/awanfs")));

        let deb_msg = guard_refusal_message(&InstallGuard::DebPackage, Path::new("/usr/bin/awanfs")).unwrap();
        assert!(deb_msg.contains("apt"));
        let rpm_msg = guard_refusal_message(&InstallGuard::RpmPackage, Path::new("/usr/bin/awanfs")).unwrap();
        assert!(rpm_msg.contains("dnf"));
        let ctr_msg = guard_refusal_message(&InstallGuard::Container, Path::new("/usr/local/bin/awanfs")).unwrap();
        assert!(ctr_msg.contains("docker pull"));
    }

    #[test]
    fn redirect_refuses_http_downgrade() {
        assert_eq!(
            resolve_redirect_url("https://github.com/a/b", "/cdn/file").unwrap(),
            "https://github.com/cdn/file"
        );
        assert_eq!(
            resolve_redirect_url("https://github.com/a/b", "https://objects.githubusercontent.com/x").unwrap(),
            "https://objects.githubusercontent.com/x"
        );
        assert!(resolve_redirect_url("https://github.com/a/b", "http://insecure.example/x").unwrap_err().contains("insecure"));
    }

    #[test]
    fn simulated_windows_old_swap_replaces_and_cleans() {
        let dir = std::env::temp_dir().join(format!("awanfs_swap_unit_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("awanfs.exe");
        let staging = dir.join(".awanfs-update-staging.exe");
        let old = dir.join("awanfs.exe.old");
        std::fs::write(&target, b"old-binary").unwrap();
        std::fs::write(&old, b"stale-old").unwrap();
        std::fs::write(&staging, b"new-binary").unwrap();

        replace_executable_windows_swap(&staging, &target).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"new-binary");
        assert!(!staging.exists());
        assert!(!old.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retry_on_sharing_violation_recovers_after_transient_error_32() {
        let mut attempts = 0usize;
        let res = retry_on_sharing_violation(
            || {
                attempts += 1;
                if attempts < 3 {
                    Err(std::io::Error::from_raw_os_error(32))
                } else {
                    Ok(())
                }
            },
            5,
            Duration::from_millis(1),
        );
        assert!(res.is_ok(), "expected recovery, got: {:?}", res);
        assert_eq!(attempts, 3);
    }

    #[test]
    fn retry_on_sharing_violation_does_not_retry_non_sharing_errors() {
        let mut attempts_raw5 = 0usize;
        let res_raw5 = retry_on_sharing_violation(
            || {
                attempts_raw5 += 1;
                Err(std::io::Error::from_raw_os_error(5))
            },
            5,
            Duration::from_millis(1),
        );
        assert_eq!(res_raw5.unwrap_err().raw_os_error(), Some(5));
        assert_eq!(attempts_raw5, 1, "raw os error 5 must fail immediately without retry");

        let mut attempts_perm = 0usize;
        let res_perm = retry_on_sharing_violation(
            || {
                attempts_perm += 1;
                Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied"))
            },
            5,
            Duration::from_millis(1),
        );
        assert_eq!(res_perm.unwrap_err().kind(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(attempts_perm, 1, "PermissionDenied must fail immediately without retry");
    }

    #[test]
    fn retry_on_sharing_violation_fails_after_exhausting_attempts() {
        let mut attempts = 0usize;
        let res = retry_on_sharing_violation(
            || {
                attempts += 1;
                Err(std::io::Error::from_raw_os_error(32))
            },
            4,
            Duration::from_millis(1),
        );
        let err = res.expect_err("persistent os error 32 must fail");
        assert_eq!(err.raw_os_error(), Some(32));
        assert_eq!(attempts, 4);
    }

    #[cfg(windows)]
    #[test]
    fn windows_swap_retries_on_transient_sharing_violation() {
        use std::os::windows::fs::OpenOptionsExt;

        let dir = std::env::temp_dir().join(format!("awanfs_swap_lock_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("awanfs.exe");
        let staging = dir.join(".awanfs-update-staging.exe");
        let old = dir.join("awanfs.exe.old");
        std::fs::write(&target, b"old-binary").unwrap();
        std::fs::write(&staging, b"new-binary").unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        let target_clone = target.clone();
        let locker = std::thread::spawn(move || {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .share_mode(0)
                .open(&target_clone)
                .unwrap();
            tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(120));
            drop(file);
        });

        rx.recv().unwrap();
        let res = replace_executable_windows_swap(&staging, &target);
        locker.join().unwrap();

        assert!(res.is_ok(), "expected swap retry to recover from transient lock: {:?}", res);
        assert_eq!(std::fs::read(&target).unwrap(), b"new-binary");
        assert!(!staging.exists());
        assert!(!old.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(windows)]
    #[test]
    fn windows_swap_returns_context_when_sharing_violation_persists() {
        use std::os::windows::fs::OpenOptionsExt;

        let dir = std::env::temp_dir().join(format!("awanfs_swap_persist_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("awanfs.exe");
        let staging = dir.join(".awanfs-update-staging.exe");
        let old = dir.join("awanfs.exe.old");
        std::fs::write(&target, b"old-binary").unwrap();
        std::fs::write(&staging, b"new-binary").unwrap();

        let _lock = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&target)
            .unwrap();

        let err = replace_executable_windows_swap(&staging, &target)
            .expect_err("persistent sharing violation must fail after bounded retries");
        assert!(err.contains(&target.display().to_string()), "err: {}", err);
        assert!(err.contains(&old.display().to_string()), "err: {}", err);
        assert!(err.contains("32"), "expected os error 32 in err: {}", err);

        drop(_lock);
        assert_eq!(std::fs::read(&target).unwrap(), b"old-binary");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
