//! Reusable external async sink transport (`#870`, Owner Decision Option A aligned with `#901`).
//!
//! Supports:
//! - NDJSON file append (`file:///path` or `file:<path>`) with atomic single-buffer writes & flush
//! - Signed NDJSON HTTP/HTTPS webhooks (`http://...` / `https://...`) with optional HMAC-SHA256
//!   (`X-AwanFS-Signature-256: sha256=<hex>`), TLS/mTLS, and static + connection-time anti-SSRF
//! - RFC 5424 Syslog over TLS/mTLS (`syslog+tls://host[:port]`) using RFC 5425 octet-counting framing
//! - Bounded async queue backpressure (`DeliveryMode::BoundedDrop` default; `DeliveryMode::StrictFailClosed`
//!   opt-in for `#901` `--security-audit-strict`) with Prometheus delivered/dropped/error/lag metrics
//! - Static + runtime secret redaction ensuring `Authorization`, `X-Amz-Signature`,
//!   `X-Amz-Security-Token`, and `x-amz-server-side-encryption-customer-key` never leak in emitted records.

use crate::clock::Clock;
use crate::events::CommitSubscriber;
use crate::metrics::SinkMetrics;
use crate::profile::Profile;
use bytes::Bytes;
use hmac::{Hmac, Mac};
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustls_pki_types::ServerName;
use sha2::Sha256;
use std::fmt;
use std::io::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Notify};
use tokio_rustls::TlsConnector;

/// Default bounded async queue depth for external sinks.
pub const DEFAULT_SINK_QUEUE_CAP: usize = 4096;
/// Default TCP/TLS connect timeout for external network sinks.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Default per-delivery HTTP/TLS I/O timeout for external network sinks.
pub const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum serialized single record payload size (1 MiB).
pub const MAX_RECORD_BYTES: usize = 1024 * 1024;
/// Maximum webhook HTTP response body bytes drained before closing (64 KiB).
pub const MAX_WEBHOOK_RESPONSE_BYTES: usize = 64 * 1024;
/// Initial retry backoff in `DeliveryMode::StrictFailClosed` when a collector fails.
const STRICT_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(250);
/// Maximum retry backoff in `DeliveryMode::StrictFailClosed`.
const STRICT_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(2);
/// Default RFC 5424 PRI for commit events (`local0.info` = 16 * 8 + 6 = 134).
pub const DEFAULT_SYSLOG_PRI: u8 = 134;
/// Default RFC 5425 TLS Syslog port.
pub const DEFAULT_SYSLOG_TLS_PORT: u16 = 6514;
/// HTTP header carrying `sha256=<64-lower-hex>` HMAC over the webhook NDJSON body.
pub const HMAC_SIGNATURE_HEADER: &str = "x-awanfs-signature-256";
/// HTTP header naming the logical sink stream (`event`, `security_audit`, ...).
pub const SINK_STREAM_HEADER: &str = "x-awanfs-sink";

const REDACTED: &str = "REDACTED";

/// Cloud metadata hostnames blocked by anti-SSRF validation.
const BLOCKED_SSRF_HOSTS: &[&str] = &[
    "metadata.google.internal",
    "metadata.goog",
    "metadata",
    "instance-data",
    "instance-data.ec2.internal",
];

/// Sensitive JSON field / HTTP header names redacted statically before emission.
const SENSITIVE_EXACT_NAMES: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-amz-signature",
    "signature",
    "x-amz-security-token",
    "x-amz-server-side-encryption-customer-key",
    "x-amz-copy-source-server-side-encryption-customer-key",
    "x-awanfs-signature-256",
    "hmac-secret",
    "secret-key",
    "secret",
    "password",
    "private-key",
    "client-secret",
    "master-key",
];

/// Secret string zeroized on drop and redacted in `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(Vec<u8>);

impl SecretString {
    pub fn new(raw: impl Into<String>) -> Self {
        Self(raw.into().into_bytes())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"<REDACTED>\"")
    }
}

impl Drop for SecretString {
    fn drop(&mut self) {
        crate::sse::zeroize(&mut self.0);
    }
}

/// Minimum length for a literal secret tracked in [`SecretRegistry`] to avoid scrubbing short
/// unrelated tokens while catching every signing key, HMAC secret, session token, and SSE-C key.
const MIN_REGISTERED_SECRET_LEN: usize = 6;

/// Process-wide runtime secret registry zeroized on drop and redacted in `Debug` (`#901`).
///
/// Any literal secret registered here (root/IAM secret keys, webhook HMAC secrets, KMS keys)
/// is actively scrubbed from emitted sink records alongside static key-name and pattern-based
/// redaction.
#[derive(Default)]
pub struct SecretRegistry {
    secrets: parking_lot::RwLock<Vec<SecretString>>,
}

impl fmt::Debug for SecretRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretRegistry")
            .field("count", &self.secrets.read().len())
            .finish()
    }
}

fn percent_encode_secret(raw: &str, uppercase: bool) -> String {
    let hex: &[u8; 16] = if uppercase {
        b"0123456789ABCDEF"
    } else {
        b"0123456789abcdef"
    };
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(hex[(b >> 4) as usize] as char);
            out.push(hex[(b & 0x0f) as usize] as char);
        }
    }
    out
}

fn push_unique_secret(list: &mut Vec<SecretString>, raw: &str) {
    let trimmed = raw.trim();
    if trimmed.len() < MIN_REGISTERED_SECRET_LEN {
        return;
    }
    if !list.iter().any(|existing| existing.as_bytes() == trimmed.as_bytes()) {
        list.push(SecretString::new(trimmed));
    }
    for upper in [true, false] {
        let encoded = percent_encode_secret(trimmed, upper);
        if encoded != trimmed
            && encoded.len() >= MIN_REGISTERED_SECRET_LEN
            && !list.iter().any(|existing| existing.as_bytes() == encoded.as_bytes())
        {
            list.push(SecretString::new(encoded));
        }
    }
}

impl SecretRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers one secret value (plus uppercase and lowercase percent-encoded forms) for runtime scrubbing.
    pub fn register(&self, secret: impl AsRef<str>) {
        let mut guard = self.secrets.write();
        push_unique_secret(&mut guard, secret.as_ref());
    }

    /// Scrubs all registered secrets and per-event `extra_secrets` from `input`.
    pub fn redact_str(&self, input: &str, extra_secrets: &[&str]) -> String {
        let mut out = redact_text(input);
        {
            let guard = self.secrets.read();
            for sec in guard.iter() {
                if let Ok(needle) = std::str::from_utf8(sec.as_bytes()) {
                    if needle.len() >= MIN_REGISTERED_SECRET_LEN && out.contains(needle) {
                        out = out.replace(needle, REDACTED);
                    }
                }
            }
        }
        for &raw in extra_secrets {
            let trimmed = raw.trim();
            if trimmed.len() >= MIN_REGISTERED_SECRET_LEN && out.contains(trimmed) {
                out = out.replace(trimmed, REDACTED);
            }
            for upper in [true, false] {
                let encoded = percent_encode_secret(trimmed, upper);
                if encoded != trimmed
                    && encoded.len() >= MIN_REGISTERED_SECRET_LEN
                    && out.contains(&encoded)
                {
                    out = out.replace(&encoded, REDACTED);
                }
            }
        }
        out
    }

    /// Recursively scrubs sensitive field names, inline patterns, registered secrets, and
    /// `extra_secrets` across every string inside `val`.
    pub fn redact_json_value(&self, val: &mut serde_json::Value, extra_secrets: &[&str]) {
        match val {
            serde_json::Value::Object(map) => {
                for (k, v) in map.iter_mut() {
                    if is_sensitive_field_name(k) {
                        *v = serde_json::Value::String(REDACTED.to_string());
                    } else {
                        self.redact_json_value(v, extra_secrets);
                    }
                }
            }
            serde_json::Value::Array(items) => {
                for item in items.iter_mut() {
                    self.redact_json_value(item, extra_secrets);
                }
            }
            serde_json::Value::String(s) => {
                let scrubbed = self.redact_str(s, extra_secrets);
                if scrubbed != *s {
                    *s = scrubbed;
                }
            }
            _ => {}
        }
    }
}

/// Loads a webhook HMAC shared secret from `path` fail-closed (single open + `fstat` Unix `0o077`
/// permission check + zeroized read buffer).
pub fn load_secret_file(path: &Path, flag_name: &str) -> Result<SecretString, String> {
    use std::io::Read as _;
    let mut file = std::fs::File::open(path)
        .map_err(|e| format!("cannot read {} {}: {}", flag_name, path.display(), e))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = file
            .metadata()
            .map_err(|e| format!("cannot stat {} {}: {}", flag_name, path.display(), e))?
            .permissions()
            .mode();
        if mode & 0o077 != 0 {
            return Err(format!(
                "{} {} holds a secret and is readable by others (mode {:o}); chmod 600 it",
                flag_name,
                path.display(),
                mode & 0o777
            ));
        }
    }
    let mut raw = Vec::new();
    let read_res = file.read_to_end(&mut raw);
    if let Err(e) = read_res {
        crate::sse::zeroize(&mut raw);
        return Err(format!("cannot read {} {}: {}", flag_name, path.display(), e));
    }
    let text_res = std::str::from_utf8(&raw)
        .map(|s| s.trim_end_matches(['\r', '\n']).to_string())
        .map_err(|_| format!("{} {} must be valid UTF-8", flag_name, path.display()));
    crate::sse::zeroize(&mut raw);
    let mut trimmed = text_res?;
    if trimmed.is_empty() || trimmed.bytes().all(|b| b.is_ascii_whitespace()) {
        crate::sse::zeroize_string(&mut trimmed);
        return Err(format!("{} {} must not be empty", flag_name, path.display()));
    }
    let secret = SecretString::new(trimmed.as_str());
    crate::sse::zeroize_string(&mut trimmed);
    Ok(secret)
}

/// Queue overflow / outage handling mode for an [`AsyncSink`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DeliveryMode {
    /// Non-blocking bounded queue: drops excess records and increments `dropped` so a stalled
    /// collector never stalls S3 request handlers (default for `#870` and `#901`).
    #[default]
    BoundedDrop,
    /// Opt-in strict fail-closed mode (used by `#901` `--security-audit-strict`): `try_emit`
    /// returns an explicit error when the bounded queue is full or the transport is degraded.
    StrictFailClosed,
}

/// Outbound TLS / mTLS configuration for `https://` webhooks and `syslog+tls://` collectors.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SinkTlsConfig {
    pub ca_file: Option<PathBuf>,
    pub client_cert_file: Option<PathBuf>,
    pub client_key_file: Option<PathBuf>,
}

impl SinkTlsConfig {
    pub fn is_empty(&self) -> bool {
        self.ca_file.is_none()
            && self.client_cert_file.is_none()
            && self.client_key_file.is_none()
    }
}

/// HTTP scheme for webhook sinks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebhookScheme {
    Http,
    Https,
}

/// Parsed external sink target URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SinkTarget {
    /// Append single-line NDJSON records to a local file (`file:///path` or `file:<path>`).
    NdjsonFile { path: PathBuf },
    /// POST single-line NDJSON records to an HTTP/HTTPS webhook (`http://...` or `https://...`).
    Webhook {
        scheme: WebhookScheme,
        host: String,
        port: u16,
        authority: String,
        path_and_query: String,
        url: String,
    },
    /// Stream RFC 5424 Syslog frames over TLS/mTLS using RFC 5425 octet-counting (`syslog+tls://host[:port]`).
    SyslogTls {
        host: String,
        port: u16,
        authority: String,
    },
}

impl SinkTarget {
    /// Parses a sink URI with generic flag label `--event-sink`.
    pub fn parse(raw: &str) -> Result<Self, String> {
        Self::parse_with_flag(raw, "--event-sink")
    }

    /// Parses a sink URI, naming `flag_name` (e.g. `--event-sink` or `--security-audit-sink`) in diagnostics.
    pub fn parse_with_flag(raw: &str, flag_name: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(format!("{} requires a non-empty sink URI", flag_name));
        }
        if trimmed.bytes().any(|b| b == 0 || b == b'\r' || b == b'\n' || b < 0x20) {
            return Err(format!("{} URI must not contain control characters", flag_name));
        }
        if trimmed.contains('#') {
            return Err(format!("{} URI must not contain a fragment (#)", flag_name));
        }

        if let Some(rest) = trimmed
            .strip_prefix("ndjson+file://")
            .or_else(|| trimmed.strip_prefix("file://"))
        {
            let path = parse_file_uri_rest(rest, cfg!(windows), flag_name)?;
            return Ok(SinkTarget::NdjsonFile { path });
        }
        if let Some(rest) = trimmed.strip_prefix("file:") {
            if rest.is_empty() {
                return Err(format!("{} file: URI requires a file path", flag_name));
            }
            let path = PathBuf::from(rest);
            if path.is_dir() {
                return Err(format!(
                    "{} path {:?} is a directory, expected a file path",
                    flag_name,
                    path.display()
                ));
            }
            return Ok(SinkTarget::NdjsonFile { path });
        }

        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            let uri: hyper::Uri = trimmed
                .parse()
                .map_err(|e| format!("invalid {} URL {:?}: {}", flag_name, trimmed, e))?;
            let scheme = match uri.scheme_str() {
                Some("http") => WebhookScheme::Http,
                Some("https") => WebhookScheme::Https,
                _ => {
                    return Err(format!(
                        "unsupported {} scheme in {:?}; expected file://, file:, http://, https://, or syslog+tls://",
                        flag_name, trimmed
                    ));
                }
            };
            let authority = uri
                .authority()
                .ok_or_else(|| format!("{} URL {:?} is missing a host", flag_name, trimmed))?;
            if authority.as_str().contains('@') {
                return Err(format!(
                    "{} URL must not contain embedded userinfo (@)",
                    flag_name
                ));
            }
            let host_raw = authority.host();
            let host = strip_ipv6_brackets(host_raw).to_string();
            if host.is_empty() {
                return Err(format!("{} URL {:?} has an empty host", flag_name, trimmed));
            }
            let port = match authority.port_u16() {
                Some(0) => {
                    return Err(format!("{} URL port must be 1..=65535, not 0", flag_name));
                }
                Some(p) => p,
                None => match scheme {
                    WebhookScheme::Http => 80,
                    WebhookScheme::Https => 443,
                },
            };
            validate_sink_host(&host, flag_name)?;
            let path_and_query = uri
                .path_and_query()
                .map(|pq| pq.as_str().to_string())
                .unwrap_or_else(|| "/".to_string());
            return Ok(SinkTarget::Webhook {
                scheme,
                host,
                port,
                authority: authority.as_str().to_string(),
                path_and_query,
                url: trimmed.to_string(),
            });
        }

        if let Some(rest) = trimmed.strip_prefix("syslog+tls://") {
            if rest.is_empty() {
                return Err(format!("{} syslog+tls:// URI requires host[:port]", flag_name));
            }
            if rest.contains('/') || rest.contains('?') {
                return Err(format!(
                    "{} syslog+tls:// URI must be host[:port] without path or query",
                    flag_name
                ));
            }
            if rest.contains('@') {
                return Err(format!(
                    "{} syslog+tls:// URI must not contain userinfo (@)",
                    flag_name
                ));
            }
            let (host, port) = parse_host_port(rest, DEFAULT_SYSLOG_TLS_PORT, flag_name)?;
            validate_sink_host(&host, flag_name)?;
            let authority = if host.contains(':') {
                format!("[{}]:{}", host, port)
            } else {
                format!("{}:{}", host, port)
            };
            return Ok(SinkTarget::SyslogTls {
                host,
                port,
                authority,
            });
        }

        Err(format!(
            "unsupported {} scheme in {:?}; expected file://, file:, http://, https://, or syslog+tls://",
            flag_name, trimmed
        ))
    }

    pub fn is_network(&self) -> bool {
        matches!(self, SinkTarget::Webhook { .. } | SinkTarget::SyslogTls { .. })
    }

    pub fn is_tls(&self) -> bool {
        matches!(
            self,
            SinkTarget::Webhook {
                scheme: WebhookScheme::Https,
                ..
            } | SinkTarget::SyslogTls { .. }
        )
    }

    pub fn file_path(&self) -> Option<&Path> {
        match self {
            SinkTarget::NdjsonFile { path } => Some(path.as_path()),
            _ => None,
        }
    }
}

fn parse_file_uri_rest(rest: &str, windows_drive_strip: bool, flag_name: &str) -> Result<PathBuf, String> {
    let raw_path = if let Some(after_local) = rest.strip_prefix("localhost/") {
        format!("/{}", after_local)
    } else if rest.starts_with('/') {
        rest.to_string()
    } else {
        return Err(format!(
            "{} file:// URI must not specify a remote host (use file:///path or file:<path>)",
            flag_name
        ));
    };
    let normalized = if windows_drive_strip && is_windows_drive_uri_path(&raw_path) {
        &raw_path[1..]
    } else {
        raw_path.as_str()
    };
    if normalized.is_empty() || normalized == "/" {
        return Err(format!("{} file:// URI requires a non-empty file path", flag_name));
    }
    let path = PathBuf::from(normalized);
    if path.is_dir() {
        return Err(format!(
            "{} path {:?} is a directory, expected a file path",
            flag_name,
            path.display()
        ));
    }
    Ok(path)
}

fn is_windows_drive_uri_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    bytes.len() >= 3
        && bytes[0] == b'/'
        && bytes[1].is_ascii_alphabetic()
        && bytes[2] == b':'
        && (bytes.len() == 3 || bytes[3] == b'/' || bytes[3] == b'\\')
}

fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

fn parse_host_port(authority: &str, default_port: u16, flag_name: &str) -> Result<(String, u16), String> {
    if let Some(rest) = authority.strip_prefix('[') {
        let Some((ip_part, tail)) = rest.split_once(']') else {
            return Err(format!("{} has malformed IPv6 literal {:?}", flag_name, authority));
        };
        if ip_part.is_empty() || ip_part.parse::<Ipv6Addr>().is_err() {
            return Err(format!("{} has invalid IPv6 host {:?}", flag_name, ip_part));
        }
        let port = if tail.is_empty() {
            default_port
        } else if let Some(p_str) = tail.strip_prefix(':') {
            let p: u16 = p_str
                .parse()
                .map_err(|_| format!("{} has invalid port {:?}", flag_name, p_str))?;
            if p == 0 {
                return Err(format!("{} port must be 1..=65535, not 0", flag_name));
            }
            p
        } else {
            return Err(format!("{} has unexpected trailing authority {:?}", flag_name, authority));
        };
        return Ok((ip_part.to_string(), port));
    }

    if let Some((h, p_str)) = authority.rsplit_once(':') {
        if h.contains(':') {
            return Err(format!(
                "{} IPv6 addresses must be enclosed in brackets: {:?}",
                flag_name, authority
            ));
        }
        if h.is_empty() {
            return Err(format!("{} missing host in {:?}", flag_name, authority));
        }
        let p: u16 = p_str
            .parse()
            .map_err(|_| format!("{} has invalid port {:?}", flag_name, p_str))?;
        if p == 0 {
            return Err(format!("{} port must be 1..=65535, not 0", flag_name));
        }
        Ok((h.to_string(), p))
    } else {
        Ok((authority.to_string(), default_port))
    }
}

/// Returns `true` when `ip` is blocked by anti-SSRF policy (cloud metadata / link-local /
/// RFC 1122 0.0.0.0/8 / unspecified / multicast / broadcast, including IPv4-mapped IPv6 and
/// NAT64 `64:ff9b::/96` encodings).
pub fn is_blocked_ssrf_ip(ip: IpAddr) -> bool {
    let canonical = match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        other => other,
    };
    match canonical {
        IpAddr::V4(v4) => {
            v4.octets()[0] == 0 // RFC 1122 0.0.0.0/8 ("this host on this network", incl. 0.0.0.0 & 0.0.0.1)
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_multicast()
                || v4 == Ipv4Addr::new(100, 100, 100, 200) // Alibaba Cloud IMDS
                || (v4.octets()[0] == 192 && v4.octets()[1] == 0 && v4.octets()[2] == 0)
        }
        IpAddr::V6(v6) => {
            let segs = v6.segments();
            // RFC 6052 well-known NAT64 prefix 64:ff9b::/96 wrapping a blocked IPv4 address.
            if segs[0] == 0x0064
                && segs[1] == 0xff9b
                && segs[2] == 0
                && segs[3] == 0
                && segs[4] == 0
                && segs[5] == 0
            {
                let embedded = Ipv4Addr::new(
                    (segs[6] >> 8) as u8,
                    segs[6] as u8,
                    (segs[7] >> 8) as u8,
                    segs[7] as u8,
                );
                if is_blocked_ssrf_ip(IpAddr::V4(embedded)) {
                    return true;
                }
            }
            let is_link_local = (segs[0] & 0xffc0) == 0xfe80;
            let is_aws_imds_v6 = v6 == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254);
            v6.is_unspecified() || v6.is_multicast() || is_link_local || is_aws_imds_v6
        }
    }
}

/// Validates a sink hostname/IP literal against static anti-SSRF rules.
pub fn validate_sink_host(host: &str, flag_name: &str) -> Result<(), String> {
    let clean = strip_ipv6_brackets(host).trim();
    if clean.is_empty() {
        return Err(format!("{} host must not be empty", flag_name));
    }
    let lower = clean.trim_end_matches('.').to_ascii_lowercase();
    if BLOCKED_SSRF_HOSTS.contains(&lower.as_str()) {
        return Err(format!(
            "{} host {:?} is blocked by anti-SSRF metadata protection",
            flag_name, host
        ));
    }
    if let Ok(ip) = clean.parse::<IpAddr>() {
        if is_blocked_ssrf_ip(ip) {
            return Err(format!(
                "{} target IP {} is blocked by anti-SSRF protection (link-local, metadata, unspecified, or multicast)",
                flag_name, ip
            ));
        }
    }
    Ok(())
}

/// True when `host` is a loopback literal (`127.0.0.1`, `::1`, or `localhost`).
pub fn is_loopback_host(host: &str) -> bool {
    let clean = strip_ipv6_brackets(host).trim();
    if clean.eq_ignore_ascii_case("localhost") {
        return true;
    }
    clean.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// CLI flag names reported by [`SinkConfig::validate`] diagnostics.
#[derive(Debug, Clone)]
pub struct SinkFlagNames {
    pub hmac_secret: String,
    pub ca: String,
    pub cert: String,
    pub key: String,
    pub queue_size: String,
}

impl SinkFlagNames {
    pub fn from_prefix(flag_name: &str) -> Self {
        Self {
            hmac_secret: format!("{}-hmac-secret", flag_name),
            ca: format!("{}-ca", flag_name),
            cert: format!("{}-cert", flag_name),
            key: format!("{}-key", flag_name),
            queue_size: format!("{}-queue-size", flag_name),
        }
    }
}

/// Configuration for one reusable [`AsyncSink`] instance.
#[derive(Debug, Clone)]
pub struct SinkConfig {
    /// Logical name used as the Prometheus `sink="<name>"` label (e.g. `"event"`, `"security_audit"`).
    pub name: String,
    /// CLI flag name used in validation errors (e.g. `"--event-sink"`, `"--security-audit-sink"`).
    pub flag_name: String,
    /// CLI flag names for companion options (queue size, HMAC secret, TLS CA/cert/key).
    pub flag_names: SinkFlagNames,
    pub target: SinkTarget,
    pub tls: SinkTlsConfig,
    /// Optional HMAC-SHA256 shared secret for HTTP/HTTPS webhook signing.
    pub hmac_secret: Option<SecretString>,
    /// Optional runtime secret registry whose literal values are scrubbed from every emitted record.
    pub secret_registry: Option<Arc<SecretRegistry>>,
    /// Bounded async queue capacity (default [`DEFAULT_SINK_QUEUE_CAP`]).
    pub queue_capacity: usize,
    /// Backpressure mode (`BoundedDrop` default; `StrictFailClosed` opt-in for `#901`).
    pub delivery_mode: DeliveryMode,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    /// Default RFC 5424 syslog PRI (`facility * 8 + severity`).
    pub syslog_pri: u8,
    /// RFC 5424 APP-NAME field.
    pub syslog_app_name: String,
}

impl SinkConfig {
    pub fn new(name: impl Into<String>, flag_name: impl Into<String>, target: SinkTarget) -> Self {
        let flag_name = flag_name.into();
        let flag_names = SinkFlagNames::from_prefix(&flag_name);
        Self {
            name: name.into(),
            flag_name,
            flag_names,
            target,
            tls: SinkTlsConfig::default(),
            hmac_secret: None,
            secret_registry: None,
            queue_capacity: DEFAULT_SINK_QUEUE_CAP,
            delivery_mode: DeliveryMode::BoundedDrop,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            io_timeout: DEFAULT_IO_TIMEOUT,
            syslog_pri: DEFAULT_SYSLOG_PRI,
            syslog_app_name: "awanfs".to_string(),
        }
    }

    /// Validates all configuration invariants fail-closed without creating output files or
    /// opening network connections (safe to invoke from `awanfs check-config`).
    pub fn validate(self, profile: Profile) -> Result<ValidatedSinkConfig, String> {
        if self.name.trim().is_empty() {
            return Err("sink name must not be empty".to_string());
        }
        if self.queue_capacity == 0 {
            return Err(format!(
                "{} must be a positive integer (>= 1)",
                self.flag_names.queue_size
            ));
        }

        // Validate HMAC secret pairing.
        if let Some(ref sec) = self.hmac_secret {
            if sec.is_empty() || sec.as_bytes().iter().all(|b| b.is_ascii_whitespace()) {
                return Err(format!("{} must not be empty", self.flag_names.hmac_secret));
            }
            if !matches!(self.target, SinkTarget::Webhook { .. }) {
                return Err(format!(
                    "{} is only supported with http:// or https:// webhook targets",
                    self.flag_names.hmac_secret
                ));
            }
        }

        // Validate mTLS client cert/key pairing.
        match (&self.tls.client_cert_file, &self.tls.client_key_file) {
            (Some(_), None) => {
                return Err(format!(
                    "{} requires {}",
                    self.flag_names.cert, self.flag_names.key
                ));
            }
            (None, Some(_)) => {
                return Err(format!(
                    "{} requires {}",
                    self.flag_names.key, self.flag_names.cert
                ));
            }
            _ => {}
        }

        if !self.tls.is_empty() && !self.target.is_tls() {
            return Err(format!(
                "TLS options ({} / {} / {}) require an https:// or syslog+tls:// target",
                self.flag_names.ca, self.flag_names.cert, self.flag_names.key
            ));
        }

        // Profile-specific transport policy: production refuses unencrypted remote webhooks.
        if profile == Profile::Production {
            if let SinkTarget::Webhook {
                scheme: WebhookScheme::Http,
                ref host,
                ..
            } = self.target
            {
                if !is_loopback_host(host) {
                    return Err(format!(
                        "--profile production: {} plain http:// to non-loopback host {:?} is forbidden; use https://, syslog+tls://, or file://",
                        self.flag_name, host
                    ));
                }
            }
        }

        // Target-specific validation + eager TLS ClientConfig loading.
        let tls_client = match &self.target {
            SinkTarget::NdjsonFile { path } => {
                if path.is_dir() {
                    return Err(format!(
                        "{} path {:?} is a directory, expected a file path",
                        self.flag_name,
                        path.display()
                    ));
                }
                if let Some(parent) = path.parent() {
                    if !parent.as_os_str().is_empty() && !parent.is_dir() {
                        return Err(format!(
                            "{} parent directory {:?} does not exist or is not a directory",
                            self.flag_name,
                            parent.display()
                        ));
                    }
                }
                None
            }
            SinkTarget::Webhook {
                scheme: WebhookScheme::Http,
                host,
                ..
            } => {
                validate_sink_host(host, &self.flag_name)?;
                None
            }
            SinkTarget::Webhook {
                scheme: WebhookScheme::Https,
                host,
                ..
            } => {
                validate_sink_host(host, &self.flag_name)?;
                ServerName::try_from(host.clone())
                    .map_err(|e| format!("{} invalid TLS server name {:?}: {}", self.flag_name, host, e))?;
                let cfg = crate::tls::client_config(
                    self.tls.ca_file.as_deref(),
                    self.tls.client_cert_file.as_deref(),
                    self.tls.client_key_file.as_deref(),
                    vec![b"http/1.1".to_vec()],
                )?;
                Some(cfg)
            }
            SinkTarget::SyslogTls { host, .. } => {
                validate_sink_host(host, &self.flag_name)?;
                ServerName::try_from(host.clone())
                    .map_err(|e| format!("{} invalid TLS server name {:?}: {}", self.flag_name, host, e))?;
                let cfg = crate::tls::client_config(
                    self.tls.ca_file.as_deref(),
                    self.tls.client_cert_file.as_deref(),
                    self.tls.client_key_file.as_deref(),
                    Vec::new(),
                )?;
                Some(cfg)
            }
        };

        Ok(ValidatedSinkConfig {
            config: self,
            tls_client,
        })
    }
}

/// Validated configuration produced by [`SinkConfig::validate`], ready to start an [`AsyncSink`].
#[derive(Debug, Clone)]
pub struct ValidatedSinkConfig {
    pub config: SinkConfig,
    pub(crate) tls_client: Option<Arc<rustls::ClientConfig>>,
}

/// One redacted single-line JSON record queued for external sink delivery.
#[derive(Debug, Clone)]
pub struct SinkRecord {
    /// Compact single-line JSON (guaranteed no embedded CR/LF and already secret-redacted).
    pub payload_json: String,
    /// RFC 5424 MSGID (`"commit-event"`, `"security-audit"`, ...).
    pub msg_id: &'static str,
    /// Optional per-record RFC 5424 PRI override (`facility * 8 + severity`).
    pub syslog_pri: Option<u8>,
}

/// Error returned when emitting a record to an [`AsyncSink`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SinkEmitError {
    /// Bounded queue was full (always increments `dropped`).
    QueueFull,
    /// Sink worker is shut down or channel closed.
    Closed,
    /// Sink is in `StrictFailClosed` mode and recent delivery failed.
    DeliveryDegraded,
    /// Record failed JSON serialization or exceeded [`MAX_RECORD_BYTES`].
    Serialization(String),
}

impl fmt::Display for SinkEmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SinkEmitError::QueueFull => write!(f, "external sink bounded queue is full"),
            SinkEmitError::Closed => write!(f, "external sink is closed"),
            SinkEmitError::DeliveryDegraded => write!(f, "external sink delivery is degraded (strict fail-closed)"),
            SinkEmitError::Serialization(e) => write!(f, "external sink record serialization failed: {}", e),
        }
    }
}

impl std::error::Error for SinkEmitError {}

/// Static key-name check for secret redaction.
pub fn is_sensitive_field_name(key: &str) -> bool {
    let norm: String = key
        .trim()
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c == '_' { '-' } else { c })
        .collect();
    if SENSITIVE_EXACT_NAMES.contains(&norm.as_str()) {
        return true;
    }
    if norm.contains("customer-key") && !norm.ends_with("-md5") {
        return true;
    }
    norm.contains("amz-signature")
        || norm.contains("security-token")
        || norm.ends_with("-secret")
        || norm.ends_with("-password")
        || norm.ends_with("-private-key")
}

/// Recursively redacts sensitive keys and scrubs secret patterns in all string values of `val`.
pub fn redact_json_value(val: &mut serde_json::Value) {
    match val {
        serde_json::Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if is_sensitive_field_name(k) {
                    *v = serde_json::Value::String(REDACTED.to_string());
                } else {
                    redact_json_value(v);
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items.iter_mut() {
                redact_json_value(item);
            }
        }
        serde_json::Value::String(s) => {
            let scrubbed = redact_text(s);
            if scrubbed != *s {
                *s = scrubbed;
            }
        }
        _ => {}
    }
}

/// Redacts a header map for safe inclusion in audit records (`#901` helper).
pub fn redact_headers(headers: &hyper::HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(name, value)| {
            let k = name.as_str().to_string();
            if is_sensitive_field_name(&k) {
                (k, REDACTED.to_string())
            } else {
                let raw = String::from_utf8_lossy(value.as_bytes());
                (k, redact_text(&raw))
            }
        })
        .collect()
}

/// Runtime string scrubber removing `Authorization`, `X-Amz-Signature`, `X-Amz-Security-Token`,
/// `Signature=...`, and `x-amz-*-server-side-encryption-customer-key` values from free-form text.
pub fn redact_text(input: &str) -> String {
    let mut s = input.to_string();
    // 1. Key=Value patterns (query parameters & SigV4 `Signature=<hex>` tokens).
    for pat in [
        "x-amz-signature=",
        "x-amz-security-token=",
        "x-amz-server-side-encryption-customer-key=",
        "x-amz-copy-source-server-side-encryption-customer-key=",
        "signature=",
    ] {
        s = redact_key_sep_value(&s, pat, false);
    }
    // 2. Header-style `Name: value` patterns.
    for pat in [
        "authorization:",
        "proxy-authorization:",
        "x-amz-server-side-encryption-customer-key:",
        "x-amz-copy-source-server-side-encryption-customer-key:",
        "x-amz-security-token:",
        "x-amz-signature:",
    ] {
        s = redact_key_sep_value(&s, pat, true);
    }
    // 3. Inline AWS4-HMAC-SHA256 / Bearer / Basic tokens if present without header prefix.
    for pat in ["bearer ", "basic "] {
        s = redact_key_sep_value(&s, pat, false);
    }
    s
}

fn is_token_boundary(prev: Option<u8>) -> bool {
    match prev {
        None => true,
        Some(b) => !(b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
    }
}

fn redact_key_sep_value(input: &str, needle_lower: &str, header_colon: bool) -> String {
    let lower = input.to_ascii_lowercase();
    if !lower.contains(needle_lower) {
        return input.to_string();
    }
    let bytes = input.as_bytes();
    let lower_bytes = lower.as_bytes();
    let nlen = needle_lower.len();
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if i + nlen <= lower_bytes.len()
            && &lower_bytes[i..i + nlen] == needle_lower.as_bytes()
            && is_token_boundary(if i == 0 { None } else { Some(bytes[i - 1]) })
        {
            out.push_str(&input[i..i + nlen]);
            i += nlen;
            if header_colon {
                while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t') {
                    out.push(bytes[i] as char);
                    i += 1;
                }
            }
            // Advance past the secret token value.
            while i < bytes.len() {
                let b = bytes[i];
                let stop = if header_colon {
                    b == b'\r' || b == b'\n' || b == b'"' || b == b'\''
                } else {
                    b == b'&'
                        || b == b' '
                        || b == b'\t'
                        || b == b'\r'
                        || b == b'\n'
                        || b == b'"'
                        || b == b'\''
                        || b == b','
                        || b == b';'
                        || b == b')'
                        || b == b'}'
                };
                if stop {
                    break;
                }
                i += 1;
            }
            out.push_str(REDACTED);
        } else {
            let ch = input[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

/// Converts any `Serialize` record to a single-line, secret-redacted NDJSON payload (without trailing `\n`).
pub fn serialize_redacted_ndjson<T: serde::Serialize>(record: &T) -> Result<String, String> {
    serialize_redacted_ndjson_with_secrets(record, None, &[])
}

/// Converts any `Serialize` record to a single-line NDJSON payload scrubbed against static field
/// names, inline token patterns, optional process-wide [`SecretRegistry`], and per-event
/// `extra_secrets` (`#901`).
pub fn serialize_redacted_ndjson_with_secrets<T: serde::Serialize>(
    record: &T,
    registry: Option<&SecretRegistry>,
    extra_secrets: &[&str],
) -> Result<String, String> {
    let mut value = serde_json::to_value(record).map_err(|e| e.to_string())?;
    if let Some(reg) = registry {
        reg.redact_json_value(&mut value, extra_secrets);
    } else if extra_secrets.is_empty() {
        redact_json_value(&mut value);
    } else {
        let ephemeral = SecretRegistry::new();
        ephemeral.redact_json_value(&mut value, extra_secrets);
    }
    let json = serde_json::to_string(&value).map_err(|e| e.to_string())?;
    if json.len() > MAX_RECORD_BYTES {
        return Err(format!(
            "record size {} bytes exceeds maximum {} bytes",
            json.len(),
            MAX_RECORD_BYTES
        ));
    }
    debug_assert!(!json.contains('\n') && !json.contains('\r'));
    Ok(json)
}

/// Computes lowercase hex HMAC-SHA256 over `payload` using `secret`.
pub fn compute_hmac_sha256_hex(secret: &[u8], payload: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC-SHA256 accepts any key size");
    mac.update(payload);
    let digest = mac.finalize().into_bytes();
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{:02x}", b);
    }
    out
}

/// Formats `X-AwanFS-Signature-256` header value (`sha256=<64-lower-hex>`).
pub fn format_hmac_signature_header(secret: &[u8], payload: &[u8]) -> String {
    format!("sha256={}", compute_hmac_sha256_hex(secret, payload))
}

/// Formats Unix nanoseconds into an RFC 3339 UTC timestamp with microsecond precision.
pub fn format_rfc3339_utc_ns(now_ns: u64) -> String {
    let secs = now_ns / 1_000_000_000;
    let micros = (now_ns % 1_000_000_000) / 1_000;
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}Z",
        y,
        m,
        d,
        rem / 3600,
        (rem / 60) % 60,
        rem % 60,
        micros
    )
}

fn sanitize_syslog_token(raw: &str, max_len: usize) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|&c| (0x21..=0x7e).contains(&(c as u32)))
        .take(max_len)
        .collect();
    if cleaned.is_empty() {
        "-".to_string()
    } else {
        cleaned
    }
}

/// Formats one RFC 5424 Syslog message carrying a single-line JSON `msg_json` payload.
#[allow(clippy::too_many_arguments)]
pub fn format_rfc5424_syslog(
    pri: u8,
    timestamp_ns: u64,
    hostname: &str,
    app_name: &str,
    proc_id: u32,
    msg_id: &str,
    structured_data: Option<&str>,
    msg_json: &str,
) -> String {
    let ts = format_rfc3339_utc_ns(timestamp_ns);
    let host = sanitize_syslog_token(hostname, 255);
    let app = sanitize_syslog_token(app_name, 48);
    let mid = sanitize_syslog_token(msg_id, 32);
    let sd = structured_data
        .filter(|s| !s.is_empty() && !s.contains('\r') && !s.contains('\n'))
        .unwrap_or("-");
    let clean_msg = msg_json.replace(['\r', '\n'], " ");
    format!("<{}>1 {} {} {} {} {} {} {}", pri, ts, host, app, proc_id, mid, sd, clean_msg)
}

/// Wraps an RFC 5424 message in RFC 5425 §4.3.1 octet-counting framing (`<len> <msg>`).
pub fn frame_rfc5425_octet_counted(msg: &str) -> Vec<u8> {
    let prefix = format!("{} ", msg.len());
    let mut buf = Vec::with_capacity(prefix.len() + msg.len());
    buf.extend_from_slice(prefix.as_bytes());
    buf.extend_from_slice(msg.as_bytes());
    buf
}

fn local_hostname() -> String {
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        // SAFETY: `buf` is valid writable memory of length `buf.len()`.
        let rc = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
        if rc == 0 {
            let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            if let Ok(name) = std::str::from_utf8(&buf[..end]) {
                let trimmed = name.trim();
                if !trimmed.is_empty() {
                    return trimmed.to_string();
                }
            }
        }
    }
    "awanfs".to_string()
}

/// Resolves `(host, port)` and enforces connection-time DNS anti-SSRF validation across EVERY
/// returned IP address before connecting.
async fn resolve_safe_addrs(host: &str, port: u16, timeout: Duration) -> Result<Vec<SocketAddr>, String> {
    let resolved = tokio::time::timeout(timeout, tokio::net::lookup_host((host, port)))
        .await
        .map_err(|_| format!("DNS lookup timed out for {}:{}", host, port))?
        .map_err(|e| format!("DNS lookup failed for {}:{}: {}", host, port, e))?;
    let addrs: Vec<SocketAddr> = resolved.collect();
    if addrs.is_empty() {
        return Err(format!("DNS lookup returned no addresses for {}:{}", host, port));
    }
    for addr in &addrs {
        if is_blocked_ssrf_ip(addr.ip()) {
            return Err(format!(
                "refusing connection to {}:{}: resolved IP {} is blocked by anti-SSRF policy",
                host,
                port,
                addr.ip()
            ));
        }
    }
    Ok(addrs)
}

async fn connect_safe_tcp(host: &str, port: u16, timeout: Duration) -> Result<TcpStream, String> {
    let addrs = resolve_safe_addrs(host, port, timeout).await?;
    let mut last_err = String::new();
    for addr in addrs {
        match tokio::time::timeout(timeout, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(e)) => last_err = format!("connect {}: {}", addr, e),
            Err(_) => last_err = format!("connect {} timed out", addr),
        }
    }
    Err(last_err)
}

async fn send_http_request<S>(
    io: S,
    authority: &str,
    path_and_query: &str,
    sink_name: &str,
    hmac_secret: Option<&SecretString>,
    payload: Vec<u8>,
    io_timeout: Duration,
) -> Result<(), String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, conn) = tokio::time::timeout(io_timeout, http1::handshake(TokioIo::new(io)))
        .await
        .map_err(|_| "HTTP handshake timed out".to_string())?
        .map_err(|e| format!("HTTP handshake failed: {}", e))?;

    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = hyper::Request::builder()
        .method(hyper::Method::POST)
        .uri(path_and_query)
        .header("Host", authority)
        .header("Content-Type", "application/x-ndjson")
        .header("User-Agent", format!("awanfs/{}", crate::build_info::VERSION))
        .header(SINK_STREAM_HEADER, sink_name)
        .header("Connection", "close");

    if let Some(secret) = hmac_secret {
        let sig = format_hmac_signature_header(secret.as_bytes(), &payload);
        builder = builder.header(HMAC_SIGNATURE_HEADER, sig);
    }

    let req = builder
        .body(Full::new(Bytes::from(payload)))
        .map_err(|e| format!("construct webhook request: {}", e))?;

    let resp = tokio::time::timeout(io_timeout, sender.send_request(req))
        .await
        .map_err(|_| "webhook request timed out".to_string())?
        .map_err(|e| format!("webhook request failed: {}", e))?;

    let status = resp.status();
    // Drain at most MAX_WEBHOOK_RESPONSE_BYTES (64 KiB) so HTTP/1.1 closes cleanly without
    // allowing a misbehaving or malicious webhook server to cause unbounded heap allocation.
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        Limited::new(resp.into_body(), MAX_WEBHOOK_RESPONSE_BYTES).collect(),
    )
    .await;
    conn_task.abort();

    if status.is_success() {
        Ok(())
    } else if status.is_redirection() {
        Err(format!("webhook refused HTTP redirect {} (anti-SSRF)", status.as_u16()))
    } else {
        Err(format!("webhook returned HTTP {}", status.as_u16()))
    }
}

enum TransportState {
    NdjsonFile {
        file: Arc<std::sync::Mutex<std::fs::File>>,
    },
    Webhook {
        scheme: WebhookScheme,
        host: String,
        port: u16,
        authority: String,
        path_and_query: String,
        tls: Option<Arc<rustls::ClientConfig>>,
        hmac_secret: Option<SecretString>,
        sink_name: String,
        connect_timeout: Duration,
        io_timeout: Duration,
    },
    SyslogTls {
        host: String,
        port: u16,
        tls: Arc<rustls::ClientConfig>,
        stream: Option<Box<tokio_rustls::client::TlsStream<TcpStream>>>,
        hostname: String,
        app_name: String,
        default_pri: u8,
        pid: u32,
        connect_timeout: Duration,
        io_timeout: Duration,
    },
}

impl TransportState {
    async fn deliver(&mut self, record: &SinkRecord, clock: &dyn Clock) -> Result<(), String> {
        match self {
            TransportState::NdjsonFile { file } => {
                let mut line = String::with_capacity(record.payload_json.len() + 1);
                line.push_str(&record.payload_json);
                line.push('\n');
                let f = Arc::clone(file);
                tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                    let mut guard = f.lock().unwrap_or_else(|e| e.into_inner());
                    guard.write_all(line.as_bytes())?;
                    guard.flush()
                })
                .await
                .map_err(|e| format!("file write task panicked: {}", e))?
                .map_err(|e| format!("NDJSON file append failed: {}", e))
            }
            TransportState::Webhook {
                scheme,
                host,
                port,
                authority,
                path_and_query,
                tls,
                hmac_secret,
                sink_name,
                connect_timeout,
                io_timeout,
            } => {
                let mut payload = Vec::with_capacity(record.payload_json.len() + 1);
                payload.extend_from_slice(record.payload_json.as_bytes());
                payload.push(b'\n');

                let tcp = connect_safe_tcp(host, *port, *connect_timeout).await?;
                match scheme {
                    WebhookScheme::Http => {
                        send_http_request(
                            tcp,
                            authority,
                            path_and_query,
                            sink_name,
                            hmac_secret.as_ref(),
                            payload,
                            *io_timeout,
                        )
                        .await
                    }
                    WebhookScheme::Https => {
                        let tls_cfg = tls
                            .as_ref()
                            .ok_or_else(|| "HTTPS webhook missing TLS client config".to_string())?;
                        let server_name = ServerName::try_from(host.clone())
                            .map_err(|e| format!("invalid TLS server name {:?}: {}", host, e))?;
                        let connector = TlsConnector::from(Arc::clone(tls_cfg));
                        let tls_stream =
                            tokio::time::timeout(*connect_timeout, connector.connect(server_name, tcp))
                                .await
                                .map_err(|_| format!("TLS handshake timed out with {}", host))?
                                .map_err(|e| format!("TLS handshake failed with {}: {}", host, e))?;
                        send_http_request(
                            tls_stream,
                            authority,
                            path_and_query,
                            sink_name,
                            hmac_secret.as_ref(),
                            payload,
                            *io_timeout,
                        )
                        .await
                    }
                }
            }
            TransportState::SyslogTls {
                host,
                port,
                tls,
                stream,
                hostname,
                app_name,
                default_pri,
                pid,
                connect_timeout,
                io_timeout,
            } => {
                let pri = record.syslog_pri.unwrap_or(*default_pri);
                let msg = format_rfc5424_syslog(
                    pri,
                    clock.now_ns(),
                    hostname,
                    app_name,
                    *pid,
                    record.msg_id,
                    None,
                    &record.payload_json,
                );
                let frame = frame_rfc5425_octet_counted(&msg);

                // Attempt on existing TLS stream if open; on failure, reconnect once.
                for attempt in 0..2 {
                    if stream.is_none() {
                        let tcp = connect_safe_tcp(host, *port, *connect_timeout).await?;
                        let server_name = ServerName::try_from(host.clone())
                            .map_err(|e| format!("invalid TLS server name {:?}: {}", host, e))?;
                        let connector = TlsConnector::from(Arc::clone(tls));
                        let tls_stream =
                            tokio::time::timeout(*connect_timeout, connector.connect(server_name, tcp))
                                .await
                                .map_err(|_| format!("syslog TLS handshake timed out with {}", host))?
                                .map_err(|e| format!("syslog TLS handshake failed with {}: {}", host, e))?;
                        *stream = Some(Box::new(tls_stream));
                    }
                    let s = stream.as_mut().expect("just connected");
                    let write_res = tokio::time::timeout(*io_timeout, async {
                        s.write_all(&frame).await?;
                        s.flush().await
                    })
                    .await;
                    match write_res {
                        Ok(Ok(())) => return Ok(()),
                        Ok(Err(e)) => {
                            *stream = None;
                            if attempt == 1 {
                                return Err(format!("syslog TLS write failed: {}", e));
                            }
                        }
                        Err(_) => {
                            *stream = None;
                            if attempt == 1 {
                                return Err("syslog TLS write timed out".to_string());
                            }
                        }
                    }
                }
                Err("syslog TLS delivery failed".to_string())
            }
        }
    }
}

/// Reusable bounded async external sink handle shared by `#870` (`--event-sink`) and `#901` (`--security-audit-sink`).
pub struct AsyncSink {
    name: String,
    delivery_mode: DeliveryMode,
    secret_registry: Option<Arc<SecretRegistry>>,
    tx: parking_lot::Mutex<Option<mpsc::Sender<SinkRecord>>>,
    metrics: Arc<SinkMetrics>,
    degraded: Arc<AtomicBool>,
    shutdown_notify: Arc<Notify>,
    worker: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl AsyncSink {
    /// Starts the external sink worker task (opening the NDJSON file eagerly so file-open errors
    /// fail closed before the server begins serving requests).
    pub fn start(
        validated: ValidatedSinkConfig,
        metrics: Arc<SinkMetrics>,
        clock: Arc<dyn Clock>,
    ) -> Result<Arc<Self>, String> {
        let cfg = validated.config;
        let secret_registry = cfg.secret_registry;
        let mut transport = match cfg.target {
            SinkTarget::NdjsonFile { ref path } => {
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .map_err(|e| format!("cannot open {} {}: {}", cfg.flag_name, path.display(), e))?;
                TransportState::NdjsonFile {
                    file: Arc::new(std::sync::Mutex::new(file)),
                }
            }
            SinkTarget::Webhook {
                scheme,
                host,
                port,
                authority,
                path_and_query,
                ..
            } => TransportState::Webhook {
                scheme,
                host,
                port,
                authority,
                path_and_query,
                tls: validated.tls_client,
                hmac_secret: cfg.hmac_secret,
                sink_name: cfg.name.clone(),
                connect_timeout: cfg.connect_timeout,
                io_timeout: cfg.io_timeout,
            },
            SinkTarget::SyslogTls { host, port, .. } => {
                let tls = validated
                    .tls_client
                    .ok_or_else(|| "syslog+tls sink missing validated TLS config".to_string())?;
                TransportState::SyslogTls {
                    host,
                    port,
                    tls,
                    stream: None,
                    hostname: local_hostname(),
                    app_name: cfg.syslog_app_name.clone(),
                    default_pri: cfg.syslog_pri,
                    pid: std::process::id(),
                    connect_timeout: cfg.connect_timeout,
                    io_timeout: cfg.io_timeout,
                }
            }
        };

        let (tx, mut rx) = mpsc::channel::<SinkRecord>(cfg.queue_capacity);
        let degraded = Arc::new(AtomicBool::new(false));
        let shutdown_notify = Arc::new(Notify::new());
        let worker_metrics = Arc::clone(&metrics);
        let worker_degraded = Arc::clone(&degraded);
        let worker_shutdown = Arc::clone(&shutdown_notify);
        let worker_mode = cfg.delivery_mode;
        let sink_name = cfg.name.clone();

        let worker = tokio::spawn(async move {
            let mut last_err_log: Option<std::time::Instant> = None;
            while let Some(record) = rx.recv().await {
                worker_metrics.record_dequeued();
                let mut backoff = STRICT_RETRY_INITIAL_BACKOFF;
                loop {
                    match transport.deliver(&record, clock.as_ref()).await {
                        Ok(()) => {
                            worker_metrics.record_delivered();
                            worker_degraded.store(false, Ordering::Release);
                            break;
                        }
                        Err(e) => {
                            worker_metrics.record_error();
                            worker_degraded.store(true, Ordering::Release);
                            let now = std::time::Instant::now();
                            if last_err_log.is_none_or(|t| now.duration_since(t) >= Duration::from_secs(5)) {
                                eprintln!("sink[{}]: delivery failed: {}", sink_name, e);
                                last_err_log = Some(now);
                            }
                            if worker_mode != DeliveryMode::StrictFailClosed {
                                break;
                            }
                            // In StrictFailClosed mode, keep retrying the failed record with
                            // bounded exponential backoff so a transient collector outage
                            // automatically recovers once the collector returns (exiting promptly
                            // on shutdown).
                            tokio::select! {
                                _ = tokio::time::sleep(backoff) => {
                                    backoff = (backoff * 2).min(STRICT_RETRY_MAX_BACKOFF);
                                }
                                _ = worker_shutdown.notified() => {
                                    return;
                                }
                            }
                        }
                    }
                }
            }
        });

        Ok(Arc::new(Self {
            name: cfg.name,
            delivery_mode: cfg.delivery_mode,
            secret_registry,
            tx: parking_lot::Mutex::new(Some(tx)),
            metrics,
            degraded,
            shutdown_notify,
            worker: parking_lot::Mutex::new(Some(worker)),
        }))
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn delivery_mode(&self) -> DeliveryMode {
        self.delivery_mode
    }

    pub fn metrics(&self) -> &Arc<SinkMetrics> {
        &self.metrics
    }

    pub fn is_degraded(&self) -> bool {
        self.degraded.load(Ordering::Acquire)
    }

    /// Pre-mutation fail-closed admission check for [`DeliveryMode::StrictFailClosed`] (`#901`).
    /// Always returns `Ok(())` in [`DeliveryMode::BoundedDrop`]. Does not increment `dropped`
    /// because no audit record has been dropped when a mutation is refused pre-execution.
    pub fn check_strict_ready(&self) -> Result<(), SinkEmitError> {
        if self.delivery_mode != DeliveryMode::StrictFailClosed {
            return Ok(());
        }
        if self.is_degraded() {
            return Err(SinkEmitError::DeliveryDegraded);
        }
        let guard = self.tx.lock();
        let Some(tx) = guard.as_ref() else {
            return Err(SinkEmitError::Closed);
        };
        if tx.is_closed() {
            return Err(SinkEmitError::Closed);
        }
        if tx.capacity() == 0 {
            return Err(SinkEmitError::QueueFull);
        }
        Ok(())
    }

    /// Reserves `slots` real bounded-channel permits (`OwnedPermit<SinkRecord>`) pre-mutation when
    /// running in [`DeliveryMode::StrictFailClosed`] (`#901`).
    ///
    /// Eliminates the TOCTOU race between pre-mutation admission and post-commit emission under
    /// concurrent mutations against a stalled collector: unused permits release capacity cleanly
    /// on drop with zero `queue_lag` drift, and pre-mutation rejections do not inflate
    /// `awanfs_sink_events_dropped_total`.
    pub fn reserve_strict(&self, slots: usize) -> Result<Option<StrictReservation>, SinkEmitError> {
        if self.delivery_mode != DeliveryMode::StrictFailClosed {
            return Ok(None);
        }
        if self.is_degraded() {
            return Err(SinkEmitError::DeliveryDegraded);
        }
        let tx = {
            let guard = self.tx.lock();
            match guard.as_ref() {
                Some(tx) if !tx.is_closed() => tx.clone(),
                _ => return Err(SinkEmitError::Closed),
            }
        };
        let count = slots.max(1);
        let mut permits = Vec::with_capacity(count);
        for _ in 0..count {
            match tx.clone().try_reserve_owned() {
                Ok(permit) => permits.push(permit),
                Err(mpsc::error::TrySendError::Full(_)) => {
                    return Err(SinkEmitError::QueueFull);
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    return Err(SinkEmitError::Closed);
                }
            }
        }
        Ok(Some(StrictReservation {
            permits,
            metrics: Arc::clone(&self.metrics),
        }))
    }

    /// Enqueues an already-redacted [`SinkRecord`] without blocking.
    ///
    /// Uses `try_reserve()` and increments `queue_lag` *before* `permit.send(record)` so
    /// `record_enqueued` strictly happens-before the worker's `record_dequeued`, preventing
    /// any monotonic lag drift race and guaranteeing exact high-water tracking.
    ///
    /// In [`DeliveryMode::BoundedDrop`], drops on full queue (incrementing `dropped`).
    /// In [`DeliveryMode::StrictFailClosed`], returns `Err(SinkEmitError::DeliveryDegraded)` while
    /// the worker is retrying a failed delivery, or `Err(SinkEmitError::QueueFull)` when full.
    pub fn try_emit(&self, record: SinkRecord) -> Result<(), SinkEmitError> {
        if self.delivery_mode == DeliveryMode::StrictFailClosed && self.is_degraded() {
            self.metrics.record_dropped();
            return Err(SinkEmitError::DeliveryDegraded);
        }
        let guard = self.tx.lock();
        let Some(tx) = guard.as_ref() else {
            self.metrics.record_dropped();
            return Err(SinkEmitError::Closed);
        };
        let res = match tx.try_reserve() {
            Ok(permit) => {
                self.metrics.record_enqueued();
                permit.send(record);
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(())) => {
                self.metrics.record_dropped();
                Err(SinkEmitError::QueueFull)
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                self.metrics.record_dropped();
                Err(SinkEmitError::Closed)
            }
        };
        res
    }

    /// Serializes `record` through [`serialize_redacted_ndjson_with_secrets`] into a [`SinkRecord`]
    /// without enqueueing it yet.
    pub fn serialize_record_with_secrets<T: serde::Serialize>(
        &self,
        record: &T,
        extra_secrets: &[&str],
        msg_id: &'static str,
        syslog_pri: Option<u8>,
    ) -> Result<SinkRecord, SinkEmitError> {
        let payload_json = serialize_redacted_ndjson_with_secrets(
            record,
            self.secret_registry.as_deref(),
            extra_secrets,
        )
        .map_err(SinkEmitError::Serialization)?;
        Ok(SinkRecord {
            payload_json,
            msg_id,
            syslog_pri,
        })
    }

    /// Serializes `record` through [`serialize_redacted_ndjson_with_secrets`] (enforcing static +
    /// runtime secret redaction) and enqueues it non-blockingly.
    pub fn emit_serializable<T: serde::Serialize>(
        &self,
        record: &T,
        msg_id: &'static str,
        syslog_pri: Option<u8>,
    ) -> Result<(), SinkEmitError> {
        self.emit_serializable_with_secrets(record, &[], msg_id, syslog_pri)
    }

    /// Serializes `record` scrubbing both the sink's [`SecretRegistry`] and per-event
    /// `extra_secrets`, then enqueues it non-blockingly (`#901`).
    pub fn emit_serializable_with_secrets<T: serde::Serialize>(
        &self,
        record: &T,
        extra_secrets: &[&str],
        msg_id: &'static str,
        syslog_pri: Option<u8>,
    ) -> Result<(), SinkEmitError> {
        let rec = self.serialize_record_with_secrets(record, extra_secrets, msg_id, syslog_pri)?;
        self.try_emit(rec)
    }

    /// Closes the queue and waits up to `timeout` for queued records to drain before aborting.
    pub async fn shutdown(&self, timeout: Duration) -> bool {
        self.tx.lock().take();
        self.shutdown_notify.notify_one();
        let handle = self.worker.lock().take();
        let Some(handle) = handle else {
            return true;
        };
        let abort_handle = handle.abort_handle();
        match tokio::time::timeout(timeout, handle).await {
            Ok(_) => true,
            Err(_) => {
                abort_handle.abort();
                false
            }
        }
    }
}

/// Reserved bounded-channel permit(s) acquired pre-mutation under
/// [`DeliveryMode::StrictFailClosed`] (`#901`).
///
/// Unused permits drop cleanly without altering `queue_lag` or `dropped`; sending consumes one
/// reserved permit and increments `queue_lag` strictly before handing the record to the worker.
pub struct StrictReservation {
    permits: Vec<mpsc::OwnedPermit<SinkRecord>>,
    metrics: Arc<SinkMetrics>,
}

impl StrictReservation {
    /// Consumes one pre-reserved permit to send `record` without any possibility of `QueueFull`
    /// or post-commit drop. Returns `Err(record)` if all reserved permits were already used.
    pub fn try_send(&mut self, record: SinkRecord) -> Result<(), SinkRecord> {
        match self.permits.pop() {
            Some(permit) => {
                self.metrics.record_enqueued();
                permit.send(record);
                Ok(())
            }
            None => Err(record),
        }
    }
}

/// Guard owning the live `CommitEventBus` -> [`AsyncSink`] subscriber bridge (`#870`).
pub struct EventBusSinkHandle {
    sink: Arc<AsyncSink>,
    stop: Arc<AtomicBool>,
    bridge: parking_lot::Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl EventBusSinkHandle {
    pub fn sink(&self) -> &Arc<AsyncSink> {
        &self.sink
    }

    /// Drains any pending `CommitEvent`s from the subscriber bridge and flushes the async sink
    /// within `timeout`.
    pub async fn shutdown(&self, timeout: Duration) -> bool {
        self.stop.store(true, Ordering::Release);
        let join = self.bridge.lock().take();
        if let Some(join) = join {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = join.join();
            })
            .await;
        }
        self.sink.shutdown(timeout).await
    }
}

impl Drop for EventBusSinkHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

/// Starts `validated` as an [`AsyncSink`] and attaches a non-blocking FIFO bridge from
/// `subscriber` (`S3ServiceState::subscribe_events`) into the sink (`#870`).
pub fn attach_commit_subscriber(
    validated: ValidatedSinkConfig,
    subscriber: CommitSubscriber,
    metrics: Arc<SinkMetrics>,
    clock: Arc<dyn Clock>,
) -> Result<EventBusSinkHandle, String> {
    let sink = AsyncSink::start(validated, metrics, clock)?;
    let stop = Arc::new(AtomicBool::new(false));
    let stop_c = Arc::clone(&stop);
    let sink_c = Arc::clone(&sink);

    let bridge = std::thread::Builder::new()
        .name("awanfs-event-sink".to_string())
        .spawn(move || {
            loop {
                if stop_c.load(Ordering::Acquire) {
                    // Drain all remaining buffered events before exiting.
                    while let Ok(ev) = subscriber.try_recv() {
                        let _ = sink_c.emit_serializable(&ev, "commit-event", None);
                    }
                    break;
                }
                match subscriber.recv_timeout(Duration::from_millis(50)) {
                    Ok(ev) => {
                        let _ = sink_c.emit_serializable(&ev, "commit-event", None);
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
        })
        .map_err(|e| format!("failed to spawn event-sink bridge thread: {}", e))?;

    Ok(EventBusSinkHandle {
        sink,
        stop,
        bridge: parking_lot::Mutex::new(Some(bridge)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::ManualClock;

    #[test]
    fn sink_target_parses_all_supported_schemes_and_rejects_invalid() {
        assert_eq!(
            SinkTarget::parse("file:///tmp/events.ndjson").unwrap(),
            SinkTarget::NdjsonFile {
                path: PathBuf::from("/tmp/events.ndjson")
            }
        );
        assert_eq!(
            SinkTarget::parse("file:./events.ndjson").unwrap(),
            SinkTarget::NdjsonFile {
                path: PathBuf::from("./events.ndjson")
            }
        );
        assert_eq!(
            parse_file_uri_rest("/C:/logs/events.ndjson", true, "--event-sink").unwrap(),
            PathBuf::from("C:/logs/events.ndjson")
        );
        assert_eq!(
            parse_file_uri_rest("localhost/tmp/events.ndjson", false, "--event-sink").unwrap(),
            PathBuf::from("/tmp/events.ndjson")
        );
        let remote_file_err = SinkTarget::parse("file://evil.example/etc/passwd").unwrap_err();
        assert!(
            remote_file_err.contains("remote host"),
            "unexpected error: {}",
            remote_file_err
        );

        let hook = SinkTarget::parse("https://collector.example.com:8443/v1/events?fmt=ndjson").unwrap();
        assert!(matches!(
            hook,
            SinkTarget::Webhook {
                scheme: WebhookScheme::Https,
                port: 8443,
                ..
            }
        ));

        let sys = SinkTarget::parse("syslog+tls://siem.example.internal").unwrap();
        assert_eq!(
            sys,
            SinkTarget::SyslogTls {
                host: "siem.example.internal".to_string(),
                port: 6514,
                authority: "siem.example.internal:6514".to_string(),
            }
        );

        let sys_v6 = SinkTarget::parse("syslog+tls://[::1]:16514").unwrap();
        assert_eq!(
            sys_v6,
            SinkTarget::SyslogTls {
                host: "::1".to_string(),
                port: 16514,
                authority: "[::1]:16514".to_string(),
            }
        );

        let bad_scheme = SinkTarget::parse("gopher://127.0.0.1:70/x").unwrap_err();
        assert!(bad_scheme.contains("unsupported --event-sink scheme"), "{}", bad_scheme);

        let userinfo = SinkTarget::parse("https://user:pass@127.0.0.1:8443/hook").unwrap_err();
        assert!(userinfo.contains("userinfo"), "{}", userinfo);

        let crlf = SinkTarget::parse("http://127.0.0.1:8080/hook\r\nX-Evil: 1").unwrap_err();
        assert!(crlf.contains("control characters"), "{}", crlf);
    }

    #[test]
    fn anti_ssrf_blocks_metadata_link_local_unspecified_and_mapped_v6() {
        for blocked in [
            "169.254.169.254",
            "169.254.0.1",
            "0.0.0.0",
            "0.0.0.1",
            "0.255.255.255",
            "255.255.255.255",
            "224.0.0.1",
            "100.100.100.200",
            "::",
            "fe80::1",
            "ff02::1",
            "::ffff:169.254.169.254",
            "::ffff:0.0.0.0",
            "::ffff:0.0.0.1",
            "64:ff9b::169.254.169.254",
            "64:ff9b::0.0.0.1",
            "64:ff9b::100.100.100.200",
            "fd00:ec2::254",
        ] {
            let ip: IpAddr = blocked.parse().unwrap();
            assert!(is_blocked_ssrf_ip(ip), "expected SSRF block for {}", blocked);
        }
        for allowed in [
            "127.0.0.1",
            "::1",
            "10.0.0.5",
            "192.168.1.10",
            "93.184.216.34",
            "64:ff9b::93.184.216.34",
        ] {
            let ip: IpAddr = allowed.parse().unwrap();
            assert!(!is_blocked_ssrf_ip(ip), "expected allowed IP {}", allowed);
        }
        let meta_err = validate_sink_host("metadata.google.internal.", "--event-sink").unwrap_err();
        assert!(meta_err.contains("anti-SSRF"), "{}", meta_err);
    }

    #[test]
    fn static_and_runtime_secret_redaction_strips_auth_sigv4_and_ssec_keys() {
        let mut val = serde_json::json!({
            "bucket": "my-bucket",
            "key": "docs/my-signature-report.pdf",
            "authorization": "AWS4-HMAC-SHA256 Credential=AKIA/20261225/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=deadbeef1234",
            "x-amz-server-side-encryption-customer-key": "QkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkI=",
            "x-amz-server-side-encryption-customer-key-md5": "hash-md5-ok",
            "X-Amz-Signature": "presigned-sig-secret",
            "nested": {
                "uri": "/bkt/obj?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=abc123def&X-Amz-Security-Token=tok999&foo=bar",
                "raw_hdr": "Authorization: Bearer supersecretjwt;semicolon_tail_secret\nX-Amz-Security-Token: part1;part2_secret\nx-amz-server-side-encryption-customer-key: SECRETKEYBASE64"
            }
        });
        redact_json_value(&mut val);
        let out = serde_json::to_string(&val).unwrap();
        assert!(!out.contains("deadbeef1234"), "Authorization signature leaked: {}", out);
        assert!(!out.contains("QkJCQkJC"), "SSE-C key leaked: {}", out);
        assert!(!out.contains("presigned-sig-secret"), "X-Amz-Signature leaked: {}", out);
        assert!(!out.contains("abc123def"), "query X-Amz-Signature leaked: {}", out);
        assert!(!out.contains("tok999"), "query X-Amz-Security-Token leaked: {}", out);
        assert!(!out.contains("supersecretjwt"), "Bearer token leaked: {}", out);
        assert!(!out.contains("semicolon_tail_secret"), "semicolon tail in Authorization leaked: {}", out);
        assert!(!out.contains("part1"), "X-Amz-Security-Token header part1 leaked: {}", out);
        assert!(!out.contains("part2_secret"), "X-Amz-Security-Token header semicolon tail leaked: {}", out);
        assert!(!out.contains("SECRETKEYBASE64"), "inline SSE-C key leaked: {}", out);
        // Non-secret S3 fields remain intact.
        assert_eq!(val["bucket"], "my-bucket");
        assert_eq!(val["key"], "docs/my-signature-report.pdf");
        assert_eq!(val["x-amz-server-side-encryption-customer-key-md5"], "hash-md5-ok");
    }

    #[test]
    fn hmac_sha256_matches_known_rfc4231_vector() {
        // RFC 4231 Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
        let hex = compute_hmac_sha256_hex(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn rfc5424_syslog_formatting_and_octet_counting() {
        let msg = format_rfc5424_syslog(
            134,
            1_735_149_600_123_456_000,
            "node-01",
            "awanfs",
            4242,
            "commit-event",
            None,
            "{\"seq\":1,\"kind\":\"Put\"}",
        );
        assert!(msg.starts_with("<134>1 2024-12-25T18:00:00.123456Z node-01 awanfs 4242 commit-event - "));
        assert!(msg.ends_with("{\"seq\":1,\"kind\":\"Put\"}"));
        let framed = frame_rfc5425_octet_counted(&msg);
        let prefix = format!("{} ", msg.len());
        assert!(framed.starts_with(prefix.as_bytes()));
        assert_eq!(&framed[prefix.len()..], msg.as_bytes());
    }

    #[tokio::test]
    async fn strict_fail_closed_mode_rejects_when_bounded_queue_is_full() {
        // Bind a stalled listener so the single queued delivery stays in-flight and fills the queue.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _accept = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = listener.accept().await {
                held.push(s);
            }
        });

        let target = SinkTarget::parse(&format!("http://{}/audit", addr)).unwrap();
        let mut cfg = SinkConfig::new("security_audit", "--security-audit-sink", target);
        cfg.queue_capacity = 2;
        cfg.delivery_mode = DeliveryMode::StrictFailClosed;
        let validated = cfg.validate(Profile::Default).unwrap();
        let metrics = Arc::new(SinkMetrics::new());
        let clock = Arc::new(ManualClock::new(1_700_000_000_000_000_000));
        let sink = AsyncSink::start(validated, Arc::clone(&metrics), clock).unwrap();

        // Fill in-flight slot + 2 queue slots; further emits must fail closed with QueueFull.
        let mut saw_queue_full = false;
        for i in 0..10 {
            let res = sink.emit_serializable(&serde_json::json!({"n": i}), "security-audit", Some(84));
            if res == Err(SinkEmitError::QueueFull) {
                saw_queue_full = true;
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(saw_queue_full, "strict mode must return SinkEmitError::QueueFull when saturated");
        assert!(metrics.dropped() >= 1);
        let _ = sink.shutdown(Duration::from_millis(50)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn strict_fail_closed_mode_degrades_then_recovers_when_collector_returns() {
        use hyper::service::service_fn;
        use hyper_util::rt::TokioExecutor;

        let healthy = Arc::new(AtomicBool::new(false));
        let received = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let h_srv = Arc::clone(&healthy);
        let r_srv = Arc::clone(&received);
        let srv_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let h = Arc::clone(&h_srv);
                let r = Arc::clone(&r_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                        let h = Arc::clone(&h);
                        let r = Arc::clone(&r);
                        async move {
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            if h.load(Ordering::Acquire) {
                                r.lock().push(String::from_utf8_lossy(&body).into_owned());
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
                                        .body(Full::new(Bytes::from_static(b"down")))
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

        let target = SinkTarget::parse(&format!("http://{}/audit", addr)).unwrap();
        let mut cfg = SinkConfig::new("security_audit", "--security-audit-sink", target);
        cfg.queue_capacity = 8;
        cfg.delivery_mode = DeliveryMode::StrictFailClosed;
        let validated = cfg.validate(Profile::Default).unwrap();
        let metrics = Arc::new(SinkMetrics::new());
        let clock = Arc::new(ManualClock::new(1_700_000_000_000_000_000));
        let sink = AsyncSink::start(validated, Arc::clone(&metrics), clock).unwrap();

        // 1. Emit while collector returns 500 -> transitions to degraded; subsequent emits fail closed.
        assert_eq!(
            sink.emit_serializable(&serde_json::json!({"event": "first"}), "security-audit", Some(84)),
            Ok(())
        );
        for _ in 0..100 {
            if sink.is_degraded() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(sink.is_degraded(), "sink must mark degraded after failed delivery");
        assert_eq!(
            sink.emit_serializable(&serde_json::json!({"event": "second"}), "security-audit", Some(84)),
            Err(SinkEmitError::DeliveryDegraded)
        );

        // 2. Collector comes back online -> worker retries "first" and automatically clears degraded.
        healthy.store(true, Ordering::Release);
        for _ in 0..100 {
            if !sink.is_degraded() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(!sink.is_degraded(), "sink must recover once collector returns");
        assert_eq!(metrics.delivered(), 1);

        // 3. New emits succeed cleanly after recovery.
        assert_eq!(
            sink.emit_serializable(&serde_json::json!({"event": "third"}), "security-audit", Some(84)),
            Ok(())
        );
        assert!(sink.shutdown(Duration::from_secs(3)).await);
        assert_eq!(metrics.delivered(), 2);
        assert_eq!(metrics.queue_lag(), 0);
        let got = received.lock().clone();
        assert_eq!(got.len(), 2);
        assert!(got[0].contains("\"first\""));
        assert!(got[1].contains("\"third\""));
        srv_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queue_lag_never_drifts_under_concurrent_emit_and_drain() {
        let dir = std::env::temp_dir().join(format!(
            "awanfs_sink_lag_race_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("lag.ndjson");
        let target = SinkTarget::NdjsonFile { path: path.clone() };
        let mut cfg = SinkConfig::new("event", "--event-sink", target);
        cfg.queue_capacity = 512;
        let validated = cfg.validate(Profile::Default).unwrap();
        let metrics = Arc::new(SinkMetrics::new());
        let clock = Arc::new(ManualClock::new(1_700_000_000_000_000_000));
        let sink = AsyncSink::start(validated, Arc::clone(&metrics), clock).unwrap();

        let total = 200u64;
        let mut tasks = Vec::new();
        for t in 0..4u64 {
            let s = Arc::clone(&sink);
            tasks.push(tokio::spawn(async move {
                for i in 0..(total / 4) {
                    s.emit_serializable(&serde_json::json!({"t": t, "i": i}), "commit-event", None)
                        .expect("queue has room");
                    if i % 5 == 0 {
                        tokio::task::yield_now().await;
                    }
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert!(sink.shutdown(Duration::from_secs(5)).await);
        assert_eq!(metrics.delivered(), total);
        assert_eq!(metrics.dropped(), 0);
        assert_eq!(metrics.queue_lag(), 0, "queue_lag must return to exact 0 after drain");
        assert!(metrics.queue_lag_high_water() <= 512);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webhook_response_drain_caps_oversized_response_body() {
        use hyper::service::service_fn;
        use hyper_util::rt::TokioExecutor;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_task = tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| async move {
                    let _ = req.into_body().collect().await;
                    // Return a 2 MiB body (32x larger than MAX_WEBHOOK_RESPONSE_BYTES = 64 KiB).
                    let big = Bytes::from(vec![b'X'; 2 * 1024 * 1024]);
                    Ok::<_, std::convert::Infallible>(
                        hyper::Response::builder()
                            .status(hyper::StatusCode::OK)
                            .body(Full::new(big))
                            .unwrap(),
                    )
                });
                let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            }
        });

        let target = SinkTarget::parse(&format!("http://{}/big", addr)).unwrap();
        let cfg = SinkConfig::new("event", "--event-sink", target);
        let validated = cfg.validate(Profile::Default).unwrap();
        let metrics = Arc::new(SinkMetrics::new());
        let clock = Arc::new(ManualClock::new(1_700_000_000_000_000_000));
        let sink = AsyncSink::start(validated, Arc::clone(&metrics), clock).unwrap();

        assert_eq!(
            sink.emit_serializable(&serde_json::json!({"ok": true}), "commit-event", None),
            Ok(())
        );
        assert!(sink.shutdown(Duration::from_secs(5)).await);
        assert_eq!(metrics.delivered(), 1);
        assert_eq!(metrics.errors(), 0);
        assert_eq!(metrics.queue_lag(), 0);
        srv_task.abort();
    }

    #[test]
    fn ndjson_file_scheme_secret_registry_and_secret_file_permissions() {
        let parsed = SinkTarget::parse_with_flag(
            "ndjson+file:///tmp/awanfs-audit-test.ndjson",
            "--security-audit-sink",
        )
        .unwrap();
        assert!(
            matches!(parsed, SinkTarget::NdjsonFile { ref path } if path == Path::new("/tmp/awanfs-audit-test.ndjson")),
            "unexpected parsed target: {:?}",
            parsed
        );

        let reg = SecretRegistry::new();
        let raw_b64 = "Qk+J/QkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQk=";
        reg.register(raw_b64);
        assert!(
            !format!("{:?}", reg).contains(raw_b64),
            "SecretRegistry Debug must redact secret"
        );
        let lower_enc = raw_b64
            .replace('+', "%2b")
            .replace('/', "%2f")
            .replace('=', "%3d");
        let extra_raw = "Extra+Secret/Token901=";
        let extra_lower = "Extra%2bSecret%2fToken901%3d";
        let scrubbed = reg.redact_str(
            &format!("path/{}/{}/extra/{}/{}", raw_b64, lower_enc, extra_raw, extra_lower),
            &[extra_raw],
        );
        assert!(!scrubbed.contains(raw_b64), "raw registered secret leaked: {}", scrubbed);
        assert!(!scrubbed.contains(&lower_enc), "lowercase percent-encoded registered secret leaked: {}", scrubbed);
        assert!(!scrubbed.contains(extra_raw), "extra secret leaked: {}", scrubbed);
        assert!(!scrubbed.contains(extra_lower), "lowercase percent-encoded extra secret leaked: {}", scrubbed);

        let dir = std::env::temp_dir().join(format!(
            "awanfs_sink_secfile_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let ok_path = dir.join("ok.secret");
        std::fs::write(&ok_path, "  my-webhook-hmac-secret-901\r\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&ok_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let loaded = load_secret_file(&ok_path, "--security-audit-webhook-secret-file").unwrap();
        assert_eq!(loaded.as_bytes(), b"  my-webhook-hmac-secret-901");

        let empty_path = dir.join("empty.secret");
        std::fs::write(&empty_path, "   \n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&empty_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let empty_err =
            load_secret_file(&empty_path, "--security-audit-webhook-secret-file").unwrap_err();
        assert!(empty_err.contains("must not be empty"), "{}", empty_err);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let open_path = dir.join("open.secret");
            std::fs::write(&open_path, "too-permissive-secret\n").unwrap();
            std::fs::set_permissions(&open_path, std::fs::Permissions::from_mode(0o644)).unwrap();
            let perm_err =
                load_secret_file(&open_path, "--security-audit-webhook-secret-file").unwrap_err();
            assert!(perm_err.contains("chmod 600"), "{}", perm_err);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
