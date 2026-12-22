//! Centralized DNS-rebinding `Host`/`Origin` allowlist (`hostcheck`), `Cache-Control: no-store`,
//! strict ASCII-only `Upgrade` validation, and canonical single-form bounded-TTL capability tokens.

use hyper::header::{HeaderName, HeaderValue, AUTHORIZATION, CACHE_CONTROL, CONNECTION, HOST, ORIGIN, UPGRADE};
use hyper::{HeaderMap, Method, Response};
use parking_lot::Mutex;
use ring::hmac::{self, HMAC_SHA256};
use std::collections::HashSet;
use std::net::IpAddr;

/// Maximum distinct refused host/origin strings recorded in logs to prevent log flooding.
pub const MAX_LOGGED_REFUSED_HOSTS: usize = 64;

/// Strict no-store cache directive for admin, health, metrics, scrub, and internal RPC responses.
pub const NO_STORE_CACHE_CONTROL: &str = "no-store, no-cache, must-revalidate, max-age=0";

/// Opaque failure code returned by [`ScopedCapability::verify`] across every invalid/expired
/// token failure mode so callers cannot distinguish expiry, version, or signature errors.
pub const OPAQUE_CAPABILITY_ERROR: &str = "unauthorized";

/// Canonical version prefix for bounded-TTL single-target capability tokens.
pub const CAPABILITY_VERSION: &str = "v1";

/// Reason a request failed [`HostCheck`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostRefusal {
    MissingHost,
    MultipleHosts,
    AuthorityHostMismatch,
    DisallowedHost(String),
    MultipleOrigins,
    DisallowedOrigin(String),
}

impl HostRefusal {
    pub fn label(&self) -> &'static str {
        match self {
            Self::MissingHost => "missing Host header",
            Self::MultipleHosts => "multiple Host headers",
            Self::AuthorityHostMismatch => "Host header does not match :authority",
            Self::DisallowedHost(_) => "disallowed Host header",
            Self::MultipleOrigins => "multiple Origin headers",
            Self::DisallowedOrigin(_) => "disallowed Origin header",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum HostPattern {
    Exact(String),
    /// Leading wildcard `*.example.com` matching subdomains only (`a.example.com`),
    /// never bare `example.com`.
    SubdomainOf(String),
}

impl HostPattern {
    fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim().to_ascii_lowercase();
        if trimmed.is_empty() || trimmed.contains('/') || trimmed.contains('@') || trimmed.chars().any(|c| c.is_whitespace()) {
            return None;
        }
        if let Some(suffix) = trimmed.strip_prefix("*.") {
            if suffix.is_empty() || suffix.starts_with('.') || suffix.ends_with('.') || suffix.contains('*') {
                return None;
            }
            Some(Self::SubdomainOf(format!(".{suffix}")))
        } else if trimmed.contains('*') {
            None
        } else {
            Some(Self::Exact(trimmed))
        }
    }

    fn matches(&self, host_lower: &str) -> bool {
        match self {
            Self::Exact(exact) => host_lower == exact,
            Self::SubdomainOf(dot_suffix) => {
                if let Some(prefix) = host_lower.strip_suffix(dot_suffix.as_str()) {
                    !prefix.is_empty() && !prefix.starts_with('.') && !prefix.ends_with('.')
                } else {
                    false
                }
            }
        }
    }
}

/// Centralized DNS-rebinding `Host`/`:authority` + `Origin` allowlist with bounded refusal logging.
pub struct HostCheck {
    extra_patterns: Vec<HostPattern>,
    refusal_log: Mutex<RefusalLog>,
}

#[derive(Default)]
struct RefusalLog {
    seen: HashSet<String>,
    overflow_logged: bool,
    total_refusals: u64,
}

impl Default for HostCheck {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for HostCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostCheck")
            .field("extra_patterns", &self.extra_patterns)
            .finish()
    }
}

impl HostCheck {
    /// Default allowlist: literal IPv4/IPv6 addresses, `localhost`, and `*.localhost`.
    pub fn new() -> Self {
        Self {
            extra_patterns: Vec::new(),
            refusal_log: Mutex::new(RefusalLog::default()),
        }
    }

    /// Allowlist adding explicit exact hosts (`admin.internal`) and leading wildcards
    /// (`*.internal.example`, matching subdomains only). Invalid patterns are ignored.
    pub fn with_allowed_hosts<I, S>(patterns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let extra_patterns = patterns
            .into_iter()
            .filter_map(|p| HostPattern::parse(p.as_ref()))
            .collect();
        Self {
            extra_patterns,
            refusal_log: Mutex::new(RefusalLog::default()),
        }
    }

    /// Build a [`HostCheck`] reading optional comma-separated allowlist entries from
    /// `AWANFS_ADMIN_ALLOWED_HOSTS` (for example `awanfs` in Docker Compose or
    /// `*.awanfs.svc.cluster.local` in Kubernetes). Defaults to loopback/IP/`localhost` only.
    pub fn from_env() -> Self {
        match std::env::var("AWANFS_ADMIN_ALLOWED_HOSTS") {
            Ok(val) if !val.trim().is_empty() => Self::with_allowed_hosts(
                val.split(',').map(str::trim).filter(|s| !s.is_empty()),
            ),
            _ => Self::new(),
        }
    }

    /// Number of distinct refused host/origin strings currently retained (capped at [`MAX_LOGGED_REFUSED_HOSTS`]).
    pub fn logged_refused_count(&self) -> usize {
        self.refusal_log.lock().seen.len()
    }

    /// Total refusals observed by this guard.
    pub fn total_refusals(&self) -> u64 {
        self.refusal_log.lock().total_refusals
    }

    /// Validates a bare host or `host:port` value against the allowlist.
    pub fn is_host_allowed(&self, raw_host_port: &str) -> bool {
        let Some(host) = extract_host_only(raw_host_port) else {
            return false;
        };
        if host.parse::<IpAddr>().is_ok() {
            return true;
        }
        let lower = host.to_ascii_lowercase();
        if lower == "localhost" {
            return true;
        }
        if let Some(sub) = lower.strip_suffix(".localhost") {
            if !sub.is_empty() && !sub.starts_with('.') && !sub.ends_with('.') && !sub.contains("..") {
                return true;
            }
            return false;
        }
        self.extra_patterns.iter().any(|pat| pat.matches(&lower))
    }

    /// Validates an `Origin` header's `host[:port]` authority against loopback, `localhost`,
    /// `*.localhost`, explicit `extra_patterns`, or exact same-host match with the validated
    /// request `Host`. Arbitrary public IP literals are always rejected to prevent cross-origin
    /// browser fetches from public IP websites against loopback admin/RPC endpoints.
    fn is_origin_allowed(&self, raw_origin_host_port: &str, request_host_port: &str) -> bool {
        let Some(origin_host) = extract_origin_host_only(raw_origin_host_port) else {
            return false;
        };
        if let Some(req_host) = extract_host_only(request_host_port) {
            if origin_host.eq_ignore_ascii_case(req_host) {
                return true;
            }
            if let (Ok(o_ip), Ok(r_ip)) = (origin_host.parse::<IpAddr>(), req_host.parse::<IpAddr>()) {
                if o_ip == r_ip {
                    return true;
                }
            }
        }
        if let Ok(ip) = origin_host.parse::<IpAddr>() {
            return ip.is_loopback();
        }
        let lower = origin_host.to_ascii_lowercase();
        if lower == "localhost" {
            return true;
        }
        if let Some(sub) = lower.strip_suffix(".localhost") {
            return !sub.is_empty() && !sub.starts_with('.') && !sub.ends_with('.') && !sub.contains("..");
        }
        self.extra_patterns.iter().any(|pat| pat.matches(&lower))
    }

    /// Validates `Host`/`:authority` and optional `Origin` headers on an HTTP/1.x or HTTP/2 request.
    pub fn check_request(
        &self,
        headers: &HeaderMap,
        authority: Option<&str>,
    ) -> Result<(), HostRefusal> {
        let mut host_iter = headers.get_all(HOST).iter();
        let first_host = host_iter.next();
        if host_iter.next().is_some() {
            self.record_refusal("<multiple-host-headers>");
            return Err(HostRefusal::MultipleHosts);
        }
        let host_str = match first_host {
            Some(v) => match v.to_str() {
                Ok(s) => Some(s),
                Err(_) => {
                    self.record_refusal("<non-utf8-host>");
                    return Err(HostRefusal::DisallowedHost("<non-utf8-host>".to_string()));
                }
            },
            None => None,
        };

        let effective_host = match (host_str, authority) {
            (Some(h), Some(a)) => {
                if !h.eq_ignore_ascii_case(a) {
                    self.record_refusal(&format!("mismatch:{h}|{a}"));
                    return Err(HostRefusal::AuthorityHostMismatch);
                }
                h
            }
            (Some(h), None) => h,
            (None, Some(a)) => a,
            (None, None) => {
                self.record_refusal("<missing-host>");
                return Err(HostRefusal::MissingHost);
            }
        };

        if !self.is_host_allowed(effective_host) {
            self.record_refusal(effective_host);
            return Err(HostRefusal::DisallowedHost(effective_host.to_string()));
        }

        let mut origin_iter = headers.get_all(ORIGIN).iter();
        if let Some(first_origin) = origin_iter.next() {
            if origin_iter.next().is_some() {
                self.record_refusal("<multiple-origin-headers>");
                return Err(HostRefusal::MultipleOrigins);
            }
            let Ok(origin_str) = first_origin.to_str() else {
                self.record_refusal("<non-utf8-origin>");
                return Err(HostRefusal::DisallowedOrigin("<non-utf8-origin>".to_string()));
            };
            let Some(origin_host_port) = extract_origin_host_port(origin_str) else {
                self.record_refusal(origin_str);
                return Err(HostRefusal::DisallowedOrigin(origin_str.to_string()));
            };
            if !self.is_origin_allowed(origin_host_port, effective_host) {
                self.record_refusal(origin_str);
                return Err(HostRefusal::DisallowedOrigin(origin_str.to_string()));
            }
        }
        Ok(())
    }

    fn record_refusal(&self, raw: &str) {
        let mut log = self.refusal_log.lock();
        log.total_refusals = log.total_refusals.saturating_add(1);
        let key: String = raw.chars().take(128).collect();
        if log.seen.contains(&key) {
            return;
        }
        if log.seen.len() < MAX_LOGGED_REFUSED_HOSTS {
            log.seen.insert(key.clone());
            tracing::warn!(host_or_origin = %key, "hostcheck refused request (DNS-rebinding/Origin guard)");
        } else if !log.overflow_logged {
            log.overflow_logged = true;
            tracing::warn!(
                max_logged = MAX_LOGGED_REFUSED_HOSTS,
                "hostcheck refused-host log cap reached; suppressing additional distinct entries"
            );
        }
    }
}

/// Extracts the bare host (unbracketed for IPv6) from `host` or `host:port`, rejecting
/// whitespace, userinfo (`@`), paths (`/`), query/fragment, or non-numeric ports.
fn extract_host_only(raw: &str) -> Option<&str> {
    if raw.is_empty() || !raw.is_ascii() {
        return None;
    }
    if raw.bytes().any(|b| b <= b' ' || b == b'/' || b == b'@' || b == b'?' || b == b'#' || b == b'\\') {
        return None;
    }
    if let Some(after_open) = raw.strip_prefix('[') {
        let close = after_open.find(']')?;
        let ipv6 = &after_open[..close];
        let rest = &after_open[close + 1..];
        if !rest.is_empty() {
            let port = rest.strip_prefix(':')?;
            validate_port(port)?;
        }
        if ipv6.parse::<std::net::Ipv6Addr>().is_ok() {
            Some(ipv6)
        } else {
            None
        }
    } else if raw.matches(':').count() > 1 {
        // Bare IPv6 literal without port.
        if raw.parse::<std::net::Ipv6Addr>().is_ok() {
            Some(raw)
        } else {
            None
        }
    } else if let Some((host, port)) = raw.split_once(':') {
        if host.is_empty() {
            return None;
        }
        validate_port(port)?;
        Some(host)
    } else {
        Some(raw)
    }
}

/// Strict RFC 3986 host extractor for `Origin` authorities: requires bracketed IPv6 (`[::1]`),
/// rejecting unbracketed IPv6 literals like `http://::1`.
fn extract_origin_host_only(raw: &str) -> Option<&str> {
    if raw.is_empty() || !raw.is_ascii() {
        return None;
    }
    if raw.bytes().any(|b| b <= b' ' || b == b'/' || b == b'@' || b == b'?' || b == b'#' || b == b'\\') {
        return None;
    }
    if let Some(after_open) = raw.strip_prefix('[') {
        let close = after_open.find(']')?;
        let ipv6 = &after_open[..close];
        let rest = &after_open[close + 1..];
        if !rest.is_empty() {
            let port = rest.strip_prefix(':')?;
            validate_port(port)?;
        }
        ipv6.parse::<std::net::Ipv6Addr>().ok().map(|_| ipv6)
    } else if raw.matches(':').count() > 1 {
        // RFC 3986 forbids unbracketed IPv6 in URI authority (`Origin`).
        None
    } else if let Some((host, port)) = raw.split_once(':') {
        if host.is_empty() {
            return None;
        }
        validate_port(port)?;
        Some(host)
    } else {
        Some(raw)
    }
}

fn validate_port(port: &str) -> Option<u16> {
    if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    port.parse::<u16>().ok().filter(|&p| p > 0)
}

fn extract_origin_host_port(origin: &str) -> Option<&str> {
    let rest = origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"))?;
    if rest.is_empty() || rest.contains('/') || rest.contains('@') || rest.contains('?') || rest.contains('#') {
        return None;
    }
    Some(rest)
}

/// Attaches `Cache-Control: no-store, no-cache, must-revalidate, max-age=0` to a response.
pub fn with_no_store<B>(mut resp: Response<B>) -> Response<B> {
    resp.headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static(NO_STORE_CACHE_CONTROL));
    resp
}

/// Failure reason for HTTP `Upgrade` header validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpgradeRefusal {
    /// Server does not support HTTP protocol upgrades (WebSocket / h2c / etc.).
    UpgradeNotSupported,
    /// Non-ASCII characters (for example `U+212A` Kelvin sign or `U+00A0` NBSP) or invalid syntax.
    NonAsciiOrInvalidSyntax,
    /// Multiple `Upgrade` headers or comma-separated multi-protocol values (`foo, websocket`, `websocket, h2c`).
    AmbiguousMultipleUpgrade,
    /// Method must be `GET` for WebSocket upgrades.
    InvalidMethod,
    /// Missing `Connection: upgrade` token.
    MissingConnectionUpgrade,
}

fn trim_http_ows(bytes: &[u8]) -> &[u8] {
    let mut start = 0;
    let mut end = bytes.len();
    while start < end && matches!(bytes[start], b' ' | b'\t') {
        start += 1;
    }
    while end > start && matches!(bytes[end - 1], b' ' | b'\t') {
        end -= 1;
    }
    &bytes[start..end]
}

fn connection_has_ascii_upgrade(headers: &HeaderMap) -> Result<bool, UpgradeRefusal> {
    for val in headers.get_all(CONNECTION) {
        let bytes = val.as_bytes();
        if !bytes.is_ascii() {
            return Err(UpgradeRefusal::NonAsciiOrInvalidSyntax);
        }
        for tok in bytes.split(|&b| b == b',') {
            if trim_http_ows(tok).eq_ignore_ascii_case(b"upgrade") {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Strictly validates an HTTP/1.1 WebSocket upgrade request:
/// - Method must be `GET`.
/// - `Connection` header token list must contain ASCII `upgrade`.
/// - Exactly ONE `Upgrade` header must be present, strictly ASCII (rejecting `U+212A` Kelvin sign
///   and `U+00A0` NBSP), single-token (rejecting `foo, websocket` or `websocket, h2c`), and
///   ASCII-case-folding to `"websocket"`.
///
/// Returns `Ok(false)` when neither `Upgrade` nor `Connection: upgrade` is present.
pub fn parse_strict_ascii_websocket_upgrade(
    method: &Method,
    headers: &HeaderMap,
) -> Result<bool, UpgradeRefusal> {
    let upgrade_values: Vec<&HeaderValue> = headers.get_all(UPGRADE).iter().collect();
    let has_conn_upgrade = connection_has_ascii_upgrade(headers)?;

    if upgrade_values.is_empty() && !has_conn_upgrade {
        return Ok(false);
    }
    if upgrade_values.len() > 1 {
        return Err(UpgradeRefusal::AmbiguousMultipleUpgrade);
    }
    let Some(upg) = upgrade_values.first() else {
        return Err(UpgradeRefusal::NonAsciiOrInvalidSyntax);
    };
    let raw = upg.as_bytes();
    if !raw.is_ascii() {
        return Err(UpgradeRefusal::NonAsciiOrInvalidSyntax);
    }
    if raw.contains(&b',') {
        return Err(UpgradeRefusal::AmbiguousMultipleUpgrade);
    }
    let trimmed = trim_http_ows(raw);
    if !trimmed.eq_ignore_ascii_case(b"websocket") {
        return Err(UpgradeRefusal::UpgradeNotSupported);
    }
    if method != Method::GET {
        return Err(UpgradeRefusal::InvalidMethod);
    }
    if !has_conn_upgrade {
        return Err(UpgradeRefusal::MissingConnectionUpgrade);
    }
    Ok(true)
}

/// Rejects malformed, non-ASCII, stacked, or non-`h2c` HTTP `Upgrade` headers on servers that
/// expose zero WebSocket/upgrade routes, blocking proxy-vs-backend upgrade downgrade attacks while
/// safely ignoring benign RFC 7540 opportunistic `Upgrade: h2c` hints (sent by default by Java's
/// `java.net.http.HttpClient` and `curl --http2`) since HTTP/1.1 `serve_connection` never upgrades.
pub fn reject_upgrade_headers(headers: &HeaderMap) -> Result<(), UpgradeRefusal> {
    let upgrade_values: Vec<&HeaderValue> = headers.get_all(UPGRADE).iter().collect();
    if upgrade_values.len() > 1 {
        return Err(UpgradeRefusal::AmbiguousMultipleUpgrade);
    }
    let has_conn_upgrade = connection_has_ascii_upgrade(headers)?;
    if let Some(upg) = upgrade_values.first() {
        let raw = upg.as_bytes();
        if !raw.is_ascii() {
            return Err(UpgradeRefusal::NonAsciiOrInvalidSyntax);
        }
        if raw.contains(&b',') {
            return Err(UpgradeRefusal::AmbiguousMultipleUpgrade);
        }
        if trim_http_ows(raw).eq_ignore_ascii_case(b"h2c") {
            return Ok(());
        }
        return Err(UpgradeRefusal::UpgradeNotSupported);
    }
    if has_conn_upgrade {
        return Err(UpgradeRefusal::UpgradeNotSupported);
    }
    Ok(())
}

/// Canonical single-form bounded-TTL ephemeral capability token:
/// `<ver>.<unix_exp>.<lower_hex_hmac>` bound to domain separator + scope + expiry.
#[derive(Clone)]
pub struct ScopedCapability {
    secret: String,
    scope: String,
    max_ttl_secs: u64,
}

impl std::fmt::Debug for ScopedCapability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedCapability")
            .field("scope", &self.scope)
            .field("max_ttl_secs", &self.max_ttl_secs)
            .field("secret", &"[REDACTED]")
            .finish()
    }
}

impl Drop for ScopedCapability {
    fn drop(&mut self) {
        crate::sse::zeroize_string(&mut self.secret);
    }
}

impl ScopedCapability {
    pub fn new(secret: impl Into<String>, scope: impl Into<String>, max_ttl_secs: u64) -> Self {
        Self {
            secret: secret.into(),
            scope: scope.into(),
            max_ttl_secs,
        }
    }

    fn compute_mac_hex(&self, unix_exp: u64) -> String {
        let key = hmac::Key::new(HMAC_SHA256, self.secret.as_bytes());
        let mut ctx = hmac::Context::with_key(&key);
        ctx.update(b"awanfs-scoped-cap-v1\0");
        ctx.update(self.scope.as_bytes());
        ctx.update(b"\0");
        ctx.update(unix_exp.to_string().as_bytes());
        let tag = ctx.sign();
        let mut out = String::with_capacity(64);
        for b in tag.as_ref() {
            use std::fmt::Write;
            let _ = write!(&mut out, "{b:02x}");
        }
        out
    }

    /// Maximum TTL (in seconds) permitted by this capability policy.
    pub fn max_ttl_secs(&self) -> u64 {
        self.max_ttl_secs
    }

    /// Mints a canonical capability token expiring at `now_sec + ttl_secs`.
    pub fn mint(&self, now_sec: u64, ttl_secs: u64) -> Result<String, &'static str> {
        if self.secret.is_empty() || ttl_secs == 0 || ttl_secs > self.max_ttl_secs {
            return Err(OPAQUE_CAPABILITY_ERROR);
        }
        let exp = now_sec.checked_add(ttl_secs).ok_or(OPAQUE_CAPABILITY_ERROR)?;
        let mac = self.compute_mac_hex(exp);
        Ok(format!("{CAPABILITY_VERSION}.{exp}.{mac}"))
    }

    /// Verifies a raw canonical token string in constant time, returning a single uniform opaque
    /// error on every failure mode (bad format, leading zeros, `+`, uppercase hex, expired,
    /// TTL above `max_ttl_secs`, or invalid MAC).
    pub fn verify_token(&self, raw_token: &str, now_sec: u64) -> Result<(), &'static str> {
        if self.secret.is_empty() || self.max_ttl_secs == 0 {
            return Err(OPAQUE_CAPABILITY_ERROR);
        }
        let mut parts = raw_token.split('.');
        let (Some(ver), Some(exp_str), Some(mac_hex), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(OPAQUE_CAPABILITY_ERROR);
        };
        if ver != CAPABILITY_VERSION {
            return Err(OPAQUE_CAPABILITY_ERROR);
        }
        // Canonical positive integer only: no leading zeros, no '+', no whitespace.
        if exp_str.is_empty()
            || exp_str.starts_with('0')
            || !exp_str.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(OPAQUE_CAPABILITY_ERROR);
        }
        let Ok(exp) = exp_str.parse::<u64>() else {
            return Err(OPAQUE_CAPABILITY_ERROR);
        };
        // Strict lowercase 64-hex MAC only.
        if mac_hex.len() != 64
            || !mac_hex
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(OPAQUE_CAPABILITY_ERROR);
        }
        let expected_mac = self.compute_mac_hex(exp);
        let mac_ok = crate::sse::ct_eq(mac_hex.as_bytes(), expected_mac.as_bytes());
        let ttl = exp.saturating_sub(now_sec);
        let window_ok = exp > now_sec && ttl <= self.max_ttl_secs;
        if mac_ok && window_ok {
            Ok(())
        } else {
            Err(OPAQUE_CAPABILITY_ERROR)
        }
    }

    /// Extracts and verifies a capability token from `header_name` (or `Authorization: Bearer <tok>`),
    /// rejecting stacked/multiple headers or comma-separated ambiguous credentials across BOTH
    /// `header_name` and `Authorization`.
    pub fn verify_headers(
        &self,
        headers: &HeaderMap,
        header_name: &HeaderName,
        now_sec: u64,
    ) -> Result<(), &'static str> {
        let auth_vals: Vec<&HeaderValue> = headers.get_all(AUTHORIZATION).iter().collect();
        let custom_vals: Vec<&HeaderValue> = if *header_name == AUTHORIZATION {
            Vec::new()
        } else {
            headers.get_all(header_name).iter().collect()
        };

        // Reject stacked/dual credential headers across Authorization and custom header.
        if !auth_vals.is_empty() && !custom_vals.is_empty() {
            return Err(OPAQUE_CAPABILITY_ERROR);
        }
        let (vals, is_auth) = if !custom_vals.is_empty() {
            (custom_vals, false)
        } else {
            (auth_vals, true)
        };
        if vals.len() != 1 {
            return Err(OPAQUE_CAPABILITY_ERROR);
        }
        let Ok(raw) = vals[0].to_str() else {
            return Err(OPAQUE_CAPABILITY_ERROR);
        };
        // Reject comma-separated stacked credentials in a single header line.
        if raw.contains(',') {
            return Err(OPAQUE_CAPABILITY_ERROR);
        }
        let token = if is_auth {
            raw.strip_prefix("Bearer ").ok_or(OPAQUE_CAPABILITY_ERROR)?
        } else {
            raw
        };
        self.verify_token(token, now_sec)
    }

    /// Strips capability credentials from outgoing headers before any upstream proxy forward.
    pub fn strip_upstream_credentials(headers: &mut HeaderMap, header_name: &HeaderName) {
        headers.remove(AUTHORIZATION);
        headers.remove(header_name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hostcheck_allows_loopback_ips_and_configured_wildcards() {
        let hc = HostCheck::with_allowed_hosts(["admin.internal", "*.ops.example"]);
        for ok in [
            "127.0.0.1",
            "127.0.0.1:9000",
            "[::1]:9000",
            "::1",
            "10.0.0.5:8080",
            "localhost",
            "LOCALHOST:9001",
            "sub.localhost",
            "a.b.localhost:9001",
            "admin.internal",
            "admin.internal:443",
            "dash.ops.example:8443",
            "a.b.ops.example",
        ] {
            assert!(hc.is_host_allowed(ok), "expected {ok:?} allowed");
        }
        for bad in [
            "",
            "evil.com",
            "evil.com:9000",
            "localhost.evil.com",
            ".localhost",
            "a..localhost",
            "ops.example",
            ".ops.example",
            "admin.internal.evil.com",
            "127.0.0.1:0",
            "127.0.0.1:abc",
            "localhost@evil.com",
            "localhost/path",
        ] {
            assert!(!hc.is_host_allowed(bad), "expected {bad:?} rejected");
        }
    }

    #[test]
    fn hostcheck_enforces_origin_and_bounds_refusal_log() {
        let hc = HostCheck::new();
        let mut h = HeaderMap::new();
        h.insert(HOST, HeaderValue::from_static("127.0.0.1:9000"));
        h.insert(ORIGIN, HeaderValue::from_static("http://evil.attacker"));
        assert_eq!(
            hc.check_request(&h, None),
            Err(HostRefusal::DisallowedOrigin("http://evil.attacker".to_string()))
        );

        let mut h_null = HeaderMap::new();
        h_null.insert(HOST, HeaderValue::from_static("localhost:9000"));
        h_null.insert(ORIGIN, HeaderValue::from_static("null"));
        assert_eq!(
            hc.check_request(&h_null, None),
            Err(HostRefusal::DisallowedOrigin("null".to_string()))
        );

        let mut h_ok = HeaderMap::new();
        h_ok.insert(HOST, HeaderValue::from_static("localhost:9000"));
        h_ok.insert(ORIGIN, HeaderValue::from_static("http://127.0.0.1:9000"));
        assert_eq!(hc.check_request(&h_ok, Some("localhost:9000")), Ok(()));

        // Arbitrary public IPv4/IPv6 Origin must be refused against loopback Host (F-03).
        let mut h_pub_v4 = HeaderMap::new();
        h_pub_v4.insert(HOST, HeaderValue::from_static("127.0.0.1:9000"));
        h_pub_v4.insert(ORIGIN, HeaderValue::from_static("http://203.0.113.5"));
        assert_eq!(
            hc.check_request(&h_pub_v4, None),
            Err(HostRefusal::DisallowedOrigin("http://203.0.113.5".to_string()))
        );

        let mut h_pub_v6 = HeaderMap::new();
        h_pub_v6.insert(HOST, HeaderValue::from_static("127.0.0.1:9000"));
        h_pub_v6.insert(ORIGIN, HeaderValue::from_static("http://[2001:db8::1]"));
        assert_eq!(
            hc.check_request(&h_pub_v6, None),
            Err(HostRefusal::DisallowedOrigin("http://[2001:db8::1]".to_string()))
        );

        // Unbracketed IPv6 in Origin violates RFC 3986 and must be refused.
        let mut h_unbracketed_v6 = HeaderMap::new();
        h_unbracketed_v6.insert(HOST, HeaderValue::from_static("127.0.0.1:9000"));
        h_unbracketed_v6.insert(ORIGIN, HeaderValue::from_static("http://::1"));
        assert_eq!(
            hc.check_request(&h_unbracketed_v6, None),
            Err(HostRefusal::DisallowedOrigin("http://::1".to_string()))
        );

        // Bracketed loopback IPv6 Origin is allowed.
        let mut h_loopback_v6 = HeaderMap::new();
        h_loopback_v6.insert(HOST, HeaderValue::from_static("127.0.0.1:9000"));
        h_loopback_v6.insert(ORIGIN, HeaderValue::from_static("http://[::1]:9000"));
        assert_eq!(hc.check_request(&h_loopback_v6, None), Ok(()));

        // Spam 200 distinct hostile hosts: refusal log stays capped at MAX_LOGGED_REFUSED_HOSTS (64).
        for i in 0..200 {
            let mut hostile = HeaderMap::new();
            hostile.insert(HOST, HeaderValue::from_str(&format!("rebind-{i}.attacker.test")).unwrap());
            assert_eq!(
                hc.check_request(&hostile, None),
                Err(HostRefusal::DisallowedHost(format!("rebind-{i}.attacker.test")))
            );
        }
        assert_eq!(hc.logged_refused_count(), MAX_LOGGED_REFUSED_HOSTS);
        assert!(hc.total_refusals() >= 202);
    }

    #[test]
    fn strict_ascii_upgrade_rejects_kelvin_nbsp_and_multi_value() {
        // Valid strict ASCII WebSocket upgrade passes parse_strict_ascii_websocket_upgrade
        let mut valid = HeaderMap::new();
        valid.insert(CONNECTION, HeaderValue::from_static("keep-alive, Upgrade"));
        valid.insert(UPGRADE, HeaderValue::from_static("WebSocket"));
        assert_eq!(parse_strict_ascii_websocket_upgrade(&Method::GET, &valid), Ok(true));
        // But on AwanFS (no WS routes), reject_upgrade_headers refuses it fail-closed.
        assert_eq!(reject_upgrade_headers(&valid), Err(UpgradeRefusal::UpgradeNotSupported));

        // Method POST rejected on WS upgrade parser.
        assert_eq!(
            parse_strict_ascii_websocket_upgrade(&Method::POST, &valid),
            Err(UpgradeRefusal::InvalidMethod)
        );

        // Multi-value Upgrade (`foo, websocket` / `websocket, h2c`) rejected.
        let mut multi_val = HeaderMap::new();
        multi_val.insert(CONNECTION, HeaderValue::from_static("Upgrade"));
        multi_val.insert(UPGRADE, HeaderValue::from_static("websocket, h2c"));
        assert_eq!(
            parse_strict_ascii_websocket_upgrade(&Method::GET, &multi_val),
            Err(UpgradeRefusal::AmbiguousMultipleUpgrade)
        );
        assert_eq!(reject_upgrade_headers(&multi_val), Err(UpgradeRefusal::AmbiguousMultipleUpgrade));

        // Stacked Upgrade headers rejected.
        let mut stacked = HeaderMap::new();
        stacked.insert(CONNECTION, HeaderValue::from_static("Upgrade"));
        stacked.append(UPGRADE, HeaderValue::from_static("websocket"));
        stacked.append(UPGRADE, HeaderValue::from_static("h2c"));
        assert_eq!(
            parse_strict_ascii_websocket_upgrade(&Method::GET, &stacked),
            Err(UpgradeRefusal::AmbiguousMultipleUpgrade)
        );

        // Non-ASCII U+212A Kelvin sign (`webSoc\u{212A}et` UTF-8 bytes) rejected.
        let mut kelvin = HeaderMap::new();
        kelvin.insert(CONNECTION, HeaderValue::from_static("Upgrade"));
        kelvin.insert(
            UPGRADE,
            HeaderValue::from_bytes("webSoc\u{212A}et".as_bytes()).unwrap(),
        );
        assert_eq!(
            parse_strict_ascii_websocket_upgrade(&Method::GET, &kelvin),
            Err(UpgradeRefusal::NonAsciiOrInvalidSyntax)
        );
        assert_eq!(reject_upgrade_headers(&kelvin), Err(UpgradeRefusal::NonAsciiOrInvalidSyntax));

        // Non-ASCII U+00A0 NBSP rejected.
        let mut nbsp = HeaderMap::new();
        nbsp.insert(CONNECTION, HeaderValue::from_static("Upgrade"));
        nbsp.insert(
            UPGRADE,
            HeaderValue::from_bytes("websocket\u{00A0}".as_bytes()).unwrap(),
        );
        assert_eq!(
            parse_strict_ascii_websocket_upgrade(&Method::GET, &nbsp),
            Err(UpgradeRefusal::NonAsciiOrInvalidSyntax)
        );
    }

    #[test]
    fn scoped_capability_enforces_canonical_form_ttl_and_unstacked_headers() {
        let cap = ScopedCapability::new("super-secret-key", "cluster:rpc", 300);
        let now = 1_700_000_000u64;
        let tok = cap.mint(now, 60).unwrap();
        assert_eq!(cap.verify_token(&tok, now), Ok(()));
        assert_eq!(cap.verify_token(&tok, now + 59), Ok(()));

        // Expired -> uniform opaque error
        assert_eq!(cap.verify_token(&tok, now + 60), Err(OPAQUE_CAPABILITY_ERROR));

        // TTL above max_ttl -> rejected at mint & verify
        assert_eq!(cap.mint(now, 301), Err(OPAQUE_CAPABILITY_ERROR));
        let cap_wide = ScopedCapability::new("super-secret-key", "cluster:rpc", 600);
        let too_long = cap_wide.mint(now, 400).unwrap();
        assert_eq!(cap.verify_token(&too_long, now), Err(OPAQUE_CAPABILITY_ERROR));

        // Non-canonical encodings: leading zero, '+', uppercase hex, bad version -> all same opaque error
        let parts: Vec<&str> = tok.split('.').collect();
        assert_eq!(
            cap.verify_token(&format!("v1.0{}.{}", parts[1], parts[2]), now),
            Err(OPAQUE_CAPABILITY_ERROR)
        );
        assert_eq!(
            cap.verify_token(&format!("v1.+{}.{}", parts[1], parts[2]), now),
            Err(OPAQUE_CAPABILITY_ERROR)
        );
        assert_eq!(
            cap.verify_token(&format!("v1.{}.{}", parts[1], parts[2].to_ascii_uppercase()), now),
            Err(OPAQUE_CAPABILITY_ERROR)
        );
        assert_eq!(
            cap.verify_token(&format!("v2.{}.{}", parts[1], parts[2]), now),
            Err(OPAQUE_CAPABILITY_ERROR)
        );

        // Stacked credentials rejected
        let hdr = HeaderName::from_static("x-awanfs-cluster-token");
        let mut h = HeaderMap::new();
        h.insert(hdr.clone(), HeaderValue::from_str(&tok).unwrap());
        assert_eq!(cap.verify_headers(&h, &hdr, now), Ok(()));

        // Dual custom + Authorization header -> rejected
        h.insert(AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {tok}")).unwrap());
        assert_eq!(cap.verify_headers(&h, &hdr, now), Err(OPAQUE_CAPABILITY_ERROR));

        // Comma-stacked credential -> rejected
        let mut h_comma = HeaderMap::new();
        h_comma.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {tok}, Basic Zm9vOmJhcg==")).unwrap(),
        );
        assert_eq!(cap.verify_headers(&h_comma, &hdr, now), Err(OPAQUE_CAPABILITY_ERROR));

        // Strip before upstream forward
        ScopedCapability::strip_upstream_credentials(&mut h, &hdr);
        assert!(!h.contains_key(AUTHORIZATION));
        assert!(!h.contains_key(&hdr));
    }

    #[test]
    fn compose_service_host_allowlist_permits_configured_service_only() {
        let hc = HostCheck::with_allowed_hosts(["awanfs"]);
        let mut h = HeaderMap::new();
        h.insert(HOST, HeaderValue::from_static("awanfs:9000"));
        assert_eq!(hc.check_request(&h, None), Ok(()));

        h.insert(ORIGIN, HeaderValue::from_static("http://awanfs:9000"));
        assert_eq!(hc.check_request(&h, None), Ok(()));

        h.insert(ORIGIN, HeaderValue::from_static("http://evil.example"));
        assert_eq!(
            hc.check_request(&h, None),
            Err(HostRefusal::DisallowedOrigin("http://evil.example".to_string()))
        );

        let mut h_evil = HeaderMap::new();
        h_evil.insert(HOST, HeaderValue::from_static("evil.example:9000"));
        assert_eq!(
            hc.check_request(&h_evil, None),
            Err(HostRefusal::DisallowedHost("evil.example:9000".to_string()))
        );
    }
}
