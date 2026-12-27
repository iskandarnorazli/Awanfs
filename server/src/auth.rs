//! Request authentication: AWS Signature Version 4, in the Authorization header or as a
//! presigned URL, checked against the configured access key (owner decision 2A, #35).
//!
//! Signed `aws-chunked` bodies (`STREAMING-AWS4-HMAC-SHA256-PAYLOAD[-TRAILER]`): the seed
//! signature over the headers is checked by `authenticate`, every chunk's signature chained
//! from it by `ChunkVerifier`, and for `-TRAILER` bodies `x-amz-trailer-signature` is chained
//! from the zero-size chunk's signature (owner decision 14, #550).

use crate::iam::{Iam, Principal};
use crate::sigv4::{parse_iso8601_epoch, sha256_digest, Sha256Hasher, SigV4KeyCache};
use hyper::HeaderMap;
use std::borrow::Cow;

/// Who may call the server. `Debug` never prints the secret key, and the key is wiped when the
/// config is dropped (#501).
#[derive(Clone)]
pub struct AuthConfig {
    /// Access key and secret; `None` means no signed request can be accepted.
    pub credentials: Option<(String, String)>,
    /// Unsigned requests are allowed (and signed ones are not checked when there are no keys).
    pub allow_anonymous: bool,
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthConfig")
            .field("access_key", &self.credentials.as_ref().map(|(a, _)| a.as_str()))
            .field("secret_key", &self.credentials.as_ref().map(|_| "<redacted>"))
            .field("allow_anonymous", &self.allow_anonymous)
            .finish()
    }
}

impl Drop for AuthConfig {
    fn drop(&mut self) {
        if let Some((_, secret)) = self.credentials.as_mut() {
            crate::sse::zeroize_string(secret);
        }
    }
}

impl AuthConfig {
    /// The library default, used by tests and embedders: anyone may call. The `awanfs`
    /// binary never uses it unless `--allow-anonymous` is given.
    pub fn open() -> Self {
        AuthConfig { credentials: None, allow_anonymous: true }
    }

    /// Keys from `AWANFS_ACCESS_KEY` and `AWANFS_SECRET_KEY`.
    pub fn from_env(allow_anonymous: bool) -> Self {
        let ak = std::env::var("AWANFS_ACCESS_KEY").ok().filter(|s| !s.is_empty());
        let sk = std::env::var("AWANFS_SECRET_KEY").ok().filter(|s| !s.is_empty());
        AuthConfig { credentials: ak.zip(sk), allow_anonymous }
    }
}

const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

pub fn sha256_hex(data: &[u8]) -> String {
    let digest = sha256_digest(data);
    let hex = crate::sigv4::hex_lower_32(&digest);
    std::str::from_utf8(&hex).expect("hex_lower_32 produces ASCII").to_string()
}

/// RFC 3986 encoding as SigV4 wants it: unreserved characters stay, everything else is %XX.
fn uri_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX_UPPER[(b >> 4) as usize] as char);
            out.push(HEX_UPPER[(b & 0x0f) as usize] as char);
        }
    }
    out
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h), Some(l)) = (crate::names::hex_digit(bytes[i + 1]), crate::names::hex_digit(bytes[i + 2])) {
                out.push(h << 4 | l);
                i += 3;
                continue;
            }
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_pairs(raw_query: &str) -> Vec<(String, String)> {
    raw_query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| match p.split_once('=') {
            Some((k, v)) => (percent_decode(k), percent_decode(v)),
            None => (percent_decode(p), String::new()),
        })
        .collect()
}

fn canonical_query(pairs: &[(String, String)], skip: Option<&str>) -> String {
    let mut enc: Vec<(String, String)> = pairs
        .iter()
        .filter(|(k, _)| Some(k.as_str()) != skip)
        .map(|(k, v)| (uri_encode(k), uri_encode(v)))
        .collect();
    enc.sort();
    enc.iter().map(|(k, v)| format!("{}={}", k, v)).collect::<Vec<_>>().join("&")
}

/// How a signed header value's bytes become text in the canonical request. Clients sign text and
/// may send its bytes as Latin-1 (Python's http.client: `\xe9` is one byte, 0xE9) or as UTF-8.
/// ASCII reads the same either way.
#[derive(Clone, Copy, PartialEq, Debug)]
enum HeaderText {
    Latin1,
    Utf8,
}

fn needs_utf8_header_reading(headers: &HeaderMap, signed_headers_raw: &str) -> bool {
    signed_headers_raw
        .split(';')
        .flat_map(|name| headers.get_all(name).iter())
        .any(|v| {
            let b = v.as_bytes();
            !b.is_ascii() && std::str::from_utf8(b).is_ok()
        })
}

/// Feeds a single header value with SigV4 `trim_all` (strip leading/trailing `0x20`, collapse
/// consecutive `' '` runs to one `' '`, preserving HTAB and non-`0x20` bytes) directly into `hasher`.
fn update_trimmed_header_bytes(hasher: &mut Sha256Hasher, raw: &[u8], how: HeaderText) {
    let feed_ascii_or_utf8_bytes = |h: &mut Sha256Hasher, bytes: &[u8]| {
        let mut start = 0;
        let mut end = bytes.len();
        while start < end && bytes[start] == b' ' {
            start += 1;
        }
        while end > start && bytes[end - 1] == b' ' {
            end -= 1;
        }
        let trimmed = &bytes[start..end];
        let mut i = 0;
        let mut seg_start = 0;
        while i < trimmed.len() {
            if trimmed[i] == b' ' {
                let mut j = i + 1;
                while j < trimmed.len() && trimmed[j] == b' ' {
                    j += 1;
                }
                if j > i + 1 {
                    h.update(&trimmed[seg_start..=i]);
                    seg_start = j;
                }
                i = j;
            } else {
                i += 1;
            }
        }
        if seg_start < trimmed.len() {
            h.update(&trimmed[seg_start..]);
        }
    };

    if raw.is_ascii() || how == HeaderText::Utf8 {
        feed_ascii_or_utf8_bytes(hasher, raw);
        return;
    }

    // Latin-1 fallback for non-ASCII bytes: trim only ASCII spaces, encode each byte as char UTF-8.
    let mut start = 0;
    let mut end = raw.len();
    while start < end && raw[start] == b' ' {
        start += 1;
    }
    while end > start && raw[end - 1] == b' ' {
        end -= 1;
    }
    let mut prev_space = false;
    let mut tmp = [0u8; 4];
    for &b in &raw[start..end] {
        if b == b' ' {
            if !prev_space {
                hasher.update(b" ");
                prev_space = true;
            }
        } else {
            prev_space = false;
            if b < 0x80 {
                hasher.update(&[b]);
            } else {
                let s = (b as char).encode_utf8(&mut tmp);
                hasher.update(s.as_bytes());
            }
        }
    }
}

fn hash_canonical_headers(
    hasher: &mut Sha256Hasher,
    headers: &HeaderMap,
    signed_headers_raw: &str,
    how: HeaderText,
) -> Result<(), &'static str> {
    for name in signed_headers_raw.split(';') {
        let mut count = 0usize;
        for v in headers.get_all(name) {
            let b = v.as_bytes();
            if how == HeaderText::Utf8 && !b.is_ascii() && std::str::from_utf8(b).is_err() {
                return Err("AuthorizationHeaderMalformed");
            }
            if count == 0 {
                hasher.update(name.as_bytes());
                hasher.update(b":");
            } else {
                hasher.update(b",");
            }
            update_trimmed_header_bytes(hasher, b, how);
            count += 1;
        }
        if count == 0 {
            return Err("AuthorizationHeaderMalformed");
        }
        hasher.update(b"\n");
    }
    Ok(())
}

pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
    crate::sse::ct_eq(a.as_bytes(), b.as_bytes())
}

struct Parsed<'a> {
    access_key: &'a str,
    date8: &'a str,
    region: &'a str,
    service: &'a str,
    signed_headers: &'a str,
    signature: &'a str,
}

fn parse_credential(cred: &str) -> Result<(&str, &str, &str, &str), &'static str> {
    let mut it = cred.split('/');
    let ak = it.next().ok_or("AuthorizationHeaderMalformed")?;
    let date8 = it.next().ok_or("AuthorizationHeaderMalformed")?;
    let region = it.next().ok_or("AuthorizationHeaderMalformed")?;
    let service = it.next().ok_or("AuthorizationHeaderMalformed")?;
    let tail = it.next().ok_or("AuthorizationHeaderMalformed")?;
    if it.next().is_some() || tail != "aws4_request" {
        return Err("AuthorizationHeaderMalformed");
    }
    Ok((ak, date8, region, service))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SigV4Mode {
    /// Generic AWS SigV4 (used by official SigV4 test vectors in `sigv4_vectors_test.rs`).
    Generic,
    /// Strict S3 SigV4 (enforces service == "s3", signed `host`, time header,
    /// `x-amz-content-sha256`, and all present `x-amz-*` headers).
    S3,
}

#[inline]
fn signed_headers_contains(signed_headers: &str, needle: &str) -> bool {
    signed_headers.split(';').any(|h| h == needle)
}

#[inline]
pub fn is_valid_x_amz_content_sha256(val: &str) -> bool {
    matches!(
        val,
        "UNSIGNED-PAYLOAD"
            | "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
            | "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
            | "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
    ) || (val.len() == 64 && val.bytes().all(|b| b.is_ascii_hexdigit()))
}

#[inline]
pub fn is_signed_streaming_payload(val: &str) -> bool {
    matches!(
        val,
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" | "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
    )
}

#[inline]
pub fn requires_chunk_verifier(headers: &HeaderMap) -> bool {
    headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
        .is_some_and(is_signed_streaming_payload)
}

/// Checks one request. `Err` carries the S3 error code to answer with.
#[allow(clippy::too_many_arguments)]
pub fn authenticate(
    cfg: &AuthConfig,
    cache: &SigV4KeyCache,
    method: &str,
    raw_path: &str,
    raw_query: &str,
    headers: &HeaderMap,
    now_sec: u64,
) -> Result<(), &'static str> {
    let p = authenticate_inner(cfg, None, cache, method, raw_path, raw_query, headers, now_sec, SigV4Mode::Generic)?;
    if matches!(p, Principal::Anonymous) && !cfg.allow_anonymous {
        return Err("AccessDenied");
    }
    Ok(())
}

/// Resolved credential secret for SigV4 lookup: IAM users carry a precomputed per-process
/// salted `secret_tag` (#879); static root `AuthConfig` credentials derive the tag inline.
enum CredentialSecret<'a> {
    Untagged(&'a str),
    Tagged(&'a str, &'a [u8; 32]),
}

fn secret_and_tag_for<'a>(
    cfg: &'a AuthConfig,
    iam: Option<&'a Iam>,
    access_key: &str,
) -> Option<(Principal, CredentialSecret<'a>)> {
    if let Some((a, s)) = &cfg.credentials {
        if a == access_key {
            return Some((Principal::Root, CredentialSecret::Untagged(s.as_str())));
        }
    }
    iam.and_then(|i| i.user(access_key)).map(|u| {
        (
            Principal::User {
                account: u.account.clone(),
                name: u.name.clone(),
                id: u.id.clone(),
            },
            CredentialSecret::Tagged(u.secret.as_str(), u.secret_tag()),
        )
    })
}

/// The secret for an access key, and who it belongs to: the root pair, or a config user.
pub(crate) fn secret_for<'a>(cfg: &'a AuthConfig, iam: Option<&'a Iam>, access_key: &str) -> Option<(Principal, &'a str)> {
    secret_and_tag_for(cfg, iam, access_key).map(|(p, cs)| match cs {
        CredentialSecret::Untagged(s) | CredentialSecret::Tagged(s, _) => (p, s),
    })
}

/// `authenticate` with the config file's users too (#53); returns who signed the request.
#[allow(clippy::too_many_arguments)]
pub fn authenticate_with(
    cfg: &AuthConfig,
    iam: Option<&Iam>,
    cache: &SigV4KeyCache,
    method: &str,
    raw_path: &str,
    raw_query: &str,
    headers: &HeaderMap,
    now_sec: u64,
) -> Result<Principal, &'static str> {
    authenticate_inner(cfg, iam, cache, method, raw_path, raw_query, headers, now_sec, SigV4Mode::S3)
}

#[allow(clippy::too_many_arguments)]
fn authenticate_inner(
    cfg: &AuthConfig,
    iam: Option<&Iam>,
    cache: &SigV4KeyCache,
    method: &str,
    raw_path: &str,
    raw_query: &str,
    headers: &HeaderMap,
    now_sec: u64,
    mode: SigV4Mode,
) -> Result<Principal, &'static str> {
    let mut auth_iter = headers.get_all("authorization").iter();
    let (auth_header, has_dup_auth) = match auth_iter.next() {
        Some(v) => (
            Some(v.to_str().map_err(|_| "AuthorizationHeaderMalformed")?),
            auth_iter.next().is_some(),
        ),
        None => (None, false),
    };
    let has_auth_header = auth_header.is_some();
    let pairs = if raw_query.is_empty() { Vec::new() } else { query_pairs(raw_query) };
    let q = |name: &str| pairs.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str());
    let presigned = q("X-Amz-Algorithm").is_some()
        || q("X-Amz-Signature").is_some()
        || q("X-Amz-Credential").is_some()
        || raw_query.contains("X-Amz-Signature");

    if has_auth_header && presigned {
        return Err("InvalidArgument");
    }
    if has_dup_auth {
        return Err("AuthorizationHeaderMalformed");
    }
    if !has_auth_header && !presigned {
        return Ok(Principal::Anonymous);
    }
    if cfg.credentials.is_none() && iam.is_none_or(|i| i.is_empty()) {
        return if cfg.allow_anonymous { Ok(Principal::Anonymous) } else { Err("InvalidAccessKeyId") };
    }

    let is_presigned = auth_header.is_none();
    let (p, amz_date, payload_hash, skip): (Parsed<'_>, Cow<'_, str>, Cow<'_, str>, Option<&str>) = if let Some(h) = auth_header {
        let rest = h.strip_prefix("AWS4-HMAC-SHA256").ok_or("AuthorizationHeaderMalformed")?.trim();
        let mut cred = None;
        let mut signed = None;
        let mut sig = None;
        for part in rest.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            if let Some(v) = part.strip_prefix("Credential=") {
                if cred.replace(v).is_some() {
                    return Err("AuthorizationHeaderMalformed");
                }
            } else if let Some(v) = part.strip_prefix("SignedHeaders=") {
                if signed.replace(v).is_some() {
                    return Err("AuthorizationHeaderMalformed");
                }
            } else if let Some(v) = part.strip_prefix("Signature=") {
                if sig.replace(v).is_some() {
                    return Err("AuthorizationHeaderMalformed");
                }
            } else {
                return Err("AuthorizationHeaderMalformed");
            }
        }
        let (access_key, date8, region, service) = parse_credential(cred.ok_or("AuthorizationHeaderMalformed")?)?;
        let (amz_date, req_epoch) = crate::sigv4::sigv4_request_time_cow(headers).ok_or("AuthorizationHeaderMalformed")?;
        if amz_date.len() < 8 || &amz_date[..8] != date8 {
            return Err("AuthorizationHeaderMalformed");
        }
        if req_epoch.abs_diff(now_sec) > 900 {
            return Err("RequestTimeTooSkewed");
        }
        let signed_headers = signed.ok_or("AuthorizationHeaderMalformed")?;
        let payload_hash = match mode {
            SigV4Mode::S3 => {
                if service != "s3" {
                    return Err("AuthorizationHeaderMalformed");
                }
                let mut sha_iter = headers.get_all("x-amz-content-sha256").iter();
                let sha_first = sha_iter.next().ok_or("AuthorizationHeaderMalformed")?;
                if sha_iter.next().is_some() {
                    return Err("AuthorizationHeaderMalformed");
                }
                let sha_val = sha_first
                    .to_str()
                    .map_err(|_| "AuthorizationHeaderMalformed")?;
                if !is_valid_x_amz_content_sha256(sha_val) {
                    return Err("InvalidArgument");
                }
                let time_hdr = if matches!(amz_date, Cow::Borrowed(_)) { "x-amz-date" } else { "date" };
                let (mut has_host, mut has_sha, mut has_time) = (false, false, false);
                for h in signed_headers.split(';') {
                    if h == "host" {
                        has_host = true;
                    } else if h == "x-amz-content-sha256" {
                        has_sha = true;
                    } else if h == time_hdr {
                        has_time = true;
                    }
                }
                if !has_host || !has_sha || !has_time {
                    return Err("AuthorizationHeaderMalformed");
                }
                sha_val
            }
            SigV4Mode::Generic => headers
                .get("x-amz-content-sha256")
                .and_then(|v| v.to_str().ok())
                .unwrap_or(EMPTY_SHA256),
        };
        let parsed = Parsed {
            access_key,
            date8,
            region,
            service,
            signed_headers,
            signature: sig.ok_or("AuthorizationHeaderMalformed")?,
        };
        (parsed, amz_date, Cow::Borrowed(payload_hash), None)
    } else {
        for auth_param in [
            "X-Amz-Algorithm",
            "X-Amz-Credential",
            "X-Amz-Date",
            "X-Amz-Expires",
            "X-Amz-SignedHeaders",
            "X-Amz-Signature",
        ] {
            if pairs.iter().filter(|(k, _)| k == auth_param).count() > 1 {
                return Err("AuthorizationQueryParametersError");
            }
        }
        if q("X-Amz-Algorithm") != Some("AWS4-HMAC-SHA256") {
            return Err("AuthorizationQueryParametersError");
        }
        let (access_key, date8, region, service) = parse_credential(q("X-Amz-Credential").ok_or("AuthorizationQueryParametersError")?)?;
        if mode == SigV4Mode::S3 && service != "s3" {
            return Err("AuthorizationQueryParametersError");
        }
        let amz_date = q("X-Amz-Date").ok_or("AuthorizationQueryParametersError")?;
        if amz_date.len() < 8 || &amz_date[..8] != date8 {
            return Err("AuthorizationQueryParametersError");
        }
        let req_epoch = parse_iso8601_epoch(amz_date).ok_or("AuthorizationQueryParametersError")?;
        let expires: u64 = q("X-Amz-Expires").and_then(|v| v.parse().ok()).ok_or("AuthorizationQueryParametersError")?;
        if expires == 0 || expires > 604_800 {
            return Err("AuthorizationQueryParametersError");
        }
        if now_sec > req_epoch + expires {
            return Err("AccessDenied");
        }
        if req_epoch > now_sec + 900 {
            return Err("RequestTimeTooSkewed");
        }
        if mode == SigV4Mode::S3 {
            let mut sha_iter = headers.get_all("x-amz-content-sha256").iter();
            if let Some(v) = sha_iter.next() {
                if sha_iter.next().is_some() {
                    return Err("AuthorizationQueryParametersError");
                }
                let s = v.to_str().map_err(|_| "AuthorizationQueryParametersError")?;
                if !is_valid_x_amz_content_sha256(s) || s.starts_with("STREAMING-") {
                    return Err("AuthorizationQueryParametersError");
                }
            }
        }
        let parsed = Parsed {
            access_key,
            date8,
            region,
            service,
            signed_headers: q("X-Amz-SignedHeaders").ok_or("AuthorizationQueryParametersError")?,
            signature: q("X-Amz-Signature").ok_or("AuthorizationQueryParametersError")?,
        };
        (parsed, Cow::Borrowed(amz_date), Cow::Borrowed("UNSIGNED-PAYLOAD"), Some("X-Amz-Signature"))
    };

    let scope_err = if is_presigned {
        "AuthorizationQueryParametersError"
    } else {
        "AuthorizationHeaderMalformed"
    };
    if (is_presigned || mode == SigV4Mode::Generic)
        && (p.signed_headers.is_empty() || !signed_headers_contains(p.signed_headers, "host"))
    {
        return Err(scope_err);
    }
    if mode == SigV4Mode::S3 {
        // Bind every operation/security-relevant `x-amz-*` and `x-awanfs-*` header present on
        // the wire into SignedHeaders (prevents PickBucket and unsigned control-header injection
        // such as x-amz-copy-source / x-amz-acl / x-amz-object-lock-* / x-amz-sdk-checksum-algorithm
        // / x-awanfs-durability). Telemetry-only SDK headers are exempt; `x-amz-content-sha256`
        // and `x-amz-date` were already verified in `SignedHeaders` for header auth above (and
        // validated/exempt for presigned URLs).
        for name in headers.keys() {
            let s = name.as_str();
            if !s.starts_with("x-amz-") && !s.starts_with("x-awanfs-") {
                continue;
            }
            if matches!(
                s,
                "x-amz-content-sha256"
                    | "x-amz-date"
                    | "x-amz-sdk-invocation-id"
                    | "x-amz-sdk-request"
                    | "x-amz-user-agent"
            ) {
                continue;
            }
            if !signed_headers_contains(p.signed_headers, s) {
                return Err(scope_err);
            }
        }
    }

    let (principal, cred_secret) = secret_and_tag_for(cfg, iam, p.access_key).ok_or("InvalidAccessKeyId")?;
    let signing_key = crate::sigv4::ZeroizeKey(match cred_secret {
        CredentialSecret::Tagged(secret, tag) => {
            cache.get_or_derive_with_tag(tag, secret, p.date8, p.region, p.service)
        }
        CredentialSecret::Untagged(secret) => {
            cache.get_or_derive(secret, p.date8, p.region, p.service)
        }
    });
    let path_bytes = if raw_path.is_empty() { b"/" } else { raw_path.as_bytes() };

    let verify_reading = |how: HeaderText| -> Result<bool, &'static str> {
        let mut hasher = Sha256Hasher::new();
        hasher.update(method.as_bytes());
        hasher.update(b"\n");
        hasher.update(path_bytes);
        hasher.update(b"\n");
        if !pairs.is_empty() {
            let cq = canonical_query(&pairs, skip);
            hasher.update(cq.as_bytes());
        }
        hasher.update(b"\n");
        hash_canonical_headers(&mut hasher, headers, p.signed_headers, how)?;
        hasher.update(b"\n");
        hasher.update(p.signed_headers.as_bytes());
        hasher.update(b"\n");
        hasher.update(payload_hash.as_bytes());
        let cr_digest = hasher.finalize();
        let cr_hex = crate::sigv4::hex_lower_32(&cr_digest);
        let expected = crate::sigv4::hmac_sha256_hex_parts(
            &signing_key.0,
            &[
                b"AWS4-HMAC-SHA256\n",
                amz_date.as_bytes(),
                b"\n",
                p.date8.as_bytes(),
                b"/",
                p.region.as_bytes(),
                b"/",
                p.service.as_bytes(),
                b"/aws4_request\n",
                &cr_hex,
            ],
        );
        Ok(crate::sigv4::constant_time_eq_ascii_ci(&expected, p.signature.as_bytes()))
    };

    if verify_reading(HeaderText::Latin1)? {
        return Ok(principal);
    }
    if needs_utf8_header_reading(headers, p.signed_headers) && verify_reading(HeaderText::Utf8)? {
        return Ok(principal);
    }
    Err("SignatureDoesNotMatch")
}

/// For a signed request whose `x-amz-content-sha256` is a hex digest: does the body match it?
/// Rejects unrecognized/bogus tokens and rejects non-empty bodies when header auth omitted
/// `x-amz-content-sha256` (which signs `EMPTY_SHA256`).
pub fn payload_hash_ok(headers: &HeaderMap, body: &[u8]) -> bool {
    match headers.get("x-amz-content-sha256") {
        Some(raw) => match raw.to_str() {
            Ok("UNSIGNED-PAYLOAD") => true,
            Ok(
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
                | "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
                | "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
            ) => true,
            Ok(h) if h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()) => {
                let digest = sha256_digest(body);
                let hex = crate::sigv4::hex_lower_32(&digest);
                crate::sigv4::constant_time_eq_ascii_ci(&hex, h.as_bytes())
            }
            _ => false,
        },
        None => {
            if headers.contains_key("authorization") {
                body.is_empty()
            } else {
                true
            }
        }
    }
}

/// Payload hash check for non-chunked control-plane endpoints (`PutBucketPolicy`,
/// `DeleteObjects`, ACLs, Object Lock, `CompleteMultipartUpload`, etc.).
/// Rejects `STREAMING-*` tokens since control-plane handlers do not decode `aws-chunked`.
pub fn control_plane_payload_hash_ok(headers: &HeaderMap, body: &[u8]) -> bool {
    if let Some(raw) = headers.get("x-amz-content-sha256") {
        match raw.to_str() {
            Ok(s) if s.starts_with("STREAMING-") => return false,
            Err(_) => return false,
            _ => {}
        }
    }
    payload_hash_ok(headers, body)
}

/// Hex SHA-256 of the empty string, part of every chunk's string to sign.
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Checks the chain of chunk and trailer signatures of one signed `aws-chunked` body.
pub struct ChunkVerifier {
    secret: String,
    secret_tag: [u8; 32],
    date8: String,
    region: String,
    service: String,
    amz_date: String,
    previous: String,
    expect_trailer: bool,
}

impl Drop for ChunkVerifier {
    fn drop(&mut self) {
        crate::sse::zeroize_string(&mut self.secret);
        crate::sse::zeroize(&mut self.secret_tag);
    }
}

impl ChunkVerifier {
    /// For a request `authenticate` accepted: `Some` when its body is a signed `aws-chunked`
    /// stream and keys are configured, else `None` (nothing to check).
    pub fn for_request(cfg: &AuthConfig, headers: &HeaderMap) -> Option<Self> {
        Self::for_request_with(cfg, None, headers)
    }

    /// `for_request`, looking the signer's secret up among the config users too.
    pub fn for_request_with(cfg: &AuthConfig, iam: Option<&Iam>, headers: &HeaderMap) -> Option<Self> {
        let content = headers.get("x-amz-content-sha256")?.to_str().ok()?;
        let expect_trailer = match content {
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" => false,
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER" => true,
            _ => return None,
        };
        let auth = headers.get("authorization")?.to_str().ok()?.strip_prefix("AWS4-HMAC-SHA256")?.trim();
        let mut cred = None;
        let mut sig = None;
        for part in auth.split(',') {
            let part = part.trim();
            if let Some(v) = part.strip_prefix("Credential=") {
                cred = Some(v);
            } else if let Some(v) = part.strip_prefix("Signature=") {
                sig = Some(v);
            }
        }
        let (access_key, date8, region, service) = parse_credential(cred?).ok()?;
        let (_, cred_secret) = secret_and_tag_for(cfg, iam, access_key)?;
        let (secret, secret_tag) = match cred_secret {
            CredentialSecret::Tagged(s, tag) => (s, *tag),
            CredentialSecret::Untagged(s) => (s, crate::sigv4::compute_secret_tag(s)),
        };
        Some(ChunkVerifier {
            secret: secret.to_string(),
            secret_tag,
            date8: date8.to_string(),
            region: region.to_string(),
            service: service.to_string(),
            amz_date: crate::sigv4::sigv4_request_time(headers)?.0,
            previous: sig?.to_ascii_lowercase(),
            expect_trailer,
        })
    }

    /// Whether this stream requires a signed `x-amz-trailer-signature` (`-TRAILER` mode).
    pub fn expects_trailer(&self) -> bool {
        self.expect_trailer
    }

    /// Checks one [`crate::aws_chunked::ChunkCheck`] event in stream order.
    pub fn check_event(&mut self, cache: &SigV4KeyCache, ev: crate::aws_chunked::ChunkCheck<'_>) -> Result<(), &'static str> {
        match ev {
            crate::aws_chunked::ChunkCheck::Chunk { sha256, signature } => {
                if self.check_digest(cache, sha256, signature) {
                    Ok(())
                } else {
                    Err("SignatureDoesNotMatch")
                }
            }
            crate::aws_chunked::ChunkCheck::Trailers(trailers) => self.check_trailer(cache, trailers),
        }
    }

    /// Checks the next chunk: its signature must be the HMAC of
    /// `AWS4-HMAC-SHA256-PAYLOAD\n<date>\n<scope>\n<previous signature>\n<sha256("")>\n<sha256(data)>`.
    pub fn check(&mut self, cache: &SigV4KeyCache, data: &[u8], signature: Option<&str>) -> bool {
        let digest = sha256_digest(data);
        let hex = crate::sigv4::hex_lower_32(&digest);
        let s = std::str::from_utf8(&hex).expect("hex_lower_32 produces ASCII");
        self.check_digest(cache, s, signature)
    }

    /// `check` for a chunk whose SHA-256 (hex) was computed as it arrived.
    pub fn check_digest(&mut self, cache: &SigV4KeyCache, data_sha256: &str, signature: Option<&str>) -> bool {
        let Some(signature) = signature else { return false };
        let signing_key = crate::sigv4::ZeroizeKey(cache.get_or_derive_with_tag(
            &self.secret_tag,
            &self.secret,
            &self.date8,
            &self.region,
            &self.service,
        ));
        let expected = crate::sigv4::hmac_sha256_hex_parts(
            &signing_key.0,
            &[
                b"AWS4-HMAC-SHA256-PAYLOAD\n",
                self.amz_date.as_bytes(),
                b"\n",
                self.date8.as_bytes(),
                b"/",
                self.region.as_bytes(),
                b"/",
                self.service.as_bytes(),
                b"/aws4_request\n",
                self.previous.as_bytes(),
                b"\n",
                EMPTY_SHA256.as_bytes(),
                b"\n",
                data_sha256.as_bytes(),
            ],
        );
        if crate::sigv4::constant_time_eq_ascii_ci(&expected, signature.as_bytes()) {
            self.previous.clear();
            self.previous.push_str(std::str::from_utf8(&expected).expect("hex_lower_32 produces ASCII"));
            true
        } else {
            false
        }
    }

    /// Checks the trailing headers block of a `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` stream
    /// against `x-amz-trailer-signature`, chained from the final zero-size chunk's signature.
    pub fn check_trailer(&mut self, cache: &SigV4KeyCache, trailers: &[(String, String)]) -> Result<(), &'static str> {
        if !self.expect_trailer {
            return Ok(());
        }
        let mut trailer_sig: Option<&str> = None;
        let mut canonical_pairs: Vec<(String, String)> = Vec::with_capacity(trailers.len());
        for (name, val) in trailers {
            let lower = name.to_ascii_lowercase();
            let trimmed = val.trim();
            if lower == "x-amz-trailer-signature" {
                if trailer_sig.is_some() {
                    return Err("InvalidRequest");
                }
                trailer_sig = Some(trimmed);
            } else {
                canonical_pairs.push((lower, trimmed.to_string()));
            }
        }
        let sig = trailer_sig.ok_or("InvalidRequest")?;
        if sig.len() != 64 || !sig.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("InvalidRequest");
        }
        canonical_pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let mut hasher = Sha256Hasher::new();
        for (k, v) in canonical_pairs {
            hasher.update(k.as_bytes());
            hasher.update(b":");
            hasher.update(v.as_bytes());
            hasher.update(b"\n");
        }
        let cr_digest = hasher.finalize();
        let cr_hex = crate::sigv4::hex_lower_32(&cr_digest);
        let signing_key = crate::sigv4::ZeroizeKey(cache.get_or_derive_with_tag(
            &self.secret_tag,
            &self.secret,
            &self.date8,
            &self.region,
            &self.service,
        ));
        let expected = crate::sigv4::hmac_sha256_hex_parts(
            &signing_key.0,
            &[
                b"AWS4-HMAC-SHA256-TRAILER\n",
                self.amz_date.as_bytes(),
                b"\n",
                self.date8.as_bytes(),
                b"/",
                self.region.as_bytes(),
                b"/",
                self.service.as_bytes(),
                b"/aws4_request\n",
                self.previous.as_bytes(),
                b"\n",
                &cr_hex,
            ],
        );
        if crate::sigv4::constant_time_eq_ascii_ci(&expected, sig.as_bytes()) {
            self.previous.clear();
            self.previous.push_str(std::str::from_utf8(&expected).expect("hex_lower_32 produces ASCII"));
            Ok(())
        } else {
            Err("SignatureDoesNotMatch")
        }
    }
}

/// Is this body `aws-chunked` framed? Recognizes only the standard AWS `STREAMING-*`
/// payload tokens, or `Content-Encoding: aws-chunked` paired with `x-amz-decoded-content-length`.
pub fn is_aws_chunked(headers: &HeaderMap) -> bool {
    headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            matches!(
                v,
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
                    | "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
                    | "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
            )
        })
        || (headers.contains_key("x-amz-decoded-content-length")
            && headers
                .get("content-encoding")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.split(',').any(|e| e.trim().eq_ignore_ascii_case("aws-chunked"))))
}
