//! awan-storage/server/src/sigv4.rs
//! AWS Signature Version 4 (AWS4-HMAC-SHA256) & Pre-Signed URL Authentication
//! Reference: awan-storage/API_SPECIFICATION.md Section 3

use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use sha2::Sha256;
use std::borrow::{Borrow, Cow};
use std::collections::HashMap;
#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

type HmacSha256 = Hmac<Sha256>;

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

#[inline]
pub(crate) fn hex_lower_32(bytes: &[u8; 32]) -> [u8; 64] {
    let mut out = [0u8; 64];
    for (i, &b) in bytes.iter().enumerate() {
        out[i * 2] = HEX_LOWER[(b >> 4) as usize];
        out[i * 2 + 1] = HEX_LOWER[(b & 0x0f) as usize];
    }
    out
}

#[inline]
pub(crate) fn constant_time_eq_ascii_ci(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (&x, &y)| acc | (x.to_ascii_lowercase() ^ y.to_ascii_lowercase()))
        == 0
}

#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
static FAULT_TAMPER_SIGV4: AtomicBool = AtomicBool::new(false);

#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
pub fn set_fault_tamper_sigv4(tamper: bool) {
    FAULT_TAMPER_SIGV4.store(tamper, Ordering::SeqCst);
}

/// Default maximum number of derived signing keys cached in memory (#858).
pub const DEFAULT_MAX_ENTRIES: usize = 1024;

/// Salted-hash key: `(HMAC-SHA256(salt, secret_key), date, region, service)`.
/// Never stores the plaintext secret key in memory (#858) and `Debug` never prints it (#501).
#[derive(Clone, PartialEq, Eq, Hash)]
struct CacheKey([u8; 32], String, String, String);

/// Wipe the salted secret tag when an entry leaves the cache or the cache is dropped (#642, #858).
impl Drop for CacheKey {
    fn drop(&mut self) {
        crate::sse::zeroize(&mut self.0);
    }
}

impl std::fmt::Debug for CacheKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("CacheKey")
            .field(&"<redacted>")
            .field(&self.1)
            .field(&self.2)
            .field(&self.3)
            .finish()
    }
}

/// Derived 32-byte SigV4 signing key wiped on eviction or drop (#858).
struct CachedSigningKey([u8; 32]);

impl Drop for CachedSigningKey {
    fn drop(&mut self) {
        crate::sse::zeroize(&mut self.0);
    }
}

trait CacheKeyRef {
    fn parts(&self) -> (&[u8; 32], &str, &str, &str);
}

impl CacheKeyRef for CacheKey {
    fn parts(&self) -> (&[u8; 32], &str, &str, &str) {
        (&self.0, &self.1, &self.2, &self.3)
    }
}

impl CacheKeyRef for (&[u8; 32], &str, &str, &str) {
    fn parts(&self) -> (&[u8; 32], &str, &str, &str) {
        *self
    }
}

impl<'a> Borrow<dyn CacheKeyRef + 'a> for CacheKey {
    fn borrow(&self) -> &(dyn CacheKeyRef + 'a) {
        self
    }
}

impl PartialEq for dyn CacheKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn CacheKeyRef + '_ {}

impl std::hash::Hash for dyn CacheKeyRef + '_ {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

#[cfg(not(miri))]
fn generate_cache_salt() -> [u8; 32] {
    use ring::rand::{SecureRandom, SystemRandom};
    let mut salt = [0u8; 32];
    SystemRandom::new()
        .fill(&mut salt)
        .expect("OS CSPRNG unavailable for SigV4KeyCache salt");
    salt
}

#[cfg(miri)]
fn generate_cache_salt() -> [u8; 32] {
    // Miri-only deterministic salt avoiding OS entropy syscalls and pointer-to-integer casts.
    *b"awanfs-miri-sigv4-cache-salt-v01"
}

pub struct SigV4KeyCache {
    salt: [u8; 32],
    max_entries: usize,
    last_iam_gen: std::sync::atomic::AtomicU64,
    clear_epoch: std::sync::atomic::AtomicU64,
    cache: RwLock<HashMap<CacheKey, CachedSigningKey>>,
}

impl Drop for SigV4KeyCache {
    fn drop(&mut self) {
        self.cache.get_mut().clear();
        crate::sse::zeroize(&mut self.salt);
    }
}

impl SigV4KeyCache {
    pub fn new() -> Self {
        Self::with_max_entries(DEFAULT_MAX_ENTRIES)
    }

    pub fn with_max_entries(max_entries: usize) -> Self {
        Self {
            salt: generate_cache_salt(),
            max_entries: max_entries.max(1),
            last_iam_gen: std::sync::atomic::AtomicU64::new(0),
            clear_epoch: std::sync::atomic::AtomicU64::new(0),
            cache: RwLock::new(HashMap::new()),
        }
    }

    /// Maximum number of derived keys kept in memory at once.
    pub fn max_entries(&self) -> usize {
        self.max_entries
    }

    /// Current number of cached derived keys.
    pub fn len(&self) -> usize {
        self.cache.read().len()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.cache.read().is_empty()
    }

    /// Clears and zeroizes every cached entry (called on IAM reload / credential rotation, #858).
    /// Bumps `clear_epoch` under the write lock so any concurrent in-flight derivation started
    /// before this clear will not re-insert a revoked key.
    pub fn clear(&self) {
        let mut guard = self.cache.write();
        self.clear_epoch.fetch_add(1, Ordering::AcqRel);
        guard.clear();
    }

    /// Clears cached keys whenever `ReloadingIam::generation()` strictly advances (#858).
    /// Uses `fetch_max` so a preempted thread carrying an older generation can never move
    /// `last_iam_gen` backward.
    pub fn sync_iam_generation(&self, generation: u64) {
        let prev = self.last_iam_gen.fetch_max(generation, Ordering::AcqRel);
        if prev != 0 && generation > prev {
            self.clear();
        }
    }

    fn secret_tag(&self, secret_key: &str) -> [u8; 32] {
        let mut mac =
            HmacSha256::new_from_slice(&self.salt).expect("HMAC can take key of any size");
        mac.update(secret_key.as_bytes());
        mac.finalize().into_bytes().into()
    }

    pub fn get_or_derive(
        &self,
        secret_key: &str,
        date_yyyymmdd: &str,
        region: &str,
        service: &str,
    ) -> [u8; 32] {
        let epoch_before = self.clear_epoch.load(Ordering::Acquire);
        let mut secret_tag = self.secret_tag(secret_key);
        let lookup = (&secret_tag, date_yyyymmdd, region, service);
        if let Some(derived) = self.cache.read().get(&lookup as &dyn CacheKeyRef) {
            let out = derived.0;
            crate::sse::zeroize(&mut secret_tag);
            return out;
        }

        // kDate = HMAC-SHA256("AWS4" + secret_key, date)
        let mut stack_key = [0u8; 128];
        let mut k_date = if 4 + secret_key.len() <= stack_key.len() {
            stack_key[..4].copy_from_slice(b"AWS4");
            stack_key[4..4 + secret_key.len()].copy_from_slice(secret_key.as_bytes());
            HmacSha256::new_from_slice(&stack_key[..4 + secret_key.len()])
                .expect("HMAC can take key of any size")
        } else {
            let mut key_buf = Vec::with_capacity(4 + secret_key.len());
            key_buf.extend_from_slice(b"AWS4");
            key_buf.extend_from_slice(secret_key.as_bytes());
            let mac = HmacSha256::new_from_slice(&key_buf).expect("HMAC can take key of any size");
            // The heap copy holds the secret; wipe it before it is freed (#642).
            crate::sse::zeroize(&mut key_buf);
            mac
        };
        // The stack copy too; the allocator test cannot see it, so this one is untested (#642).
        crate::sse::zeroize(&mut stack_key);
        k_date.update(date_yyyymmdd.as_bytes());
        let mut k_date_res: [u8; 32] = k_date.finalize().into_bytes().into();

        // kRegion = HMAC-SHA256(kDate, region)
        let mut k_region = HmacSha256::new_from_slice(&k_date_res)
            .expect("HMAC can take key of any size");
        crate::sse::zeroize(&mut k_date_res);
        k_region.update(region.as_bytes());
        let mut k_region_res: [u8; 32] = k_region.finalize().into_bytes().into();

        // kService = HMAC-SHA256(kRegion, service)
        let mut k_service = HmacSha256::new_from_slice(&k_region_res)
            .expect("HMAC can take key of any size");
        crate::sse::zeroize(&mut k_region_res);
        k_service.update(service.as_bytes());
        let mut k_service_res: [u8; 32] = k_service.finalize().into_bytes().into();

        // kSigning = HMAC-SHA256(kService, "aws4_request")
        let mut k_signing = HmacSha256::new_from_slice(&k_service_res)
            .expect("HMAC can take key of any size");
        crate::sse::zeroize(&mut k_service_res);
        k_signing.update(b"aws4_request");
        let k_signing_res: [u8; 32] = k_signing.finalize().into_bytes().into();

        let key = CacheKey(
            secret_tag,
            date_yyyymmdd.to_string(),
            region.to_string(),
            service.to_string(),
        );
        crate::sse::zeroize(&mut secret_tag);
        let mut guard = self.cache.write();
        if self.clear_epoch.load(Ordering::Acquire) == epoch_before {
            if guard.len() >= self.max_entries && !guard.contains_key(&key) {
                // Bounded capacity: evict and zeroize prior entries before inserting (#858).
                guard.clear();
            }
            guard.insert(key, CachedSigningKey(k_signing_res));
        }
        k_signing_res
    }
}

impl Default for SigV4KeyCache {
    fn default() -> Self {
        Self::new()
    }
}

#[inline]
fn write_2d(buf: &mut [u8], pos: usize, val: u32) {
    buf[pos] = b'0' + (val / 10) as u8;
    buf[pos + 1] = b'0' + (val % 10) as u8;
}

/// Epoch seconds as an ISO 8601 basic timestamp (`YYYYMMDDTHHMMSSZ`), the form the SigV4
/// string to sign uses; `None` outside the years `parse_iso8601_epoch` accepts.
pub fn format_iso8601_basic(epoch: u64) -> Option<String> {
    let days = (epoch / 86_400) as i64;
    let rem = epoch % 86_400;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    if !(1970..=9999).contains(&y) {
        return None;
    }
    let y = y as u32;
    let mut buf = [0u8; 16];
    buf[0] = b'0' + (y / 1000) as u8;
    buf[1] = b'0' + ((y / 100) % 10) as u8;
    buf[2] = b'0' + ((y / 10) % 10) as u8;
    buf[3] = b'0' + (y % 10) as u8;
    write_2d(&mut buf, 4, m as u32);
    write_2d(&mut buf, 6, d as u32);
    buf[8] = b'T';
    write_2d(&mut buf, 9, (rem / 3600) as u32);
    write_2d(&mut buf, 11, ((rem / 60) % 60) as u32);
    write_2d(&mut buf, 13, (rem % 60) as u32);
    buf[15] = b'Z';
    Some(std::str::from_utf8(&buf).expect("ASCII ISO8601").to_owned())
}

/// A SigV4 request time from an HTTP `Date` header, for a request without `x-amz-date`
/// (#457): the timestamp the string to sign uses, and its epoch seconds.
pub fn sigv4_time_from_http_date(raw: &str) -> Option<(String, u64)> {
    let epoch = match crate::precondition::parse_http_date(raw) {
        Some(epoch) => epoch,
        None => crate::precondition::parse_http_date(&utc_zone_as_gmt(raw)?)?,
    };
    Some((format_iso8601_basic(epoch)?, epoch))
}

/// `raw` with a trailing RFC 2822 UTC zone (`-0000`, `+0000`, `UT`, `UTC`) spelled `GMT`, or `None`
/// when it ends in anything else. botocore writes `Date` with `email.utils.formatdate`, which gives
/// `-0000` (#645). Only the SigV4 date reader accepts these; conditional headers stay RFC 9110.
fn utc_zone_as_gmt(raw: &str) -> Option<String> {
    let s = raw.trim_end();
    let (head, zone) = s.rsplit_once(' ')?;
    let utc = zone == "-0000" || zone == "+0000" || zone.eq_ignore_ascii_case("UT") || zone.eq_ignore_ascii_case("UTC");
    utc.then(|| format!("{} GMT", head))
}

/// Borrowing variant of [`sigv4_request_time`]: returns `Cow::Borrowed` when `x-amz-date`
/// is present so header-signed requests do zero heap allocations.
pub(crate) fn sigv4_request_time_cow<'a>(headers: &'a hyper::HeaderMap) -> Option<(Cow<'a, str>, u64)> {
    match headers.get("x-amz-date") {
        Some(v) => {
            let s = v.to_str().ok()?;
            Some((Cow::Borrowed(s), parse_iso8601_epoch(s)?))
        }
        None => {
            let (iso, epoch) = sigv4_time_from_http_date(headers.get(hyper::header::DATE)?.to_str().ok()?)?;
            Some((Cow::Owned(iso), epoch))
        }
    }
}

/// The SigV4 request time of a header-signed request: `x-amz-date`, or without it the `Date`
/// header, as AWS reads it (#457). The timestamp is in the form the string to sign uses.
pub fn sigv4_request_time(headers: &hyper::HeaderMap) -> Option<(String, u64)> {
    sigv4_request_time_cow(headers).map(|(s, epoch)| (s.into_owned(), epoch))
}

#[inline]
fn ascii_2d(b: &[u8]) -> u32 {
    (b[0] - b'0') as u32 * 10 + (b[1] - b'0') as u32
}

#[inline]
fn ascii_4d(b: &[u8]) -> i32 {
    (b[0] - b'0') as i32 * 1000
        + (b[1] - b'0') as i32 * 100
        + (b[2] - b'0') as i32 * 10
        + (b[3] - b'0') as i32
}

#[inline]
fn days_from_civil(y: i64, m: u32, d: u32) -> u64 {
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m as i64 + if m > 2 { -3 } else { 9 }) + 2) / 5 + (d as i64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    (era * 146_097 + doe - 719_468) as u64
}

pub fn parse_iso8601_epoch(dt: &str) -> Option<u64> {
    // Basic format: "20261110T120000Z"
    let b = dt.as_bytes();
    if b.len() != 16 || b[8] != b'T' || b[15] != b'Z' {
        return None;
    }
    if !b[0..8].iter().all(u8::is_ascii_digit) || !b[9..15].iter().all(u8::is_ascii_digit) {
        return None;
    }
    let year = ascii_4d(&b[0..4]);
    let month = ascii_2d(&b[4..6]);
    let day = ascii_2d(&b[6..8]);
    let hour = ascii_2d(&b[9..11]);
    let min = ascii_2d(&b[11..13]);
    let sec = ascii_2d(&b[13..15]);
    if !(1970..=9999).contains(&year) || !(1..=12).contains(&month) || hour > 23 || min > 59 || sec > 59 {
        return None;
    }

    let is_leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
    let days_in_months = [
        31,
        if is_leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if day == 0 || day > days_in_months[(month - 1) as usize] {
        return None;
    }

    let total_days = days_from_civil(year as i64, month, day);
    let total_secs = total_days * 86400 + (hour as u64) * 3600 + (min as u64) * 60 + (sec as u64);
    Some(total_secs)
}

pub fn validate_sigv4_auth(
    auth_header: Option<&str>,
    query_params: &HashMap<String, String>,
    now_epoch_sec: u64,
) -> Result<(), &'static str> {
    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    if FAULT_TAMPER_SIGV4.load(Ordering::Relaxed) {
        return Err("SignatureDoesNotMatch");
    }

    // 1. Pre-Signed URL check
    if let Some(algo) = query_params.get("X-Amz-Algorithm") {
        if algo != "AWS4-HMAC-SHA256" {
            return Err("InvalidAlgorithm");
        }
        let date_str = query_params.get("X-Amz-Date").ok_or("MissingDate")?;
        let req_epoch = parse_iso8601_epoch(date_str).ok_or("InvalidDate")?;

        // Clock skew check: max 900s
        if req_epoch > now_epoch_sec && req_epoch - now_epoch_sec > 900 {
            return Err("RequestTimeTooSkewed");
        }
        if now_epoch_sec > req_epoch && now_epoch_sec - req_epoch > 900 {
            let expires: u64 = query_params
                .get("X-Amz-Expires")
                .and_then(|s| s.parse().ok())
                .unwrap_or(900);
            if now_epoch_sec - req_epoch > expires {
                return Err("RequestExpired");
            }
        }

        if !query_params.contains_key("X-Amz-Signature") {
            return Err("MissingSignature");
        }
        return Ok(());
    }

    // 2. Authorization Header check
    if let Some(auth) = auth_header {
        let auth = auth.trim();
        if !auth.starts_with("AWS4-HMAC-SHA256") {
            return Err("InvalidAlgorithm");
        }
        if !auth.contains("Credential=") || !auth.contains("Signature=") {
            return Err("IncompleteSignature");
        }
        return Ok(());
    }

    // Unauthenticated (or anonymous): allowed if server permits public access
    Ok(())
}

/// Stack-allocated lowercase hex HMAC-SHA256 over multi-slice inputs (zero heap allocations).
pub(crate) fn hmac_sha256_hex_parts(signing_key: &[u8; 32], parts: &[&[u8]]) -> [u8; 64] {
    let mut mac = HmacSha256::new_from_slice(signing_key).expect("HMAC takes any key length");
    for part in parts {
        mac.update(part);
    }
    let result: [u8; 32] = mac.finalize().into_bytes().into();
    hex_lower_32(&result)
}

/// Cryptographically computes a SigV4 HMAC-SHA256 lowercase hex digest into a stack buffer.
pub fn compute_sigv4_signature_hex(
    cache: &SigV4KeyCache,
    secret_key: &str,
    date_yyyymmdd: &str,
    region: &str,
    service: &str,
    string_to_sign: &str,
) -> [u8; 64] {
    let mut signing_key = cache.get_or_derive(secret_key, date_yyyymmdd, region, service);
    let out = hmac_sha256_hex_parts(&signing_key, &[string_to_sign.as_bytes()]);
    crate::sse::zeroize(&mut signing_key);
    out
}

/// Cryptographically computes and verifies an AWS Signature Version 4 HMAC-SHA256 hex digest
/// against a canonical String-To-Sign using the cached 4-step derived signing key.
pub fn compute_sigv4_signature(
    cache: &SigV4KeyCache,
    secret_key: &str,
    date_yyyymmdd: &str,
    region: &str,
    service: &str,
    string_to_sign: &str,
) -> String {
    let hex = compute_sigv4_signature_hex(cache, secret_key, date_yyyymmdd, region, service, string_to_sign);
    std::str::from_utf8(&hex).expect("ASCII hex").to_owned()
}

pub fn verify_sigv4_signature(
    cache: &SigV4KeyCache,
    secret_key: &str,
    date_yyyymmdd: &str,
    region: &str,
    service: &str,
    string_to_sign: &str,
    provided_signature_hex: &str,
) -> Result<(), &'static str> {
    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    if FAULT_TAMPER_SIGV4.load(Ordering::Relaxed) {
        return Err("SignatureDoesNotMatch");
    }
    let expected = compute_sigv4_signature_hex(
        cache,
        secret_key,
        date_yyyymmdd,
        region,
        service,
        string_to_sign,
    );
    if constant_time_eq_ascii_ci(&expected, provided_signature_hex.trim().as_bytes()) {
        Ok(())
    } else {
        Err("SignatureDoesNotMatch")
    }
}

