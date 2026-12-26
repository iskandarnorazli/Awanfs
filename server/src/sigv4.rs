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
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        // SAFETY: `x` and `y` are valid stack locals; `read_volatile` prevents
        // the compiler from turning this constant-time fold into a short-circuit branch.
        let lx = unsafe { std::ptr::read_volatile(&x) }.to_ascii_lowercase();
        let ly = unsafe { std::ptr::read_volatile(&y) }.to_ascii_lowercase();
        diff |= lx ^ ly;
    }
    unsafe { std::ptr::read_volatile(&diff) == 0 }
}

#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
static FAULT_TAMPER_SIGV4: AtomicBool = AtomicBool::new(false);

#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
pub fn set_fault_tamper_sigv4(tamper: bool) {
    FAULT_TAMPER_SIGV4.store(tamper, Ordering::SeqCst);
}

/// Default maximum number of derived signing keys cached in memory (#858).
pub const DEFAULT_MAX_ENTRIES: usize = 1024;

/// Salted-tag key: `(256-bit dual-keyed SipHash-2-4-128 tag, date, region, service)`.
/// Never stores the plaintext secret key in memory (#858, #879) and `Debug` never prints it (#501).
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

static PROCESS_TAG_SALT: std::sync::OnceLock<[u8; 32]> = std::sync::OnceLock::new();

#[inline]
fn process_tag_salt() -> &'static [u8; 32] {
    PROCESS_TAG_SALT.get_or_init(generate_cache_salt)
}

/// Standard SipHash-2-4-128 (Aumasson & Bernstein reference specification: 128-bit key `(k0, k1)`,
/// 128-bit output via `v1 ^= 0xee`, 4 finalization rounds for `h0`, then `v1 ^= 0xdd` + 4 rounds
/// for `h1`). Constant-time ARX operations, zero heap allocations, Miri-safe.
#[inline]
fn siphash_2_4_128(k0: u64, k1: u64, msg: &[u8]) -> [u8; 16] {
    let mut v0 = 0x736f_6d65_7073_6575u64 ^ k0;
    let mut v1 = 0x646f_7261_6e64_6f6du64 ^ k1 ^ 0xee;
    let mut v2 = 0x6c79_6765_6e65_7261u64 ^ k0;
    let mut v3 = 0x7465_6462_7974_6573u64 ^ k1;

    macro_rules! sipround {
        () => {
            v0 = v0.wrapping_add(v1);
            v1 = v1.rotate_left(13);
            v1 ^= v0;
            v0 = v0.rotate_left(32);
            v2 = v2.wrapping_add(v3);
            v3 = v3.rotate_left(16);
            v3 ^= v2;
            v0 = v0.wrapping_add(v3);
            v3 = v3.rotate_left(21);
            v3 ^= v0;
            v2 = v2.wrapping_add(v1);
            v1 = v1.rotate_left(17);
            v1 ^= v2;
            v2 = v2.rotate_left(32);
        };
    }

    let (chunks, rem) = msg.as_chunks::<8>();
    for &chunk in chunks {
        let m = u64::from_le_bytes(chunk);
        v3 ^= m;
        sipround!();
        sipround!();
        v0 ^= m;
    }

    let mut b = ((msg.len() as u64) & 0xff) << 56;
    for (i, &byte) in rem.iter().enumerate() {
        b |= (byte as u64) << (i * 8);
    }
    v3 ^= b;
    sipround!();
    sipround!();
    v0 ^= b;

    v2 ^= 0xee;
    sipround!();
    sipround!();
    sipround!();
    sipround!();
    let h0 = v0 ^ v1 ^ v2 ^ v3;

    v1 ^= 0xdd;
    sipround!();
    sipround!();
    sipround!();
    sipround!();
    let h1 = v0 ^ v1 ^ v2 ^ v3;

    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&h0.to_le_bytes());
    out[8..].copy_from_slice(&h1.to_le_bytes());
    out
}

/// Computes the per-process OS-CSPRNG-salted 256-bit secret tag using two independent
/// 128-bit-keyed SipHash-2-4-128 lanes (256-bit secret salt, 256-bit output / 128-bit
/// collision bound, zero HMAC-SHA256 compression rounds, zero heap allocations, #879).
///
/// Precomputed once per IAM user on load/reload (`Iam::parse`) and once per `aws-chunked`
/// stream (`ChunkVerifier::for_request_with`), and used directly for untagged lookups so
/// plaintext secret keys are never stored in `CacheKey` or `Debug` output (#858).
#[inline]
pub(crate) fn compute_secret_tag(secret_key: &str) -> [u8; 32] {
    let salt = process_tag_salt();
    let k0a = u64::from_le_bytes(salt[0..8].try_into().expect("salt[0..8]"));
    let k1a = u64::from_le_bytes(salt[8..16].try_into().expect("salt[8..16]"));
    let k0b = u64::from_le_bytes(salt[16..24].try_into().expect("salt[16..24]"));
    let k1b = u64::from_le_bytes(salt[24..32].try_into().expect("salt[24..32]"));
    let bytes = secret_key.as_bytes();
    let a = siphash_2_4_128(k0a, k1a, bytes);
    let b = siphash_2_4_128(k0b, k1b, bytes);
    let mut out = [0u8; 32];
    out[..16].copy_from_slice(&a);
    out[16..].copy_from_slice(&b);
    out
}

/// Stack RAII guard wiping a derived 32-byte signing key on scope exit (including early `?` returns).
pub(crate) struct ZeroizeKey(pub(crate) [u8; 32]);

impl Drop for ZeroizeKey {
    fn drop(&mut self) {
        crate::sse::zeroize(&mut self.0);
    }
}

/// Pack up to `N * 8` bytes into `[u64; N]` (little-endian, zero-padded).
#[inline]
fn pack_u64s<const N: usize>(bytes: &[u8]) -> [u64; N] {
    let mut buf = [0u8; 32];
    debug_assert!(N <= 4 && bytes.len() <= N * 8);
    buf[..bytes.len()].copy_from_slice(bytes);
    let mut out = [0u64; N];
    let mut i = 0;
    while i < N {
        out[i] = u64::from_le_bytes(buf[i * 8..(i + 1) * 8].try_into().expect("8 bytes"));
        i += 1;
    }
    out
}

/// Lock-free, all-atomic single-entry fast slot for the hottest SigV4 signing key (#879).
///
/// Uses only `AtomicU64`/`AtomicBool` with Acquire/Release ordering (zero `unsafe`, Miri- and
/// TSan-clean) so multi-core reads (`4c`/`8c`) stay in shared L1 cache with zero `RwLock` atomic
/// RMWs and zero `HashMap` hashing on hit. All writers serialize under `SigV4KeyCache::cache`'s
/// write lock; `clear()` and `Drop` explicitly overwrite every tag and key word with `0`.
struct HotEntry {
    seq: std::sync::atomic::AtomicU64,
    valid: std::sync::atomic::AtomicBool,
    tag: [std::sync::atomic::AtomicU64; 4],
    key: [std::sync::atomic::AtomicU64; 4],
    date8: std::sync::atomic::AtomicU64,
    region_len: std::sync::atomic::AtomicU64,
    region: [std::sync::atomic::AtomicU64; 4],
    service_len: std::sync::atomic::AtomicU64,
    service: [std::sync::atomic::AtomicU64; 2],
}

impl HotEntry {
    fn new() -> Self {
        Self {
            seq: std::sync::atomic::AtomicU64::new(0),
            valid: std::sync::atomic::AtomicBool::new(false),
            tag: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            key: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            date8: std::sync::atomic::AtomicU64::new(0),
            region_len: std::sync::atomic::AtomicU64::new(0),
            region: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            service_len: std::sync::atomic::AtomicU64::new(0),
            service: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
        }
    }

    #[inline]
    fn try_get(
        &self,
        secret_tag: &[u8; 32],
        date_yyyymmdd: &str,
        region: &str,
        service: &str,
    ) -> Option<[u8; 32]> {
        if date_yyyymmdd.len() != 8 || region.len() > 32 || service.len() > 16 {
            return None;
        }
        let s1 = self.seq.load(Ordering::Acquire);
        if s1 == 0 || (s1 & 1) != 0 || !self.valid.load(Ordering::Acquire) {
            return None;
        }
        let want_date = u64::from_le_bytes(date_yyyymmdd.as_bytes().try_into().ok()?);
        if self.date8.load(Ordering::Acquire) != want_date {
            return None;
        }
        if self.service_len.load(Ordering::Acquire) != service.len() as u64
            || self.region_len.load(Ordering::Acquire) != region.len() as u64
        {
            return None;
        }
        let want_tag: [u64; 4] = pack_u64s(secret_tag);
        for i in 0..4 {
            if self.tag[i].load(Ordering::Acquire) != want_tag[i] {
                return None;
            }
        }
        let want_svc: [u64; 2] = pack_u64s(service.as_bytes());
        for i in 0..2 {
            if self.service[i].load(Ordering::Acquire) != want_svc[i] {
                return None;
            }
        }
        let want_reg: [u64; 4] = pack_u64s(region.as_bytes());
        for i in 0..4 {
            if self.region[i].load(Ordering::Acquire) != want_reg[i] {
                return None;
            }
        }
        let mut out = [0u8; 32];
        for i in 0..4 {
            let word = self.key[i].load(Ordering::Acquire);
            out[i * 8..(i + 1) * 8].copy_from_slice(&word.to_le_bytes());
        }
        let s2 = self.seq.load(Ordering::Acquire);
        if s1 == s2 {
            Some(out)
        } else {
            crate::sse::zeroize(&mut out);
            None
        }
    }

    /// Caller must hold `SigV4KeyCache::cache`'s write lock.
    fn store(
        &self,
        secret_tag: &[u8; 32],
        date_yyyymmdd: &str,
        region: &str,
        service: &str,
        signing_key: &[u8; 32],
    ) {
        if date_yyyymmdd.len() != 8 || region.len() > 32 || service.len() > 16 {
            return;
        }
        let tag_words: [u64; 4] = pack_u64s(secret_tag);
        let key_words: [u64; 4] = pack_u64s(signing_key);
        let date_word = u64::from_le_bytes(date_yyyymmdd.as_bytes().try_into().expect("8 bytes"));
        let reg_words: [u64; 4] = pack_u64s(region.as_bytes());
        let svc_words: [u64; 2] = pack_u64s(service.as_bytes());

        self.seq.fetch_add(1, Ordering::AcqRel); // odd: write in progress
        self.valid.store(false, Ordering::Release);
        for i in 0..4 {
            self.tag[i].store(tag_words[i], Ordering::Release);
            self.key[i].store(key_words[i], Ordering::Release);
            self.region[i].store(reg_words[i], Ordering::Release);
        }
        for i in 0..2 {
            self.service[i].store(svc_words[i], Ordering::Release);
        }
        self.date8.store(date_word, Ordering::Release);
        self.region_len.store(region.len() as u64, Ordering::Release);
        self.service_len.store(service.len() as u64, Ordering::Release);
        self.valid.store(true, Ordering::Release);
        self.seq.fetch_add(1, Ordering::AcqRel); // even: quiescent
    }

    /// Explicitly wipes every tag, key, and scope word with `0` (called on `clear()` and `Drop`).
    fn clear(&self) {
        self.seq.fetch_add(1, Ordering::AcqRel); // odd: clear in progress
        self.valid.store(false, Ordering::Release);
        for i in 0..4 {
            self.tag[i].store(0, Ordering::Release);
            self.key[i].store(0, Ordering::Release);
            self.region[i].store(0, Ordering::Release);
        }
        for w in &self.service {
            w.store(0, Ordering::Release);
        }
        self.date8.store(0, Ordering::Release);
        self.region_len.store(0, Ordering::Release);
        self.service_len.store(0, Ordering::Release);
        self.seq.fetch_add(1, Ordering::AcqRel); // even: cleared
    }
}

impl Drop for HotEntry {
    fn drop(&mut self) {
        self.clear();
        std::sync::atomic::compiler_fence(Ordering::SeqCst);
    }
}

pub struct SigV4KeyCache {
    max_entries: usize,
    last_iam_gen: std::sync::atomic::AtomicU64,
    clear_epoch: std::sync::atomic::AtomicU64,
    secret_tag_hmac_ops: std::sync::atomic::AtomicU64,
    key_derivations: std::sync::atomic::AtomicU64,
    #[cfg(any(test, debug_assertions))]
    inline_tag_ops: std::sync::atomic::AtomicU64,
    hot: HotEntry,
    cache: RwLock<HashMap<CacheKey, CachedSigningKey>>,
}

impl Drop for SigV4KeyCache {
    fn drop(&mut self) {
        self.hot.clear();
        self.cache.get_mut().clear();
    }
}

impl SigV4KeyCache {
    pub fn new() -> Self {
        Self::with_max_entries(DEFAULT_MAX_ENTRIES)
    }

    pub fn with_max_entries(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            last_iam_gen: std::sync::atomic::AtomicU64::new(0),
            clear_epoch: std::sync::atomic::AtomicU64::new(0),
            secret_tag_hmac_ops: std::sync::atomic::AtomicU64::new(0),
            key_derivations: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, debug_assertions))]
            inline_tag_ops: std::sync::atomic::AtomicU64::new(0),
            hot: HotEntry::new(),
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

    /// Number of `HMAC-SHA256` secret-tag computations performed on cache lookups (#879).
    pub fn secret_tag_hmac_count(&self) -> u64 {
        self.secret_tag_hmac_ops.load(Ordering::Relaxed)
    }

    /// Number of full 4-step SigV4 signing-key derivations performed on cache misses.
    pub fn key_derivations(&self) -> u64 {
        self.key_derivations.load(Ordering::Relaxed)
    }

    /// Number of inline (non-precomputed) secret-tag computations performed in `get_or_derive`.
    /// Compiled only in test/debug builds so release cache hits execute zero shared atomic writes.
    #[cfg(any(test, debug_assertions))]
    pub fn inline_tag_count(&self) -> u64 {
        self.inline_tag_ops.load(Ordering::Relaxed)
    }

    /// Clears and zeroizes every cached entry (called on IAM reload / credential rotation, #858).
    /// Bumps `clear_epoch` under the write lock so any concurrent in-flight derivation started
    /// before this clear will not re-insert a revoked key.
    pub fn clear(&self) {
        let mut guard = self.cache.write();
        self.clear_epoch.fetch_add(1, Ordering::AcqRel);
        self.hot.clear();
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

    /// Looks up or derives the SigV4 signing key using a precomputed per-process salted
    /// `secret_tag` (zero per-request tag computation and lock-free hot-slot hit, #879).
    pub(crate) fn get_or_derive_with_tag(
        &self,
        secret_tag: &[u8; 32],
        secret_key: &str,
        date_yyyymmdd: &str,
        region: &str,
        service: &str,
    ) -> [u8; 32] {
        if let Some(derived) = self.hot.try_get(secret_tag, date_yyyymmdd, region, service) {
            return derived;
        }
        let epoch_before = self.clear_epoch.load(Ordering::Acquire);
        let lookup = (secret_tag, date_yyyymmdd, region, service);
        if let Some(derived) = self.cache.read().get(&lookup as &dyn CacheKeyRef) {
            return derived.0;
        }

        self.key_derivations.fetch_add(1, Ordering::Relaxed);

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
            *secret_tag,
            date_yyyymmdd.to_string(),
            region.to_string(),
            service.to_string(),
        );
        let mut guard = self.cache.write();
        if self.clear_epoch.load(Ordering::Acquire) == epoch_before {
            if guard.len() >= self.max_entries && !guard.contains_key(&key) {
                // Bounded capacity: evict and zeroize prior entries before inserting (#858).
                self.hot.clear();
                guard.clear();
            }
            guard.insert(key, CachedSigningKey(k_signing_res));
            self.hot
                .store(secret_tag, date_yyyymmdd, region, service, &k_signing_res);
        }
        k_signing_res
    }

    pub fn get_or_derive(
        &self,
        secret_key: &str,
        date_yyyymmdd: &str,
        region: &str,
        service: &str,
    ) -> [u8; 32] {
        #[cfg(any(test, debug_assertions))]
        self.inline_tag_ops.fetch_add(1, Ordering::Relaxed);
        let mut secret_tag = compute_secret_tag(secret_key);
        let out = self.get_or_derive_with_tag(&secret_tag, secret_key, date_yyyymmdd, region, service);
        crate::sse::zeroize(&mut secret_tag);
        out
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

/// Hardware-accelerated SHA-256 streaming hasher (`ring::digest::Context` on native targets,
/// pure-Rust `sha2::Sha256` under Miri) with zero heap allocations (#879).
pub(crate) struct Sha256Hasher(
    #[cfg(not(miri))] ring::digest::Context,
    #[cfg(miri)] Sha256,
);

impl Sha256Hasher {
    #[inline]
    pub(crate) fn new() -> Self {
        #[cfg(not(miri))]
        {
            Self(ring::digest::Context::new(&ring::digest::SHA256))
        }
        #[cfg(miri)]
        {
            use sha2::Digest as _;
            Self(Sha256::new())
        }
    }

    #[inline]
    pub(crate) fn update(&mut self, data: &[u8]) {
        #[cfg(not(miri))]
        {
            self.0.update(data);
        }
        #[cfg(miri)]
        {
            use sha2::Digest as _;
            self.0.update(data);
        }
    }

    #[inline]
    pub(crate) fn finalize(self) -> [u8; 32] {
        #[cfg(not(miri))]
        {
            let d = self.0.finish();
            d.as_ref().try_into().expect("SHA-256 digest is 32 bytes")
        }
        #[cfg(miri)]
        {
            use sha2::Digest as _;
            self.0.finalize().into()
        }
    }
}

/// Hardware-accelerated one-shot SHA-256 (`ring::digest::SHA256` on native targets,
/// pure-Rust `sha2::Sha256` under Miri) with zero heap allocations (#879).
#[inline]
pub(crate) fn sha256_digest(data: &[u8]) -> [u8; 32] {
    #[cfg(not(miri))]
    {
        let d = ring::digest::digest(&ring::digest::SHA256, data);
        d.as_ref().try_into().expect("SHA-256 digest is 32 bytes")
    }
    #[cfg(miri)]
    {
        use sha2::Digest as _;
        Sha256::digest(data).into()
    }
}

/// Stack-allocated lowercase hex HMAC-SHA256 over multi-slice inputs (zero heap allocations).
/// Uses hardware-accelerated `ring::hmac` on native targets and pure-Rust `hmac` under Miri (#879).
pub(crate) fn hmac_sha256_hex_parts(signing_key: &[u8; 32], parts: &[&[u8]]) -> [u8; 64] {
    #[cfg(not(miri))]
    {
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, signing_key);
        let mut ctx = ring::hmac::Context::with_key(&key);
        for part in parts {
            ctx.update(part);
        }
        let tag = ctx.sign();
        let result: [u8; 32] = tag.as_ref().try_into().expect("HMAC-SHA256 tag is 32 bytes");
        hex_lower_32(&result)
    }
    #[cfg(miri)]
    {
        let mut mac = HmacSha256::new_from_slice(signing_key).expect("HMAC takes any key length");
        for part in parts {
            mac.update(part);
        }
        let result: [u8; 32] = mac.finalize().into_bytes().into();
        hex_lower_32(&result)
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn siphash_2_4_128_matches_reference_vectors() {
        // Official Aumasson & Bernstein SipHash-2-4-128 vectors for key = 00 01 .. 0f
        // and msg = 00 01 .. (len-1).
        let key: [u8; 16] = std::array::from_fn(|i| i as u8);
        let k0 = u64::from_le_bytes(key[0..8].try_into().unwrap());
        let k1 = u64::from_le_bytes(key[8..16].try_into().unwrap());

        let expected: &[(usize, [u8; 16])] = &[
            (
                0,
                [
                    0xa3, 0x81, 0x7f, 0x04, 0xba, 0x25, 0xa8, 0xe6, 0x6d, 0xf6, 0x72, 0x14, 0xc7,
                    0x55, 0x02, 0x93,
                ],
            ),
            (
                1,
                [
                    0xda, 0x87, 0xc1, 0xd8, 0x6b, 0x99, 0xaf, 0x44, 0x34, 0x76, 0x59, 0x11, 0x9b,
                    0x22, 0xfc, 0x45,
                ],
            ),
            (
                7,
                [
                    0xa1, 0xf1, 0xeb, 0xbe, 0xd8, 0xdb, 0xc1, 0x53, 0xc0, 0xb8, 0x4a, 0xa6, 0x1f,
                    0xf0, 0x82, 0x39,
                ],
            ),
            (
                8,
                [
                    0x3b, 0x62, 0xa9, 0xba, 0x62, 0x58, 0xf5, 0x61, 0x0f, 0x83, 0xe2, 0x64, 0xf3,
                    0x14, 0x97, 0xb4,
                ],
            ),
            (
                15,
                [
                    0x54, 0x93, 0xe9, 0x99, 0x33, 0xb0, 0xa8, 0x11, 0x7e, 0x08, 0xec, 0x0f, 0x97,
                    0xcf, 0xc3, 0xd9,
                ],
            ),
            (
                63,
                [
                    0x51, 0x50, 0xd1, 0x77, 0x2f, 0x50, 0x83, 0x4a, 0x50, 0x3e, 0x06, 0x9a, 0x97,
                    0x3f, 0xbd, 0x7c,
                ],
            ),
        ];

        for &(len, want) in expected {
            let msg: Vec<u8> = (0..len).map(|i| i as u8).collect();
            let got = siphash_2_4_128(k0, k1, &msg);
            assert_eq!(got, want, "SipHash-2-4-128 mismatch for len={len}");
        }
    }

    #[test]
    fn cache_key_debug_redacts_tag_and_never_stores_plaintext_secret() {
        let secret = "top-secret-key-879-NEVER-STORE-OR-PRINT";
        let tag = compute_secret_tag(secret);
        assert_ne!(tag, [0u8; 32]);
        assert_ne!(&tag[..16], &tag[16..], "two independent SipHash lanes must differ");
        assert_ne!(tag, compute_secret_tag("top-secret-key-879-DIFFERENT-SECRET!!"));

        let key = CacheKey(
            tag,
            "20261225".to_string(),
            "us-east-1".to_string(),
            "s3".to_string(),
        );
        let dbg = format!("{key:?}");
        assert_eq!(
            dbg,
            "CacheKey(\"<redacted>\", \"20261225\", \"us-east-1\", \"s3\")"
        );
        assert!(!format!("{key:#?}").contains(secret));
    }

    #[test]
    fn hot_entry_stores_hits_and_zeroizes_every_word_on_clear() {
        let hot = HotEntry::new();
        let tag = compute_secret_tag("hot-entry-secret-879");
        let sk = [0xA5u8; 32];
        assert_eq!(hot.try_get(&tag, "20261225", "us-east-1", "s3"), None);

        hot.store(&tag, "20261225", "us-east-1", "s3", &sk);
        assert_eq!(hot.try_get(&tag, "20261225", "us-east-1", "s3"), Some(sk));
        // Wrong tag / date / region / service must miss.
        let other_tag = compute_secret_tag("hot-entry-other-secret-879");
        assert_eq!(hot.try_get(&other_tag, "20261225", "us-east-1", "s3"), None);
        assert_eq!(hot.try_get(&tag, "20261226", "us-east-1", "s3"), None);
        assert_eq!(hot.try_get(&tag, "20261225", "eu-west-1", "s3"), None);
        assert_eq!(hot.try_get(&tag, "20261225", "us-east-1", "sts"), None);

        hot.clear();
        assert_eq!(hot.try_get(&tag, "20261225", "us-east-1", "s3"), None);
        assert_eq!(hot.try_get(&[0u8; 32], "00000000", "", ""), None);
        assert!(!hot.valid.load(Ordering::Acquire));
        for w in &hot.tag {
            assert_eq!(w.load(Ordering::Acquire), 0);
        }
        for w in &hot.key {
            assert_eq!(w.load(Ordering::Acquire), 0);
        }
    }

    #[test]
    fn ring_sha256_and_hmac_match_pure_rust_reference() {
        use sha2::Digest as _;
        let key = [0x42u8; 32];
        for len in [0usize, 1, 55, 56, 63, 64, 65, 128, 4096] {
            let payload: Vec<u8> = (0..len).map(|i| (i * 31 + 7) as u8).collect();
            let ref_hash: [u8; 32] = Sha256::digest(&payload).into();
            assert_eq!(sha256_digest(&payload), ref_hash);

            let mut h = Sha256Hasher::new();
            let mid = len / 2;
            h.update(&payload[..mid]);
            h.update(&payload[mid..]);
            assert_eq!(h.finalize(), ref_hash);

            let mut mac = HmacSha256::new_from_slice(&key).unwrap();
            mac.update(&payload[..mid]);
            mac.update(&payload[mid..]);
            let ref_mac: [u8; 32] = mac.finalize().into_bytes().into();
            let ref_hex = hex_lower_32(&ref_mac);
            assert_eq!(
                hmac_sha256_hex_parts(&key, &[&payload[..mid], &payload[mid..]]),
                ref_hex
            );
        }
    }
}

