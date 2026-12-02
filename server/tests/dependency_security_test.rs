//! Regression checks ensuring `server/Cargo.lock` resolves known RustSec advisories.

const CARGO_LOCK: &str = include_str!("../Cargo.lock");

fn parse_semver_triple(version: &str) -> (u64, u64, u64) {
    let core = version.split(['-', '+']).next().unwrap_or(version);
    let mut parts = core.split('.');
    let major = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    let minor = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    let patch = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    (major, minor, patch)
}

fn lockfile_versions(crate_name: &str) -> Vec<String> {
    let mut versions = Vec::new();
    let mut cur_name: Option<&str> = None;
    let mut cur_version: Option<&str> = None;
    for line in CARGO_LOCK.lines() {
        let trimmed = line.trim();
        if trimmed == "[[package]]" {
            if cur_name == Some(crate_name) {
                if let Some(v) = cur_version {
                    versions.push(v.to_string());
                }
            }
            cur_name = None;
            cur_version = None;
        } else if let Some(rest) = trimmed.strip_prefix("name = \"") {
            cur_name = rest.strip_suffix('"');
        } else if let Some(rest) = trimmed.strip_prefix("version = \"") {
            cur_version = rest.strip_suffix('"');
        }
    }
    if cur_name == Some(crate_name) {
        if let Some(v) = cur_version {
            versions.push(v.to_string());
        }
    }
    versions
}

fn assert_crate_at_least(crate_name: &str, min_version: (u64, u64, u64), advisory: &str) {
    let versions = lockfile_versions(crate_name);
    assert!(
        !versions.is_empty(),
        "expected at least one `{crate_name}` entry in server/Cargo.lock ({advisory})"
    );
    for ver in versions {
        let parsed = parse_semver_triple(&ver);
        assert!(
            parsed >= min_version,
            "{advisory}: `{crate_name}` {ver} is older than required {}.{}.{}",
            min_version.0,
            min_version.1,
            min_version.2
        );
    }
}

#[test]
fn cargo_lock_url_patched_for_rustsec_2026_0592() {
    assert_crate_at_least("url", (2, 5, 9), "RUSTSEC-2026-0592");
}

#[test]
fn cargo_lock_lru_patched_for_rustsec_2026_0002_and_0253() {
    let versions = lockfile_versions("lru");
    assert!(
        versions.iter().any(|v| parse_semver_triple(v) >= (0, 18, 2)),
        "RUSTSEC-2026-0002 / RUSTSEC-2026-0253: expected direct `lru` >= 0.18.2 in server/Cargo.lock, found {versions:?}"
    );
    for ver in &versions {
        let parsed = parse_semver_triple(ver);
        if parsed >= (0, 8, 0) {
            assert!(
                parsed >= (0, 18, 2),
                "RUSTSEC-2026-0002 / RUSTSEC-2026-0253: `lru` {ver} is older than required 0.18.2"
            );
        }
    }
}

#[test]
fn lru_pop_and_payload_cache_eviction_are_panic_safe() {
    use bytes::Bytes;
    use lru::LruCache;
    use std::num::NonZeroUsize;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    use std::hash::{Hash, Hasher};

    struct PanicDropKey(u64, bool);
    impl PartialEq for PanicDropKey {
        fn eq(&self, other: &Self) -> bool {
            self.0 == other.0
        }
    }
    impl Eq for PanicDropKey {}
    impl Hash for PanicDropKey {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.0.hash(state);
        }
    }
    impl Drop for PanicDropKey {
        fn drop(&mut self) {
            if self.1 {
                panic!("simulated key drop panic during LruCache::pop");
            }
        }
    }

    let mut map = LruCache::new(NonZeroUsize::new(4).unwrap());
    map.put(PanicDropKey(1, false), 10);
    map.put(PanicDropKey(2, true), 20);
    let probe = PanicDropKey(2, false);
    let res = catch_unwind(AssertUnwindSafe(|| {
        let _ = map.pop(&probe);
    }));
    assert!(res.is_err());
    assert_eq!(map.get(&PanicDropKey(1, false)), Some(&10));
    assert_eq!(map.len(), 1);
    map.clear();

    // Exercise PayloadCache insert, LRU eviction, entry-cap eviction, and remove.
    let cache = s3_server::cache::PayloadCache::with_entry_cap(16, 2);
    cache.insert(1, 10, Bytes::from_static(b"aaaaaaaa"));
    cache.insert(1, 20, Bytes::from_static(b"bbbbbbbb"));
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.current_bytes(), 16);
    cache.insert(1, 30, Bytes::from_static(b"cccccccc"));
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.current_bytes(), 16);
    assert!(cache.get(1, 10).is_none());
    assert_eq!(cache.get(1, 20).as_deref(), Some(&b"bbbbbbbb"[..]));
    cache.remove(1, 20);
    assert_eq!(cache.current_bytes(), 8);
}
