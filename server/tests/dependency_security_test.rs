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
