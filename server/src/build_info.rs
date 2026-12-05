//! What this binary is (#649): crate version, git commit, stored-format version and target.
//! `awanfs --version`, the first startup line and the `awanfs_build_info` gauge print the same.

/// The crate version (`server/Cargo.toml`).
pub const VERSION: &str = "9.9.9"; // try: #649 negative control, hard-coded

/// The git commit: 12 hex digits, with `-dirty` when the tree had changes, or `unknown`.
/// `build.rs` sets it; a build without it (a Docker context without `build.rs`) falls back to
/// `AWANFS_GIT_COMMIT` read at compile time, then `unknown`.
pub fn commit() -> String {
    let raw = option_env!("AWANFS_BUILD_COMMIT").or(option_env!("AWANFS_GIT_COMMIT")).unwrap_or("unknown");
    normalize_commit(raw)
}

/// A full or short hex commit becomes its first 12 digits (keeping `-dirty`); anything else
/// is `unknown`.
pub fn normalize_commit(raw: &str) -> String {
    let (hex, dirty) = match raw.strip_suffix("-dirty") {
        Some(h) => (h, "-dirty"),
        None => (raw, ""),
    };
    let hex = hex.to_ascii_lowercase();
    if hex.len() >= 12 && hex.chars().all(|c| c.is_ascii_hexdigit()) {
        format!("{}{}", &hex[..12], dirty)
    } else {
        "unknown".to_string()
    }
}

/// The target triple the binary was built for; without `build.rs`, `<arch>-<os>`.
pub fn target() -> String {
    match option_env!("AWANFS_BUILD_TARGET") {
        Some(t) if !t.is_empty() => t.to_string(),
        _ => format!("{}-{}", std::env::consts::ARCH, std::env::consts::OS),
    }
}

/// The stored-format version (`FORMAT.md`, `volume::FORMAT_VERSION`).
pub fn format() -> u32 {
    crate::volume::FORMAT_VERSION
}

/// `awanfs <version> (<commit>, format <n>, <target>)`.
pub fn version_line() -> String {
    format!("awanfs {} ({}, format {}, {})", VERSION, commit(), format(), target())
}

/// The `awanfs_build_info` gauge, ending in a newline.
pub fn metric() -> String {
    format!(
        "# HELP awanfs_build_info The running binary: crate version, git commit, stored-format version and target (#649).\n# TYPE awanfs_build_info gauge\nawanfs_build_info{{version=\"{}\",commit=\"{}\",format=\"{}\",target=\"{}\"}} 1\n",
        VERSION,
        commit(),
        format(),
        target()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commits_are_cut_to_twelve_hex_digits() {
        assert_eq!(normalize_commit("0123456789abcdef0123456789abcdef01234567"), "0123456789ab");
        assert_eq!(normalize_commit("0123456789AB-dirty"), "0123456789ab-dirty");
        assert_eq!(normalize_commit("unknown"), "unknown");
        assert_eq!(normalize_commit("abc"), "unknown");
        assert_eq!(normalize_commit("zz23456789abcd"), "unknown");
    }
}
