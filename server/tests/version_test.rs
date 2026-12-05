//! #649: `awanfs --version` and `-V` print one line naming the crate version, git commit,
//! stored-format version and target, exit 0 and open nothing; `/_awanfs/metrics` carries the
//! same facts as `awanfs_build_info`.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn missing_dir() -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("awanfs_version_{}_{}", std::process::id(), nanos)).join("never-created")
}

/// Runs the binary with `args`; on main (no `--version`) the server would start instead, so
/// it is killed after 20 s and the test fails on the exit code.
fn run(args: &[&str]) -> (Option<i32>, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_awanfs"))
        .args(args)
        .env("AWANFS_ALLOW_ANONYMOUS", "1")
        .env("AWANFS_LOG", "off")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s.code();
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let mut out = String::new();
    use std::io::Read;
    let _ = child.stdout.take().unwrap().read_to_string(&mut out);
    (status, out)
}

/// Checks the line against the issue's pattern, by hand (no regex crate in this build).
fn check_line(line: &str) {
    let rest = line.strip_prefix("awanfs ").unwrap_or_else(|| panic!("{:?}", line));
    let (version, rest) = rest.split_once(" (").unwrap_or_else(|| panic!("{:?}", line));
    assert_eq!(version, env!("CARGO_PKG_VERSION"), "the version is the crate's");
    let inner = rest.strip_suffix(')').unwrap_or_else(|| panic!("{:?}", line));
    let parts: Vec<&str> = inner.split(", ").collect();
    assert_eq!(parts.len(), 3, "{:?}", line);
    let commit = parts[0];
    let hex = commit.strip_suffix("-dirty").unwrap_or(commit);
    assert!(
        commit == "unknown" || (hex.len() == 12 && hex.chars().all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))),
        "commit {:?}",
        commit
    );
    assert_eq!(parts[1], format!("format {}", s3_server::volume::FORMAT_VERSION), "the format is FORMAT_VERSION");
    let (arch, rest) = parts[2].split_once('-').unwrap_or_else(|| panic!("target {:?}", parts[2]));
    let ok = |s: &str, extra: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || extra.contains(c));
    assert!(ok(arch, "") && ok(rest, "-"), "target {:?}", parts[2]);
}

#[test]
fn version_prints_one_line_and_opens_nothing() {
    for flag in ["--version", "-V"] {
        let dir = missing_dir();
        let (code, out) = run(&[flag, "--port", "0", "--data-dir", dir.to_str().unwrap()]);
        assert_eq!(code, Some(0), "{} exits 0 at once; stdout: {:?}", flag, out);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 1, "{} prints one line: {:?}", flag, out);
        check_line(lines[0]);
        assert!(!dir.exists(), "{} created the data dir {}", flag, dir.display());
        assert!(!dir.parent().unwrap().exists(), "{} created {}", flag, dir.parent().unwrap().display());
    }
}

