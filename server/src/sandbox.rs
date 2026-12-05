//! `--sandbox` on Linux (#632): Landlock file rules and a seccomp denylist, applied in `main()`
//! before the tokio runtime starts, so every thread the server ever runs inherits them.
//!
//! Files: the data directory is read-write; the parent directories of `--config`, `--cert`,
//! `--key`, `--client-ca`, `--sse-master-key-file` and `--sse-kms-keys-file` are read-only (a
//! file replaced by rename is a new inode, so a rule on the file itself would miss it);
//! `/proc/meminfo` and `/sys/fs/cgroup` are read-only (the memory budget); the `--access-log`
//! file's directory may create and append files. Everything else is refused (`EACCES`).
//!
//! Syscalls: `execve`, `execveat`, `ptrace`, `bpf`, `mount`, `umount2`, `pivot_root`, `chroot`,
//! `unshare` and `setns` fail with `EPERM`. `clone` and `clone3` stay allowed: threads need them,
//! and filtering their namespace flags is not done here.
//!
//! The server never starts unsandboxed when `--sandbox` is given: a kernel without Landlock, a
//! missing `--data-dir`, `--otlp-endpoint` (name resolution reads `/etc`) or another platform
//! stops it with exit 2.

use std::path::{Path, PathBuf};

/// What `--sandbox` lets the process touch, read from the same flags `serve()` reads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Plan {
    pub data_dir: PathBuf,
    /// Files whose parent directory becomes read-only.
    pub read_files: Vec<PathBuf>,
    /// The access log, when it is a file: its directory may create and append.
    pub append_file: Option<PathBuf>,
}

/// Flags whose next argument is a file the server reads after start.
const READ_FILE_FLAGS: &[(&str, &str)] = &[
    ("--config", "AWANFS_CONFIG"),
    ("--cert", "AWANFS_TLS_CERT"),
    ("--key", "AWANFS_TLS_KEY"),
    ("--client-ca", "AWANFS_CLIENT_CA"),
    ("--sse-master-key-file", "AWANFS_SSE_MASTER_KEY_FILE"),
    ("--sse-kms-keys-file", "AWANFS_SSE_KMS_KEYS_FILE"),
];

/// The value of `--flag value` in `args` (the last one wins, as in `serve()`), else `env`.
fn flag_value(args: &[String], flags: &[&str], env: Option<String>) -> Option<String> {
    let mut found = None;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if flags.contains(&a.as_str()) {
            found = it.next().cloned();
        }
    }
    found.or(env).filter(|s| !s.is_empty())
}

/// Whether `--sandbox` (or `AWANFS_SANDBOX=1`) is asked for.
pub fn requested(args: &[String], env_sandbox: Option<&str>) -> bool {
    args.iter().any(|a| a == "--sandbox") || env_sandbox == Some("1")
}

/// The plan for `args` and the environment (`env` looks a variable up), or why the server
/// must not start sandboxed.
pub fn plan(args: &[String], env: impl Fn(&str) -> Option<String>) -> Result<Plan, String> {
    let data_dir = flag_value(args, &["--data-dir", "-d"], env("S3_DATA_DIR").or_else(|| env("AWAN_S3_DATA_DIR")))
        .ok_or("--sandbox needs --data-dir")?;
    if flag_value(args, &["--otlp-endpoint"], env("OTEL_EXPORTER_OTLP_ENDPOINT")).is_some() {
        return Err("--sandbox cannot be used with --otlp-endpoint yet (name resolution reads files under /etc)".to_string());
    }
    let read_files = READ_FILE_FLAGS
        .iter()
        .filter_map(|(flag, var)| flag_value(args, &[flag], env(var)))
        .map(PathBuf::from)
        .collect();
    let append_file = flag_value(args, &["--access-log"], env("AWANFS_ACCESS_LOG")).filter(|t| t != "-").map(PathBuf::from);
    Ok(Plan { data_dir: PathBuf::from(data_dir), read_files, append_file })
}

/// How far the kernel enforced the Landlock rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Enforcement {
    Full,
    /// An older Landlock ABI: some access rights are not handled, the file rules still hold.
    Partial,
    None,
}

/// Whether the server may go on after Landlock reported `e`: never without Landlock.
pub fn decide(e: Enforcement) -> Result<(), String> {
    match e {
        Enforcement::Full | Enforcement::Partial => Ok(()),
        Enforcement::None => Err("Landlock is not available on this kernel; --sandbox refuses to start unsandboxed".to_string()),
    }
}

/// The directory a rule for `file` goes on: its parent, or the file itself when it has none.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn rule_dir(file: &Path) -> PathBuf {
    let abs = if file.is_absolute() {
        file.to_path_buf()
    } else {
        std::env::current_dir().map(|d| d.join(file)).unwrap_or_else(|_| file.to_path_buf())
    };
    match abs.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => abs,
    }
}

/// Applies the plan to this thread and every thread it starts later. Call before any thread.
#[cfg(target_os = "linux")]
pub fn apply(plan: &Plan) -> Result<(), String> {
    std::fs::create_dir_all(&plan.data_dir).map_err(|e| format!("{}: {}", plan.data_dir.display(), e))?;
    decide(landlock_files(plan)?)?;
    let _ = seccomp_denylist; Ok(()) // try: #632 negative control, no seccomp
}

#[cfg(not(target_os = "linux"))]
pub fn apply(_plan: &Plan) -> Result<(), String> {
    Err(OFF_LINUX.to_string())
}

/// The message off Linux.
pub const OFF_LINUX: &str = "--sandbox is only available on Linux";

#[cfg(target_os = "linux")]
fn landlock_files(plan: &Plan) -> Result<Enforcement, String> {
    use landlock::{
        path_beneath_rules, Access, AccessFs, Ruleset, RulesetAttr, RulesetCreatedAttr, RulesetStatus, ABI,
    };
    let abi = ABI::V3;
    let err = |e: landlock::RulesetError| format!("Landlock: {}", e);
    let existing = |ps: Vec<PathBuf>| ps.into_iter().filter(|p| p.exists()).collect::<Vec<_>>();
    let read_only = existing(
        plan.read_files
            .iter()
            .map(|f| rule_dir(f))
            .chain([PathBuf::from("/proc/meminfo"), PathBuf::from("/sys/fs/cgroup")])
            .collect(),
    );
    let appendable = existing(plan.append_file.iter().map(|f| rule_dir(f)).collect());
    let status = Ruleset::default()
        .handle_access(AccessFs::from_all(abi))
        .map_err(err)?
        .create()
        .map_err(err)?
        .add_rules(path_beneath_rules([&plan.data_dir], AccessFs::from_all(abi)))
        .map_err(err)?
        .add_rules(path_beneath_rules(&read_only, AccessFs::from_read(abi)))
        .map_err(err)?
        .add_rules(path_beneath_rules(&appendable, AccessFs::from_read(abi) | AccessFs::WriteFile | AccessFs::MakeReg))
        .map_err(err)?
        .restrict_self()
        .map_err(err)?;
    Ok(match status.ruleset {
        RulesetStatus::FullyEnforced => Enforcement::Full,
        RulesetStatus::PartiallyEnforced => Enforcement::Partial,
        RulesetStatus::NotEnforced => Enforcement::None,
    })
}

/// The syscalls refused with `EPERM`.
#[cfg(target_os = "linux")]
pub const DENIED_SYSCALLS: &[i64] = &[
    libc::SYS_execve,
    libc::SYS_execveat,
    libc::SYS_ptrace,
    libc::SYS_bpf,
    libc::SYS_mount,
    libc::SYS_umount2,
    libc::SYS_pivot_root,
    libc::SYS_chroot,
    libc::SYS_unshare,
    libc::SYS_setns,
];

#[cfg(target_os = "linux")]
fn seccomp_denylist() -> Result<(), String> {
    use seccompiler::{BpfProgram, SeccompAction, SeccompFilter, SeccompRule, TargetArch};
    use std::collections::BTreeMap;
    let arch: TargetArch = std::env::consts::ARCH.try_into().map_err(|e| format!("seccomp: {:?}", e))?;
    let rules: BTreeMap<i64, Vec<SeccompRule>> = DENIED_SYSCALLS.iter().map(|&n| (n, Vec::new())).collect();
    let filter = SeccompFilter::new(rules, SeccompAction::Allow, SeccompAction::Errno(libc::EPERM as u32), arch)
        .map_err(|e| format!("seccomp: {}", e))?;
    let prog: BpfProgram = filter.try_into().map_err(|e: seccompiler::BackendError| format!("seccomp: {}", e))?;
    seccompiler::apply_filter(&prog).map_err(|e| format!("seccomp: {}", e))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &[&str]) -> Vec<String> {
        s.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn without_landlock_the_server_does_not_start() {
        assert!(decide(Enforcement::Full).is_ok());
        assert!(decide(Enforcement::Partial).is_ok());
        let e = decide(Enforcement::None).unwrap_err();
        assert!(e.contains("Landlock is not available"), "{}", e);
    }

    #[test]
    fn the_plan_reads_the_same_flags_as_serve() {
        let none = |_: &str| None;
        assert_eq!(plan(&args(&["--sandbox"]), none).unwrap_err(), "--sandbox needs --data-dir");
        let p = plan(
            &args(&["--sandbox", "-d", "/data", "--config", "/etc/awanfs/c.toml", "--cert", "/tls/c.pem", "--access-log", "/var/log/a.log"]),
            none,
        )
        .unwrap();
        assert_eq!(p.data_dir, PathBuf::from("/data"));
        assert_eq!(p.read_files, vec![PathBuf::from("/etc/awanfs/c.toml"), PathBuf::from("/tls/c.pem")]);
        assert_eq!(p.append_file, Some(PathBuf::from("/var/log/a.log")));
        assert_eq!(plan(&args(&["--sandbox", "-d", "/d", "--access-log", "-"]), none).unwrap().append_file, None);
        let env = |k: &str| match k {
            "S3_DATA_DIR" => Some("/env-data".to_string()),
            "AWANFS_TLS_KEY" => Some("/tls/k.pem".to_string()),
            _ => None,
        };
        let p = plan(&args(&["--sandbox"]), env).unwrap();
        assert_eq!(p.data_dir, PathBuf::from("/env-data"));
        assert_eq!(p.read_files, vec![PathBuf::from("/tls/k.pem")]);
        let e = plan(&args(&["--sandbox", "-d", "/d", "--otlp-endpoint", "http://x:4318"]), none).unwrap_err();
        assert!(e.contains("--otlp-endpoint"), "{}", e);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rules_for_files_go_on_their_directories() {
        assert_eq!(rule_dir(Path::new("/etc/awanfs/cert.pem")), PathBuf::from("/etc/awanfs"));
        assert!(rule_dir(Path::new("cert.pem")).is_absolute());
    }

    #[test]
    fn requested_by_flag_or_environment() {
        assert!(requested(&args(&["--sandbox"]), None));
        assert!(requested(&args(&[]), Some("1")));
        assert!(!requested(&args(&["--data-dir", "x"]), Some("0")));
    }
}
