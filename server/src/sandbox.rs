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

/// Fixed read-only system paths Landlock permits on Linux:
/// - `/proc/meminfo` and `/sys/fs/cgroup`: memory budget sizing (#632)
/// - `/proc/sys/kernel/random/boot_id`: same-boot ClockGuard warm-restart anchor (#800, #858)
pub const SYSTEM_READ_ONLY_PATHS: &[&str] = &[
    "/proc/meminfo",
    "/sys/fs/cgroup",
    "/proc/sys/kernel/random/boot_id",
];

/// What `--sandbox` lets the process touch, read from the same flags `serve()` reads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Plan {
    pub data_dir: PathBuf,
    /// Additional read-write pool directories from `--pool-dirs`, `AWANFS_POOL_DIRS`,
    /// or repeated `--data-dir` / `-d` flags (#858).
    pub extra_data_dirs: Vec<PathBuf>,
    /// Files whose parent directory becomes read-only.
    pub read_files: Vec<PathBuf>,
    /// Unix domain socket files (`--sse-kms-endpoint unix://...`) whose parent directory
    /// needs read+write file access for `connect(2)` across helper restarts (#899).
    pub unix_sockets: Vec<PathBuf>,
    /// The access log, when it is a file: its directory may create and append.
    pub append_file: Option<PathBuf>,
    /// Additional append-only files (such as `file://` `--event-sink`, #870).
    pub extra_append_files: Vec<PathBuf>,
}

impl Plan {
    /// Every read-write storage directory covered by this sandbox plan (deduplicated, preserving order).
    pub fn all_data_dirs(&self) -> Vec<&Path> {
        let mut out: Vec<&Path> = Vec::new();
        if !self.data_dir.as_os_str().is_empty() {
            out.push(self.data_dir.as_path());
        }
        for d in &self.extra_data_dirs {
            if !d.as_os_str().is_empty() && !out.contains(&d.as_path()) {
                out.push(d.as_path());
            }
        }
        out
    }
}

/// Flags whose next argument is a file the server reads after start.
const READ_FILE_FLAGS: &[(&str, &str)] = &[
    ("--config", "AWANFS_CONFIG"),
    ("--cert", "AWANFS_TLS_CERT"),
    ("--key", "AWANFS_TLS_KEY"),
    ("--client-ca", "AWANFS_CLIENT_CA"),
    ("--sse-master-key-file", "AWANFS_SSE_MASTER_KEY_FILE"),
    ("--sse-kms-keys-file", "AWANFS_SSE_KMS_KEYS_FILE"),
    ("--cluster-tls-cert", "AWANFS_CLUSTER_TLS_CERT"),
    ("--cluster-tls-key", "AWANFS_CLUSTER_TLS_KEY"),
    ("--cluster-tls-ca", "AWANFS_CLUSTER_TLS_CA"),
    ("--cluster-auth-token-file", "AWANFS_CLUSTER_AUTH_TOKEN_FILE"),
    ("--sse-kms-tls-ca", "AWANFS_SSE_KMS_TLS_CA"),
    ("--sse-kms-tls-cert", "AWANFS_SSE_KMS_TLS_CERT"),
    ("--sse-kms-tls-key", "AWANFS_SSE_KMS_TLS_KEY"),
    ("--worm-notary-key", "AWANFS_WORM_NOTARY_KEY"),
    ("--event-sink-ca", "AWANFS_EVENT_SINK_CA"),
    ("--event-sink-cert", "AWANFS_EVENT_SINK_CERT"),
    ("--event-sink-key", "AWANFS_EVENT_SINK_KEY"),
    ("--security-audit-webhook-secret-file", "AWANFS_SECURITY_AUDIT_WEBHOOK_SECRET_FILE"),
    ("--security-audit-tls-ca-file", "AWANFS_SECURITY_AUDIT_TLS_CA_FILE"),
    ("--security-audit-tls-cert-file", "AWANFS_SECURITY_AUDIT_TLS_CERT_FILE"),
    ("--security-audit-tls-key-file", "AWANFS_SECURITY_AUDIT_TLS_KEY_FILE"),
];

/// Extracts host from `<host>:<port>` or `[<ipv6>]:<port>` for sandbox IP-literal checks (#899).
fn endpoint_host(addr: &str) -> Option<&str> {
    let s = addr.trim();
    if let Some(rest) = s.strip_prefix('[') {
        rest.split_once("]:").map(|(h, _)| h)
    } else {
        s.rsplit_once(':').map(|(h, _)| h)
    }
}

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
    // Match `startup::parse` + `main.rs::serve_inner` exactly:
    // 1. Env `S3_DATA_DIR`/`AWAN_S3_DATA_DIR` initializes `data_dir_opt`, and `AWANFS_POOL_DIRS`
    //    initializes `pool_dirs`.
    // 2. Repeated `--data-dir`/`-d` promotes `[prev, new]` into `pool_dirs` (including when `prev`
    //    came from env, matching `startup.rs:253-264`).
    // 3. `--pool-dirs` replaces `pool_dirs`.
    // 4. `serve_inner` opens a pool ONLY when `pool_dirs.len() >= 2`; otherwise it opens
    //    `data_dir_opt` alone (and never grants RW to an unused `data_dir` when a pool is active,
    //    nor accepts a 1-dir `--pool-dirs` that `serve_inner` would ignore, #858).
    let mut data_dir_opt: Option<PathBuf> = env("S3_DATA_DIR")
        .or_else(|| env("AWAN_S3_DATA_DIR"))
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let mut pool_dirs: Vec<PathBuf> = env("AWANFS_POOL_DIRS")
        .filter(|s| !s.is_empty())
        .map(|s| {
            s.split(',')
                .map(str::trim)
                .filter(|p| !p.is_empty())
                .map(PathBuf::from)
                .collect()
        })
        .unwrap_or_default();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if a == "--data-dir" || a == "-d" {
            if let Some(d) = it.next().filter(|s| !s.is_empty()) {
                let p = PathBuf::from(d);
                if let Some(prev) = data_dir_opt.as_ref() {
                    if pool_dirs.is_empty() {
                        pool_dirs.push(prev.clone());
                    }
                    pool_dirs.push(p);
                } else {
                    data_dir_opt = Some(p);
                }
            }
        } else if a == "--pool-dirs" {
            if let Some(list) = it.next() {
                pool_dirs = list
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(PathBuf::from)
                    .collect();
            }
        }
    }

    let (data_dir, extra_data_dirs) = if pool_dirs.len() >= 2 {
        let mut all = pool_dirs;
        let first = all.remove(0);
        (first, all)
    } else if let Some(d) = data_dir_opt {
        (d, Vec::new())
    } else {
        return Err("--sandbox needs --data-dir".to_string());
    };
    if flag_value(args, &["--otlp-endpoint"], env("OTEL_EXPORTER_OTLP_ENDPOINT")).is_some() {
        return Err("--sandbox cannot be used with --otlp-endpoint yet (name resolution reads files under /etc)".to_string());
    }
    let cluster_enabled = args.iter().any(|a| a == "--cluster")
        || env("AWANFS_CLUSTER").as_deref() == Some("1");
    if cluster_enabled {
        if let Some(peers_raw) = flag_value(args, &["--cluster-peers"], env("AWANFS_CLUSTER_PEERS")) {
            for entry in peers_raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                if let Some((_, addr)) = entry.split_once('=') {
                    if addr.trim().parse::<std::net::SocketAddr>().is_err() {
                        return Err(format!(
                            "--sandbox with --cluster requires numeric IP:PORT peer addresses (DNS resolution reads files under /etc), got {:?}",
                            addr.trim()
                        ));
                    }
                }
            }
        }
    }
    let mut unix_sockets = Vec::new();
    let kms_provider = flag_value(args, &["--sse-kms-provider"], env("AWANFS_SSE_KMS_PROVIDER"));
    let kms_endpoint = flag_value(args, &["--sse-kms-endpoint"], env("AWANFS_SSE_KMS_ENDPOINT"));
    if let (Some(prov), Some(ep)) = (kms_provider.as_deref(), kms_endpoint.as_deref()) {
        let prov = prov.trim();
        let ep = ep.trim();
        if prov == "helper-rpc" {
            if let Some(sock) = ep.strip_prefix("unix://") {
                if !sock.is_empty() {
                    unix_sockets.push(PathBuf::from(sock));
                }
            } else if let Some(rest) = ep.strip_prefix("mtls://") {
                if let Some(host) = endpoint_host(rest) {
                    if host.parse::<std::net::IpAddr>().is_err() {
                        return Err(format!(
                            "--sandbox cannot be used with non-IP KMS endpoint {:?} yet (name resolution reads files under /etc); use a literal IP address or unix:// socket",
                            host
                        ));
                    }
                }
            }
        } else if prov == "kmip" {
            let rest = ep.strip_prefix("mtls://").unwrap_or(ep);
            if let Some(host) = endpoint_host(rest) {
                if host.parse::<std::net::IpAddr>().is_err() {
                    return Err(format!(
                        "--sandbox cannot be used with non-IP KMS endpoint {:?} yet (name resolution reads files under /etc); use a literal IP address",
                        host
                    ));
                }
            }
        }
    }
    let mut extra_append_files = Vec::new();
    if let Some(raw_sink) = flag_value(args, &["--event-sink"], env("AWANFS_EVENT_SINK")) {
        match crate::sink::SinkTarget::parse(&raw_sink) {
            Ok(crate::sink::SinkTarget::NdjsonFile { path }) => {
                extra_append_files.push(path);
            }
            Ok(target) if target.is_network() => {
                return Err(
                    "--sandbox cannot be used with network --event-sink targets yet (name resolution and system TLS roots read files under /etc); use file:// or disable --sandbox".to_string(),
                );
            }
            Ok(_) | Err(_) => {}
        }
    }
    if let Some(raw_audit) = flag_value(
        args,
        &["--security-audit-sink"],
        env("AWANFS_SECURITY_AUDIT_SINK"),
    ) {
        match crate::sink::SinkTarget::parse_with_flag(&raw_audit, "--security-audit-sink") {
            Ok(crate::sink::SinkTarget::NdjsonFile { path }) => {
                extra_append_files.push(path);
            }
            Ok(target) if target.is_network() => {
                return Err(
                    "--sandbox cannot be used with network --security-audit-sink targets yet (name resolution and system TLS roots read files under /etc); use file:// or ndjson+file:// or disable --sandbox".to_string(),
                );
            }
            Ok(_) | Err(_) => {}
        }
    }
    let read_files = READ_FILE_FLAGS
        .iter()
        .filter_map(|(flag, var)| flag_value(args, &[flag], env(var)))
        .map(PathBuf::from)
        .collect();
    let append_file = flag_value(args, &["--access-log"], env("AWANFS_ACCESS_LOG")).filter(|t| t != "-").map(PathBuf::from);
    Ok(Plan {
        data_dir,
        extra_data_dirs,
        read_files,
        unix_sockets,
        append_file,
        extra_append_files,
    })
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
    let dirs = plan.all_data_dirs();
    if dirs.is_empty() {
        return Err("--sandbox needs --data-dir".to_string());
    }
    for dir in dirs {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {}", dir.display(), e))?;
    }
    decide(landlock_files(plan)?)?;
    seccomp_denylist()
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
            .chain(SYSTEM_READ_ONLY_PATHS.iter().map(PathBuf::from))
            .collect(),
    );
    let socket_dirs = existing(plan.unix_sockets.iter().map(|f| rule_dir(f)).collect());
    let appendable = existing(
        plan.append_file
            .iter()
            .chain(plan.extra_append_files.iter())
            .map(|f| rule_dir(f))
            .collect(),
    );
    let rw_dirs = plan.all_data_dirs();
    let status = Ruleset::default()
        .handle_access(AccessFs::from_all(abi))
        .map_err(err)?
        .create()
        .map_err(err)?
        .add_rules(path_beneath_rules(rw_dirs, AccessFs::from_all(abi)))
        .map_err(err)?
        .add_rules(path_beneath_rules(&read_only, AccessFs::from_read(abi)))
        .map_err(err)?
        .add_rules(path_beneath_rules(
            &socket_dirs,
            AccessFs::from_read(abi) | AccessFs::WriteFile,
        ))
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

/// `kexec_file_load` syscall number (`libc` omits `SYS_kexec_file_load` on `aarch64-unknown-linux-musl`,
/// where Linux `asm-generic/unistd.h` defines `__NR_kexec_file_load = 294`).
#[cfg(all(target_os = "linux", not(all(target_arch = "aarch64", target_env = "musl"))))]
const SYS_KEXEC_FILE_LOAD: i64 = libc::SYS_kexec_file_load;
#[cfg(all(target_os = "linux", target_arch = "aarch64", target_env = "musl"))]
const SYS_KEXEC_FILE_LOAD: i64 = 294;

/// The syscalls refused with `EPERM` (F47: expanded denylist).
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
    libc::SYS_pidfd_open,
    libc::SYS_pidfd_getfd,
    libc::SYS_process_vm_readv,
    libc::SYS_process_vm_writev,
    libc::SYS_fsopen,
    libc::SYS_fsmount,
    libc::SYS_move_mount,
    libc::SYS_open_tree,
    libc::SYS_io_uring_setup,
    libc::SYS_io_uring_enter,
    libc::SYS_io_uring_register,
    libc::SYS_userfaultfd,
    libc::SYS_kexec_load,
    SYS_KEXEC_FILE_LOAD,
    libc::SYS_init_module,
    libc::SYS_finit_module,
    libc::SYS_delete_module,
    libc::SYS_keyctl,
    libc::SYS_open_by_handle_at,
];

#[cfg(target_os = "linux")]
fn seccomp_denylist() -> Result<(), String> {
    use seccompiler::{BpfProgram, SeccompAction, SeccompFilter, SeccompRule, TargetArch};
    use std::collections::BTreeMap;
    let arch: TargetArch = std::env::consts::ARCH.try_into().map_err(|e| format!("seccomp: {:?}", e))?;
    #[allow(unused_mut)]
    let mut rules: BTreeMap<i64, Vec<SeccompRule>> = DENIED_SYSCALLS.iter().map(|&n| (n, Vec::new())).collect();
    // F67: On x86_64, x32 ABI syscalls share AUDIT_ARCH_X86_64 with bit 30 (0x40000000) set.
    // Also deny the x32-tagged variant of every denied syscall so x32 ABI cannot bypass the filter.
    #[cfg(target_arch = "x86_64")]
    {
        const X32_SYSCALL_BIT: i64 = 0x4000_0000;
        // Dedicated x32-compat syscall numbers (>= 512) that differ from their x86_64 numbers:
        // execve (520), ptrace (521), kexec_load (528), process_vm_readv (539),
        // process_vm_writev (540), execveat (545).
        const X32_COMPAT_DENIED: &[i64] = &[520, 521, 528, 539, 540, 545];
        for &n in DENIED_SYSCALLS {
            rules.insert(n | X32_SYSCALL_BIT, Vec::new());
        }
        for &n in X32_COMPAT_DENIED {
            rules.insert(n | X32_SYSCALL_BIT, Vec::new());
        }
    }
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
        let p_ev = plan(&args(&["--sandbox", "-d", "/d", "--event-sink", "file:///var/log/events.ndjson"]), none).unwrap();
        assert_eq!(p_ev.extra_append_files, vec![PathBuf::from("/var/log/events.ndjson")]);
        let e_ev = plan(&args(&["--sandbox", "-d", "/d", "--event-sink", "https://collector.example:443/hook"]), none).unwrap_err();
        assert!(e_ev.contains("--event-sink"), "{}", e_ev);
        let p_aud = plan(
            &args(&[
                "--sandbox",
                "-d",
                "/d",
                "--security-audit-sink",
                "ndjson+file:///var/log/audit.ndjson",
                "--security-audit-webhook-secret-file",
                "/etc/awanfs/audit.secret",
            ]),
            none,
        )
        .unwrap();
        assert_eq!(p_aud.extra_append_files, vec![PathBuf::from("/var/log/audit.ndjson")]);
        assert_eq!(p_aud.read_files, vec![PathBuf::from("/etc/awanfs/audit.secret")]);
        let e_aud = plan(
            &args(&["--sandbox", "-d", "/d", "--security-audit-sink", "syslog+tls://siem.example:6514"]),
            none,
        )
        .unwrap_err();
        assert!(e_aud.contains("--security-audit-sink"), "{}", e_aud);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rules_for_files_go_on_their_directories() {
        assert_eq!(rule_dir(Path::new("/etc/awanfs/cert.pem")), PathBuf::from("/etc/awanfs"));
        assert!(rule_dir(Path::new("cert.pem")).is_absolute());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn denied_syscalls_includes_kexec_file_load() {
        assert!(DENIED_SYSCALLS.contains(&SYS_KEXEC_FILE_LOAD));
        #[cfg(target_arch = "aarch64")]
        assert_eq!(SYS_KEXEC_FILE_LOAD, 294);
    }

    #[test]
    fn requested_by_flag_or_environment() {
        assert!(requested(&args(&["--sandbox"]), None));
        assert!(requested(&args(&[]), Some("1")));
        assert!(!requested(&args(&["--data-dir", "x"]), Some("0")));
    }

    #[test]
    fn cluster_sandbox_allows_tls_files_and_rejects_dns_peers() {
        let none = |_: &str| None;
        let ok = plan(
            &args(&[
                "--sandbox",
                "--data-dir",
                "/data",
                "--cluster",
                "--cluster-peers",
                "1=127.0.0.1:9101,2=127.0.0.1:9102,3=127.0.0.1:9103",
                "--cluster-tls-cert",
                "/etc/awanfs/cluster.pem",
                "--cluster-tls-key",
                "/etc/awanfs/cluster.key",
                "--cluster-tls-ca",
                "/etc/awanfs/ca.pem",
            ]),
            none,
        )
        .expect("numeric IP cluster peers must pass --sandbox");
        assert!(ok.read_files.contains(&PathBuf::from("/etc/awanfs/cluster.pem")));
        assert!(ok.read_files.contains(&PathBuf::from("/etc/awanfs/cluster.key")));
        assert!(ok.read_files.contains(&PathBuf::from("/etc/awanfs/ca.pem")));

        let err = plan(
            &args(&[
                "--sandbox",
                "--data-dir",
                "/data",
                "--cluster",
                "--cluster-peers",
                "1=node1.internal:9101,2=node2.internal:9102",
            ]),
            none,
        )
        .unwrap_err();
        assert!(err.contains("numeric IP:PORT"), "unexpected error: {err}");
    }
}
