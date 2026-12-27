//! Native Windows service support (`awanfs service install|uninstall|start|stop|status`, #664).
//!
//! Registers AwanFS with the Windows Service Control Manager (SCM) as `NT SERVICE\awanfs`
//! (`AutoStart`, `Restart` recovery on failure), grants ACLs on the log directory and `--data-dir`,
//! routes SCM `Stop`/`Shutdown`/`Preshutdown` controls into the same graceful shutdown path as
//! Ctrl-C, and logs lifecycle events to `%ProgramData%\awanfs\logs\awanfs-service.log` and the
//! Windows Event Log.

use s3_server::clock::{Clock, SystemClock};
use std::ffi::{OsStr, OsString};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::windows::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use windows_service::service::{
    ServiceAccess, ServiceAction, ServiceActionType, ServiceControl, ServiceControlAccept,
    ServiceErrorControl, ServiceExitCode, ServiceFailureActions, ServiceFailureResetPeriod,
    ServiceInfo, ServiceSidType, ServiceStartType, ServiceState, ServiceStatus, ServiceType,
};
use windows_service::service_control_handler::{self, ServiceControlHandlerResult, ServiceStatusHandle};
use windows_service::service_manager::{ServiceManager, ServiceManagerAccess};
use windows_service::{define_windows_service, service_dispatcher, Error as ServiceError};
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_FAILED_SERVICE_CONTROLLER_CONNECT, ERROR_SERVICE_DOES_NOT_EXIST,
    ERROR_SERVICE_EXISTS, HANDLE,
};
use windows_sys::Win32::System::EventLog::{
    DeregisterEventSource, RegisterEventSourceW, ReportEventW, EVENTLOG_ERROR_TYPE,
    EVENTLOG_INFORMATION_TYPE, EVENTLOG_WARNING_TYPE,
};
use windows_sys::Win32::System::Registry::{
    RegCloseKey, RegCreateKeyExW, RegSetValueExW, HKEY, HKEY_LOCAL_MACHINE, KEY_WRITE,
    REG_DWORD, REG_EXPAND_SZ, REG_MULTI_SZ, REG_OPTION_NON_VOLATILE,
};

const SERVICE_NAME: &str = "awanfs";
const SERVICE_DISPLAY_NAME: &str = "AwanFS Object Storage";
const SERVICE_DESCRIPTION: &str = "AwanFS S3-compatible object storage server";
const SERVICE_ACCOUNT: &str = r"NT SERVICE\awanfs";
const SERVICE_TYPE: ServiceType = ServiceType::OWN_PROCESS;
const LOG_FILE_NAME: &str = "awanfs-service.log";
const STOP_WAIT_HINT: Duration = Duration::from_secs(35);
const START_WAIT_HINT: Duration = Duration::from_secs(60);

const READ_FILE_FLAGS: &[(&str, &str)] = &[
    ("--config", "AWANFS_CONFIG"),
    ("--cert", "AWANFS_TLS_CERT"),
    ("--key", "AWANFS_TLS_KEY"),
    ("--client-ca", "AWANFS_CLIENT_CA"),
    ("--sse-master-key-file", "AWANFS_SSE_MASTER_KEY_FILE"),
    ("--sse-kms-keys-file", "AWANFS_SSE_KMS_KEYS_FILE"),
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

const PATH_VALUE_FLAGS: &[&str] = &[
    "--data-dir",
    "-d",
    "--config",
    "--cert",
    "--key",
    "--client-ca",
    "--sse-master-key-file",
    "--sse-kms-keys-file",
    "--sse-kms-tls-ca",
    "--sse-kms-tls-cert",
    "--sse-kms-tls-key",
    "--worm-notary-key",
    "--event-sink-ca",
    "--event-sink-cert",
    "--event-sink-key",
    "--security-audit-webhook-secret-file",
    "--security-audit-tls-ca-file",
    "--security-audit-tls-cert-file",
    "--security-audit-tls-key-file",
    "--access-log",
];

const FORWARDED_ENV_VARS: &[&str] = &[
    "AWANFS_ACCESS_KEY",
    "AWANFS_SECRET_KEY",
    "S3_PORT",
    "AWAN_S3_PORT",
    "S3_DATA_DIR",
    "AWAN_S3_DATA_DIR",
    "AWANFS_POOL_DIRS",
    "AWANFS_LISTEN",
    "AWANFS_DURABILITY",
    "AWANFS_TLS_CERT",
    "AWANFS_TLS_KEY",
    "AWANFS_PQ_TLS",
    "AWANFS_REQUIRE_PQ_TLS",
    "AWANFS_CLIENT_CA",
    "AWANFS_CLIENT_CERT",
    "AWANFS_ADMIN_LISTEN",
    "AWANFS_WEBSITE_LISTEN",
    "AWANFS_COMPACTION_RATE_MB",
    "AWANFS_AUTO_COMPACTION",
    "AWANFS_RECLAIM_WITHIN",
    "AWANFS_SCRUB_MIB_PER_SEC",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "AWANFS_EVENT_SINK",
    "AWANFS_EVENT_SINK_HMAC_SECRET",
    "AWANFS_EVENT_SINK_CA",
    "AWANFS_EVENT_SINK_CERT",
    "AWANFS_EVENT_SINK_KEY",
    "AWANFS_EVENT_SINK_QUEUE_SIZE",
    "AWANFS_SECURITY_AUDIT_SINK",
    "AWANFS_SECURITY_AUDIT_STRICT",
    "AWANFS_SECURITY_AUDIT_QUEUE_CAPACITY",
    "AWANFS_SECURITY_AUDIT_WEBHOOK_SECRET_FILE",
    "AWANFS_SECURITY_AUDIT_TLS_CA_FILE",
    "AWANFS_SECURITY_AUDIT_TLS_CERT_FILE",
    "AWANFS_SECURITY_AUDIT_TLS_KEY_FILE",
    "AWANFS_ACCESS_LOG",
    "AWANFS_CONFIG",
    "AWANFS_MEMORY_BUDGET",
    "AWANFS_REGION",
    "AWANFS_ALLOW_ANONYMOUS",
    "AWANFS_PROFILE",
    "AWANFS_VERIFY_PAYLOADS_AT_BOOT",
    "AWANFS_ALLOW_SSEC_OVER_HTTP",
    "AWANFS_SSE_MASTER_KEY_FILE",
    "AWANFS_SSE_KMS_KEYS_FILE",
    "AWANFS_SSE_KMS_PROVIDER",
    "AWANFS_SSE_KMS_ENDPOINT",
    "AWANFS_SSE_KMS_TLS_CA",
    "AWANFS_SSE_KMS_TLS_CERT",
    "AWANFS_SSE_KMS_TLS_KEY",
    "AWANFS_SSE_KMS_TLS_SERVER_NAME",
    "AWANFS_SSE_KMS_UNIX_ALLOW_GROUP",
    "AWANFS_SSE_KMS_KMIP_CIPHER",
    "AWANFS_SSE_KMS_TIMEOUT",
    "AWANFS_SSE_KMS_MAX_CONCURRENCY",
    "AWANFS_SSE_KMS_CACHE_TTL",
    "AWANFS_SSE_KMS_CACHE_MAX_ENTRIES",
    "AWANFS_SSE_KMS_ALLOW_LOCAL_FILE_IN_PRODUCTION",
    "AWANFS_WORM_NOTARY_KEY",
    "AWANFS_WORKER_THREADS",
    "AWANFS_MAX_CONNECTIONS",
    "AWANFS_PER_BUCKET_METRICS",
    "AWANFS_DEFAULT_BUCKET_OWNERSHIP",
    "AWANFS_ETAG_MODE",
    "AWAN_SENDFILE_MIN",
];

static SERVICE_ARGS: OnceLock<Vec<String>> = OnceLock::new();

define_windows_service!(ffi_service_main, service_main);

pub(crate) fn run(args: &[String]) -> i32 {
    let Some(sub) = args.first().map(String::as_str) else {
        print_service_help_to_stderr();
        return 2;
    };
    match sub {
        "--help" | "-h" | "help" => {
            print_service_help();
            0
        }
        "install" => cmd_install(&args[1..]),
        "uninstall" => cmd_uninstall(&args[1..]),
        "start" => cmd_start(&args[1..]),
        "stop" => cmd_stop(&args[1..]),
        "status" => cmd_status(&args[1..]),
        "run" => cmd_run(&args[1..]),
        other => {
            eprintln!("unknown service subcommand: {}", other);
            print_service_help_to_stderr();
            2
        }
    }
}

fn service_help_text() -> &'static str {
    "\
Usage: awanfs service <SUBCOMMAND> [OPTIONS]

Manage the AwanFS Windows service (service name: awanfs, account: NT SERVICE\\awanfs).

Subcommands:
  install [AWANFS_OPTIONS...]   Register the service (AutoStart, failure restart) and grant ACLs
  uninstall                     Stop (if running) and remove the service; keeps --data-dir intact
  start                         Start the registered Windows service and wait until running
  stop                          Stop the running Windows service cleanly and wait until stopped
  status                        Print the current Windows service state
  run [AWANFS_OPTIONS...]       Internal Service Control Manager entrypoint

Logs:
  %ProgramData%\\awanfs\\logs\\awanfs-service.log and Windows Event Log (Application, source 'awanfs')"
}

fn print_service_help() {
    println!("{}", service_help_text());
}

fn print_service_help_to_stderr() {
    eprintln!("{}", service_help_text());
}

fn service_log_dir() -> PathBuf {
    let program_data = std::env::var_os("ProgramData")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(r"C:\ProgramData"));
    program_data.join("awanfs").join("logs")
}

fn to_wide_null(s: &str) -> Vec<u16> {
    OsStr::new(s).encode_wide().chain(std::iter::once(0)).collect()
}

fn utc_timestamp_now() -> String {
    let secs = SystemClock.now_ns() / 1_000_000_000;
    let days = (secs / 86_400) as i64;
    let sod = secs % 86_400;
    let hour = sod / 3_600;
    let min = (sod % 3_600) / 60;
    let sec = sod % 60;
    // Howard Hinnant's civil-from-days algorithm.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        y, m, d, hour, min, sec
    )
}

struct EventLogSource(HANDLE);

// SAFETY: Event log HANDLE from RegisterEventSourceW is thread-safe for ReportEventW calls and
// closed once on Drop.
unsafe impl Send for EventLogSource {}
unsafe impl Sync for EventLogSource {}

impl EventLogSource {
    fn open() -> Self {
        let source = to_wide_null(SERVICE_NAME);
        // SAFETY: `source` is a NUL-terminated UTF-16 string.
        let handle = unsafe { RegisterEventSourceW(std::ptr::null(), source.as_ptr()) };
        Self(handle)
    }

    fn report(&self, event_type: u16, msg: &str) {
        if self.0.is_null() {
            return;
        }
        let wide = to_wide_null(msg);
        let strings = [wide.as_ptr()];
        // SAFETY: `self.0` is a valid event log handle and `strings` points to a NUL-terminated
        // UTF-16 string alive for the duration of the call.
        unsafe {
            ReportEventW(
                self.0,
                event_type,
                0,
                1000,
                std::ptr::null_mut(),
                1,
                0,
                strings.as_ptr(),
                std::ptr::null(),
            );
        }
    }
}

impl Drop for EventLogSource {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` came from `RegisterEventSourceW`.
            unsafe {
                DeregisterEventSource(self.0);
            }
        }
    }
}

struct ServiceLogger {
    file: Mutex<Option<File>>,
    event_log: EventLogSource,
}

impl ServiceLogger {
    fn open() -> Self {
        let log_dir = service_log_dir();
        let _ = std::fs::create_dir_all(&log_dir);
        let log_path = log_dir.join(LOG_FILE_NAME);
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .ok();
        Self {
            file: Mutex::new(file),
            event_log: EventLogSource::open(),
        }
    }

    fn write_line(&self, level: &str, event_type: u16, msg: &str) {
        let line = format!("{} [{}] {}", utc_timestamp_now(), level, msg);
        if let Ok(mut guard) = self.file.lock() {
            if let Some(ref mut f) = *guard {
                let _ = writeln!(f, "{}", line);
                let _ = f.flush();
            }
        }
        self.event_log.report(event_type, msg);
    }

    fn info(&self, msg: &str) {
        self.write_line("INFO", EVENTLOG_INFORMATION_TYPE, msg);
    }

    fn warn(&self, msg: &str) {
        self.write_line("WARN", EVENTLOG_WARNING_TYPE, msg);
    }

    fn error(&self, msg: &str) {
        self.write_line("ERROR", EVENTLOG_ERROR_TYPE, msg);
    }
}

fn normalize_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !matches!(out.components().next_back(), Some(Component::RootDir | Component::Prefix(_))) {
                    out.pop();
                }
            }
            c => out.push(c.as_os_str()),
        }
    }
    out
}

fn absolutize_path(raw: &str) -> Result<PathBuf, String> {
    let p = Path::new(raw);
    let abs = if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| format!("cannot resolve current directory for {}: {}", raw, e))?
            .join(p)
    };
    Ok(normalize_path(&abs))
}

struct InstallPlan {
    forwarded_args: Vec<String>,
    data_dirs: Vec<PathBuf>,
    read_files: Vec<PathBuf>,
    access_log_file: Option<PathBuf>,
}

fn build_install_plan(args: &[String]) -> Result<InstallPlan, String> {
    let mut forwarded = Vec::with_capacity(args.len());
    let mut data_dirs: Vec<PathBuf> = Vec::new();
    let mut flag_files: Vec<(&str, PathBuf)> = Vec::new();
    let mut access_log_file: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--pool-dirs" {
            let Some(val) = args.get(i + 1) else {
                return Err("--pool-dirs requires a comma-separated list of directories".to_string());
            };
            let mut abs_parts = Vec::new();
            for part in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let abs = absolutize_path(part)?;
                abs_parts.push(abs.to_string_lossy().into_owned());
                data_dirs.push(abs);
            }
            forwarded.push(arg.clone());
            forwarded.push(abs_parts.join(","));
            i += 2;
        } else if let Some(val) = arg.strip_prefix("--pool-dirs=") {
            let mut abs_parts = Vec::new();
            for part in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let abs = absolutize_path(part)?;
                abs_parts.push(abs.to_string_lossy().into_owned());
                data_dirs.push(abs);
            }
            forwarded.push(format!("--pool-dirs={}", abs_parts.join(",")));
            i += 1;
        } else if PATH_VALUE_FLAGS.contains(&arg.as_str()) {
            let Some(val) = args.get(i + 1) else {
                return Err(format!("{} requires a path value", arg));
            };
            forwarded.push(arg.clone());
            if arg == "--access-log" && val == "-" {
                forwarded.push(val.clone());
                access_log_file = None;
            } else {
                let abs = absolutize_path(val)?;
                let abs_str = abs.to_string_lossy().into_owned();
                forwarded.push(abs_str);
                if arg == "--data-dir" || arg == "-d" {
                    data_dirs.push(abs);
                } else if arg == "--access-log" {
                    access_log_file = Some(abs);
                } else {
                    flag_files.push((arg.as_str(), abs));
                }
            }
            i += 2;
        } else {
            forwarded.push(arg.clone());
            i += 1;
        }
    }

    if data_dirs.is_empty() {
        if let Ok(env_pool) = std::env::var("AWANFS_POOL_DIRS") {
            for part in env_pool.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                data_dirs.push(absolutize_path(part)?);
            }
        }
    }
    if data_dirs.is_empty() {
        if let Some(env_dir) = std::env::var("S3_DATA_DIR")
            .or_else(|_| std::env::var("AWAN_S3_DATA_DIR"))
            .ok()
            .filter(|s| !s.is_empty())
        {
            data_dirs.push(absolutize_path(&env_dir)?);
        }
    }

    let mut read_files = Vec::new();
    for (flag, env_var) in READ_FILE_FLAGS {
        let last_for_flag = flag_files
            .iter()
            .rev()
            .find(|(f, _)| f == flag)
            .map(|(_, p)| p.clone());
        let resolved = match last_for_flag {
            Some(p) => Some(p),
            None => std::env::var(env_var)
                .ok()
                .filter(|s| !s.is_empty())
                .map(|s| absolutize_path(&s))
                .transpose()?,
        };
        if let Some(p) = resolved {
            if !p.is_file() {
                return Err(format!("{} path does not exist: {}", flag, p.display()));
            }
            read_files.push(p);
        }
    }

    if access_log_file.is_none() {
        if let Some(env_log) = std::env::var("AWANFS_ACCESS_LOG")
            .ok()
            .filter(|s| !s.is_empty() && s != "-")
        {
            access_log_file = Some(absolutize_path(&env_log)?);
        }
    }

    Ok(InstallPlan {
        forwarded_args: forwarded,
        data_dirs,
        read_files,
        access_log_file,
    })
}

fn format_service_error(action: &str, err: &ServiceError) -> String {
    if let ServiceError::Winapi(io_err) = err {
        match io_err.raw_os_error().map(|c| c as u32) {
            Some(ERROR_ACCESS_DENIED) => {
                return format!(
                    "awanfs service {}: access denied (run from an elevated Administrator terminal)",
                    action
                );
            }
            Some(ERROR_SERVICE_EXISTS) => {
                return format!(
                    "awanfs service {}: service '{}' is already installed; run 'awanfs service uninstall' first",
                    action, SERVICE_NAME
                );
            }
            Some(ERROR_SERVICE_DOES_NOT_EXIST) => {
                return format!(
                    "awanfs service {}: service '{}' is not installed",
                    action, SERVICE_NAME
                );
            }
            _ => {}
        }
    }
    format!("awanfs service {}: {}", action, match err {
        ServiceError::Winapi(io_err) => io_err.to_string(),
        other => other.to_string(),
    })
}

fn icacls_exe() -> PathBuf {
    // F40: always invoke System32\icacls.exe explicitly, never bare "icacls" via PATH/CWD.
    let root = std::env::var_os("SystemRoot")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(r"C:\Windows"));
    root.join("System32").join("icacls.exe")
}

fn run_icacls(path: &Path, permission: &str, recursive: bool) -> Result<(), String> {
    let grant = format!("{}:{}", SERVICE_ACCOUNT, permission);
    let mut cmd = Command::new(icacls_exe());
    // F41: pass /L so icacls operates on symbolic links/junctions themselves rather than following them.
    cmd.arg(path).arg("/L").arg("/grant").arg(&grant);
    if recursive {
        cmd.arg("/T");
    }
    cmd.arg("/Q");
    let out = cmd
        .output()
        .map_err(|e| format!("failed to run icacls on {}: {}", path.display(), e))?;
    if !out.status.success() {
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(format!(
            "icacls failed on {} ({}): {}{}",
            path.display(),
            out.status,
            stdout.trim(),
            stderr.trim()
        ));
    }
    Ok(())
}

fn reg_set_value(subkey: &str, name: &str, kind: u32, data: &[u8]) -> Result<(), String> {
    let subkey_w = to_wide_null(subkey);
    let name_w = to_wide_null(name);
    let mut hkey: HKEY = std::ptr::null_mut();
    // SAFETY: `subkey_w` is NUL-terminated UTF-16 and `hkey` receives the opened/created key handle.
    let status = unsafe {
        RegCreateKeyExW(
            HKEY_LOCAL_MACHINE,
            subkey_w.as_ptr(),
            0,
            std::ptr::null(),
            REG_OPTION_NON_VOLATILE,
            KEY_WRITE,
            std::ptr::null(),
            &mut hkey,
            std::ptr::null_mut(),
        )
    };
    if status != 0 {
        return Err(format!("RegCreateKeyExW({}) failed with {}", subkey, status));
    }
    // SAFETY: `hkey` is valid, `name_w` is NUL-terminated UTF-16, and `data` has exact byte length.
    let set_status = unsafe {
        RegSetValueExW(
            hkey,
            name_w.as_ptr(),
            0,
            kind,
            data.as_ptr(),
            data.len() as u32,
        )
    };
    // SAFETY: `hkey` was opened by `RegCreateKeyExW`.
    unsafe {
        RegCloseKey(hkey);
    }
    if set_status != 0 {
        return Err(format!(
            "RegSetValueExW({}\\{}) failed with {}",
            subkey, name, set_status
        ));
    }
    Ok(())
}

fn register_event_log_source() -> Result<(), String> {
    let key = format!(r"SYSTEM\CurrentControlSet\Services\EventLog\Application\{}", SERVICE_NAME);
    let msg_file = to_wide_null(r"%SystemRoot%\System32\EventCreate.exe");
    let msg_bytes: Vec<u8> = msg_file.iter().flat_map(|u| u.to_le_bytes()).collect();
    reg_set_value(&key, "EventMessageFile", REG_EXPAND_SZ, &msg_bytes)?;
    let types: u32 = 0x0007;
    reg_set_value(&key, "TypesSupported", REG_DWORD, &types.to_le_bytes())?;
    Ok(())
}

fn persist_forwarded_env_vars() -> Result<(), String> {
    let mut pairs = Vec::new();
    for var in FORWARDED_ENV_VARS {
        if let Ok(mut val) = std::env::var(var) {
            if !val.is_empty() {
                pairs.push(format!("{}={}", var, val));
            }
            s3_server::sse::zeroize_string(&mut val);
        }
    }
    if pairs.is_empty() {
        return Ok(());
    }
    let mut wide_multi = Vec::new();
    for pair in &pairs {
        wide_multi.extend(OsStr::new(pair).encode_wide());
        wide_multi.push(0);
    }
    wide_multi.push(0);
    let mut bytes: Vec<u8> = wide_multi.iter().flat_map(|u| u.to_le_bytes()).collect();
    let key = format!(r"SYSTEM\CurrentControlSet\Services\{}", SERVICE_NAME);
    // Harden the service key DACL (SYSTEM + Administrators + NT SERVICE\awanfs only)
    // BEFORE persisting Environment values so secrets are never readable by BUILTIN\Users (#858).
    let res = s3_server::win_reg_acl::set_hardened_registry_value(
        s3_server::win_reg_acl::RegRoot::LocalMachine,
        &key,
        "Environment",
        REG_MULTI_SZ,
        &bytes,
        Some(SERVICE_ACCOUNT),
    );
    s3_server::sse::zeroize(&mut bytes);
    for w in &mut wide_multi {
        // SAFETY: volatile write wipes UTF-16 credential buffer before deallocation.
        unsafe { std::ptr::write_volatile(w, 0) };
    }
    for p in &mut pairs {
        s3_server::sse::zeroize_string(p);
    }
    res
}

fn cmd_install(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print_service_help();
        return 0;
    }

    let plan = match build_install_plan(args) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("awanfs service install: {}", e);
            return 2;
        }
    };

    let exe_path = match std::env::current_exe() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("awanfs service install: cannot locate current executable: {}", e);
            return 2;
        }
    };

    let logs_dir = service_log_dir();
    if let Err(e) = std::fs::create_dir_all(&logs_dir) {
        eprintln!(
            "awanfs service install: cannot create log directory {}: {}",
            logs_dir.display(),
            e
        );
        return 2;
    }
    for data_dir in &plan.data_dirs {
        if let Err(e) = std::fs::create_dir_all(data_dir) {
            eprintln!(
                "awanfs service install: cannot create data directory {}: {}",
                data_dir.display(),
                e
            );
            return 2;
        }
    }
    if let Some(ref access_log) = plan.access_log_file {
        if let Some(parent) = access_log.parent().filter(|p| !p.as_os_str().is_empty()) {
            if let Err(e) = std::fs::create_dir_all(parent) {
                eprintln!(
                    "awanfs service install: cannot create access log directory {}: {}",
                    parent.display(),
                    e
                );
                return 2;
            }
        }
    }

    let manager = match ServiceManager::local_computer(
        None::<&str>,
        ServiceManagerAccess::CONNECT | ServiceManagerAccess::CREATE_SERVICE,
    ) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("{}", format_service_error("install", &e));
            return 2;
        }
    };

    let mut launch_arguments: Vec<OsString> =
        Vec::with_capacity(plan.forwarded_args.len() + 2);
    launch_arguments.push(OsString::from("service"));
    launch_arguments.push(OsString::from("run"));
    for a in &plan.forwarded_args {
        launch_arguments.push(OsString::from(a));
    }

    let info = ServiceInfo {
        name: OsString::from(SERVICE_NAME),
        display_name: OsString::from(SERVICE_DISPLAY_NAME),
        service_type: SERVICE_TYPE,
        start_type: ServiceStartType::AutoStart,
        error_control: ServiceErrorControl::Normal,
        executable_path: exe_path.clone(),
        launch_arguments,
        dependencies: Vec::new(),
        account_name: Some(OsString::from(SERVICE_ACCOUNT)),
        account_password: None,
    };

    let service_access = ServiceAccess::QUERY_CONFIG
        | ServiceAccess::CHANGE_CONFIG
        | ServiceAccess::START
        | ServiceAccess::DELETE;
    let service = match manager.create_service(&info, service_access) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{}", format_service_error("install", &e));
            return 2;
        }
    };

    let configure_result = (|| -> Result<(), String> {
        service
            .set_description(SERVICE_DESCRIPTION)
            .map_err(|e| format!("failed to set description: {}", e))?;
        service
            .set_config_service_sid_info(ServiceSidType::Unrestricted)
            .map_err(|e| format!("failed to set service SID type: {}", e))?;
        service
            .set_preshutdown_timeout(STOP_WAIT_HINT)
            .map_err(|e| format!("failed to set preshutdown timeout: {}", e))?;

        let failure_actions = ServiceFailureActions {
            reset_period: ServiceFailureResetPeriod::After(Duration::from_secs(86_400)),
            reboot_msg: None,
            command: None,
            actions: Some(vec![
                ServiceAction {
                    action_type: ServiceActionType::Restart,
                    delay: Duration::from_secs(1),
                },
                ServiceAction {
                    action_type: ServiceActionType::Restart,
                    delay: Duration::from_secs(1),
                },
                ServiceAction {
                    action_type: ServiceActionType::Restart,
                    delay: Duration::from_secs(1),
                },
            ]),
        };
        service
            .update_failure_actions(failure_actions)
            .map_err(|e| format_service_error("configure failure actions", &e))?;
        service
            .set_failure_actions_on_non_crash_failures(true)
            .map_err(|e| format_service_error("enable non-crash failure actions", &e))?;

        run_icacls(&logs_dir, "(OI)(CI)M", true)?;
        for data_dir in &plan.data_dirs {
            run_icacls(data_dir, "(OI)(CI)M", true)?;
        }
        for file in &plan.read_files {
            run_icacls(file, "R", false)?;
        }
        if let Some(ref access_log) = plan.access_log_file {
            if let Some(parent) = access_log.parent().filter(|p| !p.as_os_str().is_empty()) {
                run_icacls(parent, "(OI)(CI)M", false)?;
            }
        }
        // Grant RX on the executable in case it sits under a user-owned build directory.
        run_icacls(&exe_path, "RX", false)?;
        persist_forwarded_env_vars()?;
        let _ = register_event_log_source();
        Ok(())
    })();

    if let Err(err) = configure_result {
        let _ = service.delete();
        eprintln!("awanfs service install: {}", err);
        return 2;
    }

    println!("Installed Windows service '{}':", SERVICE_NAME);
    println!("  Account:    {}", SERVICE_ACCOUNT);
    println!("  Start type: AutoStart (on boot)");
    println!("  Recovery:   Restart after 1s on failure");
    println!("  Logs:       {}", logs_dir.join(LOG_FILE_NAME).display());
    for d in &plan.data_dirs {
        println!("  Data dir:   {}", d.display());
    }
    0
}

fn wait_until_stopped(
    service: &windows_service::service::Service,
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        let status = service
            .query_status()
            .map_err(|e| format!("failed to query service status: {}", e))?;
        if status.current_state == ServiceState::Stopped {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out after {:?} waiting for service '{}' to stop (state: {:?})",
                timeout, SERVICE_NAME, status.current_state
            ));
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn cmd_uninstall(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print_service_help();
        return 0;
    }
    if !args.is_empty() {
        eprintln!("awanfs service uninstall takes no extra arguments");
        return 2;
    }

    let manager = match ServiceManager::local_computer(None::<&str>, ServiceManagerAccess::CONNECT) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("{}", format_service_error("uninstall", &e));
            return 2;
        }
    };

    let service = match manager.open_service(
        SERVICE_NAME,
        ServiceAccess::QUERY_STATUS | ServiceAccess::STOP | ServiceAccess::DELETE,
    ) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{}", format_service_error("uninstall", &e));
            return 2;
        }
    };

    match service.query_status() {
        Ok(st) if st.current_state != ServiceState::Stopped => {
            if st.current_state != ServiceState::StopPending {
                if let Err(e) = service.stop() {
                    eprintln!("awanfs service uninstall: failed to stop service: {}", e);
                    return 2;
                }
            }
            if let Err(e) = wait_until_stopped(&service, STOP_WAIT_HINT) {
                eprintln!("awanfs service uninstall: {}", e);
                return 2;
            }
        }
        Ok(_) => {}
        Err(e) => {
            eprintln!("awanfs service uninstall: failed to query service status: {}", e);
            return 2;
        }
    }

    if let Err(e) = service.delete() {
        eprintln!("{}", format_service_error("uninstall", &e));
        return 2;
    }
    drop(service);

    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        match manager.open_service(SERVICE_NAME, ServiceAccess::QUERY_STATUS) {
            Err(ServiceError::Winapi(io_err))
                if io_err.raw_os_error().map(|c| c as u32) == Some(ERROR_SERVICE_DOES_NOT_EXIST) =>
            {
                println!(
                    "Uninstalled Windows service '{}' (data directory left intact).",
                    SERVICE_NAME
                );
                return 0;
            }
            Ok(s) => drop(s),
            Err(_) => {}
        }
        std::thread::sleep(Duration::from_millis(200));
    }

    eprintln!(
        "awanfs service uninstall: service '{}' marked for deletion but still present in SCM",
        SERVICE_NAME
    );
    2
}

fn cmd_start(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print_service_help();
        return 0;
    }
    if !args.is_empty() {
        eprintln!("awanfs service start takes no extra arguments");
        return 2;
    }

    let manager = match ServiceManager::local_computer(None::<&str>, ServiceManagerAccess::CONNECT) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("{}", format_service_error("start", &e));
            return 2;
        }
    };

    let service = match manager.open_service(
        SERVICE_NAME,
        ServiceAccess::QUERY_STATUS | ServiceAccess::START,
    ) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{}", format_service_error("start", &e));
            return 2;
        }
    };

    match service.query_status() {
        Ok(st) if st.current_state == ServiceState::Running => {
            println!("Service '{}' is already running.", SERVICE_NAME);
            return 0;
        }
        Ok(st) if st.current_state == ServiceState::StartPending => {}
        Ok(_) => {
            if let Err(e) = service.start(&[] as &[&str]) {
                eprintln!("{}", format_service_error("start", &e));
                return 2;
            }
        }
        Err(e) => {
            eprintln!("{}", format_service_error("start", &e));
            return 2;
        }
    }

    let deadline = Instant::now() + START_WAIT_HINT;
    while Instant::now() < deadline {
        match service.query_status() {
            Ok(st) if st.current_state == ServiceState::Running => {
                println!("Service '{}' started.", SERVICE_NAME);
                return 0;
            }
            Ok(st) if st.current_state == ServiceState::Stopped => {
                eprintln!(
                    "awanfs service start: service '{}' stopped during startup (check {})",
                    SERVICE_NAME,
                    service_log_dir().join(LOG_FILE_NAME).display()
                );
                return 2;
            }
            Ok(_) => {}
            Err(e) => {
                eprintln!("{}", format_service_error("start", &e));
                return 2;
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }

    eprintln!(
        "awanfs service start: timed out waiting for service '{}' to reach Running",
        SERVICE_NAME
    );
    2
}

fn cmd_stop(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print_service_help();
        return 0;
    }
    if !args.is_empty() {
        eprintln!("awanfs service stop takes no extra arguments");
        return 2;
    }

    let manager = match ServiceManager::local_computer(None::<&str>, ServiceManagerAccess::CONNECT) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("{}", format_service_error("stop", &e));
            return 2;
        }
    };

    let service = match manager.open_service(
        SERVICE_NAME,
        ServiceAccess::QUERY_STATUS | ServiceAccess::STOP,
    ) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{}", format_service_error("stop", &e));
            return 2;
        }
    };

    match service.query_status() {
        Ok(st) if st.current_state == ServiceState::Stopped => {
            println!("Service '{}' is already stopped.", SERVICE_NAME);
            return 0;
        }
        Ok(st) if st.current_state == ServiceState::StopPending => {}
        Ok(_) => {
            if let Err(e) = service.stop() {
                eprintln!("{}", format_service_error("stop", &e));
                return 2;
            }
        }
        Err(e) => {
            eprintln!("{}", format_service_error("stop", &e));
            return 2;
        }
    }

    if let Err(e) = wait_until_stopped(&service, STOP_WAIT_HINT) {
        eprintln!("awanfs service stop: {}", e);
        return 2;
    }
    println!("Service '{}' stopped.", SERVICE_NAME);
    0
}

fn cmd_status(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print_service_help();
        return 0;
    }
    if !args.is_empty() {
        eprintln!("awanfs service status takes no extra arguments");
        return 2;
    }

    let manager = match ServiceManager::local_computer(None::<&str>, ServiceManagerAccess::CONNECT) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("{}", format_service_error("status", &e));
            return 2;
        }
    };

    let service = match manager.open_service(SERVICE_NAME, ServiceAccess::QUERY_STATUS) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{}", format_service_error("status", &e));
            return 2;
        }
    };

    match service.query_status() {
        Ok(st) => {
            println!("Service '{}': {:?}", SERVICE_NAME, st.current_state);
            if st.current_state == ServiceState::Running {
                0
            } else {
                1
            }
        }
        Err(e) => {
            eprintln!("{}", format_service_error("status", &e));
            2
        }
    }
}

fn cmd_run(args: &[String]) -> i32 {
    let _ = SERVICE_ARGS.set(args.to_vec());
    match service_dispatcher::start(SERVICE_NAME, ffi_service_main) {
        Ok(()) => 0,
        Err(ServiceError::Winapi(io_err))
            if io_err.raw_os_error().map(|c| c as u32)
                == Some(ERROR_FAILED_SERVICE_CONTROLLER_CONNECT) =>
        {
            eprintln!(
                "awanfs service run must be started by the Windows Service Control Manager \
                 (use 'awanfs service install' and 'awanfs service start')"
            );
            2
        }
        Err(e) => {
            eprintln!("awanfs service run failed: {}", e);
            2
        }
    }
}

fn set_status_quiet(handle: &ServiceStatusHandle, status: ServiceStatus) {
    let _ = handle.set_service_status(status);
}

fn service_main(_arguments: Vec<OsString>) {
    let logger = Arc::new(ServiceLogger::open());
    logger.info(&format!(
        "starting Windows service: {}",
        s3_server::build_info::version_line()
    ));

    let server_args = SERVICE_ARGS.get().cloned().unwrap_or_default();
    let shutdown_notify = Arc::new(Notify::new());
    let shutdown_triggered = Arc::new(AtomicBool::new(false));
    let status_handle_cell = Arc::new(OnceLock::<ServiceStatusHandle>::new());

    let shutdown_notify_cb = Arc::clone(&shutdown_notify);
    let shutdown_triggered_cb = Arc::clone(&shutdown_triggered);
    let status_handle_cb = Arc::clone(&status_handle_cell);
    let logger_cb = Arc::clone(&logger);

    let event_handler = move |control_event| -> ServiceControlHandlerResult {
        match control_event {
            ServiceControl::Interrogate => ServiceControlHandlerResult::NoError,
            ServiceControl::Stop | ServiceControl::Shutdown | ServiceControl::Preshutdown => {
                if !shutdown_triggered_cb.swap(true, Ordering::SeqCst) {
                    logger_cb.info(&format!(
                        "received Windows service control {:?}; initiating graceful shutdown",
                        control_event
                    ));
                    if let Some(handle) = status_handle_cb.get() {
                        set_status_quiet(
                            handle,
                            ServiceStatus {
                                service_type: SERVICE_TYPE,
                                current_state: ServiceState::StopPending,
                                controls_accepted: ServiceControlAccept::empty(),
                                exit_code: ServiceExitCode::Win32(0),
                                checkpoint: 1,
                                wait_hint: STOP_WAIT_HINT,
                                process_id: None,
                            },
                        );
                    }
                    shutdown_notify_cb.notify_one();
                }
                ServiceControlHandlerResult::NoError
            }
            _ => ServiceControlHandlerResult::NotImplemented,
        }
    };

    let status_handle = match service_control_handler::register(SERVICE_NAME, event_handler) {
        Ok(h) => h,
        Err(e) => {
            logger.error(&format!("failed to register service control handler: {}", e));
            return;
        }
    };
    let _ = status_handle_cell.set(status_handle);

    set_status_quiet(
        &status_handle,
        ServiceStatus {
            service_type: SERVICE_TYPE,
            current_state: ServiceState::StartPending,
            controls_accepted: ServiceControlAccept::empty(),
            exit_code: ServiceExitCode::Win32(0),
            checkpoint: 1,
            wait_hint: START_WAIT_HINT,
            process_id: None,
        },
    );

    let exit_code = run_service_server(&server_args, &status_handle, shutdown_notify, &logger);

    set_status_quiet(
        &status_handle,
        ServiceStatus {
            service_type: SERVICE_TYPE,
            current_state: ServiceState::Stopped,
            controls_accepted: ServiceControlAccept::empty(),
            exit_code: ServiceExitCode::Win32(exit_code),
            checkpoint: 0,
            wait_hint: Duration::default(),
            process_id: None,
        },
    );
}

fn run_service_server(
    server_args: &[String],
    status_handle: &ServiceStatusHandle,
    shutdown_notify: Arc<Notify>,
    logger: &Arc<ServiceLogger>,
) -> u32 {
    let (allocator, workers, worker_source, runtime) =
        match crate::build_runtime_for_args(server_args) {
            Ok(parts) => parts,
            Err(crate::ServeError::Exit { code, message }) => {
                logger.error(&message);
                return code as u32;
            }
            Err(crate::ServeError::Other(e)) => {
                logger.error(&format!("runtime initialization failed: {}", e));
                return 1;
            }
        };

    let ready_handle = *status_handle;
    let ready_logger = Arc::clone(logger);
    let on_ready = Box::new(move |listen_msg: &str| {
        ready_logger.info(listen_msg);
        set_status_quiet(
            &ready_handle,
            ServiceStatus {
                service_type: SERVICE_TYPE,
                current_state: ServiceState::Running,
                controls_accepted: ServiceControlAccept::STOP
                    | ServiceControlAccept::SHUTDOWN
                    | ServiceControlAccept::PRESHUTDOWN,
                exit_code: ServiceExitCode::Win32(0),
                checkpoint: 0,
                wait_hint: Duration::default(),
                process_id: None,
            },
        );
    });

    let log_logger = Arc::clone(logger);
    let on_log = Arc::new(move |msg: &str| {
        if msg.contains("failed") || msg.contains("error") {
            log_logger.error(msg);
        } else if msg.contains("still open") || msg.contains("did not finish") {
            log_logger.warn(msg);
        } else {
            log_logger.info(msg);
        }
    });

    let shutdown = Box::pin(async move {
        shutdown_notify.notified().await;
    });

    let opts = crate::ServeOptions {
        args: server_args,
        allocator,
        workers,
        worker_source,
        shutdown,
        on_ready: Some(on_ready),
        on_log: Some(on_log),
    };

    match runtime.block_on(crate::serve_with_options(opts)) {
        Ok(()) => 0,
        Err(crate::ServeError::Exit { code, message }) => {
            logger.error(&message);
            code as u32
        }
        Err(crate::ServeError::Other(e)) => {
            logger.error(&format!("server exited with error: {}", e));
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn winservice_forwards_pool_dirs_and_plans_acls_for_all_pool_drives() {
        assert!(
            FORWARDED_ENV_VARS.contains(&"AWANFS_POOL_DIRS"),
            "FORWARDED_ENV_VARS must include AWANFS_POOL_DIRS"
        );

        let args = vec![
            "--pool-dirs".to_string(),
            "rel_d0,rel_d1,rel_d2,rel_d3".to_string(),
        ];
        let plan = build_install_plan(&args).expect("pool-dirs plan must build");
        assert_eq!(plan.data_dirs.len(), 4);
        assert!(plan.data_dirs.iter().all(|p| p.is_absolute()));
        assert_eq!(plan.forwarded_args[0], "--pool-dirs");
        assert_eq!(plan.forwarded_args[1].split(',').count(), 4);

        let repeated = vec![
            "--data-dir".to_string(),
            "rep_d0".to_string(),
            "--data-dir".to_string(),
            "rep_d1".to_string(),
        ];
        let plan_rep = build_install_plan(&repeated).expect("repeated --data-dir plan must build");
        assert_eq!(plan_rep.data_dirs.len(), 2);
        assert!(plan_rep.data_dirs.iter().all(|p| p.is_absolute()));
    }
}
