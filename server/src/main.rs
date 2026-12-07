//! awan-storage/server/src/main.rs
//! S3 Storage Server binary entry point

mod admin_cli;
mod update;
#[cfg(windows)]
mod winservice;

use s3_server::{AuthConfig, Durability, S3ServiceState};
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

/// glibc raises its mmap threshold after a large block is freed, so later 1 MiB buffers come from
/// the heap and stay there once freed. Under 64 clients writing then reading 1 MiB objects that
/// kept about 140 MiB: peak RSS 539.8 MiB by default, 291.2 MiB with the threshold fixed, at the
/// same throughput (#127, run 43535764903). Owner decision 2026-11-14: fix it in the process, at
/// glibc's own starting value, unless the operator set MALLOC_MMAP_THRESHOLD_.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn fix_mmap_threshold() -> &'static str {
    if std::env::var_os("MALLOC_MMAP_THRESHOLD_").is_some() {
        return "glibc mmap threshold left as MALLOC_MMAP_THRESHOLD_ sets it";
    }
    // SAFETY: mallopt only sets an allocator parameter; it is called once, first thing in main.
    if unsafe { libc::mallopt(libc::M_MMAP_THRESHOLD, 128 * 1024) } == 1 {
        "glibc mmap threshold fixed at 128 KiB, so freed large buffers go back to the OS"
    } else {
        "glibc mmap threshold could not be fixed: freed large buffers may stay in the heap"
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn fix_mmap_threshold() -> &'static str {
    "the platform's allocator, unchanged"
}

fn print_help() {
    println!(
        "\
awanfs — AwanFS S3-compatible object storage server

Usage: awanfs [OPTIONS]
       awanfs status [--url <URL>] [--json]
       awanfs inspect-volume <DATA_DIR> [--json]
       awanfs update [--check] [--version <vX.Y.Z>] [--force]
       awanfs service <install|uninstall|start|stop|status> [OPTIONS]

Subcommands:
  status [--url <URL>] [--json]    Print a one-screen summary from /_awanfs/ endpoints (default URL: http://127.0.0.1:9000)
  inspect-volume <DATA_DIR> [--json]
                                   Inspect a stopped server's data directory strictly read-only
  update [--check] [--version <vX.Y.Z>] [--force]
                                   Self-update standalone binary from GitHub Releases (SHA-256 verified)
  service <install|uninstall|start|stop|status> [OPTIONS]
                                   Manage the Windows service (Windows only; install forwards server options)

Options:
  -p, --port <PORT>                Listen port (default: 9000, or S3_PORT / AWAN_S3_PORT)
      --listen <ADDR>              Bind address (default: 127.0.0.1, or AWANFS_LISTEN)
  -d, --data-dir <DIR>             Volume data directory (default: S3_DATA_DIR / AWAN_S3_DATA_DIR, or in-memory)
      --durability <MODE>          group (default), fast, or strict (or AWANFS_DURABILITY)
      --cert <PATH>                TLS certificate PEM path (or AWANFS_TLS_CERT)
      --key <PATH>                 TLS private key PEM path (or AWANFS_TLS_KEY)
      --client-ca <PATH>           PEM CAs that sign client certificates; a verified certificate's URI SAN
                                   authenticates as the user whose client_cert_uri matches (or AWANFS_CLIENT_CA)
      --client-cert <MODE>         optional (default) or required: whether clients must present one
                                   (or AWANFS_CLIENT_CERT; needs --client-ca)
      --http-port <PORT>           Plain HTTP listener port when TLS is enabled
      --admin-listen <ADDR:PORT>   Serve /_awanfs/ (health, metrics, scrub) only on this plain-HTTP address;
                                   the S3 ports then answer /_awanfs/ with 404 (or AWANFS_ADMIN_LISTEN)
      --compaction-rate <MB/S>     Max compaction copy rate in MB/s, 0 = unlimited (default: 50)
      --auto-compaction <on|off>   Background compaction (default: on, or AWANFS_AUTO_COMPACTION)
      --reclaim-within <DUR>       Deleted and overwritten bytes leave the volume files within DUR (30d, 12h,
                                   15m, 90s) plus one pass; after a restart, dead bytes count as due
                                   (or AWANFS_RECLAIM_WITHIN; default: off)
      --scrub-mib-per-sec <MIB/S>  Background needle scrub rate in MiB/s, 0 = off (default: 10, or AWANFS_SCRUB_MIB_PER_SEC)
      --otlp-endpoint <URL>        OpenTelemetry OTLP/HTTP trace endpoint (or OTEL_EXPORTER_OTLP_ENDPOINT)
      --access-log <PATH|->        Write S3 access log to file or '-' for stdout (or AWANFS_ACCESS_LOG)
      --config <PATH>              TOML config for users/policies/buckets (or AWANFS_CONFIG)
      --memory-budget <SIZE>       Total cache + in-flight body memory budget (or AWANFS_MEMORY_BUDGET)
      --lifecycle-day-seconds <N>  Seconds per lifecycle day (default: 86400; test use only); the
                                   expiry sweep runs every 1/24 of a day, 500 ms to 1 h
      --body-idle-timeout <DUR>    Idle timeout between request body frames (default: 20s)
      --region <NAME>              Server region (default: us-east-1, or AWANFS_REGION)
      --allow-anonymous            Allow unsigned requests (or AWANFS_ALLOW_ANONYMOUS=1)
      --sandbox                    Linux only: Landlock file rules (data dir read-write, config/cert/key
                                   directories read-only) and a seccomp denylist (exec, ptrace, bpf, mount,
                                   namespaces); needs --data-dir; refused with --otlp-endpoint (or AWANFS_SANDBOX=1)
      --profile <NAME>             default, or production: refuse to start with anonymous access, no TLS,
                                   plain HTTP next to TLS, a published or short secret key, or
                                   --durability fast (or AWANFS_PROFILE)
      --verify-payloads-at-boot    Check every stored payload's CRC at startup, not only those the journal does
                                   not record (or AWANFS_VERIFY_PAYLOADS_AT_BOOT=1); use it for the first start
                                   after upgrading from a build before #412, and after disk trouble
      --allow-small-parts          Allow multipart non-final parts under 5 MiB (off by default; for benchmarks)
      --allow-ssec-over-http       Allow SSE-C headers on plain HTTP (off by default; or AWANFS_ALLOW_SSEC_OVER_HTTP=1)
      --sse-master-key-file <PATH>  256-bit SSE-S3 master key file (one 64-hex/base64 key per line, `#` comments; first wraps new writes; or 32 raw bytes; or AWANFS_SSE_MASTER_KEY_FILE)
      --sse-kms-keys-file <PATH>   TOML SSE-KMS keys file (or AWANFS_SSE_KMS_KEYS_FILE)
      --worker-threads <n>         Tokio worker threads (or AWANFS_WORKER_THREADS); default: the cores the
                                   process may run on (its affinity)
      --max-connections <N>        Cap open client connections, 0 = no limit (default: 0, or AWANFS_MAX_CONNECTIONS)
      --per-bucket-metrics         Always emit awanfs_bucket_* Prometheus gauges even above 1000 buckets (or AWANFS_PER_BUCKET_METRICS=1)
      --default-bucket-ownership <MODE>  Default ownership for new buckets: BucketOwnerEnforced (default), BucketOwnerPreferred, or ObjectWriter (or AWANFS_DEFAULT_BUCKET_OWNERSHIP)
  -V, --version                    Print the version, commit, format and target, and exit
  -h, --help                       Print this help message and exit"
    );
}

pub(crate) enum ServeError {
    Exit { code: i32, message: String },
    Other(Box<dyn std::error::Error + Send + Sync>),
}

impl ServeError {
    fn exit(code: i32, message: impl Into<String>) -> Self {
        Self::Exit {
            code,
            message: message.into(),
        }
    }
}

impl From<Box<dyn std::error::Error + Send + Sync>> for ServeError {
    fn from(err: Box<dyn std::error::Error + Send + Sync>) -> Self {
        Self::Other(err)
    }
}

impl From<std::net::AddrParseError> for ServeError {
    fn from(err: std::net::AddrParseError) -> Self {
        Self::Other(Box::new(err))
    }
}

impl From<std::io::Error> for ServeError {
    fn from(err: std::io::Error) -> Self {
        Self::Other(Box::new(err))
    }
}

pub(crate) type ReadyCallback = Box<dyn FnOnce(&str) + Send>;
pub(crate) type LogCallback = Arc<dyn Fn(&str) + Send + Sync>;

pub(crate) struct ServeOptions<'a> {
    pub args: &'a [String],
    pub allocator: &'static str,
    pub workers: usize,
    pub worker_source: &'static str,
    pub shutdown: Pin<Box<dyn Future<Output = ()> + Send>>,
    pub on_ready: Option<ReadyCallback>,
    pub on_log: Option<LogCallback>,
}

pub(crate) fn build_runtime_for_args(
    argv: &[String],
) -> Result<(&'static str, usize, &'static str, tokio::runtime::Runtime), ServeError> {
    let allocator = fix_mmap_threshold();
    // The runtime is built here, not by #[tokio::main], so its worker count can follow the
    // process affinity on Windows and --worker-threads (#456).
    let available = std::thread::available_parallelism().map_or(1, |n| n.get());
    let (workers, source) = s3_server::workers::pick_worker_threads(
        s3_server::workers::worker_threads_flag(argv.iter().cloned()).as_deref(),
        std::env::var("AWANFS_WORKER_THREADS").ok().as_deref(),
        s3_server::workers::affinity_cores(),
        available,
    )
    .map_err(|e| ServeError::exit(2, e))?;
    // --sandbox (#632): Landlock and seccomp go on before the runtime starts any thread, so every
    // thread inherits them. It never starts unsandboxed when asked for.
    if s3_server::sandbox::requested(argv, std::env::var("AWANFS_SANDBOX").ok().as_deref()) {
        if !cfg!(target_os = "linux") {
            return Err(ServeError::exit(2, s3_server::sandbox::OFF_LINUX));
        }
        s3_server::sandbox::plan(argv, |k| std::env::var(k).ok())
            .and_then(|p| s3_server::sandbox::apply(&p))
            .map_err(|e| ServeError::exit(2, e))?;
        eprintln!("sandbox: Landlock file rules and the seccomp denylist are on");
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()?;
    Ok((allocator, workers, source, runtime))
}

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if let Some(sub) = argv.first().map(String::as_str) {
        if sub == "status" {
            std::process::exit(admin_cli::run_status(&argv[1..]));
        }
        if sub == "inspect-volume" {
            std::process::exit(admin_cli::run_inspect_volume(&argv[1..]));
        }
        if sub == "update" {
            std::process::exit(update::run(&argv[1..]));
        }
        if sub == "service" {
            #[cfg(windows)]
            {
                std::process::exit(winservice::run(&argv[1..]));
            }
            #[cfg(not(windows))]
            {
                eprintln!("awanfs service is only supported on Windows");
                std::process::exit(2);
            }
        }
    }
    // --version / -V (#649): before any other flag is read, and before anything is opened.
    if argv.iter().any(|arg| arg == "--version" || arg == "-V") {
        println!("{}", s3_server::build_info::version_line());
        return Ok(());
    }
    println!("{}", s3_server::build_info::version_line());
    let (allocator, workers, source, runtime) = match build_runtime_for_args(&argv) {
        Ok(parts) => parts,
        Err(ServeError::Exit { code, message }) => {
            eprintln!("{}", message);
            std::process::exit(code);
        }
        Err(ServeError::Other(e)) => return Err(e),
    };
    let opts = ServeOptions {
        args: &argv,
        allocator,
        workers,
        worker_source: source,
        shutdown: Box::pin(wait_for_stop_signal()),
        on_ready: None,
        on_log: None,
    };
    match runtime.block_on(serve_with_options(opts)) {
        Ok(()) => Ok(()),
        Err(ServeError::Exit { code, message }) => {
            eprintln!("{}", message);
            std::process::exit(code);
        }
        Err(ServeError::Other(e)) => Err(e),
    }
}

pub(crate) async fn serve_with_options(opts: ServeOptions<'_>) -> Result<(), ServeError> {
    let allocator = opts.allocator;
    let workers = opts.workers;
    let worker_source = opts.worker_source;
    let mut port: u16 = std::env::var("S3_PORT")
        .or_else(|_| std::env::var("AWAN_S3_PORT"))
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(9000);
    let mut data_dir: Option<PathBuf> = std::env::var("S3_DATA_DIR")
        .or_else(|_| std::env::var("AWAN_S3_DATA_DIR"))
        .ok()
        .map(PathBuf::from);

    let mut listen = std::env::var("AWANFS_LISTEN").unwrap_or_else(|_| "127.0.0.1".to_string());
    let mut allow_anonymous = std::env::var("AWANFS_ALLOW_ANONYMOUS").ok().as_deref() == Some("1");
    let mut profile_name = std::env::var("AWANFS_PROFILE").ok().filter(|s| !s.is_empty()).unwrap_or_else(|| "default".to_string());
    let mut access_log: Option<String> = None;
    let mut config_path: Option<PathBuf> = None;
    let mut tls_cert: Option<PathBuf> = std::env::var("AWANFS_TLS_CERT").ok().filter(|s| !s.is_empty()).map(PathBuf::from);
    let mut tls_key: Option<PathBuf> = std::env::var("AWANFS_TLS_KEY").ok().filter(|s| !s.is_empty()).map(PathBuf::from);
    let mut client_ca: Option<PathBuf> = std::env::var("AWANFS_CLIENT_CA").ok().filter(|s| !s.is_empty()).map(PathBuf::from);
    let mut client_cert_mode: Option<String> = std::env::var("AWANFS_CLIENT_CERT").ok().filter(|s| !s.is_empty());
    let mut http_port: Option<u16> = None;
    let mut admin_listen: Option<String> = std::env::var("AWANFS_ADMIN_LISTEN").ok().filter(|s| !s.is_empty());
    let mut compaction_mb: Option<u64> = std::env::var("AWANFS_COMPACTION_RATE_MB").ok().and_then(|v| v.parse().ok());
    let mut scrub_mib_per_sec: u64 = std::env::var("AWANFS_SCRUB_MIB_PER_SEC")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(s3_server::scrub::DEFAULT_SCRUB_MIB_PER_SEC);
    let mut otlp: Option<String> = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok().filter(|s| !s.is_empty());
    let mut auto_compaction = std::env::var("AWANFS_AUTO_COMPACTION").ok().as_deref() != Some("off");
    let mut reclaim_within: Option<String> = std::env::var("AWANFS_RECLAIM_WITHIN").ok().filter(|s| !s.is_empty());
    let mut durability = std::env::var("AWANFS_DURABILITY").unwrap_or_else(|_| "group".to_string());
    let mut memory_budget: Option<String> = None;
    let mut lifecycle_day_seconds: u64 = 86_400;
    let mut body_idle_timeout = s3_server::body_timeout::DEFAULT_BODY_IDLE_TIMEOUT;
    let mut region = std::env::var("AWANFS_REGION").unwrap_or_else(|_| "us-east-1".to_string());
    let mut allow_small_parts = false;
    let mut allow_ssec_over_http = std::env::var("AWANFS_ALLOW_SSEC_OVER_HTTP").ok().as_deref() == Some("1");
    let mut sse_master_key_file: Option<PathBuf> = std::env::var("AWANFS_SSE_MASTER_KEY_FILE")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let mut sse_kms_keys_file: Option<PathBuf> = std::env::var("AWANFS_SSE_KMS_KEYS_FILE")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let mut per_bucket_metrics = std::env::var("AWANFS_PER_BUCKET_METRICS").ok().as_deref() == Some("1");
    let mut verify_payloads_at_boot = std::env::var("AWANFS_VERIFY_PAYLOADS_AT_BOOT").ok().as_deref() == Some("1");
    let mut default_ownership_raw = std::env::var("AWANFS_DEFAULT_BUCKET_OWNERSHIP")
        .unwrap_or_else(|_| "BucketOwnerEnforced".to_string());
    let mut max_connections: usize = match std::env::var("AWANFS_MAX_CONNECTIONS") {
        Ok(v) if !v.is_empty() => match v.parse::<usize>() {
            Ok(n) => n,
            Err(_) => {
                return Err(ServeError::exit(
                    2,
                    format!("AWANFS_MAX_CONNECTIONS must be a non-negative integer, not {:?}", v),
                ));
            }
        },
        _ => 0,
    };

    let mut args = opts.args.iter().cloned();
    while let Some(arg) = args.next() {
        if arg == "--help" || arg == "-h" {
            print_help();
            return Ok(());
        } else if arg == "--port" || arg == "-p" {
            if let Some(p_str) = args.next() {
                if let Ok(p) = p_str.parse::<u16>() {
                    port = p;
                }
            }
        } else if arg == "--listen" {
            if let Some(a) = args.next() {
                listen = a;
            }
        } else if arg == "--durability" {
            if let Some(d) = args.next() {
                durability = d;
            }
        } else if arg == "--cert" {
            tls_cert = args.next().map(PathBuf::from);
        } else if arg == "--key" {
            tls_key = args.next().map(PathBuf::from);
        } else if arg == "--client-ca" {
            client_ca = args.next().map(PathBuf::from);
        } else if arg == "--client-cert" {
            client_cert_mode = args.next();
        } else if arg == "--http-port" {
            http_port = args.next().and_then(|p| p.parse().ok());
        } else if arg == "--admin-listen" {
            admin_listen = Some(args.next().unwrap_or_default());
        } else if arg == "--compaction-rate" {
            compaction_mb = args.next().and_then(|v| v.parse::<u64>().ok());
        } else if arg == "--scrub-mib-per-sec" {
            let Some(v) = args.next() else {
                return Err(ServeError::exit(2, "--scrub-mib-per-sec requires a non-negative integer"));
            };
            match v.parse::<u64>() {
                Ok(n) => scrub_mib_per_sec = n,
                Err(_) => {
                    return Err(ServeError::exit(
                        2,
                        format!("--scrub-mib-per-sec must be a non-negative integer, not {:?}", v),
                    ));
                }
            }
        } else if arg == "--otlp-endpoint" {
            otlp = args.next();
        } else if arg == "--auto-compaction" {
            auto_compaction = args.next().as_deref() != Some("off");
        } else if arg == "--reclaim-within" {
            reclaim_within = args.next();
        } else if arg == "--access-log" {
            access_log = args.next();
        } else if arg == "--config" {
            config_path = args.next().map(PathBuf::from);
        } else if arg == "--memory-budget" {
            memory_budget = args.next();
        } else if arg == "--lifecycle-day-seconds" {
            if let Some(v) = args.next().and_then(|s| s.parse::<u64>().ok()).filter(|&n| n > 0) {
                lifecycle_day_seconds = v;
            }
        } else if arg == "--body-idle-timeout" {
            let Some(v) = args.next() else {
                return Err(ServeError::exit(2, "--body-idle-timeout requires a value such as 20s"));
            };
            match s3_server::body_timeout::parse_timeout_duration(&v) {
                Ok(d) => body_idle_timeout = d,
                Err(e) => {
                    return Err(ServeError::exit(2, format!("--body-idle-timeout: {}", e)));
                }
            }
        } else if arg == "--region" {
            if let Some(r) = args.next() {
                region = r;
            }
        } else if arg == "--allow-anonymous" {
            allow_anonymous = true;
        } else if arg == "--sandbox" {
            // Applied in main() before the runtime (#632).
        } else if arg == "--profile" {
            if let Some(p) = args.next() {
                profile_name = p;
            }
        } else if arg == "--allow-small-parts" {
            allow_small_parts = true;
        } else if arg == "--allow-ssec-over-http" {
            allow_ssec_over_http = true;
        } else if arg == "--sse-master-key-file" {
            let Some(p) = args.next() else {
                return Err(ServeError::exit(2, "--sse-master-key-file requires a file path"));
            };
            sse_master_key_file = Some(PathBuf::from(p));
        } else if arg == "--sse-kms-keys-file" {
            let Some(p) = args.next() else {
                return Err(ServeError::exit(2, "--sse-kms-keys-file requires a file path"));
            };
            sse_kms_keys_file = Some(PathBuf::from(p));
        } else if arg == "--per-bucket-metrics" {
            per_bucket_metrics = true;
        } else if arg == "--worker-threads" {
            // Read before the runtime starts (#456).
            args.next();
        } else if arg == "--max-connections" {
            let Some(v) = args.next() else {
                return Err(ServeError::exit(2, "--max-connections requires a non-negative integer"));
            };
            match v.parse::<usize>() {
                Ok(n) => max_connections = n,
                Err(_) => {
                    return Err(ServeError::exit(
                        2,
                        format!("--max-connections must be a non-negative integer, not {:?}", v),
                    ));
                }
            }
        } else if arg == "--verify-payloads-at-boot" {
            verify_payloads_at_boot = true;
        } else if arg == "--default-bucket-ownership" {
            let Some(v) = args.next() else {
                return Err(ServeError::exit(
                    2,
                    "--default-bucket-ownership requires BucketOwnerEnforced, BucketOwnerPreferred, or ObjectWriter",
                ));
            };
            default_ownership_raw = v;
        } else if arg == "--data-dir" || arg == "-d" {
            if let Some(d_str) = args.next() {
                data_dir = Some(PathBuf::from(d_str));
            }
        }
    }

    // One budget for the cache and for in-flight bodies (#127). Set before the server is
    // built, because the cache is sized from it.
    let budget = match s3_server::memory::resolve(
        memory_budget.as_deref(),
        std::env::var("AWANFS_MEMORY_BUDGET").ok().as_deref(),
        s3_server::memory::detect(),
    ) {
        Ok(b) => b,
        Err(e) => {
            return Err(ServeError::exit(2, e));
        }
    };
    if let Err(in_force) = s3_server::memory::configure(budget) {
        eprintln!("memory budget was already set to {} bytes", in_force.total);
    }
    let mib = |n: u64| n / (1 << 20);
    println!(
        "Memory budget {} MiB ({}): payload cache {} MiB, in-flight request bodies {} MiB",
        mib(budget.total),
        budget.source.as_str(),
        mib(budget.cache),
        mib(budget.bodies)
    );
    println!("Allocator: {}", allocator);
    println!("Worker threads: {} ({})", workers, worker_source);
    if max_connections == 0 {
        println!("Max connections: no limit");
    } else {
        println!("Max connections: {}", max_connections);
    }

    let auth = AuthConfig::from_env(allow_anonymous);
    // Users and policies (#53): --config <file> or AWANFS_CONFIG.
    let iam = match config_path.or_else(|| std::env::var("AWANFS_CONFIG").ok().filter(|s| !s.is_empty()).map(PathBuf::from)) {
        Some(p) => match s3_server::iam::ReloadingIam::open(&p) {
            Ok(r) => Some(r),
            Err(e) => {
                return Err(ServeError::exit(2, format!("cannot load the config: {}", e)));
            }
        },
        None => None,
    };
    let has_users = iam.as_ref().is_some_and(|r| !r.current().is_empty());
    // #130 (owner decision, 2026-11-13): policies are checked for Principal::User only, so an
    // unsigned request accepted by --allow-anonymous would get more access than any user the
    // config restricts. Refuse the combination rather than serve that. --allow-anonymous on its
    // own is still allowed: the startup message below says what it means. A policy model for
    // public access is #122.
    if has_users && auth.allow_anonymous {
        return Err(ServeError::exit(
            2,
            "--allow-anonymous with users in --config: unsigned requests are not checked against \
             any policy, so anyone who can reach the port would get more access than the users \
             you restricted. Serve the users without --allow-anonymous, or drop --config to run \
             an open server.",
        ));
    }
    if auth.credentials.is_none() && !has_users && !auth.allow_anonymous {
        return Err(ServeError::exit(
            2,
            "No credentials: set AWANFS_ACCESS_KEY and AWANFS_SECRET_KEY, give users in --config, or pass --allow-anonymous to let anyone who can reach the port read, write and delete.",
        ));
    }
    let durability = match Durability::parse(&durability) {
        Some(d) => d,
        None => {
            return Err(ServeError::exit(
                2,
                format!("--durability must be group (default), fast or strict, not {:?}", durability),
            ));
        }
    };
    let addr: SocketAddr = format!("{}:{}", listen, port).parse()?;
    // #631: the admin endpoints on their own plain-HTTP address.
    let admin_addr: Option<SocketAddr> = match admin_listen.as_deref() {
        None => None,
        Some(raw) => match raw.parse() {
            Ok(a) => Some(a),
            Err(_) => {
                return Err(ServeError::exit(
                    2,
                    format!("--admin-listen must be ADDR:PORT (for example 127.0.0.1:9001), not {:?}", raw),
                ));
            }
        },
    };
    let s3_role = if admin_addr.is_some() { s3_server::reactor::ListenerRole::S3Only } else { s3_server::reactor::ListenerRole::All };
    let sse_master_key = match sse_master_key_file {
        Some(ref path) => match s3_server::sse::SseMasterKey::from_file(path) {
            Ok(k) => Some(Arc::new(k)),
            Err(e) => {
                return Err(ServeError::exit(2, e));
            }
        },
        None => None,
    };
    let sse_kms_store = match sse_kms_keys_file {
        Some(ref path) => match s3_server::sse::SseKmsStore::from_file(path) {
            Ok(k) => Some(Arc::new(k)),
            Err(e) => {
                return Err(ServeError::exit(2, e));
            }
        },
        None => None,
    };
    s3_server::volume::set_verify_payloads_at_boot(verify_payloads_at_boot);
    let data_dir_lock = match data_dir {
        Some(ref dir) => {
            if let Err(e) = std::fs::create_dir_all(dir) {
                return Err(ServeError::exit(2, format!("cannot create {}: {}", dir.display(), e)));
            }
            let lock_path = dir.join(".awanfs.lock");
            let lock_file = match std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&lock_path)
            {
                Ok(f) => f,
                Err(e) => {
                    return Err(ServeError::exit(2, format!("cannot open {}: {}", lock_path.display(), e)));
                }
            };
            match lock_file.try_lock() {
                Ok(()) => Some((lock_path, lock_file)),
                Err(std::fs::TryLockError::WouldBlock) => {
                    return Err(ServeError::exit(
                        2,
                        format!(
                            "cannot lock {}: another awanfs process is running on {}",
                            lock_path.display(),
                            dir.display()
                        ),
                    ));
                }
                Err(std::fs::TryLockError::Error(e)) => {
                    return Err(ServeError::exit(2, format!("cannot lock {}: {}", lock_path.display(), e)));
                }
            }
        }
        None => None,
    };
    let mut state = match data_dir {
        Some(ref dir) => match S3ServiceState::try_with_data_dir(dir) {
            Ok(s) => s,
            Err(e) => {
                return Err(ServeError::exit(2, format!("cannot serve {}: {}", dir.display(), e)));
            }
        },
        None => S3ServiceState::new(),
    };
    state.sse_master_key = sse_master_key;
    state.sse_kms_store = sse_kms_store;
    let default_bucket_ownership = match s3_server::acl::parse_ownership_str(&default_ownership_raw) {
        Some(o) => o,
        None => {
            return Err(ServeError::exit(
                2,
                format!(
                    "--default-bucket-ownership must be BucketOwnerEnforced, BucketOwnerPreferred, or ObjectWriter, not {:?}",
                    default_ownership_raw
                ),
            ));
        }
    };
    state.auth = auth;
    state.default_bucket_ownership = default_bucket_ownership;
    state.region = region;
    if let Some(r) = iam {
        r.watch(std::time::Duration::from_secs(60));
        *state.iam.write() = Some(r);
    }
    state.set_durability(durability);
    state.set_body_idle_timeout(body_idle_timeout);
    state.multipart.enforce_min_part_size.store(!allow_small_parts, std::sync::atomic::Ordering::SeqCst);
    // Compaction copies at most this many MB/s (#28, decision 24); 0 = no limit.
    let compaction_rate_mb = compaction_mb.unwrap_or(50);
    state.compaction_rate.store(compaction_rate_mb * 1_000_000, std::sync::atomic::Ordering::Relaxed);
    println!(
        "Compaction: auto={} rate={} MB/s",
        if auto_compaction { "on" } else { "off" },
        compaction_rate_mb
    );
    state.lifecycle_day_seconds.store(lifecycle_day_seconds, std::sync::atomic::Ordering::Relaxed);
    let lifecycle_period = s3_server::lifecycle::sweep_interval(lifecycle_day_seconds);
    println!("Lifecycle sweep every {:?}", lifecycle_period);
    state.set_per_bucket_metrics(per_bucket_metrics);
    if lifecycle_day_seconds != 86_400 {
        eprintln!("WARNING: --lifecycle-day-seconds {} is set (default 86400); for test use only", lifecycle_day_seconds);
    }
    // Traces (#43): off unless an OTLP endpoint is given.
    if let Some(ref endpoint) = otlp {
        if let Err(e) = s3_server::trace::init(endpoint, "awanfs") {
            return Err(ServeError::exit(2, format!("cannot start OTLP export: {}", e)));
        }
    }
    // S3 server access log (#46): --access-log <file> or -, or AWANFS_ACCESS_LOG; off by default.
    // Written like the request log below, through a bounded queue by a background thread: a
    // full or slow log target costs lines, counted in awanfs_log_lines_dropped_total, and
    // never stops requests (decision 54). An access log is therefore not an audit record.
    if let Some(target) = access_log.or_else(|| std::env::var("AWANFS_ACCESS_LOG").ok()).filter(|t| !t.is_empty()) {
        let dropped = Arc::clone(&state.log_lines_dropped);
        let sink: s3_server::request_log::LogSink = if target == "-" {
            s3_server::request_log::bounded_sink(4096, dropped, |line: &str| {
                use std::io::Write;
                let _ = writeln!(std::io::stdout().lock(), "{}", line);
            })
        } else {
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&target)
                .map_err(|e| ServeError::exit(2, format!("cannot open the access log {}: {}", target, e)))?;
            s3_server::request_log::bounded_sink(4096, dropped, move |line: &str| {
                use std::io::Write;
                let _ = writeln!(file, "{}", line);
            })
        };
        *state.audit_log.write() = Some(sink);
    }
    // One JSON line per request on stderr; AWANFS_LOG=off turns it off. Written by a background
    // thread through a bounded queue, so a stderr nobody reads costs lines, counted in
    // awanfs_log_lines_dropped_total, and never stops requests (#138).
    if std::env::var("AWANFS_LOG").ok().as_deref() != Some("off") {
        let sink = s3_server::request_log::bounded_sink(4096, Arc::clone(&state.log_lines_dropped), |line: &str| {
            use std::io::Write;
            let _ = writeln!(std::io::stderr().lock(), "{}", line);
        });
        *state.access_log.write() = Some(sink);
    }
    // TLS (#30, owner decision 18): with --cert and --key the port serves HTTPS only; plain
    // HTTP needs --http-port.
    // Client certificates (#360): --client-ca verifies them and maps their URI SANs to users;
    // both flags need TLS, and --client-cert means nothing without --client-ca.
    let client_mode: s3_server::tls::ClientCertMode = match client_cert_mode.as_deref() {
        None => s3_server::tls::ClientCertMode::Optional,
        Some(m) => m.parse().map_err(|e: String| ServeError::exit(2, e))?,
    };
    if client_cert_mode.is_some() && client_ca.is_none() {
        return Err(ServeError::exit(2, "--client-cert needs --client-ca"));
    }
    if client_ca.is_some() && tls_cert.is_none() {
        return Err(ServeError::exit(2, "--client-ca needs TLS (--cert and --key)"));
    }
    let client_verifier = match client_ca.as_ref() {
        Some(p) => match s3_server::tls::ReloadingClientCa::open(p, client_mode) {
            Ok(ca) => {
                s3_server::tls::watch_reloadable(Arc::clone(&ca), std::time::Duration::from_secs(60));
                Some(ca)
            }
            Err(e) => {
                return Err(ServeError::exit(2, format!("cannot load the client CA: {}", e)));
            }
        },
        None => None,
    };
    let tls = match (&tls_cert, &tls_key) {
        (Some(c), Some(k)) => match s3_server::tls::ReloadingCert::open(c, k) {
            Ok(rc) => {
                rc.watch(std::time::Duration::from_secs(60));
                Some(s3_server::tls::server_config_with_clients(rc, client_verifier))
            }
            Err(e) => {
                return Err(ServeError::exit(2, format!("cannot load the TLS certificate: {}", e)));
            }
        },
        (None, None) => None,
        _ => {
            return Err(ServeError::exit(2, "--cert and --key go together"));
        }
    };
    let https = tls.is_some();
    state.is_https = https;
    let state = Arc::new(state);
    let state_for_stop = Arc::clone(&state);
    // Automatic compaction (owner decision 15): on unless --auto-compaction off. With
    // --reclaim-within (#361) it also runs, more often, to bound how long dead bytes stay; then
    // it runs even with --auto-compaction off, compacting only for the bound.
    let reclaim = match reclaim_within.as_deref() {
        Some(v) => Some(
            s3_server::compaction::parse_reclaim_within(v)
                .map_err(|e| ServeError::exit(2, e))?,
        ),
        None => None,
    };
    if let Some(within) = reclaim {
        state.set_reclaim_within(within);
        let every = s3_server::compaction::reclaim_pass_period(within);
        let threshold = if auto_compaction { 0.20 } else { f64::INFINITY };
        state.start_auto_compaction(every, threshold, 1 << 30);
        eprintln!("reclaim: dead bytes leave the volume files within {:?} plus one pass ({:?})", within, every);
    } else if auto_compaction {
        state.start_auto_compaction(std::time::Duration::from_secs(600), 0.20, 1 << 30);
    }
    state.start_multipart_cleanup(std::time::Duration::from_secs(600), 7 * lifecycle_day_seconds * 1000);
    state.start_lifecycle_sweep(lifecycle_period);
    state.start_scrub(std::time::Duration::from_secs(600), scrub_mib_per_sec);
    // #358: --profile production refuses an unsafe configuration, one line per reason.
    let profile = match s3_server::profile::Profile::parse(&profile_name) {
        Some(p) => p,
        None => {
            return Err(ServeError::exit(
                2,
                format!("--profile must be default or production, not {:?}", profile_name),
            ));
        }
    };
    if profile == s3_server::profile::Profile::Production {
        let root_secret = state.auth.credentials.as_ref().map(|(_, s)| s.as_str());
        let users = state.iam.read().as_ref().map(|r| r.current());
        let user_secrets: Vec<(&str, &str)> = users
            .as_ref()
            .map(|u| u.users().map(|u| (u.name.as_str(), u.secret.as_str())).collect())
            .unwrap_or_default();
        let facts = s3_server::profile::StartupFacts {
            anonymous: state.auth.allow_anonymous,
            tls: https,
            plain_http_port: https && http_port.is_some(),
            listen: &listen,
            root_secret,
            user_secrets,
            durability_fast: matches!(durability, Durability::Fast),
        };
        let problems = s3_server::profile::production_problems(&facts);
        if !problems.is_empty() {
            let mut msg = String::from("--profile production refuses to start:");
            for p in &problems {
                msg.push_str("\n  - ");
                msg.push_str(p);
            }
            return Err(ServeError::exit(2, msg));
        }
    }
    s3_server::profile::set_active(profile);
    if allow_ssec_over_http {
        println!("SSE-C over plain HTTP: allowed");
    }
    if let Some(ref mk) = state.sse_master_key {
        println!("SSE-S3 master key: loaded ({} {})", mk.len(), if mk.len() == 1 { "key" } else { "keys" });
    }
    if let Some(ref ks) = state.sse_kms_store {
        println!("SSE-KMS keys: loaded ({} keys)", ks.len());
    }
    let handle = s3_server::reactor::start_s3_reactor_with_config(
        addr,
        Arc::clone(&state),
        s3_server::reactor::ReactorConfig {
            tls,
            max_connections,
            allow_ssec_over_http,
            role: s3_role,
        },
    )
    .await?;
    let plain = match (https, http_port) {
        (true, Some(p)) => Some(
            s3_server::reactor::start_s3_reactor_with_config(
                format!("{}:{}", listen, p).parse()?,
                Arc::clone(&state),
                s3_server::reactor::ReactorConfig {
                    tls: None,
                    max_connections,
                    allow_ssec_over_http,
                    role: s3_role,
                },
            )
            .await?,
        ),
        _ => None,
    };
    let admin = match admin_addr {
        Some(a) => Some(
            s3_server::reactor::start_s3_reactor_with_config(
                a,
                Arc::clone(&state),
                s3_server::reactor::ReactorConfig { role: s3_server::reactor::ListenerRole::AdminOnly, ..Default::default() },
            )
            .await?,
        ),
        None => None,
    };
    let listen_msg = format!(
        "S3 Storage Server listening on {}://{} (profile {})",
        if https { "https" } else { "http" },
        handle.local_addr,
        profile.as_str()
    );
    println!("{}", listen_msg);
    if let Some(ref a) = admin {
        println!("Admin endpoints on http://{}", a.local_addr);
    }
    if let Some(ready) = opts.on_ready {
        ready(&listen_msg);
    }

    opts.shutdown.await;
    eprintln!("stop signal received: finishing requests in flight");
    if let Some(ref log) = opts.on_log {
        log("stop signal received: finishing requests in flight");
    }
    // Readiness goes false first, so a load balancer stops sending new requests.
    state_for_stop.set_not_ready(Some("shutting down"));
    if let Some(p) = plain {
        let _ = p.shutdown_gracefully(std::time::Duration::from_secs(30)).await;
    }
    let finished = handle.shutdown_gracefully(std::time::Duration::from_secs(30)).await;
    if !finished {
        eprintln!("some connections were still open after 30 s");
        if let Some(ref log) = opts.on_log {
            log("some connections were still open after 30 s");
        }
    }
    // The admin listener closes last, so probes see "shutting down" while S3 drains (#631).
    if let Some(a) = admin {
        let _ = a.shutdown_gracefully(std::time::Duration::from_secs(5)).await;
    }
    if !state_for_stop.scheduler.shutdown(std::time::Duration::from_secs(10)).await {
        eprintln!("some background tasks did not finish within 10 s");
        if let Some(ref log) = opts.on_log {
            log("some background tasks did not finish within 10 s");
        }
    }
    if let Err(e) = state_for_stop.sync_all_volumes() {
        return Err(ServeError::exit(1, format!("final sync failed: {:?}", e)));
    }
    if let Some((lock_path, lock_file)) = data_dir_lock {
        drop(lock_file);
        let _ = std::fs::remove_file(lock_path);
    }
    eprintln!("stopped");
    if let Some(ref log) = opts.on_log {
        log("clean shutdown");
    }
    Ok(())
}

/// Ctrl-C everywhere; SIGTERM on Unix; Ctrl-Break, console close and system shutdown on Windows.
async fn wait_for_stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(windows)]
    {
        use tokio::signal::windows;
        let mut brk = windows::ctrl_break().expect("Ctrl-Break handler");
        let mut close = windows::ctrl_close().expect("console close handler");
        let mut shut = windows::ctrl_shutdown().expect("shutdown handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = brk.recv() => {}
            _ = close.recv() => {}
            _ = shut.recv() => {}
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
