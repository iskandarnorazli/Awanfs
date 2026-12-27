//! awan-storage/server/src/main.rs
//! S3 Storage Server binary entry point

mod admin_cli;
#[cfg(windows)]
mod winservice;

use s3_server::update;

use s3_server::S3ServiceState;
use std::future::Future;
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
       awanfs init-config [--profile production] > awanfs.toml
       awanfs check-config [--config awanfs.toml] [OPTIONS]
       awanfs status [--url <URL>] [--json]
       awanfs inspect-volume <DATA_DIR> [--json]
       awanfs update [--check] [--version <vX.Y.Z>] [--force]
       awanfs service <install|uninstall|start|stop|status> [OPTIONS]

Subcommands (first argument only):
  init-config [--profile production]
                                   Print a starting config: one administrator with random keys (a 32-byte secret),
                                   and every setting at its default as comments
  check-config [--config awanfs.toml] [OPTIONS]
                                   Report every problem that would stop the server starting with these flags and
                                   environment (error: <setting>: <reason>); exit 0 if it would start, 2 if not.
                                   Opens no data directory and no port
  status [--url <URL>] [--json]    Print a one-screen summary from /_awanfs/ endpoints (default URL: http://127.0.0.1:9000)
  inspect-volume <DATA_DIR> [--json]
                                   Inspect a stopped server's data directory strictly read-only
  notary-keygen --out-private <PATH> --out-public <PATH> [--force]
                                   Generate a hybrid Ed25519 + ML-DSA-65 WORM notary keypair (requires --features worm-notary)
  verify-receipt --receipt <FILE> --pubkey <FILE> [OPTIONS]
                                   Offline verifier for detached hybrid WORM notary receipts (requires --features worm-notary)
  update [--check] [--version <vX.Y.Z>] [--force]
                                   Self-update standalone binary from GitHub Releases (SHA-256 verified)
  service <install|uninstall|start|stop|status> [OPTIONS]
                                   Manage the Windows service (Windows only; install forwards server options)

Options:
  -p, --port <PORT>                Listen port (default: 9000, or S3_PORT / AWAN_S3_PORT)
      --listen <ADDR>              Bind address (default: 127.0.0.1, or AWANFS_LISTEN)
  -d, --data-dir <DIR>             Volume data directory (repeatable for a multi-drive JBOD pool; or S3_DATA_DIR / AWAN_S3_DATA_DIR, or in-memory)
      --pool-dirs <D1,D2,...>      Comma-separated drive directories for a JBOD volume pool + Reed-Solomon EC (or AWANFS_POOL_DIRS)
      --durability <MODE>          group (default), fast, or strict (or AWANFS_DURABILITY)
      --cert <PATH>                TLS certificate PEM path (or AWANFS_TLS_CERT)
      --key <PATH>                 TLS private key PEM path (or AWANFS_TLS_KEY)
      --pq-tls                     Prefer hybrid post-quantum TLS 1.3 X25519MLKEM768 with classical fallback (requires --features pq-tls; or AWANFS_PQ_TLS=1)
      --require-pq-tls             Require TLS 1.3 with X25519MLKEM768 only and disable PSK resumption (requires --features pq-tls; or AWANFS_REQUIRE_PQ_TLS=1)
      --client-ca <PATH>           PEM CAs that sign client certificates; a verified certificate's URI SAN
                                   authenticates as the user whose client_cert_uri matches (or AWANFS_CLIENT_CA)
      --client-cert <MODE>         optional (default) or required: whether clients must present one
                                   (or AWANFS_CLIENT_CERT; needs --client-ca)
      --http-port <PORT>           Plain HTTP listener port when TLS is enabled
      --admin-listen <ADDR:PORT>   Serve /_awanfs/ (health, metrics, scrub, notary/pubkey) only on this address;
                                   the S3 ports then answer /_awanfs/ with 404 (or AWANFS_ADMIN_LISTEN)
      --website-listen <ADDR:PORT> Opt-in dedicated plain-HTTP listener serving public static websites from
                                   ?website bucket configs (GET/HEAD only, enforces Public Access Block;
                                   disabled by default; or AWANFS_WEBSITE_LISTEN)
      --compaction-rate <MB/S>     Max compaction copy rate in MB/s, 0 = unlimited (default: 50)
      --auto-compaction <on|off>   Background compaction (default: on, or AWANFS_AUTO_COMPACTION)
      --reclaim-within <DUR>       Deleted and overwritten bytes leave the volume files within DUR (30d, 12h,
                                   15m, 90s) plus one pass; after a restart, dead bytes count as due
                                   (or AWANFS_RECLAIM_WITHIN; default: off)
      --scrub-mib-per-sec <MIB/S>  Background needle scrub rate in MiB/s, 0 = off (default: 10, or AWANFS_SCRUB_MIB_PER_SEC)
      --otlp-endpoint <URL>        OpenTelemetry OTLP/HTTP trace endpoint (or OTEL_EXPORTER_OTLP_ENDPOINT)
      --event-sink <URI>           External commit-event sink: file:///path (or file:<path>), http(s):// webhook,
                                   or syslog+tls://host[:port] RFC 5424 (or AWANFS_EVENT_SINK)
      --event-sink-hmac-secret <S> Optional HMAC-SHA256 shared secret for HTTP/HTTPS --event-sink webhook signing
                                   in X-AwanFS-Signature-256 (or AWANFS_EVENT_SINK_HMAC_SECRET)
      --event-sink-ca <PATH>       PEM CA bundle for verifying https:// or syslog+tls:// --event-sink servers
                                   (or AWANFS_EVENT_SINK_CA)
      --event-sink-cert <PATH>     Client certificate PEM for mTLS to https:// or syslog+tls:// --event-sink
                                   (or AWANFS_EVENT_SINK_CERT; goes with --event-sink-key)
      --event-sink-key <PATH>      Client private key PEM for mTLS to https:// or syslog+tls:// --event-sink
                                   (or AWANFS_EVENT_SINK_KEY; goes with --event-sink-cert)
      --event-sink-queue-size <N>  Bounded async queue depth for --event-sink (default: 4096, or AWANFS_EVENT_SINK_QUEUE_SIZE)
      --security-audit-sink <URI>  External security & compliance audit sink: file:///path (or ndjson+file:///path),
                                   http(s):// webhook, or syslog+tls://host[:port] RFC 5424 (or AWANFS_SECURITY_AUDIT_SINK)
      --security-audit-strict      Fail closed (503 ServiceUnavailable) on mutating S3 requests when --security-audit-sink
                                   is degraded or full, recovering automatically when the collector returns (or AWANFS_SECURITY_AUDIT_STRICT)
      --security-audit-queue-capacity <N>
                                   Bounded async queue depth for --security-audit-sink (default: 4096, or AWANFS_SECURITY_AUDIT_QUEUE_CAPACITY)
      --security-audit-webhook-secret-file <PATH>
                                   File (chmod 600) holding the HMAC-SHA256 shared secret for HTTP/HTTPS --security-audit-sink
                                   webhook signing in X-AwanFS-Signature-256 (or AWANFS_SECURITY_AUDIT_WEBHOOK_SECRET_FILE)
      --security-audit-tls-ca-file <PATH>
                                   PEM CA bundle for verifying https:// or syslog+tls:// --security-audit-sink servers
                                   (or AWANFS_SECURITY_AUDIT_TLS_CA_FILE)
      --security-audit-tls-cert-file <PATH>
                                   Client certificate PEM for mTLS to https:// or syslog+tls:// --security-audit-sink
                                   (or AWANFS_SECURITY_AUDIT_TLS_CERT_FILE; goes with --security-audit-tls-key-file)
      --security-audit-tls-key-file <PATH>
                                   Client private key PEM for mTLS to https:// or syslog+tls:// --security-audit-sink
                                   (or AWANFS_SECURITY_AUDIT_TLS_KEY_FILE; goes with --security-audit-tls-cert-file)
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
                                   plain HTTP next to TLS, a published or short secret key (< 32 B),
                                   --durability fast, volatile RAM mode (no --data-dir/--pool-dirs),
                                   non-loopback --listen without loopback --admin-listen, test-only flags
                                   (--lifecycle-day-seconds / --allow-small-parts), or --allow-ssec-over-http
                                   (or AWANFS_PROFILE)
      --verify-payloads-at-boot    Check every stored payload's CRC at startup, not only those the journal does
                                   not record (or AWANFS_VERIFY_PAYLOADS_AT_BOOT=1); use it for the first start
                                   after upgrading from a build before #412, and after disk trouble
      --allow-small-parts          Allow multipart non-final parts under 5 MiB (off by default; for benchmarks)
      --allow-ssec-over-http       Allow SSE-C headers on plain HTTP (off by default; or AWANFS_ALLOW_SSEC_OVER_HTTP=1)
      --sse-master-key-file <PATH>  256-bit SSE-S3 master key file (one 64-hex/base64 key per line, `#` comments; first wraps new writes; or 32 raw bytes; or AWANFS_SSE_MASTER_KEY_FILE)
      --sse-kms-keys-file <PATH>   TOML SSE-KMS keys file (or AWANFS_SSE_KMS_KEYS_FILE)
      --sse-kms-provider <KIND>    SSE-KMS provider: local-file, helper-rpc, or kmip (or AWANFS_SSE_KMS_PROVIDER; external providers require --features kms-external)
      --sse-kms-endpoint <URI>     External KMS endpoint: unix://<path>, pipe://\\\\.\\pipe\\<name>, mtls://<host>:<port>, or <host>:<port> for kmip (or AWANFS_SSE_KMS_ENDPOINT)
      --sse-kms-tls-ca <PATH>      PEM CA bundle verifying the external KMS server certificate (or AWANFS_SSE_KMS_TLS_CA)
      --sse-kms-tls-cert <PATH>    PEM client certificate for external KMS mTLS (or AWANFS_SSE_KMS_TLS_CERT)
      --sse-kms-tls-key <PATH>     PEM client private key for external KMS mTLS, mode 0600 on Unix (or AWANFS_SSE_KMS_TLS_KEY)
      --sse-kms-tls-server-name <NAME>  Optional TLS SNI / DNS name override for external KMS (or AWANFS_SSE_KMS_TLS_SERVER_NAME)
      --sse-kms-unix-allow-group   Allow same-group mode 0660 on unix:// helper RPC sockets (default off; or AWANFS_SSE_KMS_UNIX_ALLOW_GROUP=1)
      --sse-kms-kmip-cipher <MODE> KMIP 2.1 wrapping cipher: aes-gcm (default) or aes-kwp (or AWANFS_SSE_KMS_KMIP_CIPHER)
      --sse-kms-timeout <DUR>      Per-RPC external KMS timeout, 100ms..=60s (default 5s; or AWANFS_SSE_KMS_TIMEOUT)
      --sse-kms-max-concurrency <N>  Max in-flight external KMS RPCs, 1..=1024 (default 64; or AWANFS_SSE_KMS_MAX_CONCURRENCY)
      --sse-kms-cache-ttl <DUR>    External KMS DEK lease cache TTL, 0s..=300s, 0s disables (default 60s; or AWANFS_SSE_KMS_CACHE_TTL)
      --sse-kms-cache-max-entries <N>  Max cached external KMS DEKs, 0..=65536, 0 disables (default 4096; or AWANFS_SSE_KMS_CACHE_MAX_ENTRIES)
      --sse-kms-allow-local-file-in-production  Allow --sse-kms-keys-file under --profile production (default off; or AWANFS_SSE_KMS_ALLOW_LOCAL_FILE_IN_PRODUCTION=1)
      --worm-notary-key <PATH>     Hybrid Ed25519 + ML-DSA-65 WORM Object-Lock notary private key JSON (requires --features worm-notary and --data-dir; or AWANFS_WORM_NOTARY_KEY)
      --worker-threads <n>         Tokio worker threads (or AWANFS_WORKER_THREADS); default: the cores the
                                   process may run on (its affinity)
      --max-connections <N>        Cap open client connections, 0 = no limit (default: 0, or AWANFS_MAX_CONNECTIONS)
      --per-bucket-metrics         Always emit awanfs_bucket_* Prometheus gauges even above 1000 buckets (or AWANFS_PER_BUCKET_METRICS=1)
      --default-bucket-ownership <MODE>  Default ownership for new buckets: BucketOwnerEnforced (default), BucketOwnerPreferred, or ObjectWriter (or AWANFS_DEFAULT_BUCKET_OWNERSHIP)
      --etag-mode <MODE>           ETag derivation mode: md5 (default) or write-unique (opaque per-write ETags preventing ABA If-Match collisions; or AWANFS_ETAG_MODE)
      --sendfile-min <SIZE>        Linux only: opt-in minimum size (> 4MiB, or 'off') for zero-copy sendfile(2) on unencrypted plain-HTTP/1.1 Full GETs (default: off to preserve Decision 46 read-CRC on Full GETs; Range GETs > 4MiB use sendfile(2) by default on Linux; needle header CRC32C, magic, bucket_id, and scrub.is_bad stay checked before headers; or AWAN_SENDFILE_MIN)
      --cluster                    Enable multi-node Raft + replicated AWN3 cluster mode (requires --features cluster; or AWANFS_CLUSTER=1)
      --cluster-node-id <N>        Unique cluster node ID >= 1 (or AWANFS_CLUSTER_NODE_ID)
      --cluster-listen <ADDR:PORT> Bind address for internal cluster RPCs (or AWANFS_CLUSTER_LISTEN)
      --cluster-advertise <HOST:PORT>  Advertised address for peer RPCs (defaults to --cluster-listen; or AWANFS_CLUSTER_ADVERTISE)
      --cluster-peers <ID=ADDR,...> Comma-separated peer list including self (or AWANFS_CLUSTER_PEERS)
      --cluster-rack <NAME>        Failure-domain rack name (default: rack-default; or AWANFS_CLUSTER_RACK)
      --cluster-partitions <N>     Fixed partition count 1..=1024 (default: 64; or AWANFS_CLUSTER_PARTITIONS)
      --cluster-replication-factor <N>  Replicas per partition 1..=5 (default: 3; or AWANFS_CLUSTER_REPLICATION_FACTOR)
      --cluster-lease-ms <N>       Partition leader lease duration 1000..=60000 ms (default: 5000; or AWANFS_CLUSTER_LEASE_MS)
      --cluster-tls-cert <PATH>    Cluster peer mTLS leaf certificate PEM (or AWANFS_CLUSTER_TLS_CERT)
      --cluster-tls-key <PATH>     Cluster peer mTLS leaf private key PEM (or AWANFS_CLUSTER_TLS_KEY)
      --cluster-tls-ca <PATH>      Cluster peer mTLS CA bundle PEM (or AWANFS_CLUSTER_TLS_CA)
      --cluster-tls-spiffe-id <URI> Allowed peer SPIFFE URI SAN or prefix (or AWANFS_CLUSTER_TLS_SPIFFE_ID)
      --cluster-auth-token-file <PATH>  0600 shared-secret file for non-production peer auth (or AWANFS_CLUSTER_AUTH_TOKEN_FILE)
      --cluster-allow-insecure-loopback Allow unauthenticated loopback-only cluster RPCs for dev/test (or AWANFS_CLUSTER_ALLOW_INSECURE_LOOPBACK=1)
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

#[cfg(windows)]
pub(crate) struct ServeOptions<'a> {
    pub args: &'a [String],
    pub allocator: &'static str,
    pub workers: usize,
    pub worker_source: &'static str,
    pub shutdown: Pin<Box<dyn Future<Output = ()> + Send>>,
    pub on_ready: Option<ReadyCallback>,
    pub on_log: Option<LogCallback>,
}

fn apply_sandbox_if_requested(argv: &[String]) -> Result<(), ServeError> {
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
    Ok(())
}

#[cfg(windows)]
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
    apply_sandbox_if_requested(argv)?;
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
        if sub == "notary-keygen" {
            std::process::exit(admin_cli::run_notary_keygen(&argv[1..]));
        }
        if sub == "verify-receipt" {
            std::process::exit(admin_cli::run_verify_receipt(&argv[1..]));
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
        if sub == "check-config" {
            std::process::exit(s3_server::startup::check_config_main(argv[1..].iter().cloned()));
        }
        if sub == "init-config" {
            let args = &argv[1..];
            let mut production = false;
            let mut i = 0;
            while i < args.len() {
                match args[i].as_str() {
                    "-h" | "--help" => {
                        println!("Usage: awanfs init-config [--profile default|production]");
                        println!("Print a starter awanfs.toml configuration file to stdout.");
                        return Ok(());
                    }
                    "--profile" => {
                        match args.get(i + 1).map(String::as_str) {
                            Some("default") => production = false,
                            Some("production") => production = true,
                            other => {
                                eprintln!(
                                    "init-config: --profile must be default or production, not {:?}",
                                    other.unwrap_or("")
                                );
                                std::process::exit(2);
                            }
                        }
                        i += 2;
                    }
                    other => {
                        eprintln!("init-config: unknown option {:?}", other);
                        std::process::exit(2);
                    }
                }
            }
            print!("{}", s3_server::startup::init_config(production));
            return Ok(());
        }
    }
    // --version / -V (#649): before any other flag is read, and before anything is opened.
    if argv.iter().any(|arg| arg == "--version" || arg == "-V") {
        println!("{}", s3_server::build_info::version_line());
        return Ok(());
    }
    println!("{}", s3_server::build_info::version_line());
    let options = s3_server::startup::parse(argv.iter().cloned());
    if options.help {
        print_help();
        return Ok(());
    }
    // Every rule that refuses a start, before anything is opened (#659: the same function as
    // `awanfs check-config`).
    let report = s3_server::startup::check(&options);
    if !report.errors.is_empty() {
        for e in &report.errors {
            eprintln!("{}", e.message);
        }
        std::process::exit(2);
    }
    let checked = report.checked.expect("no errors, so everything was checked");
    let allocator = fix_mmap_threshold();
    if let Err(ServeError::Exit { code, message }) = apply_sandbox_if_requested(&argv) {
        eprintln!("{}", message);
        std::process::exit(code);
    }
    // The runtime is built here, not by #[tokio::main], so its worker count can follow the
    // process affinity on Windows and --worker-threads (#456).
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(checked.workers)
        .enable_all()
        .build()?;
    match runtime.block_on(serve(allocator, options, checked)) {
        Ok(()) => Ok(()),
        Err(ServeError::Exit { code, message }) => {
            eprintln!("{}", message);
            std::process::exit(code);
        }
        Err(ServeError::Other(e)) => Err(e),
    }
}

async fn serve(
    allocator: &'static str,
    o: s3_server::startup::Options,
    c: s3_server::startup::Checked,
) -> Result<(), ServeError> {
    serve_inner(allocator, o, c, Box::pin(wait_for_stop_signal()), None, None).await
}

#[cfg(windows)]
pub(crate) async fn serve_with_options(opts: ServeOptions<'_>) -> Result<(), ServeError> {
    let options = s3_server::startup::parse(opts.args.iter().cloned());
    if options.help {
        print_help();
        return Ok(());
    }
    let report = s3_server::startup::check(&options);
    if !report.errors.is_empty() {
        let msg = report
            .errors
            .iter()
            .map(|e| e.message.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        return Err(ServeError::exit(2, msg));
    }
    let mut checked = report.checked.expect("no errors, so everything was checked");
    checked.workers = opts.workers;
    checked.worker_source = opts.worker_source;
    serve_inner(opts.allocator, options, checked, opts.shutdown, opts.on_ready, opts.on_log).await
}

async fn serve_inner(
    allocator: &'static str,
    o: s3_server::startup::Options,
    c: s3_server::startup::Checked,
    shutdown: Pin<Box<dyn Future<Output = ()> + Send>>,
    on_ready: Option<ReadyCallback>,
    on_log: Option<LogCallback>,
) -> Result<(), ServeError> {
    let budget = c.budget;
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
    println!("Worker threads: {} ({})", c.workers, c.worker_source);
    let max_connections = o.max_connections;
    if max_connections == 0 {
        println!("Max connections: no limit");
    } else {
        println!("Max connections: {}", max_connections);
    }
    for w in &c.warnings {
        eprintln!("WARNING: {}", w.message);
    }
    let durability = c.durability;
    let addr = c.addr;
    let admin_addr = c.admin_addr;
    let website_addr = c.website_addr;
    let listen = o.listen.clone();
    let http_port = o.http_port;
    let allow_ssec_over_http = o.allow_ssec_over_http;
    let lifecycle_day_seconds = o.lifecycle_day_seconds;
    let profile = c.profile;
    let s3_role = if admin_addr.is_some() { s3_server::reactor::ListenerRole::S3Only } else { s3_server::reactor::ListenerRole::All };
    s3_server::volume::set_verify_payloads_at_boot(o.verify_payloads_at_boot);
    // Fail-closed external KMS startup health check before locking data_dir or binding ports (#899).
    let kms_metrics = Arc::new(s3_server::kms::KmsMetrics::default());
    #[allow(unused_variables)]
    let sse_kms_provider: Option<Arc<dyn s3_server::kms::SseKmsProvider>> = match c.sse_kms {
        s3_server::startup::CheckedKmsProvider::None => None,
        s3_server::startup::CheckedKmsProvider::LocalFile(ks) => {
            Some(Arc::new(s3_server::kms::local::LocalFileKmsProvider::new(ks)))
        }
        #[cfg(feature = "kms-external")]
        s3_server::startup::CheckedKmsProvider::HelperRpc {
            provider,
            tls_reload,
            cache_cfg,
        } => {
            use s3_server::kms::SseKmsProvider as _;
            if let Err(e) = provider.health_check().await {
                return Err(ServeError::exit(
                    2,
                    format!("external KMS startup health check failed (helper-rpc): {}", e),
                ));
            }
            if let Some((ref cert, ref ca)) = tls_reload {
                s3_server::tls::watch_mtls_client(cert, ca, std::time::Duration::from_secs(60));
            }
            let base: Arc<dyn s3_server::kms::SseKmsProvider> = provider;
            if cache_cfg.is_enabled() {
                let mut clamped = cache_cfg;
                let max_bytes = ((budget.total / 100) as usize).max(1024 * 1024);
                clamped.max_entries = cache_cfg.clamped_max_entries(max_bytes);
                let cache = s3_server::kms::cache::DekLeaseCache::new(
                    clamped,
                    Arc::new(s3_server::clock::SystemClock),
                    Arc::clone(&kms_metrics),
                );
                cache.spawn_background_tasks();
                Some(Arc::new(s3_server::kms::cache::CachedKmsProvider::new(
                    base, cache,
                )))
            } else {
                Some(base)
            }
        }
        #[cfg(feature = "kms-external")]
        s3_server::startup::CheckedKmsProvider::Kmip21 {
            provider,
            tls_reload: (cert, ca),
            cache_cfg,
        } => {
            use s3_server::kms::SseKmsProvider as _;
            if let Err(e) = provider.health_check().await {
                return Err(ServeError::exit(
                    2,
                    format!("external KMS startup health check failed (kmip): {}", e),
                ));
            }
            s3_server::tls::watch_mtls_client(&cert, &ca, std::time::Duration::from_secs(60));
            let base: Arc<dyn s3_server::kms::SseKmsProvider> = provider;
            if cache_cfg.is_enabled() {
                let mut clamped = cache_cfg;
                let max_bytes = ((budget.total / 100) as usize).max(1024 * 1024);
                clamped.max_entries = cache_cfg.clamped_max_entries(max_bytes);
                let cache = s3_server::kms::cache::DekLeaseCache::new(
                    clamped,
                    Arc::new(s3_server::clock::SystemClock),
                    Arc::clone(&kms_metrics),
                );
                cache.spawn_background_tasks();
                Some(Arc::new(s3_server::kms::cache::CachedKmsProvider::new(
                    base, cache,
                )))
            } else {
                Some(base)
            }
        }
    };
    let lock_dirs: Vec<std::path::PathBuf> = if o.pool_dirs.len() >= 2 {
        o.pool_dirs.clone()
    } else if let Some(ref dir) = o.data_dir {
        vec![dir.clone()]
    } else {
        Vec::new()
    };
    let mut data_dir_locks = Vec::with_capacity(lock_dirs.len());
    for dir in &lock_dirs {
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
            Ok(()) => data_dir_locks.push((lock_path, lock_file)),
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
    let mut state = if o.pool_dirs.len() >= 2 {
        match S3ServiceState::try_with_pool_dirs(&o.pool_dirs) {
            Ok(s) => s,
            Err(e) => {
                return Err(ServeError::exit(2, format!("cannot serve pool: {}", e)));
            }
        }
    } else {
        match o.data_dir {
            Some(ref dir) => match S3ServiceState::try_with_data_dir(dir) {
                Ok(s) => s,
                Err(e) => {
                    return Err(ServeError::exit(2, format!("cannot serve {}: {}", dir.display(), e)));
                }
            },
            None => S3ServiceState::new(),
        }
    };
    state.sse_master_key = c.sse_master_key;
    state.sse_kms_store = c.sse_kms_store;
    state.sse_kms_provider = sse_kms_provider;
    state.kms_metrics = kms_metrics;
    state.auth = c.auth;
    state.default_bucket_ownership = c.default_bucket_ownership;
    state.etag_mode = c.etag_mode;
    state.sendfile_min.store(c.sendfile_min, std::sync::atomic::Ordering::Relaxed);
    state.region = o.region.clone();
    let reloading_iam = c.iam;
    if let Some(ref r) = reloading_iam {
        let sigv4_cache = Arc::downgrade(&state.sigv4_cache);
        r.on_reload(move || {
            if let Some(cache) = sigv4_cache.upgrade() {
                cache.clear();
            }
        });
        *state.iam.write() = Some(Arc::clone(r));
    }
    state.set_durability(durability);
    state.set_body_idle_timeout(o.body_idle_timeout);
    state.multipart.enforce_min_part_size.store(!o.allow_small_parts, std::sync::atomic::Ordering::SeqCst);
    // Compaction copies at most this many MB/s (#28, decision 24); 0 = no limit.
    let compaction_rate_mb = o.compaction_mb.unwrap_or(50);
    state.compaction_rate.store(compaction_rate_mb * 1_000_000, std::sync::atomic::Ordering::Relaxed);
    println!(
        "Compaction: auto={} rate={} MB/s",
        if o.auto_compaction { "on" } else { "off" },
        compaction_rate_mb
    );
    state.lifecycle_day_seconds.store(lifecycle_day_seconds, std::sync::atomic::Ordering::Relaxed);
    let lifecycle_period = s3_server::lifecycle::sweep_interval(lifecycle_day_seconds);
    println!("Lifecycle sweep every {:?}", lifecycle_period);
    state.set_per_bucket_metrics(o.per_bucket_metrics);
    // Traces (#43): off unless an OTLP endpoint is given.
    if let Some(ref endpoint) = o.otlp {
        if let Err(e) = s3_server::trace::init(endpoint, "awanfs") {
            return Err(ServeError::exit(2, format!("cannot start OTLP export: {}", e)));
        }
    }
    // S3 server access log (#46): --access-log <file> or -, or AWANFS_ACCESS_LOG; off by default.
    // Written like the request log below, through a bounded queue by a background thread: a
    // full or slow log target costs lines, counted in awanfs_log_lines_dropped_total, and
    // never stops requests (decision 54). An access log is therefore not an audit record.
    if let Some(target) = o.access_log.clone().or_else(|| std::env::var("AWANFS_ACCESS_LOG").ok()).filter(|t| !t.is_empty()) {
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
    // TLS (#30, owner decision 18): loaded and checked by startup::check; reloaded every 60 s.
    // Client certificates (#360): --client-ca verifies them and maps their URI SANs to users.
    // Hybrid PQ TLS (#900): --pq-tls prefers X25519MLKEM768; --require-pq-tls enforces TLS 1.3 +
    // X25519MLKEM768 only and disables PSK-only resumption, including on --admin-listen.
    let pq_tls_mode = c.pq_tls_mode;
    let require_pq_tls = pq_tls_mode == s3_server::tls::PqTlsMode::Required;
    let (tls, admin_tls) = match c.tls {
        Some(rc) => {
            rc.watch(std::time::Duration::from_secs(60));
            if let Some(ref ca) = c.client_verifier {
                s3_server::tls::watch_reloadable(Arc::clone(ca), std::time::Duration::from_secs(60));
            }
            let s3_tls = s3_server::tls::server_config_with_options(
                Arc::clone(&rc),
                c.client_verifier,
                pq_tls_mode,
            )
            .map_err(|e| ServeError::exit(2, e))?;
            let adm_tls = if pq_tls_mode != s3_server::tls::PqTlsMode::Disabled {
                Some(
                    s3_server::tls::server_config_with_options(rc, None, pq_tls_mode)
                        .map_err(|e| ServeError::exit(2, e))?,
                )
            } else {
                None
            };
            (Some(s3_tls), adm_tls)
        }
        None => (None, None),
    };
    #[cfg(feature = "worm-notary")]
    if let (Some(signer), Some(data_dir)) = (c.worm_notary_signer, o.data_dir.as_ref()) {
        let notary = s3_server::notary::WormNotary::open(data_dir, signer)
            .map_err(|e| ServeError::exit(2, format!("cannot open WORM notary store: {}", e)))?;
        println!("WORM Object-Lock notary: enabled (key_id={})", notary.signer().key_id());
        state.set_notary(Arc::new(notary));
    }
    let https = tls.is_some();
    state.is_https = https;
    let state = Arc::new(state);
    let state_for_stop = Arc::clone(&state);

    // #897: Multi-node --cluster bootstrap, live S3 bridge, and background lease/repair loops.
    // Single-node mode (`c.cluster.is_none()`) never instantiates ControlPlaneNode or creates `<data-dir>/cluster/`.
    #[cfg(feature = "cluster")]
    let cluster_runtime = if let Some(cluster_cfg) = c.cluster {
        let Some(ref data_dir) = o.data_dir else {
            return Err(ServeError::exit(2, "--cluster requires --data-dir"));
        };
        let rpc_auth = match cluster_cfg.auth {
            s3_server::startup::CheckedClusterAuth::MtlsSpiffe {
                cert,
                client_ca,
                server_ca,
                spiffe_matcher,
            } => {
                cert.watch(std::time::Duration::from_secs(60));
                s3_server::tls::watch_reloadable(Arc::clone(&client_ca), std::time::Duration::from_secs(60));
                s3_server::tls::watch_reloadable(Arc::clone(&server_ca), std::time::Duration::from_secs(60));
                let server_tls = s3_server::tls::server_config_with_clients(Arc::clone(&cert), Some(client_ca));
                let client_tls = s3_server::tls::client_config_mtls(cert, server_ca);
                s3_server::cluster::rpc::ClusterRpcAuth::mtls_spiffe(client_tls, server_tls, spiffe_matcher)
            }
            s3_server::startup::CheckedClusterAuth::SharedSecret(tok) => {
                s3_server::cluster::rpc::ClusterRpcAuth::shared_secret(tok)
            }
            s3_server::startup::CheckedClusterAuth::InsecureLoopback => {
                s3_server::cluster::rpc::ClusterRpcAuth::Disabled
            }
        };
        let cp_cfg = s3_server::cluster::ControlPlaneConfig {
            rpc_auth: Some(rpc_auth),
            allowed_rpc_hosts: cluster_cfg.allowed_rpc_hosts.clone(),
            clock: Some(Arc::clone(&state.clock)),
            clock_guard: Some(Arc::clone(&state.clock_guard)),
            ..s3_server::cluster::ControlPlaneConfig::default()
        };
        let cp_node = Arc::new(
            s3_server::cluster::ControlPlaneNode::start(
                cluster_cfg.node_id,
                cluster_cfg.listen,
                data_dir,
                cp_cfg,
            )
            .await
            .map_err(|e| ServeError::exit(2, format!("cannot start cluster control plane: {e}")))?,
        );
        let bridge = s3_server::cluster_bridge::ClusterS3Bridge::new(
            Arc::clone(&state),
            Arc::clone(&cp_node),
            Arc::clone(&state.clock),
            Arc::clone(&state.clock_guard),
        );
        let sink: Arc<dyn s3_server::cluster::BucketProjectionSink> = bridge.clone();
        let fwd: Arc<dyn s3_server::cluster::ForwardedS3Handler> = bridge.clone();
        let disp: Arc<dyn s3_server::s3_api::ClusterS3Dispatcher> = bridge.clone();
        cp_node.attach_bucket_sink(sink).await;
        cp_node.set_s3_forward_handler(fwd);
        state.set_cluster_dispatcher(disp);

        let bridge_for_ready = Arc::clone(&bridge);
        let readiness_cb: s3_server::cluster::ReadinessCallback = Arc::new(move |err| {
            bridge_for_ready.set_readiness_error(err);
        });
        let loops = s3_server::cluster::spawn_cluster_loops(
            Arc::clone(&cp_node),
            s3_server::cluster::ClusterBootstrapConfig {
                node_id: cluster_cfg.node_id,
                advertise_addr: cluster_cfg.advertise.clone(),
                rack: cluster_cfg.rack.clone(),
                peers: cluster_cfg.peers.clone(),
                num_partitions: cluster_cfg.num_partitions,
                replication_factor: cluster_cfg.replication_factor,
                lease_ms: cluster_cfg.lease_ms,
            },
            Arc::clone(&state.clock),
            Arc::clone(&state.clock_guard),
            readiness_cb,
        );
        println!(
            "Cluster node {} listening on {} (advertise {}, rack {}, {} partitions, RF={})",
            cluster_cfg.node_id,
            cp_node.addr(),
            cluster_cfg.advertise,
            cluster_cfg.rack,
            cluster_cfg.num_partitions,
            cluster_cfg.replication_factor
        );
        Some((cp_node, loops))
    } else {
        None
    };

    // Automatic compaction (owner decision 15): on unless --auto-compaction off. With
    // --reclaim-within (#361) it also runs, more often, to bound how long dead bytes stay; then
    // it runs even with --auto-compaction off, compacting only for the bound.
    if let Some(within) = c.reclaim_within {
        state.set_reclaim_within(within);
        let every = s3_server::compaction::reclaim_pass_period(within);
        let threshold = if o.auto_compaction { 0.20 } else { f64::INFINITY };
        state.start_auto_compaction(every, threshold, 1 << 30);
        eprintln!("reclaim: dead bytes leave the volume files within {:?} plus one pass ({:?})", within, every);
    } else if o.auto_compaction {
        state.start_auto_compaction(std::time::Duration::from_secs(600), 0.20, 1 << 30);
    }
    state.start_multipart_cleanup(std::time::Duration::from_secs(600), 7 * lifecycle_day_seconds * 1000);
    state.start_lifecycle_sweep(lifecycle_period);
    state.start_bucket_log_delivery(std::time::Duration::from_secs(60));
    state.start_clock_checkpoint(std::time::Duration::from_secs(60));
    state.start_scrub(std::time::Duration::from_secs(600), o.scrub_mib_per_sec);
    s3_server::profile::set_active(profile);
    if allow_ssec_over_http {
        println!("SSE-C over plain HTTP: allowed");
    }
    if state.etag_mode == s3_server::EtagMode::WriteUnique {
        println!("ETag mode: {}", state.etag_mode.as_str());
    }
    if c.sendfile_min != s3_server::DEFAULT_SENDFILE_MIN {
        println!(
            "Sendfile Full GET min: {} bytes (Linux plain HTTP/1.1; Range GETs > 4MiB always enabled)",
            c.sendfile_min
        );
    }
    if let Some(ref mk) = state.sse_master_key {
        println!("SSE-S3 master key: loaded ({} {})", mk.len(), if mk.len() == 1 { "key" } else { "keys" });
    }
    // Build process-wide SecretRegistry for runtime scrubbing on emitted sink records (#901).
    let secret_registry = Arc::new(s3_server::sink::SecretRegistry::new());
    if let Some((_, ref sk)) = state.auth.credentials {
        secret_registry.register(sk);
    }
    if let Some(ref r) = reloading_iam {
        for u in r.current().users() {
            secret_registry.register(&u.secret);
        }
    }
    if let Some(ref ev_cfg) = c.event_sink {
        if let Some(ref sec) = ev_cfg.config.hmac_secret {
            if let Ok(s) = std::str::from_utf8(sec.as_bytes()) {
                secret_registry.register(s);
            }
        }
    }
    if let Some(ref aud_cfg) = c.security_audit_sink {
        if let Some(ref sec) = aud_cfg.config.hmac_secret {
            if let Ok(s) = std::str::from_utf8(sec.as_bytes()) {
                secret_registry.register(s);
            }
        }
    }
    // External security & compliance audit sink (#901, Owner Decision Option A aligned with #870).
    let security_audit_handle = match c.security_audit_sink {
        Some(validated) => {
            let sink_name = validated.config.name.clone();
            let strict_mode = validated.config.delivery_mode == s3_server::sink::DeliveryMode::StrictFailClosed;
            let sink_metrics = state.metrics.register_sink(&sink_name);
            match s3_server::security_audit::SecurityAuditSink::start(
                validated,
                sink_metrics,
                Arc::clone(&state.clock),
                Arc::clone(&secret_registry),
            ) {
                Ok(audit_sink) => {
                    state.attach_security_audit_sink(Arc::clone(&audit_sink));
                    println!(
                        "Security audit sink: enabled (sink={}, mode={})",
                        sink_name,
                        if strict_mode { "strict" } else { "bounded-drop" }
                    );
                    Some(audit_sink)
                }
                Err(e) => {
                    return Err(ServeError::exit(2, format!("cannot start security audit sink: {}", e)));
                }
            }
        }
        None => None,
    };
    if let Some(r) = reloading_iam {
        let weak_state = Arc::downgrade(&state);
        let reg = Arc::clone(&secret_registry);
        let r_for_hook = Arc::clone(&r);
        r.on_reload(move || {
            let cur = r_for_hook.current();
            let mut user_count = 0usize;
            for u in cur.users() {
                user_count += 1;
                reg.register(&u.secret);
            }
            if let Some(st) = weak_state.upgrade() {
                if st.has_security_audit() {
                    let ev = s3_server::security_audit::SecurityAuditEvent::new(
                        s3_server::security_audit::SecurityAuditCategory::ConfigAndKeyChange,
                        "iam_config_reloaded",
                        s3_server::security_audit::SecurityAuditSeverity::Notice,
                        s3_server::security_audit::SecurityAuditOutcome::Reloaded,
                    )
                    .with_detail("user_count", serde_json::json!(user_count))
                    .with_detail("generation", serde_json::json!(r_for_hook.generation()));
                    st.emit_security_audit(ev, &[]);
                }
            }
        });
        r.watch(std::time::Duration::from_secs(60));
    }
    if let Some(ref ks) = state.sse_kms_store {
        let weak_state = Arc::downgrade(&state);
        ks.on_reload(move |res| {
            let Some(st) = weak_state.upgrade() else {
                return;
            };
            if !st.has_security_audit() {
                return;
            }
            let ev = match res {
                Ok(key_count) => s3_server::security_audit::SecurityAuditEvent::new(
                    s3_server::security_audit::SecurityAuditCategory::ConfigAndKeyChange,
                    "sse_kms_keys_reloaded",
                    s3_server::security_audit::SecurityAuditSeverity::Notice,
                    s3_server::security_audit::SecurityAuditOutcome::Reloaded,
                )
                .with_detail("key_count", serde_json::json!(key_count))
                .with_detail("source", serde_json::json!("sse_kms_keys_file")),
                Err(err) => s3_server::security_audit::SecurityAuditEvent::new(
                    s3_server::security_audit::SecurityAuditCategory::ConfigAndKeyChange,
                    "sse_kms_keys_reload_failed",
                    s3_server::security_audit::SecurityAuditSeverity::Error,
                    s3_server::security_audit::SecurityAuditOutcome::Failed,
                )
                .with_reason(err)
                .with_detail("source", serde_json::json!("sse_kms_keys_file")),
            };
            st.emit_security_audit(ev, &[]);
        });
        ks.watch(std::time::Duration::from_secs(60));
        println!("SSE-KMS keys: loaded ({} keys)", ks.len());
    } else if let Some(ref prov) = state.sse_kms_provider {
        println!("SSE-KMS provider: {} (health check passed)", prov.provider_name());
    }
    // External EventBus commit-event sink (#870, Owner Decision Option A aligned with #901).
    let event_sink_handle = match c.event_sink {
        Some(mut validated) => {
            validated.config.secret_registry = Some(Arc::clone(&secret_registry));
            let sink_name = validated.config.name.clone();
            let sink_metrics = state.metrics.register_sink(&sink_name);
            let subscriber = state.subscribe_events("event-sink");
            match s3_server::sink::attach_commit_subscriber(
                validated,
                subscriber,
                sink_metrics,
                Arc::clone(&state.clock),
            ) {
                Ok(h) => {
                    println!("Event sink: enabled (sink={})", sink_name);
                    Some(h)
                }
                Err(e) => {
                    return Err(ServeError::exit(2, format!("cannot start event sink: {}", e)));
                }
            }
        }
        None => None,
    };
    let handle = s3_server::reactor::start_s3_reactor_with_config(
        addr,
        Arc::clone(&state),
        s3_server::reactor::ReactorConfig {
            tls,
            max_connections,
            allow_ssec_over_http,
            role: s3_role,
            require_pq_tls,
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
                    require_pq_tls: false,
                },
            )
            .await?,
        ),
        _ => None,
    };
    let admin_https = admin_tls.is_some();
    let admin = match admin_addr {
        Some(a) => Some(
            s3_server::reactor::start_s3_reactor_with_config(
                a,
                Arc::clone(&state),
                s3_server::reactor::ReactorConfig {
                    tls: admin_tls,
                    max_connections,
                    role: s3_server::reactor::ListenerRole::AdminOnly,
                    require_pq_tls: admin_https && require_pq_tls,
                    ..Default::default()
                },
            )
            .await?,
        ),
        None => None,
    };
    let website = match website_addr {
        Some(w) => Some(
            s3_server::reactor::start_s3_reactor_with_config(
                w,
                Arc::clone(&state),
                s3_server::reactor::ReactorConfig {
                    max_connections,
                    role: s3_server::reactor::ListenerRole::WebsiteOnly,
                    ..Default::default()
                },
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
        println!(
            "Admin endpoints on {}://{}",
            if admin_https { "https" } else { "http" },
            a.local_addr
        );
    }
    if let Some(ref w) = website {
        println!("Website endpoints on http://{}", w.local_addr);
    }
    if let Some(ready) = on_ready {
        ready(&listen_msg);
    }

    shutdown.await;
    eprintln!("stop signal received: finishing requests in flight");
    if let Some(ref log) = on_log {
        log("stop signal received: finishing requests in flight");
    }
    // Readiness goes false first, so a load balancer stops sending new requests.
    state_for_stop.set_not_ready(Some("shutting down"));
    if let Some(w) = website {
        let _ = w.shutdown_gracefully(std::time::Duration::from_secs(30)).await;
    }
    if let Some(p) = plain {
        let _ = p.shutdown_gracefully(std::time::Duration::from_secs(30)).await;
    }
    let finished = handle.shutdown_gracefully(std::time::Duration::from_secs(30)).await;
    if !finished {
        eprintln!("some connections were still open after 30 s");
        if let Some(ref log) = on_log {
            log("some connections were still open after 30 s");
        }
    }
    // The admin listener closes last, so probes see "shutting down" while S3 drains (#631).
    if let Some(a) = admin {
        let _ = a.shutdown_gracefully(std::time::Duration::from_secs(5)).await;
    }
    #[cfg(feature = "cluster")]
    if let Some((cp_node, loops)) = cluster_runtime {
        loops.stop_and_handover(&cp_node).await;
        if let Ok(owned) = Arc::try_unwrap(cp_node) {
            let _ = owned.shutdown().await;
        }
    }
    if !state_for_stop.scheduler.shutdown(std::time::Duration::from_secs(10)).await {
        eprintln!("some background tasks did not finish within 10 s");
        if let Some(ref log) = on_log {
            log("some background tasks did not finish within 10 s");
        }
    }
    let _ = state_for_stop.flush_bucket_logs().await;
    state_for_stop.flush_pending_notary_volume_roots().await;
    if let Some(sink_h) = event_sink_handle {
        if !sink_h.shutdown(std::time::Duration::from_secs(5)).await {
            eprintln!("event sink did not finish flushing within 5 s");
        }
    }
    if let Some(audit_h) = security_audit_handle {
        if !audit_h.shutdown(std::time::Duration::from_secs(5)).await {
            eprintln!("security audit sink did not finish flushing within 5 s");
        }
    }
    if let Err(e) = state_for_stop.persist_clock_checkpoint() {
        eprintln!("final clock checkpoint write failed: {}", e);
    }
    if let Err(e) = state_for_stop.sync_all_volumes() {
        return Err(ServeError::exit(1, format!("final sync failed: {:?}", e)));
    }
    for (lock_path, lock_file) in data_dir_locks {
        drop(lock_file);
        let _ = std::fs::remove_file(lock_path);
    }
    eprintln!("stopped");
    if let Some(ref log) = on_log {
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
