//! awan-storage/server/src/main.rs
//! S3 Storage Server binary entry point

use s3_server::S3ServiceState;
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

Options:
  -p, --port <PORT>                Listen port (default: 9000, or S3_PORT / AWAN_S3_PORT)
      --listen <ADDR>              Bind address (default: 127.0.0.1, or AWANFS_LISTEN)
  -d, --data-dir <DIR>             Volume data directory (default: S3_DATA_DIR / AWAN_S3_DATA_DIR, or in-memory)
      --durability <MODE>          group (default), fast, or strict (or AWANFS_DURABILITY)
      --cert <PATH>                TLS certificate PEM path (or AWANFS_TLS_CERT)
      --key <PATH>                 TLS private key PEM path (or AWANFS_TLS_KEY)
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
  -h, --help                       Print this help message and exit

Subcommands (first argument only):
  init-config    Print a starting config: one administrator with random keys (a 32-byte secret),
                 and every setting at its default as comments
  check-config   Report every problem that would stop the server starting with these flags and
                 environment (error: <setting>: <reason>); exit 0 if it would start, 2 if not.
                 Opens no data directory and no port"
    );
}

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // --version / -V (#649): before any other flag is read, and before anything is opened.
    if std::env::args().skip(1).any(|arg| arg == "--version" || arg == "-V") {
        println!("{}", s3_server::build_info::version_line());
        return Ok(());
    }
    // Subcommands (#659): only as the first argument; anything else starts the server.
    match std::env::args().nth(1).as_deref() {
        Some("check-config") => std::process::exit(s3_server::startup::check_config_main(std::env::args().skip(2))),
        Some("init-config") => {
            let args: Vec<String> = std::env::args().skip(2).collect();
            let production = match args.iter().position(|a| a == "--profile").map(|i| args.get(i + 1).map(String::as_str)) {
                None | Some(Some("default")) => false,
                Some(Some("production")) => true,
                Some(other) => {
                    eprintln!("init-config: --profile must be default or production, not {:?}", other.unwrap_or(""));
                    std::process::exit(2);
                }
            };
            print!("{}", s3_server::startup::init_config(production));
            return Ok(());
        }
        _ => {}
    }
    println!("{}", s3_server::build_info::version_line());
    let options = s3_server::startup::parse(std::env::args().skip(1));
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
    // The runtime is built here, not by #[tokio::main], so its worker count can follow the
    // process affinity on Windows and --worker-threads (#456).
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(checked.workers).enable_all().build()?;
    runtime.block_on(serve(allocator, options, checked))
}

async fn serve(
    allocator: &'static str,
    o: s3_server::startup::Options,
    c: s3_server::startup::Checked,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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
    let listen = o.listen.clone();
    let http_port = o.http_port;
    let allow_ssec_over_http = o.allow_ssec_over_http;
    let lifecycle_day_seconds = o.lifecycle_day_seconds;
    let profile = c.profile;
    let s3_role = if admin_addr.is_some() { s3_server::reactor::ListenerRole::S3Only } else { s3_server::reactor::ListenerRole::All };
    s3_server::volume::set_verify_payloads_at_boot(o.verify_payloads_at_boot);
    let mut state = match o.data_dir {
        Some(ref dir) => match S3ServiceState::try_with_data_dir(dir) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("cannot serve {}: {}", dir.display(), e);
                std::process::exit(2);
            }
        },
        None => S3ServiceState::new(),
    };
    state.sse_master_key = c.sse_master_key;
    state.sse_kms_store = c.sse_kms_store;
    state.auth = c.auth;
    state.default_bucket_ownership = c.default_bucket_ownership;
    state.region = o.region.clone();
    if let Some(r) = c.iam {
        r.watch(std::time::Duration::from_secs(60));
        *state.iam.write() = Some(r);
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
            eprintln!("cannot start OTLP export: {}", e);
            std::process::exit(2);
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
            let mut file = std::fs::OpenOptions::new().create(true).append(true).open(&target).unwrap_or_else(|e| {
                eprintln!("cannot open the access log {}: {}", target, e);
                std::process::exit(2);
            });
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
    let tls = c.tls.map(|rc| {
        rc.watch(std::time::Duration::from_secs(60));
        s3_server::tls::server_config(rc)
    });
    let https = tls.is_some();
    state.is_https = https;
    let state = Arc::new(state);
    let state_for_stop = Arc::clone(&state);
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
    state.start_scrub(std::time::Duration::from_secs(600), o.scrub_mib_per_sec);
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
    println!("S3 Storage Server listening on {}://{} (profile {})", if https { "https" } else { "http" }, handle.local_addr, profile.as_str());
    if let Some(ref a) = admin {
        println!("Admin endpoints on http://{}", a.local_addr);
    }

    wait_for_stop_signal().await;
    eprintln!("stop signal received: finishing requests in flight");
    // Readiness goes false first, so a load balancer stops sending new requests.
    state_for_stop.set_not_ready(Some("shutting down"));
    if let Some(p) = plain {
        let _ = p.shutdown_gracefully(std::time::Duration::from_secs(30)).await;
    }
    let finished = handle.shutdown_gracefully(std::time::Duration::from_secs(30)).await;
    if !finished {
        eprintln!("some connections were still open after 30 s");
    }
    // The admin listener closes last, so probes see "shutting down" while S3 drains (#631).
    if let Some(a) = admin {
        let _ = a.shutdown_gracefully(std::time::Duration::from_secs(5)).await;
    }
    if !state_for_stop.scheduler.shutdown(std::time::Duration::from_secs(10)).await {
        eprintln!("some background tasks did not finish within 10 s");
    }
    if let Err(e) = state_for_stop.sync_all_volumes() {
        eprintln!("final sync failed: {:?}", e);
        std::process::exit(1);
    }
    eprintln!("stopped");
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
