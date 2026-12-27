//! What the server checks before it opens anything (#659). `parse` reads the flags and
//! environment, `check` applies every rule that refuses a start. The daemon (`awanfs`) and
//! `awanfs check-config` both call them, so a start is refused exactly when `check-config`
//! reports an error. Problems that depend on the machine rather than the configuration (the data
//! directory, binding a port, opening the access log, starting the OTLP exporter) are found
//! only by starting.

use crate::memory::Budget;
use crate::profile::Profile;
use crate::{AuthConfig, Durability};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// One reason the server would not start, or a warning, named by its `[[setting]]` id in
/// `features.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    pub setting: &'static str,
    pub message: String,
}

fn problem(setting: &'static str, message: impl Into<String>) -> Problem {
    Problem { setting, message: message.into() }
}

/// The settings as given, before any rule is applied.
#[derive(Debug, Clone)]
pub struct Options {
    pub help: bool,
    pub port: u16,
    pub data_dir: Option<PathBuf>,
    /// Multiple drive directories for a JBOD volume pool + Reed-Solomon EC (#27).
    pub pool_dirs: Vec<PathBuf>,
    pub listen: String,
    pub allow_anonymous: bool,
    pub profile_name: String,
    pub access_log: Option<String>,
    pub config_path: Option<PathBuf>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub pq_tls: bool,
    pub require_pq_tls: bool,
    pub client_ca: Option<PathBuf>,
    pub client_cert_mode: Option<String>,
    pub http_port: Option<u16>,
    pub admin_listen: Option<String>,
    pub website_listen: Option<String>,
    pub compaction_mb: Option<u64>,
    pub scrub_mib_per_sec: u64,
    pub otlp: Option<String>,
    pub auto_compaction: bool,
    pub reclaim_within: Option<String>,
    pub durability: String,
    pub memory_budget: Option<String>,
    pub lifecycle_day_seconds: u64,
    pub body_idle_timeout: Duration,
    pub region: String,
    pub allow_small_parts: bool,
    pub allow_ssec_over_http: bool,
    pub sse_master_key_file: Option<PathBuf>,
    pub sse_kms_keys_file: Option<PathBuf>,
    pub sse_kms_provider: Option<String>,
    pub sse_kms_endpoint: Option<String>,
    pub sse_kms_tls_ca: Option<PathBuf>,
    pub sse_kms_tls_cert: Option<PathBuf>,
    pub sse_kms_tls_key: Option<PathBuf>,
    pub sse_kms_tls_server_name: Option<String>,
    pub sse_kms_unix_allow_group: bool,
    pub sse_kms_kmip_cipher: String,
    pub sse_kms_timeout: Duration,
    pub sse_kms_max_concurrency: usize,
    pub sse_kms_cache_ttl: Duration,
    pub sse_kms_cache_max_entries: usize,
    pub sse_kms_allow_local_file_in_production: bool,
    pub worm_notary_key: Option<PathBuf>,
    pub per_bucket_metrics: bool,
    pub verify_payloads_at_boot: bool,
    pub default_ownership_raw: String,
    pub etag_mode_raw: String,
    pub sendfile_min_raw: Option<String>,
    pub max_connections: usize,
    pub worker_threads: Option<String>,
    pub sandbox: bool,
    // Multi-node cluster flags (#897)
    pub cluster: bool,
    pub cluster_any_flag: bool,
    pub cluster_node_id: Option<u64>,
    pub cluster_listen: Option<String>,
    pub cluster_advertise: Option<String>,
    pub cluster_peers_raw: Option<String>,
    pub cluster_rack: String,
    pub cluster_partitions: u32,
    pub cluster_replication_factor: usize,
    pub cluster_lease_ms: u64,
    pub cluster_tls_cert: Option<PathBuf>,
    pub cluster_tls_key: Option<PathBuf>,
    pub cluster_tls_ca: Option<PathBuf>,
    pub cluster_tls_spiffe_id: Option<String>,
    pub cluster_auth_token_file: Option<PathBuf>,
    pub cluster_allow_insecure_loopback: bool,
    pub event_sink: Option<String>,
    pub event_sink_hmac_secret: Option<String>,
    pub event_sink_ca: Option<PathBuf>,
    pub event_sink_cert: Option<PathBuf>,
    pub event_sink_key: Option<PathBuf>,
    pub event_sink_queue_size: Option<usize>,
    pub security_audit_sink: Option<String>,
    pub security_audit_strict: bool,
    pub security_audit_queue_capacity: Option<usize>,
    pub security_audit_webhook_secret_file: Option<PathBuf>,
    pub security_audit_tls_ca_file: Option<PathBuf>,
    pub security_audit_tls_cert_file: Option<PathBuf>,
    pub security_audit_tls_key_file: Option<PathBuf>,
    pub raw_args: Vec<String>,
    /// Problems found while reading a flag's value (a malformed number, a missing value).
    pub parse_errors: Vec<Problem>,
}

/// Reads the flags (`args` without the program name) and the environment, as the daemon always
/// has. A value that cannot be read is recorded in `parse_errors` and reading goes on, so every
/// problem is reported at once.
pub fn parse<I: IntoIterator<Item = String>>(args: I) -> Options {
    let raw_args: Vec<String> = args.into_iter().collect();
    let mut errors = Vec::new();
    let sandbox_env = std::env::var("AWANFS_SANDBOX").ok();
    let sandbox = crate::sandbox::requested(&raw_args, sandbox_env.as_deref());
    let cluster_env = std::env::var("AWANFS_CLUSTER").ok().as_deref() == Some("1");
    let cluster_listen_env = std::env::var("AWANFS_CLUSTER_LISTEN").ok().filter(|s| !s.is_empty());
    let cluster_advertise_env = std::env::var("AWANFS_CLUSTER_ADVERTISE").ok().filter(|s| !s.is_empty());
    let cluster_peers_env = std::env::var("AWANFS_CLUSTER_PEERS").ok().filter(|s| !s.is_empty());
    let cluster_rack_env = std::env::var("AWANFS_CLUSTER_RACK").ok().filter(|s| !s.is_empty());
    let cluster_tls_cert_env = std::env::var("AWANFS_CLUSTER_TLS_CERT").ok().filter(|s| !s.is_empty()).map(PathBuf::from);
    let cluster_tls_key_env = std::env::var("AWANFS_CLUSTER_TLS_KEY").ok().filter(|s| !s.is_empty()).map(PathBuf::from);
    let cluster_tls_ca_env = std::env::var("AWANFS_CLUSTER_TLS_CA").ok().filter(|s| !s.is_empty()).map(PathBuf::from);
    let cluster_tls_spiffe_env = std::env::var("AWANFS_CLUSTER_TLS_SPIFFE_ID").ok().filter(|s| !s.is_empty());
    let cluster_token_env = std::env::var("AWANFS_CLUSTER_AUTH_TOKEN_FILE").ok().filter(|s| !s.is_empty()).map(PathBuf::from);
    let cluster_insecure_env = std::env::var("AWANFS_CLUSTER_ALLOW_INSECURE_LOOPBACK").ok().as_deref() == Some("1");
    let cluster_any_env = cluster_env
        || cluster_listen_env.is_some()
        || cluster_advertise_env.is_some()
        || cluster_peers_env.is_some()
        || cluster_rack_env.is_some()
        || cluster_tls_cert_env.is_some()
        || cluster_tls_key_env.is_some()
        || cluster_tls_ca_env.is_some()
        || cluster_tls_spiffe_env.is_some()
        || cluster_token_env.is_some()
        || cluster_insecure_env;
    let mut o = Options {
        help: false,
        port: 9000,
        data_dir: std::env::var("S3_DATA_DIR").ok().or_else(|| std::env::var("AWAN_S3_DATA_DIR").ok()).map(PathBuf::from),
        pool_dirs: Vec::new(),
        listen: std::env::var("AWANFS_LISTEN").ok().unwrap_or_else(|| "127.0.0.1".to_string()),
        allow_anonymous: std::env::var("AWANFS_ALLOW_ANONYMOUS").ok().as_deref() == Some("1"),
        profile_name: std::env::var("AWANFS_PROFILE").ok().filter(|s| !s.is_empty()).unwrap_or_else(|| "default".to_string()),
        access_log: None,
        config_path: None,
        tls_cert: std::env::var("AWANFS_TLS_CERT").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        tls_key: std::env::var("AWANFS_TLS_KEY").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        pq_tls: std::env::var("AWANFS_PQ_TLS").ok().as_deref() == Some("1"),
        require_pq_tls: std::env::var("AWANFS_REQUIRE_PQ_TLS").ok().as_deref() == Some("1"),
        client_ca: std::env::var("AWANFS_CLIENT_CA").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        client_cert_mode: std::env::var("AWANFS_CLIENT_CERT").ok().filter(|s| !s.is_empty()),
        http_port: None,
        admin_listen: std::env::var("AWANFS_ADMIN_LISTEN").ok().filter(|s| !s.is_empty()),
        website_listen: std::env::var("AWANFS_WEBSITE_LISTEN").ok().filter(|s| !s.is_empty()),
        compaction_mb: None,
        scrub_mib_per_sec: crate::scrub::DEFAULT_SCRUB_MIB_PER_SEC,
        otlp: std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok().filter(|s| !s.is_empty()),
        auto_compaction: std::env::var("AWANFS_AUTO_COMPACTION").ok().as_deref() != Some("off"),
        reclaim_within: std::env::var("AWANFS_RECLAIM_WITHIN").ok().filter(|s| !s.is_empty()),
        durability: std::env::var("AWANFS_DURABILITY").ok().unwrap_or_else(|| "group".to_string()),
        memory_budget: None,
        lifecycle_day_seconds: 86_400,
        body_idle_timeout: crate::body_timeout::DEFAULT_BODY_IDLE_TIMEOUT,
        region: std::env::var("AWANFS_REGION").ok().unwrap_or_else(|| "us-east-1".to_string()),
        allow_small_parts: false,
        allow_ssec_over_http: std::env::var("AWANFS_ALLOW_SSEC_OVER_HTTP").ok().as_deref() == Some("1"),
        sse_master_key_file: std::env::var("AWANFS_SSE_MASTER_KEY_FILE").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        sse_kms_keys_file: std::env::var("AWANFS_SSE_KMS_KEYS_FILE").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        sse_kms_provider: std::env::var("AWANFS_SSE_KMS_PROVIDER").ok().filter(|s| !s.is_empty()),
        sse_kms_endpoint: std::env::var("AWANFS_SSE_KMS_ENDPOINT").ok().filter(|s| !s.is_empty()),
        sse_kms_tls_ca: std::env::var("AWANFS_SSE_KMS_TLS_CA").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        sse_kms_tls_cert: std::env::var("AWANFS_SSE_KMS_TLS_CERT").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        sse_kms_tls_key: std::env::var("AWANFS_SSE_KMS_TLS_KEY").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        sse_kms_tls_server_name: std::env::var("AWANFS_SSE_KMS_TLS_SERVER_NAME").ok().filter(|s| !s.is_empty()),
        sse_kms_unix_allow_group: std::env::var("AWANFS_SSE_KMS_UNIX_ALLOW_GROUP").ok().as_deref() == Some("1"),
        sse_kms_kmip_cipher: std::env::var("AWANFS_SSE_KMS_KMIP_CIPHER")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "aes-gcm".to_string()),
        sse_kms_timeout: Duration::from_secs(5),
        sse_kms_max_concurrency: 64,
        sse_kms_cache_ttl: Duration::from_secs(60),
        sse_kms_cache_max_entries: 4096,
        sse_kms_allow_local_file_in_production: std::env::var("AWANFS_SSE_KMS_ALLOW_LOCAL_FILE_IN_PRODUCTION")
            .ok()
            .as_deref()
            == Some("1"),
        worm_notary_key: std::env::var("AWANFS_WORM_NOTARY_KEY").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        per_bucket_metrics: std::env::var("AWANFS_PER_BUCKET_METRICS").ok().as_deref() == Some("1"),
        verify_payloads_at_boot: std::env::var("AWANFS_VERIFY_PAYLOADS_AT_BOOT").ok().as_deref() == Some("1"),
        default_ownership_raw: std::env::var("AWANFS_DEFAULT_BUCKET_OWNERSHIP")
            .ok()
            .unwrap_or_else(|| "BucketOwnerEnforced".to_string()),
        etag_mode_raw: std::env::var("AWANFS_ETAG_MODE")
            .ok()
            .unwrap_or_else(|| "md5".to_string()),
        sendfile_min_raw: std::env::var("AWAN_SENDFILE_MIN").ok(),
        max_connections: 0,
        worker_threads: None,
        sandbox,
        cluster: cluster_env,
        cluster_any_flag: cluster_any_env,
        cluster_node_id: None,
        cluster_listen: cluster_listen_env,
        cluster_advertise: cluster_advertise_env,
        cluster_peers_raw: cluster_peers_env,
        cluster_rack: cluster_rack_env.unwrap_or_else(|| "rack-default".to_string()),
        cluster_partitions: 64,
        cluster_replication_factor: 3,
        cluster_lease_ms: 5_000,
        cluster_tls_cert: cluster_tls_cert_env,
        cluster_tls_key: cluster_tls_key_env,
        cluster_tls_ca: cluster_tls_ca_env,
        cluster_tls_spiffe_id: cluster_tls_spiffe_env,
        cluster_auth_token_file: cluster_token_env,
        cluster_allow_insecure_loopback: cluster_insecure_env,
        event_sink: std::env::var("AWANFS_EVENT_SINK").ok().filter(|s| !s.is_empty()),
        event_sink_hmac_secret: std::env::var("AWANFS_EVENT_SINK_HMAC_SECRET").ok().filter(|s| !s.is_empty()),
        event_sink_ca: std::env::var("AWANFS_EVENT_SINK_CA").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        event_sink_cert: std::env::var("AWANFS_EVENT_SINK_CERT").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        event_sink_key: std::env::var("AWANFS_EVENT_SINK_KEY").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        event_sink_queue_size: None,
        security_audit_sink: std::env::var("AWANFS_SECURITY_AUDIT_SINK").ok().filter(|s| !s.is_empty()),
        security_audit_strict: false,
        security_audit_queue_capacity: None,
        security_audit_webhook_secret_file: std::env::var("AWANFS_SECURITY_AUDIT_WEBHOOK_SECRET_FILE")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from),
        security_audit_tls_ca_file: std::env::var("AWANFS_SECURITY_AUDIT_TLS_CA_FILE")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from),
        security_audit_tls_cert_file: std::env::var("AWANFS_SECURITY_AUDIT_TLS_CERT_FILE")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from),
        security_audit_tls_key_file: std::env::var("AWANFS_SECURITY_AUDIT_TLS_KEY_FILE")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from),
        raw_args: raw_args.clone(),
        parse_errors: Vec::new(),
    };
    if let Some(raw) = std::env::var("AWANFS_SSE_KMS_TIMEOUT").ok().filter(|s| !s.is_empty()) {
        match parse_kms_duration_allow_zero(&raw) {
            Ok(d) => o.sse_kms_timeout = d,
            Err(e) => errors.push(problem("sse-kms-timeout", format!("AWANFS_SSE_KMS_TIMEOUT: {}", e))),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_SSE_KMS_MAX_CONCURRENCY").ok().filter(|s| !s.is_empty()) {
        match raw.parse::<usize>() {
            Ok(n) => o.sse_kms_max_concurrency = n,
            Err(_) => errors.push(problem(
                "sse-kms-max-concurrency",
                format!("AWANFS_SSE_KMS_MAX_CONCURRENCY must be an integer, not {:?}", raw),
            )),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_SSE_KMS_CACHE_TTL").ok().filter(|s| !s.is_empty()) {
        match parse_kms_duration_allow_zero(&raw) {
            Ok(d) => o.sse_kms_cache_ttl = d,
            Err(e) => errors.push(problem("sse-kms-cache-ttl", format!("AWANFS_SSE_KMS_CACHE_TTL: {}", e))),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_SSE_KMS_CACHE_MAX_ENTRIES").ok().filter(|s| !s.is_empty()) {
        match raw.parse::<usize>() {
            Ok(n) => o.sse_kms_cache_max_entries = n,
            Err(_) => errors.push(problem(
                "sse-kms-cache-max-entries",
                format!("AWANFS_SSE_KMS_CACHE_MAX_ENTRIES must be an integer, not {:?}", raw),
            )),
        }
    }
    if let Some((var_name, raw)) = std::env::var("S3_PORT")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|v| ("S3_PORT", v))
        .or_else(|| std::env::var("AWAN_S3_PORT").ok().filter(|s| !s.is_empty()).map(|v| ("AWAN_S3_PORT", v)))
    {
        match raw.parse::<u16>() {
            Ok(p) => o.port = p,
            Err(_) => errors.push(problem("port", format!("{} must be a valid TCP port (0..=65535), not {:?}", var_name, raw))),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_POOL_DIRS").ok().filter(|s| !s.is_empty()) {
        let dirs: Vec<PathBuf> = raw
            .split(',')
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
            .collect();
        if dirs.len() < 2 {
            errors.push(problem("pool-dirs", "AWANFS_POOL_DIRS requires at least 2 comma-separated directories"));
        } else {
            o.pool_dirs = dirs;
        }
    }
    if let Some(raw) = std::env::var("AWANFS_COMPACTION_RATE_MB").ok().filter(|s| !s.is_empty()) {
        match raw.parse::<u64>() {
            Ok(n) => o.compaction_mb = Some(n),
            Err(_) => errors.push(problem(
                "compaction-rate",
                format!("AWANFS_COMPACTION_RATE_MB must be a non-negative integer, not {:?}", raw),
            )),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_SCRUB_MIB_PER_SEC").ok().filter(|s| !s.is_empty()) {
        match raw.parse::<u64>() {
            Ok(n) => o.scrub_mib_per_sec = n,
            Err(_) => errors.push(problem(
                "scrub-rate",
                format!("AWANFS_SCRUB_MIB_PER_SEC must be a non-negative integer, not {:?}", raw),
            )),
        }
    }
    match std::env::var("AWANFS_MAX_CONNECTIONS").ok() {
        Some(v) if !v.is_empty() => match v.parse::<usize>() {
            Ok(n) => o.max_connections = n,
            Err(_) => errors
                .push(problem("max-connections", format!("AWANFS_MAX_CONNECTIONS must be a non-negative integer, not {:?}", v))),
        },
        _ => {}
    }
    if let Some(raw) = std::env::var("AWANFS_CLUSTER_NODE_ID").ok().filter(|s| !s.is_empty()) {
        o.cluster_any_flag = true;
        match raw.parse::<u64>() {
            Ok(n) if n >= 1 => o.cluster_node_id = Some(n),
            _ => errors.push(problem("cluster-node-id", format!("AWANFS_CLUSTER_NODE_ID must be a positive integer (>= 1), not {:?}", raw))),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_CLUSTER_PARTITIONS").ok().filter(|s| !s.is_empty()) {
        o.cluster_any_flag = true;
        match raw.parse::<u32>() {
            Ok(n) => o.cluster_partitions = n,
            Err(_) => errors.push(problem("cluster-partitions", format!("AWANFS_CLUSTER_PARTITIONS must be an integer (1..=1024), not {:?}", raw))),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_CLUSTER_REPLICATION_FACTOR").ok().filter(|s| !s.is_empty()) {
        o.cluster_any_flag = true;
        match raw.parse::<usize>() {
            Ok(n) => o.cluster_replication_factor = n,
            Err(_) => errors.push(problem("cluster-replication-factor", format!("AWANFS_CLUSTER_REPLICATION_FACTOR must be an integer (1..=5), not {:?}", raw))),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_CLUSTER_LEASE_MS").ok().filter(|s| !s.is_empty()) {
        o.cluster_any_flag = true;
        match raw.parse::<u64>() {
            Ok(n) => o.cluster_lease_ms = n,
            Err(_) => errors.push(problem("cluster-lease-ms", format!("AWANFS_CLUSTER_LEASE_MS must be an integer (1000..=60000), not {:?}", raw))),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_EVENT_SINK_QUEUE_SIZE").ok().filter(|s| !s.is_empty()) {
        match raw.parse::<usize>() {
            Ok(n) if n >= 1 => o.event_sink_queue_size = Some(n),
            _ => errors.push(problem(
                "event-sink-queue-size",
                format!("AWANFS_EVENT_SINK_QUEUE_SIZE must be a positive integer (>= 1), not {:?}", raw),
            )),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_SECURITY_AUDIT_STRICT").ok().filter(|s| !s.is_empty()) {
        match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" => o.security_audit_strict = true,
            "0" | "false" | "no" => o.security_audit_strict = false,
            _ => errors.push(problem(
                "security-audit-strict",
                format!(
                    "AWANFS_SECURITY_AUDIT_STRICT must be 1/true/yes or 0/false/no, not {:?}",
                    raw
                ),
            )),
        }
    }
    if let Some(raw) = std::env::var("AWANFS_SECURITY_AUDIT_QUEUE_CAPACITY").ok().filter(|s| !s.is_empty()) {
        match raw.parse::<usize>() {
            Ok(n) if n >= 1 => o.security_audit_queue_capacity = Some(n),
            _ => errors.push(problem(
                "security-audit-queue-capacity",
                format!(
                    "AWANFS_SECURITY_AUDIT_QUEUE_CAPACITY must be a positive integer (>= 1), not {:?}",
                    raw
                ),
            )),
        }
    }

    let mut args = raw_args.into_iter().peekable();
    let take_val = |it: &mut std::iter::Peekable<_>| -> Option<String> {
        if it.peek().is_some_and(|next: &String| next.starts_with("--")) {
            None
        } else {
            it.next()
        }
    };
    while let Some(arg) = args.next() {
        if arg == "--help" || arg == "-h" {
            o.help = true;
        } else if arg == "--port" || arg == "-p" {
            match take_val(&mut args) {
                None => errors.push(problem("port", "--port requires a valid TCP port (0..=65535)")),
                Some(s) => match s.parse::<u16>() {
                    Ok(p) => o.port = p,
                    Err(_) => errors.push(problem("port", format!("--port must be a valid TCP port (0..=65535), not {:?}", s))),
                },
            }
        } else if arg == "--listen" {
            match take_val(&mut args) {
                Some(a) => o.listen = a,
                None => errors.push(problem("listen", "--listen requires an IP address")),
            }
        } else if arg == "--durability" {
            match take_val(&mut args) {
                Some(d) => o.durability = d,
                None => errors.push(problem("durability", "--durability requires group, fast, or strict")),
            }
        } else if arg == "--cert" {
            match take_val(&mut args) {
                Some(c) => o.tls_cert = Some(PathBuf::from(c)),
                None => errors.push(problem("tls-cert", "--cert requires a PEM file path")),
            }
        } else if arg == "--key" {
            match take_val(&mut args) {
                Some(k) => o.tls_key = Some(PathBuf::from(k)),
                None => errors.push(problem("tls-key", "--key requires a PEM file path")),
            }
        } else if arg == "--pq-tls" {
            o.pq_tls = true;
        } else if arg == "--require-pq-tls" {
            o.require_pq_tls = true;
        } else if arg == "--client-ca" {
            match take_val(&mut args) {
                Some(p) => o.client_ca = Some(PathBuf::from(p)),
                None => errors.push(problem("client-ca", "--client-ca requires a PEM file path")),
            }
        } else if arg == "--client-cert" {
            match take_val(&mut args) {
                Some(m) => o.client_cert_mode = Some(m),
                None => errors.push(problem("client-cert", "--client-cert requires require or optional")),
            }
        } else if arg == "--http-port" {
            match take_val(&mut args) {
                None => errors.push(problem("http-port", "--http-port requires a valid TCP port (0..=65535)")),
                Some(s) => match s.parse::<u16>() {
                    Ok(p) => o.http_port = Some(p),
                    Err(_) => errors.push(problem("http-port", format!("--http-port must be a valid TCP port (0..=65535), not {:?}", s))),
                },
            }
        } else if arg == "--admin-listen" {
            match take_val(&mut args) {
                Some(v) => o.admin_listen = Some(v),
                None => errors.push(problem("admin-listen", "--admin-listen requires a host:port address")),
            }
        } else if arg == "--website-listen" {
            match take_val(&mut args) {
                Some(v) => o.website_listen = Some(v),
                None => errors.push(problem("website-listen", "--website-listen requires a host:port address")),
            }
        } else if arg == "--compaction-rate" {
            match take_val(&mut args) {
                None => errors.push(problem("compaction-rate", "--compaction-rate requires a non-negative integer")),
                Some(v) => match v.parse::<u64>() {
                    Ok(n) => o.compaction_mb = Some(n),
                    Err(_) => errors.push(problem(
                        "compaction-rate",
                        format!("--compaction-rate must be a non-negative integer, not {:?}", v),
                    )),
                },
            }
        } else if arg == "--scrub-mib-per-sec" {
            match take_val(&mut args) {
                None => errors.push(problem("scrub-rate", "--scrub-mib-per-sec requires a non-negative integer")),
                Some(v) => match v.parse::<u64>() {
                    Ok(n) => o.scrub_mib_per_sec = n,
                    Err(_) => errors
                        .push(problem("scrub-rate", format!("--scrub-mib-per-sec must be a non-negative integer, not {:?}", v))),
                },
            }
        } else if arg == "--otlp-endpoint" {
            match take_val(&mut args) {
                Some(e) => o.otlp = Some(e),
                None => errors.push(problem("otlp-endpoint", "--otlp-endpoint requires a URL")),
            }
        } else if arg == "--auto-compaction" {
            match take_val(&mut args).as_deref() {
                Some("on") => o.auto_compaction = true,
                Some("off") => o.auto_compaction = false,
                Some(other) => errors.push(problem(
                    "auto-compaction",
                    format!("--auto-compaction must be on or off, not {:?}", other),
                )),
                None => errors.push(problem("auto-compaction", "--auto-compaction requires on or off")),
            }
        } else if arg == "--reclaim-within" {
            match take_val(&mut args) {
                Some(v) => o.reclaim_within = Some(v),
                None => errors.push(problem("reclaim-within", "--reclaim-within requires a duration such as 1h")),
            }
        } else if arg == "--access-log" {
            match take_val(&mut args) {
                Some(v) => o.access_log = Some(v),
                None => errors.push(problem("access-log", "--access-log requires a file path or -")),
            }
        } else if arg == "--config" {
            match take_val(&mut args) {
                Some(v) => o.config_path = Some(PathBuf::from(v)),
                None => errors.push(problem("config", "--config requires a TOML file path")),
            }
        } else if arg == "--memory-budget" {
            match take_val(&mut args) {
                Some(v) => o.memory_budget = Some(v),
                None => errors.push(problem("memory-budget", "--memory-budget requires a byte size such as 512M")),
            }
        } else if arg == "--lifecycle-day-seconds" {
            match take_val(&mut args) {
                None => errors.push(problem("lifecycle-day-seconds", "--lifecycle-day-seconds requires a positive integer")),
                Some(s) => match s.parse::<u64>() {
                    Ok(n) if n > 0 => o.lifecycle_day_seconds = n,
                    _ => errors.push(problem(
                        "lifecycle-day-seconds",
                        format!("--lifecycle-day-seconds must be a positive integer, not {:?}", s),
                    )),
                },
            }
        } else if arg == "--body-idle-timeout" {
            match take_val(&mut args) {
                None => errors.push(problem("body-idle-timeout", "--body-idle-timeout requires a value such as 20s")),
                Some(v) => match crate::body_timeout::parse_timeout_duration(&v) {
                    Ok(d) => o.body_idle_timeout = d,
                    Err(e) => errors.push(problem("body-idle-timeout", format!("--body-idle-timeout: {}", e))),
                },
            }
        } else if arg == "--region" {
            match take_val(&mut args) {
                Some(r) => o.region = r,
                None => errors.push(problem("region", "--region requires a region name")),
            }
        } else if arg == "--allow-anonymous" {
            o.allow_anonymous = true;
        } else if arg == "--sandbox" {
            o.sandbox = true;
        } else if arg == "--profile" {
            match take_val(&mut args) {
                Some(p) => o.profile_name = p,
                None => errors.push(problem("profile", "--profile requires default or production")),
            }
        } else if arg == "--allow-small-parts" {
            o.allow_small_parts = true;
        } else if arg == "--allow-ssec-over-http" {
            o.allow_ssec_over_http = true;
        } else if arg == "--sse-master-key-file" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-master-key-file", "--sse-master-key-file requires a file path")),
                Some(p) => o.sse_master_key_file = Some(PathBuf::from(p)),
            }
        } else if arg == "--sse-kms-keys-file" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-keys-file", "--sse-kms-keys-file requires a file path")),
                Some(p) => o.sse_kms_keys_file = Some(PathBuf::from(p)),
            }
        } else if arg == "--sse-kms-provider" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-provider", "--sse-kms-provider requires local-file, helper-rpc, or kmip")),
                Some(v) => o.sse_kms_provider = Some(v),
            }
        } else if arg == "--sse-kms-endpoint" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-endpoint", "--sse-kms-endpoint requires an endpoint URI or host:port")),
                Some(v) => o.sse_kms_endpoint = Some(v),
            }
        } else if arg == "--sse-kms-tls-ca" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-tls-ca", "--sse-kms-tls-ca requires a PEM CA bundle file path")),
                Some(p) => o.sse_kms_tls_ca = Some(PathBuf::from(p)),
            }
        } else if arg == "--sse-kms-tls-cert" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-tls-cert", "--sse-kms-tls-cert requires a PEM client certificate path")),
                Some(p) => o.sse_kms_tls_cert = Some(PathBuf::from(p)),
            }
        } else if arg == "--sse-kms-tls-key" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-tls-key", "--sse-kms-tls-key requires a PEM client private key path")),
                Some(p) => o.sse_kms_tls_key = Some(PathBuf::from(p)),
            }
        } else if arg == "--sse-kms-tls-server-name" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-tls-server-name", "--sse-kms-tls-server-name requires a DNS name or IP")),
                Some(v) => o.sse_kms_tls_server_name = Some(v),
            }
        } else if arg == "--sse-kms-unix-allow-group" {
            o.sse_kms_unix_allow_group = true;
        } else if arg == "--sse-kms-kmip-cipher" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-kmip-cipher", "--sse-kms-kmip-cipher requires aes-gcm or aes-kwp")),
                Some(v) => o.sse_kms_kmip_cipher = v,
            }
        } else if arg == "--sse-kms-timeout" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-timeout", "--sse-kms-timeout requires a duration such as 5s")),
                Some(v) => match parse_kms_duration_allow_zero(&v) {
                    Ok(d) => o.sse_kms_timeout = d,
                    Err(e) => errors.push(problem("sse-kms-timeout", format!("--sse-kms-timeout: {}", e))),
                },
            }
        } else if arg == "--sse-kms-max-concurrency" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-max-concurrency", "--sse-kms-max-concurrency requires an integer in 1..=1024")),
                Some(v) => match v.parse::<usize>() {
                    Ok(n) => o.sse_kms_max_concurrency = n,
                    Err(_) => errors.push(problem(
                        "sse-kms-max-concurrency",
                        format!("--sse-kms-max-concurrency must be an integer, not {:?}", v),
                    )),
                },
            }
        } else if arg == "--sse-kms-cache-ttl" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-cache-ttl", "--sse-kms-cache-ttl requires a duration such as 60s or 0s")),
                Some(v) => match parse_kms_duration_allow_zero(&v) {
                    Ok(d) => o.sse_kms_cache_ttl = d,
                    Err(e) => errors.push(problem("sse-kms-cache-ttl", format!("--sse-kms-cache-ttl: {}", e))),
                },
            }
        } else if arg == "--sse-kms-cache-max-entries" {
            match take_val(&mut args) {
                None => errors.push(problem("sse-kms-cache-max-entries", "--sse-kms-cache-max-entries requires an integer in 0..=65536")),
                Some(v) => match v.parse::<usize>() {
                    Ok(n) => o.sse_kms_cache_max_entries = n,
                    Err(_) => errors.push(problem(
                        "sse-kms-cache-max-entries",
                        format!("--sse-kms-cache-max-entries must be an integer, not {:?}", v),
                    )),
                },
            }
        } else if arg == "--sse-kms-allow-local-file-in-production" {
            o.sse_kms_allow_local_file_in_production = true;
        } else if arg == "--worm-notary-key" {
            match take_val(&mut args) {
                None => errors.push(problem("worm-notary-key", "--worm-notary-key requires a notary private key JSON path")),
                Some(p) => o.worm_notary_key = Some(PathBuf::from(p)),
            }
        } else if arg == "--per-bucket-metrics" {
            o.per_bucket_metrics = true;
        } else if arg == "--worker-threads" {
            // Validate every occurrence; the first one sets the count (`workers::worker_threads_flag`).
            match take_val(&mut args) {
                None => errors.push(problem("worker-threads", "--worker-threads requires a positive integer")),
                Some(v) => {
                    if o.worker_threads.is_none() {
                        o.worker_threads = Some(v);
                    } else if let Err(e) = crate::workers::pick_worker_threads(Some(&v), None, None, 1) {
                        errors.push(problem("worker-threads", e));
                    }
                }
            }
        } else if arg == "--max-connections" {
            match take_val(&mut args) {
                None => errors.push(problem("max-connections", "--max-connections requires a non-negative integer")),
                Some(v) => match v.parse::<usize>() {
                    Ok(n) => o.max_connections = n,
                    Err(_) => errors.push(problem(
                        "max-connections",
                        format!("--max-connections must be a non-negative integer, not {:?}", v),
                    )),
                },
            }
        } else if arg == "--verify-payloads-at-boot" {
            o.verify_payloads_at_boot = true;
        } else if arg == "--default-bucket-ownership" {
            match take_val(&mut args) {
                None => errors.push(problem(
                    "default-bucket-ownership",
                    "--default-bucket-ownership requires BucketOwnerEnforced, BucketOwnerPreferred, or ObjectWriter",
                )),
                Some(v) => o.default_ownership_raw = v,
            }
        } else if arg == "--etag-mode" {
            match take_val(&mut args) {
                None => errors.push(problem(
                    "etag-mode",
                    "--etag-mode requires md5 or write-unique",
                )),
                Some(v) => o.etag_mode_raw = v,
            }
        } else if arg == "--sendfile-min" {
            match take_val(&mut args) {
                None => errors.push(problem(
                    "sendfile-min",
                    "--sendfile-min requires \"off\" or a byte size strictly greater than 4MiB (for example 5MiB or 16MiB)",
                )),
                Some(v) => o.sendfile_min_raw = Some(v),
            }
        } else if arg == "--data-dir" || arg == "-d" {
            match take_val(&mut args) {
                None => errors.push(problem("data-dir", "--data-dir requires a directory path")),
                Some(d) => {
                    let p = PathBuf::from(d);
                    if let Some(prev) = o.data_dir.as_ref() {
                        if o.pool_dirs.is_empty() {
                            o.pool_dirs.push(prev.clone());
                        }
                        o.pool_dirs.push(p);
                    } else {
                        o.data_dir = Some(p);
                    }
                }
            }
        } else if arg == "--pool-dirs" {
            match take_val(&mut args) {
                None => errors.push(problem("pool-dirs", "--pool-dirs requires at least 2 comma-separated directories")),
                Some(list) => {
                    let dirs: Vec<PathBuf> = list
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(PathBuf::from)
                        .collect();
                    if dirs.len() < 2 {
                        errors.push(problem("pool-dirs", "--pool-dirs requires at least 2 comma-separated directories"));
                    } else {
                        o.pool_dirs = dirs;
                    }
                }
            }
        } else if arg == "--cluster" {
            o.cluster = true;
            o.cluster_any_flag = true;
        } else if arg == "--cluster-node-id" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                None => errors.push(problem("cluster-node-id", "--cluster-node-id requires a positive integer (>= 1)")),
                Some(v) => match v.parse::<u64>() {
                    Ok(n) if n >= 1 => o.cluster_node_id = Some(n),
                    _ => errors.push(problem("cluster-node-id", format!("--cluster-node-id must be a positive integer (>= 1), not {:?}", v))),
                },
            }
        } else if arg == "--cluster-listen" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                Some(v) => o.cluster_listen = Some(v),
                None => errors.push(problem("cluster-listen", "--cluster-listen requires ADDR:PORT")),
            }
        } else if arg == "--cluster-advertise" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                Some(v) => o.cluster_advertise = Some(v),
                None => errors.push(problem("cluster-advertise", "--cluster-advertise requires HOST:PORT")),
            }
        } else if arg == "--cluster-peers" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                Some(v) => o.cluster_peers_raw = Some(v),
                None => errors.push(problem("cluster-peers", "--cluster-peers requires id=host:port,... list")),
            }
        } else if arg == "--cluster-rack" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                Some(v) => o.cluster_rack = v,
                None => errors.push(problem("cluster-rack", "--cluster-rack requires a rack name")),
            }
        } else if arg == "--cluster-partitions" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                None => errors.push(problem("cluster-partitions", "--cluster-partitions requires an integer (1..=1024)")),
                Some(v) => match v.parse::<u32>() {
                    Ok(n) => o.cluster_partitions = n,
                    Err(_) => errors.push(problem("cluster-partitions", format!("--cluster-partitions must be an integer (1..=1024), not {:?}", v))),
                },
            }
        } else if arg == "--cluster-replication-factor" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                None => errors.push(problem("cluster-replication-factor", "--cluster-replication-factor requires an integer (1..=5)")),
                Some(v) => match v.parse::<usize>() {
                    Ok(n) => o.cluster_replication_factor = n,
                    Err(_) => errors.push(problem("cluster-replication-factor", format!("--cluster-replication-factor must be an integer (1..=5), not {:?}", v))),
                },
            }
        } else if arg == "--cluster-lease-ms" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                None => errors.push(problem("cluster-lease-ms", "--cluster-lease-ms requires an integer (1000..=60000)")),
                Some(v) => match v.parse::<u64>() {
                    Ok(n) => o.cluster_lease_ms = n,
                    Err(_) => errors.push(problem("cluster-lease-ms", format!("--cluster-lease-ms must be an integer (1000..=60000), not {:?}", v))),
                },
            }
        } else if arg == "--cluster-tls-cert" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                Some(v) => o.cluster_tls_cert = Some(PathBuf::from(v)),
                None => errors.push(problem("cluster-tls-cert", "--cluster-tls-cert requires a PEM file path")),
            }
        } else if arg == "--cluster-tls-key" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                Some(v) => o.cluster_tls_key = Some(PathBuf::from(v)),
                None => errors.push(problem("cluster-tls-key", "--cluster-tls-key requires a PEM file path")),
            }
        } else if arg == "--cluster-tls-ca" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                Some(v) => o.cluster_tls_ca = Some(PathBuf::from(v)),
                None => errors.push(problem("cluster-tls-ca", "--cluster-tls-ca requires a PEM file path")),
            }
        } else if arg == "--cluster-tls-spiffe-id" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                Some(v) => o.cluster_tls_spiffe_id = Some(v),
                None => errors.push(problem("cluster-tls-spiffe-id", "--cluster-tls-spiffe-id requires a spiffe:// URI or prefix")),
            }
        } else if arg == "--cluster-auth-token-file" {
            o.cluster_any_flag = true;
            match take_val(&mut args) {
                Some(v) => o.cluster_auth_token_file = Some(PathBuf::from(v)),
                None => errors.push(problem("cluster-auth-token-file", "--cluster-auth-token-file requires a 0600 secret file path")),
            }
        } else if arg == "--cluster-allow-insecure-loopback" {
            o.cluster_any_flag = true;
            o.cluster_allow_insecure_loopback = true;
        } else if arg == "--event-sink" {
            match take_val(&mut args) {
                Some(v) => o.event_sink = Some(v),
                None => errors.push(problem(
                    "event-sink",
                    "--event-sink requires a URI (file:///path, http(s)://host/path, or syslog+tls://host[:port])",
                )),
            }
        } else if arg == "--event-sink-hmac-secret" {
            match take_val(&mut args) {
                Some(v) => o.event_sink_hmac_secret = Some(v),
                None => errors.push(problem(
                    "event-sink-hmac-secret",
                    "--event-sink-hmac-secret requires a non-empty shared secret",
                )),
            }
        } else if arg == "--event-sink-ca" {
            match take_val(&mut args) {
                Some(p) => o.event_sink_ca = Some(PathBuf::from(p)),
                None => errors.push(problem("event-sink-ca", "--event-sink-ca requires a PEM CA file path")),
            }
        } else if arg == "--event-sink-cert" {
            match take_val(&mut args) {
                Some(p) => o.event_sink_cert = Some(PathBuf::from(p)),
                None => errors.push(problem("event-sink-cert", "--event-sink-cert requires a PEM certificate file path")),
            }
        } else if arg == "--event-sink-key" {
            match take_val(&mut args) {
                Some(p) => o.event_sink_key = Some(PathBuf::from(p)),
                None => errors.push(problem("event-sink-key", "--event-sink-key requires a PEM private key file path")),
            }
        } else if arg == "--event-sink-queue-size" {
            match take_val(&mut args) {
                None => errors.push(problem(
                    "event-sink-queue-size",
                    "--event-sink-queue-size requires a positive integer (>= 1)",
                )),
                Some(v) => match v.parse::<usize>() {
                    Ok(n) if n >= 1 => o.event_sink_queue_size = Some(n),
                    _ => errors.push(problem(
                        "event-sink-queue-size",
                        format!("--event-sink-queue-size must be a positive integer (>= 1), not {:?}", v),
                    )),
                },
            }
        } else if arg == "--security-audit-sink" {
            match take_val(&mut args) {
                Some(v) => o.security_audit_sink = Some(v),
                None => errors.push(problem(
                    "security-audit-sink",
                    "--security-audit-sink requires a URI (file:///path, ndjson+file:///path, http(s)://host/path, or syslog+tls://host[:port])",
                )),
            }
        } else if arg == "--security-audit-strict" {
            o.security_audit_strict = true;
        } else if arg == "--security-audit-queue-capacity" {
            match take_val(&mut args) {
                None => errors.push(problem(
                    "security-audit-queue-capacity",
                    "--security-audit-queue-capacity requires a positive integer (>= 1)",
                )),
                Some(v) => match v.parse::<usize>() {
                    Ok(n) if n >= 1 => o.security_audit_queue_capacity = Some(n),
                    _ => errors.push(problem(
                        "security-audit-queue-capacity",
                        format!("--security-audit-queue-capacity must be a positive integer (>= 1), not {:?}", v),
                    )),
                },
            }
        } else if arg == "--security-audit-webhook-secret-file" {
            match take_val(&mut args) {
                Some(p) => o.security_audit_webhook_secret_file = Some(PathBuf::from(p)),
                None => errors.push(problem(
                    "security-audit-webhook-secret-file",
                    "--security-audit-webhook-secret-file requires a secret file path",
                )),
            }
        } else if arg == "--security-audit-tls-ca-file" {
            match take_val(&mut args) {
                Some(p) => o.security_audit_tls_ca_file = Some(PathBuf::from(p)),
                None => errors.push(problem(
                    "security-audit-tls-ca-file",
                    "--security-audit-tls-ca-file requires a PEM CA file path",
                )),
            }
        } else if arg == "--security-audit-tls-cert-file" {
            match take_val(&mut args) {
                Some(p) => o.security_audit_tls_cert_file = Some(PathBuf::from(p)),
                None => errors.push(problem(
                    "security-audit-tls-cert-file",
                    "--security-audit-tls-cert-file requires a PEM certificate file path",
                )),
            }
        } else if arg == "--security-audit-tls-key-file" {
            match take_val(&mut args) {
                Some(p) => o.security_audit_tls_key_file = Some(PathBuf::from(p)),
                None => errors.push(problem(
                    "security-audit-tls-key-file",
                    "--security-audit-tls-key-file requires a PEM private key file path",
                )),
            }
        } else {
            errors.push(problem("cli", format!("unknown argument {:?}; run `awanfs --help` for usage", arg)));
        }
    }
    o.parse_errors = errors;
    o
}

/// Validated peer authentication configuration for `--cluster` mode (#897).
pub enum CheckedClusterAuth {
    MtlsSpiffe {
        cert: Arc<crate::tls::ReloadingCert>,
        client_ca: Arc<crate::tls::ReloadingClientCa>,
        server_ca: Arc<crate::tls::ReloadingServerCa>,
        spiffe_matcher: crate::tls::SpiffeSanMatcher,
    },
    SharedSecret(String),
    InsecureLoopback,
}

/// Validated multi-node `--cluster` configuration loaded by `startup::check` (#897).
pub struct CheckedCluster {
    pub node_id: u64,
    pub listen: SocketAddr,
    pub advertise: String,
    pub peers: std::collections::BTreeMap<u64, String>,
    pub rack: String,
    pub num_partitions: u32,
    pub replication_factor: usize,
    pub lease_ms: u64,
    pub allowed_rpc_hosts: Vec<String>,
    pub auth: CheckedClusterAuth,
}

/// Validated SSE-KMS provider configuration produced by [`check`] (#899).
pub enum CheckedKmsProvider {
    None,
    LocalFile(Arc<crate::sse::SseKmsStore>),
    #[cfg(feature = "kms-external")]
    HelperRpc {
        provider: Arc<crate::kms::helper_rpc::HelperRpcKmsProvider>,
        tls_reload: Option<(Arc<crate::tls::ReloadingCert>, Arc<crate::tls::ReloadingServerCa>)>,
        cache_cfg: crate::kms::cache::DekLeaseCacheConfig,
    },
    #[cfg(feature = "kms-external")]
    Kmip21 {
        provider: Arc<crate::kms::kmip::Kmip21KmsProvider>,
        tls_reload: (Arc<crate::tls::ReloadingCert>, Arc<crate::tls::ReloadingServerCa>),
        cache_cfg: crate::kms::cache::DekLeaseCacheConfig,
    },
}

/// Everything `check` loaded and decided, for the daemon to use.
pub struct Checked {
    pub budget: Budget,
    pub workers: usize,
    pub worker_source: &'static str,
    pub auth: AuthConfig,
    pub iam: Option<Arc<crate::iam::ReloadingIam>>,
    pub durability: Durability,
    pub addr: SocketAddr,
    pub admin_addr: Option<SocketAddr>,
    pub website_addr: Option<SocketAddr>,
    pub sse_master_key: Option<Arc<crate::sse::SseMasterKey>>,
    pub sse_kms_store: Option<Arc<crate::sse::SseKmsStore>>,
    pub sse_kms: CheckedKmsProvider,
    pub default_bucket_ownership: crate::acl::BucketOwnership,
    pub etag_mode: crate::EtagMode,
    pub sendfile_min: u64,
    pub reclaim_within: Option<Duration>,
    pub tls: Option<Arc<crate::tls::ReloadingCert>>,
    pub pq_tls_mode: crate::tls::PqTlsMode,
    pub client_verifier: Option<Arc<crate::tls::ReloadingClientCa>>,
    #[cfg(feature = "worm-notary")]
    pub worm_notary_signer: Option<Arc<crate::notary::NotarySigner>>,
    pub event_sink: Option<crate::sink::ValidatedSinkConfig>,
    pub security_audit_sink: Option<crate::sink::ValidatedSinkConfig>,
    pub profile: Profile,
    pub cluster: Option<CheckedCluster>,
    pub warnings: Vec<Problem>,
}

/// What `check` found: either the server may start, or the reasons it may not.
pub struct Report {
    pub errors: Vec<Problem>,
    pub warnings: Vec<Problem>,
    pub checked: Option<Checked>,
}

/// Parses a duration in `ms`, `s`, `m`, or bare seconds, allowing zero (`0s` / `0`).
pub(crate) fn parse_kms_duration_allow_zero(raw: &str) -> Result<Duration, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("duration cannot be empty".to_string());
    }
    if let Some(ms) = s.strip_suffix("ms") {
        let n: u64 = ms
            .trim()
            .parse()
            .map_err(|_| format!("invalid millisecond duration {:?}", raw))?;
        Ok(Duration::from_millis(n))
    } else if let Some(mins) = s.strip_suffix('m') {
        let n: u64 = mins
            .trim()
            .parse()
            .map_err(|_| format!("invalid minute duration {:?}", raw))?;
        Ok(Duration::from_secs(n.saturating_mul(60)))
    } else if let Some(secs) = s.strip_suffix('s') {
        let n: u64 = secs
            .trim()
            .parse()
            .map_err(|_| format!("invalid second duration {:?}", raw))?;
        Ok(Duration::from_secs(n))
    } else {
        let n: u64 = s
            .parse()
            .map_err(|_| format!("invalid duration {:?}", raw))?;
        Ok(Duration::from_secs(n))
    }
}

/// Every rule that refuses a start, applied to `o`. Reads the files the settings name (the
/// config, the TLS certificate and key, the SSE key files) and opens nothing else.
pub fn check(o: &Options) -> Report {
    check_with_kms_external_compiled(o, cfg!(feature = "kms-external"))
}

/// Variant of [`check`] taking `kms_external_compiled` explicitly so tests can verify the
/// default-build fail-closed refusal even when integration tests unify `kms-external` (#899).
pub fn check_with_kms_external_compiled(o: &Options, kms_external_compiled: bool) -> Report {
    let mut errors = o.parse_errors.clone();
    let mut warnings = Vec::new();
    let available = std::thread::available_parallelism().map_or(1, |n| n.get());

    let workers = match crate::workers::pick_worker_threads(
        o.worker_threads.as_deref(),
        std::env::var("AWANFS_WORKER_THREADS").ok().as_deref(),
        crate::workers::affinity_cores(),
        available,
    ) {
        Ok(w) => Some(w),
        Err(e) => {
            errors.push(problem("worker-threads", e));
            None
        }
    };
    let budget = match crate::memory::resolve(
        o.memory_budget.as_deref(),
        std::env::var("AWANFS_MEMORY_BUDGET").ok().as_deref(),
        crate::memory::detect(),
    ) {
        Ok(b) => Some(b),
        Err(e) => {
            errors.push(problem("memory-budget", e));
            None
        }
    };

    let auth = AuthConfig::from_env(o.allow_anonymous);
    let config_path =
        o.config_path.clone().or_else(|| std::env::var("AWANFS_CONFIG").ok().filter(|s| !s.is_empty()).map(PathBuf::from));
    let mut config_failed = false;
    let iam = match config_path {
        Some(p) => match crate::iam::ReloadingIam::open(&p) {
            Ok(r) => Some(r),
            Err(e) => {
                errors.push(problem("config", format!("cannot load the config: {}", e)));
                config_failed = true;
                None
            }
        },
        None => None,
    };
    let has_users = iam.as_ref().is_some_and(|r| !r.current().is_empty());
    // #130 (owner decision, 2026-11-13): policies are checked for Principal::User only, so an
    // unsigned request accepted by --allow-anonymous would get more access than any user the
    // config restricts. Refuse the combination rather than serve that. --allow-anonymous on its
    // own is still allowed. A policy model for public access is #122.
    if auth.allow_anonymous {
        if let Some(ref r) = iam {
            r.set_forbid_users(true);
        }
    }
    if has_users && auth.allow_anonymous {
        errors.push(problem(
            "allow-anonymous",
            "--allow-anonymous with users in --config: unsigned requests are not checked against \
             any policy, so anyone who can reach the port would get more access than the users \
             you restricted. Serve the users without --allow-anonymous, or drop --config to run \
             an open server.",
        ));
    }
    // A config that failed to load is reported above; whether it had users is unknown.
    if auth.credentials.is_none() && !has_users && !auth.allow_anonymous && !config_failed {
        errors.push(problem(
            "root-credentials",
            "No credentials: set AWANFS_ACCESS_KEY and AWANFS_SECRET_KEY, give users in --config, or pass --allow-anonymous to let anyone who can reach the port read, write and delete.",
        ));
    }
    let durability = match Durability::parse(&o.durability) {
        Some(d) => Some(d),
        None => {
            errors.push(problem(
                "durability",
                format!("--durability must be group (default), fast or strict, not {:?}", o.durability),
            ));
            None
        }
    };
    let addr = match format!("{}:{}", o.listen, o.port).parse::<SocketAddr>() {
        Ok(a) => Some(a),
        Err(_) => {
            errors.push(problem("listen", format!("--listen must be an IP address, not {:?}", o.listen)));
            None
        }
    };
    // #631: the admin endpoints on their own plain-HTTP address.
    let admin_addr = match o.admin_listen.as_deref() {
        None => None,
        Some(raw) => match raw.parse() {
            Ok(a) => Some(a),
            Err(_) => {
                errors.push(problem(
                    "admin-listen",
                    format!("--admin-listen must be ADDR:PORT (for example 127.0.0.1:9001), not {:?}", raw),
                ));
                None
            }
        },
    };
    // #904: opt-in dedicated plain-HTTP static website listener.
    let website_addr = match o.website_listen.as_deref() {
        None => None,
        Some(raw) => match raw.parse() {
            Ok(a) => Some(a),
            Err(_) => {
                errors.push(problem(
                    "website-listen",
                    format!("--website-listen must be ADDR:PORT (for example 127.0.0.1:8080), not {:?}", raw),
                ));
                None
            }
        },
    };
    let sse_master_key = match o.sse_master_key_file {
        Some(ref path) => match crate::sse::SseMasterKey::from_file(path) {
            Ok(k) => Some(Arc::new(k)),
            Err(e) => {
                errors.push(problem("sse-master-key-file", e));
                None
            }
        },
        None => None,
    };

    // SSE-KMS provider validation (#121, #899).
    let effective_kms_provider: &str = match o.sse_kms_provider.as_deref() {
        Some(p) => p,
        None if o.sse_kms_keys_file.is_some() => "local-file",
        None => "none",
    };
    if !matches!(effective_kms_provider, "none" | "local-file" | "helper-rpc" | "kmip") {
        errors.push(problem(
            "sse-kms-provider",
            format!(
                "--sse-kms-provider must be local-file, helper-rpc, or kmip, not {:?}",
                effective_kms_provider
            ),
        ));
    }
    if o.sse_kms_timeout < Duration::from_millis(100) || o.sse_kms_timeout > Duration::from_secs(60) {
        errors.push(problem(
            "sse-kms-timeout",
            format!(
                "--sse-kms-timeout must be between 100ms and 60s, got {:?}",
                o.sse_kms_timeout
            ),
        ));
    }
    if o.sse_kms_max_concurrency == 0 || o.sse_kms_max_concurrency > 1024 {
        errors.push(problem(
            "sse-kms-max-concurrency",
            format!(
                "--sse-kms-max-concurrency must be 1..=1024, got {}",
                o.sse_kms_max_concurrency
            ),
        ));
    }
    if o.sse_kms_cache_ttl > Duration::from_secs(300) {
        errors.push(problem(
            "sse-kms-cache-ttl",
            format!(
                "--sse-kms-cache-ttl must be at most 300s, got {:?}",
                o.sse_kms_cache_ttl
            ),
        ));
    }
    if o.sse_kms_cache_max_entries > 65_536 {
        errors.push(problem(
            "sse-kms-cache-max-entries",
            format!(
                "--sse-kms-cache-max-entries must be at most 65536, got {}",
                o.sse_kms_cache_max_entries
            ),
        ));
    }
    if !matches!(o.sse_kms_kmip_cipher.as_str(), "aes-gcm" | "aes-kwp") {
        errors.push(problem(
            "sse-kms-kmip-cipher",
            format!(
                "--sse-kms-kmip-cipher must be aes-gcm or aes-kwp, not {:?}",
                o.sse_kms_kmip_cipher
            ),
        ));
    }
    if matches!(effective_kms_provider, "helper-rpc" | "kmip") && o.sse_kms_keys_file.is_some() {
        errors.push(problem(
            "sse-kms-provider",
            "--sse-kms-keys-file cannot be combined with --sse-kms-provider helper-rpc or kmip",
        ));
    }

    let mut sse_kms_store: Option<Arc<crate::sse::SseKmsStore>> = None;
    let mut sse_kms = CheckedKmsProvider::None;

    match effective_kms_provider {
        "none" => {}
        "local-file" => match o.sse_kms_keys_file {
            Some(ref path) => match crate::sse::SseKmsStore::from_file(path) {
                Ok(k) => {
                    let arc = Arc::new(k);
                    sse_kms_store = Some(Arc::clone(&arc));
                    sse_kms = CheckedKmsProvider::LocalFile(arc);
                }
                Err(e) => {
                    errors.push(problem("sse-kms-keys-file", e));
                }
            },
            None => {
                errors.push(problem(
                    "sse-kms-keys-file",
                    "--sse-kms-provider local-file requires --sse-kms-keys-file",
                ));
            }
        },
        "helper-rpc" | "kmip" => {
            if !kms_external_compiled {
                errors.push(problem(
                    "sse-kms-provider",
                    format!(
                        "--sse-kms-provider {} requires a binary compiled with --features kms-external (this binary was compiled without --features kms-external)",
                        effective_kms_provider
                    ),
                ));
            } else {
                #[cfg(feature = "kms-external")]
                {
                    let cache_cfg = crate::kms::cache::DekLeaseCacheConfig {
                        ttl: o.sse_kms_cache_ttl,
                        max_entries: o.sse_kms_cache_max_entries,
                    };
                    let open_mtls = |errors: &mut Vec<Problem>| -> Option<(Arc<crate::tls::ReloadingCert>, Arc<crate::tls::ReloadingServerCa>)> {
                        let ca_res = match o.sse_kms_tls_ca.as_ref() {
                            Some(p) => match crate::tls::ReloadingServerCa::open(p) {
                                Ok(ca) => Some(ca),
                                Err(e) => {
                                    errors.push(problem("sse-kms-tls-ca", format!("cannot load KMS CA: {}", e)));
                                    None
                                }
                            },
                            None => {
                                errors.push(problem("sse-kms-tls-ca", "--sse-kms-tls-ca is required for external KMS mTLS"));
                                None
                            }
                        };
                        let cert_res = match (o.sse_kms_tls_cert.as_ref(), o.sse_kms_tls_key.as_ref()) {
                            (Some(c), Some(k)) => match crate::tls::ReloadingCert::open(c, k) {
                                Ok(rc) => Some(rc),
                                Err(e) => {
                                    errors.push(problem("sse-kms-tls-cert", format!("cannot load KMS client certificate/key: {}", e)));
                                    None
                                }
                            },
                            (None, None) => {
                                errors.push(problem("sse-kms-tls-cert", "--sse-kms-tls-cert is required for external KMS mTLS"));
                                errors.push(problem("sse-kms-tls-key", "--sse-kms-tls-key is required for external KMS mTLS"));
                                None
                            }
                            (None, Some(_)) => {
                                errors.push(problem("sse-kms-tls-cert", "--sse-kms-tls-cert is required together with --sse-kms-tls-key"));
                                None
                            }
                            (Some(_), None) => {
                                errors.push(problem("sse-kms-tls-key", "--sse-kms-tls-key is required together with --sse-kms-tls-cert"));
                                None
                            }
                        };
                        cert_res.zip(ca_res)
                    };
                    match (effective_kms_provider, o.sse_kms_endpoint.as_deref()) {
                        (_, None) => {
                            errors.push(problem(
                                "sse-kms-endpoint",
                                format!(
                                    "--sse-kms-provider {} requires --sse-kms-endpoint",
                                    effective_kms_provider
                                ),
                            ));
                            if effective_kms_provider == "kmip" {
                                let _ = open_mtls(&mut errors);
                            }
                        }
                        ("helper-rpc", Some(raw_ep)) => {
                            match crate::kms::helper_rpc::parse_helper_endpoint(
                                raw_ep,
                                o.sse_kms_tls_server_name.as_deref(),
                                o.sse_kms_unix_allow_group,
                            ) {
                                Ok(endpoint) => {
                                    let needs_mtls = matches!(
                                        endpoint,
                                        crate::kms::helper_rpc::HelperEndpoint::Mtls { .. }
                                    );
                                    let tls_reload = if needs_mtls {
                                        open_mtls(&mut errors)
                                    } else {
                                        None
                                    };
                                    if !needs_mtls || tls_reload.is_some() {
                                        let cfg = crate::kms::helper_rpc::HelperRpcConfig {
                                            endpoint,
                                            timeout: o.sse_kms_timeout,
                                            max_concurrency: o.sse_kms_max_concurrency,
                                            tls_cert: tls_reload.as_ref().map(|(c, _)| Arc::clone(c)),
                                            tls_ca: tls_reload.as_ref().map(|(_, ca)| Arc::clone(ca)),
                                        };
                                        match crate::kms::helper_rpc::HelperRpcKmsProvider::new(cfg) {
                                            Ok(p) => {
                                                sse_kms = CheckedKmsProvider::HelperRpc {
                                                    provider: Arc::new(p),
                                                    tls_reload,
                                                    cache_cfg,
                                                };
                                            }
                                            Err(e) => {
                                                errors.push(problem("sse-kms-provider", e));
                                            }
                                        }
                                    }
                                }
                                Err(e) => {
                                    errors.push(problem("sse-kms-endpoint", e));
                                }
                            }
                        }
                        ("kmip", Some(raw_ep)) => {
                            let ep_res = crate::kms::kmip::parse_kmip_endpoint(
                                raw_ep,
                                o.sse_kms_tls_server_name.as_deref(),
                            );
                            let cipher_res = crate::kms::kmip::KmipCipherMode::parse(&o.sse_kms_kmip_cipher);
                            let tls_reload = open_mtls(&mut errors);
                            if let Err(ref e) = ep_res {
                                errors.push(problem("sse-kms-endpoint", e.clone()));
                            }
                            if let (Ok((host, port, server_name)), Ok(cipher), Some((tls_cert, tls_ca))) =
                                (ep_res, cipher_res, tls_reload)
                            {
                                let cfg = crate::kms::kmip::Kmip21Config {
                                    host,
                                    port,
                                    server_name,
                                    cipher,
                                    timeout: o.sse_kms_timeout,
                                    max_concurrency: o.sse_kms_max_concurrency,
                                    tls_cert: Arc::clone(&tls_cert),
                                    tls_ca: Arc::clone(&tls_ca),
                                    default_lease_ttl_secs: if cache_cfg.ttl.is_zero() {
                                        0
                                    } else {
                                        cache_cfg.ttl.as_secs().max(1)
                                    },
                                };
                                match crate::kms::kmip::Kmip21KmsProvider::new(cfg) {
                                    Ok(p) => {
                                        sse_kms = CheckedKmsProvider::Kmip21 {
                                            provider: Arc::new(p),
                                            tls_reload: (tls_cert, tls_ca),
                                            cache_cfg,
                                        };
                                    }
                                    Err(e) => {
                                        errors.push(problem("sse-kms-provider", e));
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        _ => {}
    }

    let default_bucket_ownership = match crate::acl::parse_ownership_str(&o.default_ownership_raw) {
        Some(x) => Some(x),
        None => {
            errors.push(problem(
                "default-bucket-ownership",
                format!(
                    "--default-bucket-ownership must be BucketOwnerEnforced, BucketOwnerPreferred, or ObjectWriter, not {:?}",
                    o.default_ownership_raw
                ),
            ));
            None
        }
    };
    let etag_mode = match crate::EtagMode::parse(&o.etag_mode_raw) {
        Some(m) => Some(m),
        None => {
            errors.push(problem(
                "etag-mode",
                format!("--etag-mode must be md5 or write-unique, not {:?}", o.etag_mode_raw),
            ));
            None
        }
    };
    let sendfile_min = match o.sendfile_min_raw.as_deref() {
        None => Some(crate::s3_api::DEFAULT_SENDFILE_MIN),
        Some(raw) => match crate::s3_api::parse_sendfile_min(raw) {
            Ok(n) => Some(n),
            Err(e) => {
                errors.push(problem("sendfile-min", e));
                None
            }
        },
    };
    #[cfg(not(target_os = "linux"))]
    if sendfile_min.is_some_and(|n| n != crate::s3_api::DEFAULT_SENDFILE_MIN) {
        warnings.push(problem(
            "sendfile-min",
            "--sendfile-min is a Linux-only optimization and has no effect on this platform; continuing with positioned reads",
        ));
    }
    if o.lifecycle_day_seconds != 86_400 {
        warnings.push(problem(
            "lifecycle-day-seconds",
            format!("--lifecycle-day-seconds {} is set (default 86400); for test use only", o.lifecycle_day_seconds),
        ));
    }
    // TLS (#30, owner decision 18): with --cert and --key the port serves HTTPS only; plain
    // HTTP needs --http-port.
    // Client certificates (#360): --client-ca verifies them and maps their URI SANs to users;
    // both flags need TLS, and --client-cert means nothing without --client-ca.
    let client_mode: Option<crate::tls::ClientCertMode> = match o.client_cert_mode.as_deref() {
        None => Some(crate::tls::ClientCertMode::Optional),
        Some(m) => match m.parse() {
            Ok(mode) => Some(mode),
            Err(e) => {
                errors.push(problem("client-cert", e));
                None
            }
        },
    };
    if o.client_cert_mode.is_some() && o.client_ca.is_none() {
        errors.push(problem("client-cert", "--client-cert needs --client-ca"));
    }
    if o.client_ca.is_some() && o.tls_cert.is_none() {
        errors.push(problem("client-ca", "--client-ca needs TLS (--cert and --key)"));
    }
    let client_verifier = match (o.client_ca.as_ref(), o.tls_cert.is_some(), client_mode) {
        (Some(p), true, Some(mode)) => match crate::tls::ReloadingClientCa::open(p, mode) {
            Ok(ca) => Some(ca),
            Err(e) => {
                errors.push(problem("client-ca", format!("cannot load the client CA: {}", e)));
                None
            }
        },
        _ => None,
    };
    let mut tls_failed = false;
    let tls = match (&o.tls_cert, &o.tls_key) {
        (Some(c), Some(k)) => match crate::tls::ReloadingCert::open(c, k) {
            Ok(rc) => Some(rc),
            Err(e) => {
                errors.push(problem("tls-cert", format!("cannot load the TLS certificate: {}", e)));
                tls_failed = true;
                None
            }
        },
        (None, None) => None,
        _ => {
            errors.push(problem("tls-key", "--cert and --key go together"));
            tls_failed = true;
            None
        }
    };
    let pq_tls_mode = if o.require_pq_tls {
        crate::tls::PqTlsMode::Required
    } else if o.pq_tls {
        crate::tls::PqTlsMode::Prefer
    } else {
        crate::tls::PqTlsMode::Disabled
    };
    if pq_tls_mode != crate::tls::PqTlsMode::Disabled {
        let setting = if o.require_pq_tls { "require-pq-tls" } else { "pq-tls" };
        if !cfg!(feature = "pq-tls") {
            errors.push(problem(
                setting,
                format!(
                    "--{} requires an awanfs binary built with --features pq-tls",
                    setting
                ),
            ));
        }
        if o.tls_cert.is_none() || o.tls_key.is_none() {
            errors.push(problem(
                setting,
                format!("--{} requires TLS (--cert and --key)", setting),
            ));
        }
    }
    #[cfg(feature = "worm-notary")]
    let mut worm_notary_signer: Option<Arc<crate::notary::NotarySigner>> = None;
    if let Some(ref key_path) = o.worm_notary_key {
        #[cfg(not(feature = "worm-notary"))]
        {
            let _ = key_path;
            errors.push(problem(
                "worm-notary-key",
                "--worm-notary-key requires an awanfs binary built with --features worm-notary",
            ));
        }
        #[cfg(feature = "worm-notary")]
        {
            if o.pool_dirs.len() >= 2 {
                errors.push(problem(
                    "worm-notary-key",
                    "--worm-notary-key is not supported with --pool-dirs in v0.4; use a single --data-dir",
                ));
            } else if o.data_dir.is_none() {
                errors.push(problem(
                    "worm-notary-key",
                    "--worm-notary-key requires --data-dir to persist detached WORM notary receipts",
                ));
            } else {
                match crate::notary::NotarySigner::from_file(key_path) {
                    Ok(signer) => worm_notary_signer = Some(Arc::new(signer)),
                    Err(e) => errors.push(problem(
                        "worm-notary-key",
                        format!("cannot load WORM notary key: {}", e),
                    )),
                }
            }
        }
    }
    let reclaim_within = match o.reclaim_within.as_deref() {
        None => None,
        Some(v) => match crate::compaction::parse_reclaim_within(v) {
            Ok(d) => Some(d),
            Err(e) => {
                errors.push(problem("reclaim-within", e));
                None
            }
        },
    };
    // #897: Multi-node --cluster validation (shared identically by `awanfs` and `awanfs check-config`).
    #[cfg_attr(not(feature = "cluster"), allow(unused_mut))]
    let mut cluster_has_mtls_spiffe = false;
    #[cfg_attr(not(feature = "cluster"), allow(unused_mut))]
    let mut cluster_uses_token_auth = false;
    #[cfg_attr(not(feature = "cluster"), allow(unused_mut))]
    let mut cluster_peer_count = 0usize;
    let cluster: Option<CheckedCluster> = if o.cluster_any_flag && !o.cluster {
        #[cfg(not(feature = "cluster"))]
        {
            errors.push(problem(
                "cluster",
                "cluster flags (--cluster / --cluster-*) require an awanfs binary built with --features cluster",
            ));
            None
        }
        #[cfg(feature = "cluster")]
        {
            errors.push(problem(
                "cluster",
                "--cluster-* flags require --cluster (or AWANFS_CLUSTER=1); refusing to silently boot single-node mode",
            ));
            None
        }
    } else if o.cluster {
        #[cfg(not(feature = "cluster"))]
        {
            errors.push(problem(
                "cluster",
                "--cluster requires an awanfs binary built with --features cluster",
            ));
            None
        }
        #[cfg(feature = "cluster")]
        {
            if o.data_dir.is_none() {
                errors.push(problem("cluster", "--cluster requires --data-dir (volatile RAM mode is unsupported)"));
            }
            if o.pool_dirs.len() >= 2 {
                errors.push(problem("cluster", "--cluster cannot be combined with --pool-dirs / multi-drive JBOD in this release"));
            }
            let node_id = match o.cluster_node_id {
                Some(id) if id >= 1 => Some(id),
                _ => {
                    errors.push(problem("cluster-node-id", "--cluster requires --cluster-node-id <N> (>= 1)"));
                    None
                }
            };
            let listen_sa: Option<SocketAddr> = match o.cluster_listen.as_deref() {
                None => {
                    errors.push(problem("cluster-listen", "--cluster requires --cluster-listen <ADDR:PORT>"));
                    None
                }
                Some(raw) => match raw.parse::<SocketAddr>() {
                    Ok(sa) => Some(sa),
                    Err(_) => {
                        errors.push(problem("cluster-listen", format!("--cluster-listen must be ADDR:PORT, not {:?}", raw)));
                        None
                    }
                },
            };
            let advertise: Option<String> = match (o.cluster_advertise.as_deref(), listen_sa) {
                (Some(adv), _) => {
                    if is_valid_host_port(adv) {
                        Some(adv.to_string())
                    } else {
                        errors.push(problem("cluster-advertise", format!("--cluster-advertise must be HOST:PORT, not {:?}", adv)));
                        None
                    }
                }
                (None, Some(sa)) => {
                    if sa.ip().is_unspecified() {
                        errors.push(problem("cluster-advertise", "--cluster-advertise is required when --cluster-listen binds an unspecified address (0.0.0.0 / ::)"));
                        None
                    } else {
                        Some(sa.to_string())
                    }
                }
                (None, None) => None,
            };

            let mut peers = std::collections::BTreeMap::<u64, String>::new();
            match o.cluster_peers_raw.as_deref() {
                None => {
                    errors.push(problem("cluster-peers", "--cluster requires --cluster-peers id=host:port,..."));
                }
                Some(raw) => {
                    for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        let Some((id_s, addr_s)) = entry.split_once('=') else {
                            errors.push(problem("cluster-peers", format!("invalid --cluster-peers entry {:?} (expected id=host:port)", entry)));
                            continue;
                        };
                        let Ok(pid) = id_s.trim().parse::<u64>() else {
                            errors.push(problem("cluster-peers", format!("invalid node id {:?} in --cluster-peers", id_s)));
                            continue;
                        };
                        if pid == 0 {
                            errors.push(problem("cluster-peers", "node id 0 is invalid in --cluster-peers (must be >= 1)"));
                            continue;
                        }
                        let addr_s = addr_s.trim();
                        if !is_valid_host_port(addr_s) {
                            errors.push(problem("cluster-peers", format!("invalid peer address {:?} in --cluster-peers", addr_s)));
                            continue;
                        }
                        if peers.insert(pid, addr_s.to_string()).is_some() {
                            errors.push(problem("cluster-peers", format!("duplicate node id {pid} in --cluster-peers")));
                        }
                    }
                }
            }
            cluster_peer_count = peers.len();
            if let Some(id) = node_id {
                if !peers.is_empty() && !peers.contains_key(&id) {
                    errors.push(problem("cluster-peers", format!("--cluster-peers must include this node's id ({id})")));
                }
            }

            if !(1..=1024).contains(&o.cluster_partitions) {
                errors.push(problem("cluster-partitions", format!("--cluster-partitions must be in 1..=1024, not {}", o.cluster_partitions)));
            }
            if !(1..=5).contains(&o.cluster_replication_factor) {
                errors.push(problem("cluster-replication-factor", format!("--cluster-replication-factor must be in 1..=5, not {}", o.cluster_replication_factor)));
            } else if !peers.is_empty() && peers.len() < o.cluster_replication_factor {
                errors.push(problem(
                    "cluster-replication-factor",
                    format!(
                        "--cluster-replication-factor ({}) exceeds configured peer count ({})",
                        o.cluster_replication_factor,
                        peers.len()
                    ),
                ));
            }
            if !(1_000..=60_000).contains(&o.cluster_lease_ms) {
                errors.push(problem("cluster-lease-ms", format!("--cluster-lease-ms must be in 1000..=60000, not {}", o.cluster_lease_ms)));
            }
            if let Err(e) = crate::cluster::rlog::RlogConfig::from_env() {
                errors.push(problem("cluster-rlog", e));
            }

            // Peer auth validation (mutually exclusive & fail-closed).
            let any_tls_flag = o.cluster_tls_cert.is_some()
                || o.cluster_tls_key.is_some()
                || o.cluster_tls_ca.is_some()
                || o.cluster_tls_spiffe_id.is_some();
            let has_token = o.cluster_auth_token_file.is_some();
            let has_insecure = o.cluster_allow_insecure_loopback;
            let auth_modes = usize::from(any_tls_flag) + usize::from(has_token) + usize::from(has_insecure);
            if auth_modes > 1 {
                errors.push(problem(
                    "cluster-tls-cert",
                    "cluster peer authentication modes (--cluster-tls-*, --cluster-auth-token-file, --cluster-allow-insecure-loopback) are mutually exclusive",
                ));
            }
            let cluster_auth: Option<CheckedClusterAuth> = if any_tls_flag {
                match (
                    o.cluster_tls_cert.as_ref(),
                    o.cluster_tls_key.as_ref(),
                    o.cluster_tls_ca.as_ref(),
                    o.cluster_tls_spiffe_id.as_deref(),
                ) {
                    (Some(cert_p), Some(key_p), Some(ca_p), Some(spiffe_raw)) => {
                        let matcher_res = crate::tls::SpiffeSanMatcher::parse(spiffe_raw);
                        let cert_res = crate::tls::ReloadingCert::open(cert_p, key_p);
                        let client_ca_res = crate::tls::ReloadingClientCa::open(
                            ca_p,
                            crate::tls::ClientCertMode::Required,
                        );
                        let matcher = match matcher_res {
                            Ok(m) => Some(m),
                            Err(e) => {
                                errors.push(problem("cluster-tls-spiffe-id", e));
                                None
                            }
                        };
                        let cert = match cert_res {
                            Ok(c) => Some(c),
                            Err(e) => {
                                errors.push(problem("cluster-tls-cert", format!("cannot load cluster TLS cert/key: {e}")));
                                None
                            }
                        };
                        let client_ca = match client_ca_res {
                            Ok(c) => Some(c),
                            Err(e) => {
                                errors.push(problem("cluster-tls-ca", format!("cannot load cluster TLS CA: {e}")));
                                None
                            }
                        };
                        let server_ca = match matcher.clone() {
                            Some(m) => match crate::tls::ReloadingServerCa::open_with_spiffe(ca_p, Some(m)) {
                                Ok(s) => Some(s),
                                Err(e) => {
                                    errors.push(problem("cluster-tls-ca", format!("cannot load cluster server CA: {e}")));
                                    None
                                }
                            },
                            None => None,
                        };
                        match (cert, client_ca, server_ca, matcher) {
                            (Some(cert), Some(client_ca), Some(server_ca), Some(spiffe_matcher)) => {
                                cluster_has_mtls_spiffe = true;
                                Some(CheckedClusterAuth::MtlsSpiffe {
                                    cert,
                                    client_ca,
                                    server_ca,
                                    spiffe_matcher,
                                })
                            }
                            _ => None,
                        }
                    }
                    _ => {
                        errors.push(problem(
                            "cluster-tls-cert",
                            "cluster mTLS requires all four flags together: --cluster-tls-cert, --cluster-tls-key, --cluster-tls-ca, and --cluster-tls-spiffe-id",
                        ));
                        None
                    }
                }
            } else if let Some(ref token_path) = o.cluster_auth_token_file {
                cluster_uses_token_auth = true;
                match read_cluster_token_file(token_path) {
                    Ok(tok) => Some(CheckedClusterAuth::SharedSecret(tok)),
                    Err(e) => {
                        errors.push(problem("cluster-auth-token-file", e));
                        None
                    }
                }
            } else if has_insecure {
                let listen_loopback = listen_sa.is_some_and(|sa| sa.ip().is_loopback());
                let peers_loopback = !peers.is_empty()
                    && peers.values().all(|a| is_loopback_host_port(a));
                if !listen_loopback || !peers_loopback {
                    errors.push(problem(
                        "cluster-allow-insecure-loopback",
                        "--cluster-allow-insecure-loopback is only permitted when --cluster-listen and every peer in --cluster-peers are loopback addresses",
                    ));
                    None
                } else {
                    warnings.push(problem(
                        "cluster-allow-insecure-loopback",
                        "--cluster-allow-insecure-loopback disables peer RPC authentication on loopback; never use in production",
                    ));
                    Some(CheckedClusterAuth::InsecureLoopback)
                }
            } else {
                errors.push(problem(
                    "cluster-tls-cert",
                    "cluster peer authentication is required: configure mTLS (--cluster-tls-cert/--cluster-tls-key/--cluster-tls-ca/--cluster-tls-spiffe-id), --cluster-auth-token-file, or --cluster-allow-insecure-loopback on loopback",
                ));
                None
            };

            let mut allowed_rpc_hosts = Vec::new();
            for addr in peers.values().chain(advertise.iter()) {
                if let Some(host) = extract_non_ip_host(addr) {
                    if !allowed_rpc_hosts.contains(&host) {
                        allowed_rpc_hosts.push(host);
                    }
                }
            }

            match (node_id, listen_sa, advertise, cluster_auth) {
                (Some(node_id), Some(listen), Some(advertise), Some(auth)) => Some(CheckedCluster {
                    node_id,
                    listen,
                    advertise,
                    peers,
                    rack: o.cluster_rack.clone(),
                    num_partitions: o.cluster_partitions,
                    replication_factor: o.cluster_replication_factor,
                    lease_ms: o.cluster_lease_ms,
                    allowed_rpc_hosts,
                    auth,
                }),
                _ => None,
            }
        }
    } else {
        None
    };

    // #358: --profile production refuses an unsafe configuration, one problem per reason.
    let profile = match Profile::parse(&o.profile_name) {
        Some(p) => Some(p),
        None => {
            errors.push(problem("profile", format!("--profile must be default or production, not {:?}", o.profile_name)));
            None
        }
    };
    if profile == Some(Profile::Production) {
        if let Some(ref r) = iam {
            r.set_production_profile(true);
        }
        let https = tls.is_some() || tls_failed;
        let root_secret = auth.credentials.as_ref().map(|(_, s)| s.as_str());
        let users = iam.as_ref().map(|r| r.current());
        let user_secrets: Vec<(&str, &str)> =
            users.as_ref().map(|u| u.users().map(|u| (u.name.as_str(), u.secret.as_str())).collect()).unwrap_or_default();
        let facts = crate::profile::StartupFacts {
            anonymous: auth.allow_anonymous,
            tls: https,
            plain_http_port: https && o.http_port.is_some(),
            listen: &o.listen,
            root_secret,
            user_secrets,
            durability_fast: matches!(durability, Some(Durability::Fast)),
            has_durable_storage: o.data_dir.is_some() || !o.pool_dirs.is_empty(),
            admin_listen: o.admin_listen.as_deref(),
            has_test_flags: o.lifecycle_day_seconds != 86_400 || o.allow_small_parts,
            allow_ssec_over_http: o.allow_ssec_over_http,
            cluster_enabled: o.cluster,
            cluster_has_mtls_spiffe,
            cluster_uses_token_auth,
            cluster_insecure_loopback: o.cluster_allow_insecure_loopback,
            cluster_replication_factor: o.cluster_replication_factor,
            cluster_peer_count,
            sse_kms_local_file_disallowed: effective_kms_provider == "local-file"
                && !o.sse_kms_allow_local_file_in_production,
        };
        for p in crate::profile::production_problems(&facts) {
            errors.push(problem("profile", format!("--profile production: {}", p)));
        }
        if let Some(addr) = website_addr {
            warnings.push(problem(
                "website-listen",
                format!(
                    "--website-listen {} serves plain HTTP public static websites under --profile production; terminate TLS at a reverse proxy/CDN and ensure only intentionally public buckets configure ?website",
                    addr
                ),
            ));
        }
    }

    if o.sandbox {
        if !cfg!(target_os = "linux") {
            errors.push(problem("sandbox", crate::sandbox::OFF_LINUX));
        } else if let Err(e) = crate::sandbox::plan(&o.raw_args, |k| std::env::var(k).ok()) {
            errors.push(problem("sandbox", e));
        }
    }

    let event_sink = match o.event_sink.as_deref() {
        None => {
            if o.event_sink_hmac_secret.is_some() {
                errors.push(problem(
                    "event-sink-hmac-secret",
                    "--event-sink-hmac-secret requires --event-sink",
                ));
            }
            if o.event_sink_ca.is_some() {
                errors.push(problem("event-sink-ca", "--event-sink-ca requires --event-sink"));
            }
            if o.event_sink_cert.is_some() {
                errors.push(problem("event-sink-cert", "--event-sink-cert requires --event-sink"));
            }
            if o.event_sink_key.is_some() {
                errors.push(problem("event-sink-key", "--event-sink-key requires --event-sink"));
            }
            if o.event_sink_queue_size.is_some() {
                errors.push(problem(
                    "event-sink-queue-size",
                    "--event-sink-queue-size requires --event-sink",
                ));
            }
            None
        }
        Some(raw) => match crate::sink::SinkTarget::parse_with_flag(raw, "--event-sink") {
            Err(e) => {
                errors.push(problem("event-sink", e));
                None
            }
            Ok(target) => {
                let mut cfg = crate::sink::SinkConfig::new("event", "--event-sink", target);
                cfg.hmac_secret = o
                    .event_sink_hmac_secret
                    .as_ref()
                    .map(|s| crate::sink::SecretString::new(s.clone()));
                cfg.tls = crate::sink::SinkTlsConfig {
                    ca_file: o.event_sink_ca.clone(),
                    client_cert_file: o.event_sink_cert.clone(),
                    client_key_file: o.event_sink_key.clone(),
                };
                if let Some(q) = o.event_sink_queue_size {
                    cfg.queue_capacity = q;
                }
                match cfg.validate(profile.unwrap_or(Profile::Default)) {
                    Ok(v) => Some(v),
                    Err(e) => {
                        let setting = if e.contains("--event-sink-hmac-secret") {
                            "event-sink-hmac-secret"
                        } else if e.contains("--event-sink-queue-size") {
                            "event-sink-queue-size"
                        } else if e.contains("--event-sink-cert") {
                            "event-sink-cert"
                        } else if e.contains("--event-sink-key") {
                            "event-sink-key"
                        } else if e.contains("--event-sink-ca") {
                            "event-sink-ca"
                        } else if e.contains("--profile production") {
                            "profile"
                        } else {
                            "event-sink"
                        };
                        errors.push(problem(setting, e));
                        None
                    }
                }
            }
        },
    };

    let security_audit_sink = match o.security_audit_sink.as_deref() {
        None => {
            if o.security_audit_strict {
                errors.push(problem(
                    "security-audit-strict",
                    "--security-audit-strict requires --security-audit-sink",
                ));
            }
            if o.security_audit_queue_capacity.is_some() {
                errors.push(problem(
                    "security-audit-queue-capacity",
                    "--security-audit-queue-capacity requires --security-audit-sink",
                ));
            }
            if o.security_audit_webhook_secret_file.is_some() {
                errors.push(problem(
                    "security-audit-webhook-secret-file",
                    "--security-audit-webhook-secret-file requires --security-audit-sink",
                ));
            }
            if o.security_audit_tls_ca_file.is_some() {
                errors.push(problem(
                    "security-audit-tls-ca-file",
                    "--security-audit-tls-ca-file requires --security-audit-sink",
                ));
            }
            if o.security_audit_tls_cert_file.is_some() {
                errors.push(problem(
                    "security-audit-tls-cert-file",
                    "--security-audit-tls-cert-file requires --security-audit-sink",
                ));
            }
            if o.security_audit_tls_key_file.is_some() {
                errors.push(problem(
                    "security-audit-tls-key-file",
                    "--security-audit-tls-key-file requires --security-audit-sink",
                ));
            }
            None
        }
        Some(raw) => match crate::sink::SinkTarget::parse_with_flag(raw, "--security-audit-sink") {
            Err(e) => {
                errors.push(problem("security-audit-sink", e));
                None
            }
            Ok(target) => {
                let mut hmac_secret = None;
                let mut secret_ok = true;
                if let Some(ref sec_path) = o.security_audit_webhook_secret_file {
                    if !matches!(target, crate::sink::SinkTarget::Webhook { .. }) {
                        errors.push(problem(
                            "security-audit-webhook-secret-file",
                            "--security-audit-webhook-secret-file is only supported with http:// or https:// webhook targets",
                        ));
                        secret_ok = false;
                    } else {
                        match crate::sink::load_secret_file(
                            sec_path,
                            "--security-audit-webhook-secret-file",
                        ) {
                            Ok(sec) => hmac_secret = Some(sec),
                            Err(e) => {
                                errors.push(problem("security-audit-webhook-secret-file", e));
                                secret_ok = false;
                            }
                        }
                    }
                }
                let mut cfg = crate::sink::SinkConfig::new(
                    crate::security_audit::SECURITY_AUDIT_SINK_NAME,
                    "--security-audit-sink",
                    target,
                );
                cfg.flag_names = crate::sink::SinkFlagNames {
                    hmac_secret: "--security-audit-webhook-secret-file".to_string(),
                    ca: "--security-audit-tls-ca-file".to_string(),
                    cert: "--security-audit-tls-cert-file".to_string(),
                    key: "--security-audit-tls-key-file".to_string(),
                    queue_size: "--security-audit-queue-capacity".to_string(),
                };
                cfg.hmac_secret = hmac_secret;
                cfg.tls = crate::sink::SinkTlsConfig {
                    ca_file: o.security_audit_tls_ca_file.clone(),
                    client_cert_file: o.security_audit_tls_cert_file.clone(),
                    client_key_file: o.security_audit_tls_key_file.clone(),
                };
                if let Some(q) = o.security_audit_queue_capacity {
                    cfg.queue_capacity = q;
                }
                if o.security_audit_strict {
                    cfg.delivery_mode = crate::sink::DeliveryMode::StrictFailClosed;
                }
                cfg.syslog_pri = crate::security_audit::SecurityAuditSeverity::Warning.syslog_pri();
                match cfg.validate(profile.unwrap_or(Profile::Default)) {
                    Ok(v) if secret_ok => Some(v),
                    Ok(_) => None,
                    Err(e) => {
                        let setting = if e.contains("--security-audit-webhook-secret-file") {
                            "security-audit-webhook-secret-file"
                        } else if e.contains("--security-audit-queue-capacity") {
                            "security-audit-queue-capacity"
                        } else if e.contains("--security-audit-tls-cert-file") {
                            "security-audit-tls-cert-file"
                        } else if e.contains("--security-audit-tls-key-file") {
                            "security-audit-tls-key-file"
                        } else if e.contains("--security-audit-tls-ca-file") {
                            "security-audit-tls-ca-file"
                        } else if e.contains("--profile production") {
                            "profile"
                        } else {
                            "security-audit-sink"
                        };
                        errors.push(problem(setting, e));
                        None
                    }
                }
            }
        },
    };

    let checked = match (workers, budget, durability, addr, default_bucket_ownership, etag_mode, sendfile_min, profile) {
        (Some((workers, worker_source)), Some(budget), Some(durability), Some(addr), Some(own), Some(etag_mode), Some(sendfile_min), Some(profile))
            if errors.is_empty() =>
        {
            Some(Checked {
                budget,
                workers,
                worker_source,
                auth,
                iam,
                durability,
                addr,
                admin_addr,
                website_addr,
                sse_master_key,
                sse_kms_store,
                sse_kms,
                default_bucket_ownership: own,
                etag_mode,
                sendfile_min,
                reclaim_within,
                tls,
                pq_tls_mode,
                client_verifier,
                #[cfg(feature = "worm-notary")]
                worm_notary_signer,
                event_sink,
                security_audit_sink,
                profile,
                cluster,
                warnings: warnings.clone(),
            })
        }
        _ => None,
    };
    Report { errors, warnings, checked }
}

#[cfg(feature = "cluster")]
fn is_valid_host_port(addr: &str) -> bool {
    if addr.is_empty()
        || addr.len() > 255
        || addr.contains("://")
        || addr.contains('/')
        || addr.bytes().any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
    {
        return false;
    }
    if addr.parse::<SocketAddr>().is_ok() {
        return true;
    }
    let Some((host, port_s)) = addr.rsplit_once(':') else {
        return false;
    };
    if host.is_empty() || port_s.parse::<u16>().is_err() {
        return false;
    }
    host.bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
}

#[cfg(feature = "cluster")]
fn is_loopback_host_port(addr: &str) -> bool {
    if let Ok(sa) = addr.parse::<SocketAddr>() {
        return sa.ip().is_loopback();
    }
    if let Some((host, port_s)) = addr.rsplit_once(':') {
        if port_s.parse::<u16>().is_ok() {
            let h = host.trim_start_matches('[').trim_end_matches(']');
            return h.eq_ignore_ascii_case("localhost") || h == "127.0.0.1" || h == "::1";
        }
    }
    false
}

#[cfg(feature = "cluster")]
fn extract_non_ip_host(addr: &str) -> Option<String> {
    if addr.parse::<SocketAddr>().is_ok() {
        return None;
    }
    let (host, _) = addr.rsplit_once(':')?;
    let h = host.trim_start_matches('[').trim_end_matches(']');
    if h.parse::<std::net::IpAddr>().is_ok() || h.eq_ignore_ascii_case("localhost") {
        return None;
    }
    Some(h.to_ascii_lowercase())
}

#[cfg(feature = "cluster")]
fn read_cluster_token_file(path: &std::path::Path) -> Result<String, String> {
    let meta = std::fs::metadata(path)
        .map_err(|e| format!("cannot stat --cluster-auth-token-file {}: {e}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(format!(
                "--cluster-auth-token-file {} has insecure mode {:04o}; permissions must be 0600 (no group/other bits)",
                path.display(),
                mode
            ));
        }
    }
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read --cluster-auth-token-file {}: {e}", path.display()))?;
    let trimmed = raw.trim().to_string();
    if trimmed.len() < crate::profile::MIN_SECRET_LEN {
        return Err(format!(
            "--cluster-auth-token-file {} secret is {} bytes; minimum is {} bytes",
            path.display(),
            trimmed.len(),
            crate::profile::MIN_SECRET_LEN
        ));
    }
    if crate::profile::KNOWN_DEFAULT_SECRETS.contains(&trimmed.as_str()) {
        return Err(format!(
            "--cluster-auth-token-file {} uses a published default secret",
            path.display()
        ));
    }
    Ok(trimmed)
}

/// `awanfs check-config [flags...]`: prints each problem as `error: <setting>: <reason>` and each
/// warning as `warning: <setting>: <reason>`, and returns the exit code: 0 when the server would
/// start with these settings, 2 when it would not.
pub fn check_config_main<I: IntoIterator<Item = String>>(args: I) -> i32 {
    let o = parse(args);
    if o.help && o.parse_errors.is_empty() {
        println!("Usage: awanfs check-config [server flags...]");
        println!("Validates server flags, environment variables, and --config without opening ports or data directories.");
        return 0;
    }
    let report = check(&o);
    for w in &report.warnings {
        println!("warning: {}: {}", w.setting, w.message);
    }
    for e in &report.errors {
        println!("error: {}: {}", e.setting, e.message);
    }
    if report.errors.is_empty() {
        println!("check-config: the server would start (profile {})", o.profile_name);
        0
    } else {
        println!(
            "check-config: the server would refuse to start ({} {})",
            report.errors.len(),
            if report.errors.len() == 1 { "problem" } else { "problems" }
        );
        2
    }
}

/// The settings registry (`[[setting]]` in `features.toml`), built into the binary (#659).
const REGISTRY: &str = include_str!("../features.toml");

#[derive(serde::Deserialize)]
struct Registry {
    #[serde(default)]
    setting: Vec<RegistrySetting>,
}

#[derive(serde::Deserialize)]
struct RegistrySetting {
    id: String,
    #[serde(default)]
    flags: Vec<String>,
    #[serde(default)]
    env: Vec<String>,
    default: String,
    what: String,
    #[serde(default)]
    internal: Option<String>,
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(B64[((n >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn random_bytes<const N: usize>() -> [u8; N] {
    use ring::rand::SecureRandom;
    let mut b = [0u8; N];
    ring::rand::SystemRandom::new().fill(&mut b).expect("the OS random source");
    b
}

/// `awanfs init-config [--profile production]`: a starting config with one administrator whose
/// keys come from the OS random source (a 32-byte secret, base64), and every setting of the
/// registry at its default, as comments. Settings are flags and environment variables, not
/// keys of the config file, which holds `[[users]]` and `[[buckets]]` only.
pub fn init_config(production: bool) -> String {
    const AK: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let access_key: String = std::iter::once("AK".to_string())
        .chain(random_bytes::<18>().iter().map(|b| (AK[(*b & 31) as usize] as char).to_string()))
        .collect();
    let secret = base64(&random_bytes::<32>());
    let mut s = String::new();
    s.push_str(&format!("# awanfs.toml, made by `awanfs init-config` ({}).\n", crate::build_info::version_line()));
    s.push_str("#\n# The file holds a secret: on Unix the server refuses it unless only its owner can read it\n");
    s.push_str("# (`chmod 600 awanfs.toml`). Check it with `awanfs check-config --config awanfs.toml`.\n");
    if production {
        s.push_str("#\n# For --profile production, start with TLS and the profile:\n");
        s.push_str("#   awanfs --config awanfs.toml --profile production --cert cert.pem --key key.pem\n");
    }
    s.push_str("\n# One administrator with access to every bucket. Add users with their own policies; see\n");
    s.push_str("# deploy/awanfs.example.toml.\n[[users]]\nname = \"admin\"\n");
    s.push_str(&format!("access_key = \"{}\"\nsecret_key = \"{}\"\n", access_key, secret));
    s.push_str(
        "policy = '''{\"Statement\": [{\"Effect\": \"Allow\", \"Action\": \"s3:*\", \"Resource\": \"arn:aws:s3:::*\"}]}'''\n",
    );
    s.push_str("\n# Settings: flags and environment variables (not keys of this file), each at its default.\n");
    let reg: Registry = toml::from_str(REGISTRY).expect("features.toml parses");
    for st in reg.setting.iter().filter(|st| st.internal.is_none()) {
        let names: Vec<&str> = st.flags.iter().chain(st.env.iter()).map(String::as_str).collect();
        let default = if production && st.id == "profile" { "production (given to init-config)" } else { st.default.as_str() };
        s.push_str(&format!("#\n# {}: {}\n#   {}\n#   default: {}\n", st.id, names.join(", "), st.what, default));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_matches_the_rfc_4648_vectors() {
        for (input, want) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64(input.as_bytes()), want, "{:?}", input);
        }
        assert_eq!(base64(&[0u8; 32]).len(), 44);
    }

    #[test]
    fn init_config_lists_every_registry_setting_operators_see() {
        let reg: Registry = toml::from_str(REGISTRY).unwrap();
        let out = init_config(false);
        for st in reg.setting.iter().filter(|st| st.internal.is_none()) {
            assert!(out.contains(&format!("# {}: ", st.id)), "{} missing", st.id);
        }
    }

    #[test]
    fn embedded_registry_matches_repo_features_toml() {
        let root_registry = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../features.toml");
        if root_registry.is_file() {
            let root_text = std::fs::read_to_string(&root_registry).expect("read root features.toml");
            assert_eq!(
                REGISTRY.replace("\r\n", "\n"),
                root_text.replace("\r\n", "\n"),
                "server/features.toml must stay identical to root features.toml"
            );
        }
    }
}
